"""Bounded, independent daemon-thread worker lanes for Core execution."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass
from queue import Empty, Queue
from threading import Condition, Event, Lock, Thread
import time
from typing import Callable, Mapping


class WorkerLaneError(RuntimeError):
    """Base class for worker-lane failures."""


class LaneCapacityExceeded(WorkerLaneError):
    """A bounded lane has no active or queued capacity remaining."""


class LaneNotAccepting(WorkerLaneError):
    """A lane is stopping and cannot accept more work."""


@dataclass(frozen=True, slots=True)
class LaneLimits:
    max_active: int
    max_queued: int

    def __post_init__(self) -> None:
        if type(self.max_active) is not int or self.max_active < 1:
            raise ValueError("max_active must be a positive integer")
        if type(self.max_queued) is not int or self.max_queued < 0:
            raise ValueError("max_queued must be a non-negative integer")


@dataclass(frozen=True, slots=True)
class LaneSnapshot:
    active: int
    queued: int
    capacity: int
    accepting: bool


@dataclass(slots=True)
class LaneReservation:
    _lane: WorkerLane
    _consumed: bool = False

    def cancel(self) -> None:
        if not self._consumed:
            self._consumed = True
            self._lane._release_capacity()


_WorkItem = tuple[Callable[[], object], Future[object]]


class WorkerLane:
    """One strictly bounded lane whose blocked workers cannot stall other lanes."""

    def __init__(self, name: str, limits: LaneLimits):
        if type(name) is not str or not name:
            raise ValueError("lane name must be non-empty")
        if type(limits) is not LaneLimits:
            raise TypeError("limits must be an exact LaneLimits")
        self.name = name
        self.limits = limits
        self._queue: Queue[_WorkItem] = Queue()
        self._lock = Lock()
        self._idle = Condition(self._lock)
        self._stop = Event()
        self._accepting = True
        self._occupied = 0
        self._active = 0
        self._queued = 0
        self._threads = tuple(
            Thread(
                target=self._worker,
                name=f"core-{name}-{index + 1}",
                daemon=True,
            )
            for index in range(limits.max_active)
        )
        for thread in self._threads:
            thread.start()

    @property
    def worker_threads_are_daemon(self) -> bool:
        return all(thread.daemon for thread in self._threads)

    def reserve(self) -> LaneReservation:
        with self._lock:
            if not self._accepting:
                raise LaneNotAccepting(f"lane {self.name} is not accepting work")
            capacity = self.limits.max_active + self.limits.max_queued
            if self._occupied >= capacity:
                raise LaneCapacityExceeded(f"lane {self.name} capacity exhausted")
            self._occupied += 1
        return LaneReservation(self)

    def submit_reserved(
        self, reservation: LaneReservation, work: Callable[[], object]
    ) -> Future[object]:
        if type(reservation) is not LaneReservation or reservation._lane is not self:
            raise ValueError("reservation does not belong to this lane")
        if reservation._consumed:
            raise ValueError("reservation was already consumed")
        if not callable(work):
            reservation.cancel()
            raise TypeError("work must be callable")
        future: Future[object] = Future()
        with self._lock:
            if not self._accepting:
                reservation._consumed = True
                self._occupied -= 1
                self._idle.notify_all()
                raise LaneNotAccepting(f"lane {self.name} is not accepting work")
            reservation._consumed = True
            self._queued += 1
            self._queue.put_nowait((work, future))
        return future

    def submit(self, work: Callable[[], object]) -> Future[object]:
        reservation = self.reserve()
        return self.submit_reserved(reservation, work)

    def _release_capacity(self) -> None:
        with self._lock:
            self._occupied -= 1
            self._idle.notify_all()

    def _worker(self) -> None:
        while True:
            if self._stop.is_set() and self._queue.empty():
                return
            try:
                work, future = self._queue.get(timeout=0.05)
            except Empty:
                continue
            with self._lock:
                self._queued -= 1
                self._active += 1
            try:
                if future.set_running_or_notify_cancel():
                    try:
                        future.set_result(work())
                    except BaseException as exc:  # Future owns worker failures.
                        future.set_exception(exc)
            finally:
                with self._lock:
                    self._active -= 1
                    self._occupied -= 1
                    self._idle.notify_all()
                self._queue.task_done()

    def snapshot(self) -> LaneSnapshot:
        with self._lock:
            return LaneSnapshot(
                active=self._active,
                queued=self._queued,
                capacity=self.limits.max_active + self.limits.max_queued,
                accepting=self._accepting,
            )

    def wait_idle(self, timeout: float | None = None) -> bool:
        deadline = None if timeout is None else time.monotonic() + max(0.0, timeout)
        return self._wait_idle_until(deadline)

    def _wait_idle_until(self, deadline: float | None) -> bool:
        with self._idle:
            while self._occupied:
                if deadline is None:
                    self._idle.wait()
                    continue
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._idle.wait(remaining)
            return True

    def _discard_queued(self) -> None:
        while True:
            try:
                _work, future = self._queue.get_nowait()
            except Empty:
                return
            future.cancel()
            with self._lock:
                self._queued -= 1
                self._occupied -= 1
                self._idle.notify_all()
            self._queue.task_done()

    def shutdown(
        self,
        *,
        drain: bool,
        timeout: float,
        _deadline: float | None = None,
    ) -> bool:
        phase_deadline = time.monotonic() + max(0.0, timeout)
        deadline = phase_deadline if _deadline is None else min(_deadline, phase_deadline)
        with self._lock:
            self._accepting = False
        drained = self._wait_idle_until(deadline) if drain else False
        if not drained:
            self._discard_queued()
        self._stop.set()
        for thread in self._threads:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            thread.join(remaining)
        return drained or self.wait_idle(0)


class BoundedWorkerLanes:
    """Named lane set with independent queues and active limits."""

    REQUIRED_LANES = frozenset({"agent_io", "maintenance", "external_io"})

    def __init__(self, limits: Mapping[str, LaneLimits]):
        if set(limits) != self.REQUIRED_LANES:
            raise ValueError("limits must define exactly agent_io, maintenance, external_io")
        self._lanes = {name: WorkerLane(name, limit) for name, limit in limits.items()}

    def reserve(self, lane: str) -> LaneReservation:
        try:
            selected = self._lanes[lane]
        except KeyError as exc:
            raise ValueError(f"unknown worker lane: {lane}") from exc
        return selected.reserve()

    def submit_reserved(
        self, reservation: LaneReservation, work: Callable[[], object]
    ) -> Future[object]:
        return reservation._lane.submit_reserved(reservation, work)

    def submit(self, lane: str, work: Callable[[], object]) -> Future[object]:
        reservation = self.reserve(lane)
        return self.submit_reserved(reservation, work)

    def snapshot(self) -> dict[str, LaneSnapshot]:
        return {name: lane.snapshot() for name, lane in self._lanes.items()}

    def shutdown(
        self,
        *,
        drain: bool,
        timeout: float,
        _deadline: float | None = None,
    ) -> bool:
        phase_deadline = time.monotonic() + max(0.0, timeout)
        deadline = phase_deadline if _deadline is None else min(_deadline, phase_deadline)
        results = []
        for lane in self._lanes.values():
            remaining = max(0.0, deadline - time.monotonic())
            results.append(
                lane.shutdown(drain=drain, timeout=remaining, _deadline=deadline)
            )
        return all(results)
