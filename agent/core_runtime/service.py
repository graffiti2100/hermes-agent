"""Serialized non-blocking Core control service over bounded worker lanes."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass
from itertools import count
from queue import Full, Queue
from threading import BoundedSemaphore, Lock, Thread, current_thread
import time
from typing import Callable, Mapping, Protocol

from agent.core_contracts import (
    CommandKey,
    ExecutionAdmissionEnvelope,
    ExecutionFence,
    ExecutionId,
    RequestId,
    canonical_json_bytes,
    sha256_bytes,
)

from .models import (
    CancelPhase,
    CommandKind,
    CoreCommand,
    ExecutionPhase,
    ExecutionProjection,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)
from .repository import (
    CoreExecutionRepository,
    RepositoryConflict,
    StaleAttemptFence,
    TerminalImmutable,
)
from .workers import (
    BoundedWorkerLanes,
    LaneCapacityExceeded,
    LaneLimits,
    LaneNotAccepting,
    WorkerLane,
)


DEFAULT_LANE_LIMITS = {
    "agent_io": LaneLimits(max_active=4, max_queued=8),
    "maintenance": LaneLimits(max_active=1, max_queued=2),
    "external_io": LaneLimits(max_active=2, max_queued=4),
}


class CoreServiceError(RuntimeError):
    """Base class for Core service failures."""


class ServiceNotStarted(CoreServiceError):
    """The service has not started its serialized control loop."""


class ServiceNotAccepting(CoreServiceError):
    """The service is stopping and rejects new admissions or commands."""


class ControlQueueFull(CoreServiceError):
    """The bounded serialized control queue is exhausted."""


class WorkerAdapter(Protocol):
    def start(
        self,
        context: WorkerContext,
        observation_sink: Callable[[WorkerObservation], ExecutionProjection],
    ) -> None: ...

    def request_cancel(
        self, context: WorkerContext, reason: str
    ) -> WorkerObservation: ...

    def close(self) -> None: ...


@dataclass(frozen=True, slots=True)
class WorkerContext:
    execution_id: ExecutionId
    fence: ExecutionFence
    lane: str
    worker_id: str


@dataclass(frozen=True, slots=True)
class AdapterSpec:
    adapter_id: str
    lane: str
    adapter: WorkerAdapter

    def __post_init__(self) -> None:
        if type(self.adapter_id) is not str or not self.adapter_id:
            raise ValueError("adapter_id must be non-empty")
        if self.lane not in BoundedWorkerLanes.REQUIRED_LANES:
            raise ValueError(f"unknown worker lane: {self.lane}")
        for method in ("start", "request_cancel", "close"):
            if not callable(getattr(self.adapter, method, None)):
                raise TypeError(f"adapter must provide callable {method}()")


@dataclass(slots=True)
class _ControlCall:
    function: Callable[[], object]
    future: Future[object]
    ordinary: bool


@dataclass(slots=True)
class _WorkerRecord:
    spec: AdapterSpec
    context: WorkerContext


_STOP = object()


class CoreExecutionService:
    """One serialized authority; workers can report observations but own no truth."""

    def __init__(
        self,
        repository: CoreExecutionRepository,
        *,
        lane_limits: Mapping[str, LaneLimits] | None = None,
        control_queue_capacity: int = 128,
    ):
        if type(repository) is not CoreExecutionRepository:
            raise TypeError("repository must be an exact CoreExecutionRepository")
        if type(control_queue_capacity) is not int or control_queue_capacity < 1:
            raise ValueError("control_queue_capacity must be positive")
        self._repository = repository
        self._lane_limits = dict(lane_limits or DEFAULT_LANE_LIMITS)
        # ``control_queue_capacity`` remains the ordinary burst capacity. The
        # physical FIFO also reserves one ingress permit for every bounded
        # active worker, cancel producer, and the shutdown producer. Ordinary
        # callers cannot consume those permits.
        signal_workers = max(1, sum(item.max_active for item in self._lane_limits.values()))
        self._ordinary_control_capacity = control_queue_capacity
        self._reserved_control_capacity = (2 * signal_workers) + 1
        self._ordinary_control_permits = BoundedSemaphore(control_queue_capacity)
        self._control_queue: Queue[_ControlCall | object] = Queue(
            maxsize=control_queue_capacity + self._reserved_control_capacity
        )
        self._control_thread: Thread | None = None
        self._lifecycle_lock = Lock()
        self._running = False
        self._started_once = False
        self._accepting = False
        self._lanes: BoundedWorkerLanes | None = None
        self._signal_limits = LaneLimits(signal_workers, signal_workers)
        self._signals: WorkerLane | None = None
        self._workers: dict[str, _WorkerRecord] = {}
        self._signaled_cancel_commands: set[str] = set()
        self._observation_ids = count(1)

    def start(self) -> None:
        with self._lifecycle_lock:
            if self._running:
                return
            self._lanes = BoundedWorkerLanes(self._lane_limits)
            self._signals = WorkerLane("signals", self._signal_limits)
            self._running = True
            self._started_once = True
            self._accepting = True
            self._control_thread = Thread(
                target=self._control_loop,
                name="core-control",
                daemon=True,
            )
            self._control_thread.start()

    def _control_loop(self) -> None:
        while True:
            item = self._control_queue.get()
            try:
                if item is _STOP:
                    return
                assert type(item) is _ControlCall
                if item.ordinary:
                    self._ordinary_control_permits.release()
                if item.future.set_running_or_notify_cancel():
                    try:
                        item.future.set_result(item.function())
                    except BaseException as exc:
                        item.future.set_exception(exc)
            finally:
                self._control_queue.task_done()

    def _call(
        self,
        function: Callable[[], object],
        *,
        allow_stopped: bool = False,
        internal: bool = False,
    ):
        thread = self._control_thread
        if thread is not None and current_thread() is thread:
            return function()
        with self._lifecycle_lock:
            running = self._running
        if not running:
            if allow_stopped:
                return function()
            if self._started_once:
                raise ServiceNotAccepting("Core service has stopped accepting commands")
            raise ServiceNotStarted("Core service is not running")
        future: Future[object] = Future()
        ordinary = not internal
        if ordinary and not self._ordinary_control_permits.acquire(blocking=False):
            raise ControlQueueFull("Core ordinary control capacity exhausted")
        try:
            call = _ControlCall(function, future, ordinary)
            if internal:
                self._control_queue.put(call)
            else:
                self._control_queue.put_nowait(call)
        except Full as exc:
            if ordinary:
                self._ordinary_control_permits.release()
            raise ControlQueueFull("Core ordinary control capacity exhausted") from exc
        return future.result()

    @staticmethod
    def _admission_fingerprint(
        envelope: ExecutionAdmissionEnvelope, spec: AdapterSpec
    ) -> str:
        return sha256_bytes(
            canonical_json_bytes((envelope, spec.adapter_id, spec.lane))
        )

    @staticmethod
    def _queue_command(
        envelope: ExecutionAdmissionEnvelope, command_key: CommandKey, spec: AdapterSpec
    ) -> CoreCommand:
        request_id = RequestId(f"queue-{envelope.request_id}")
        return CoreCommand(
            command_key=CommandKey(command_key.runtime_domain_id, request_id),
            execution_id=envelope.execution_id,
            kind=CommandKind.QUEUE,
            request_fingerprint=sha256_bytes(
                canonical_json_bytes(
                    (envelope.execution_id, spec.adapter_id, spec.lane)
                )
            ),
        )

    def admit(
        self,
        envelope: ExecutionAdmissionEnvelope,
        adapter_spec: AdapterSpec,
        command_key: CommandKey,
    ) -> ExecutionProjection:
        if type(envelope) is not ExecutionAdmissionEnvelope:
            raise TypeError("envelope must be an exact ExecutionAdmissionEnvelope")
        if type(adapter_spec) is not AdapterSpec:
            raise TypeError("adapter_spec must be an exact AdapterSpec")
        if type(command_key) is not CommandKey:
            raise TypeError("command_key must be an exact CommandKey")
        return self._call(
            lambda: self._admit_on_control(envelope, adapter_spec, command_key)
        )

    def _admit_on_control(
        self,
        envelope: ExecutionAdmissionEnvelope,
        spec: AdapterSpec,
        command_key: CommandKey,
    ) -> ExecutionProjection:
        if not self._accepting or self._lanes is None:
            raise ServiceNotAccepting("Core service is not accepting admissions")
        admit_command = CoreCommand(
            command_key=command_key,
            execution_id=envelope.execution_id,
            kind=CommandKind.ADMIT,
            request_fingerprint=self._admission_fingerprint(envelope, spec),
        )
        existing = self._repository.query(envelope.execution_id)
        if existing is not None:
            self._repository.admit(
                envelope,
                admit_command,
                responsibility_profile="core_service",
                seam=spec.adapter_id,
            )
            latest = self._repository.query(envelope.execution_id) or existing
            if latest.execution_phase is ExecutionPhase.TERMINAL:
                return latest
            if str(envelope.execution_id) not in self._workers:
                raise RepositoryConflict(
                    "durable execution exists without a process-local worker"
                )
            return latest
        reservation = self._lanes.reserve(spec.lane)
        try:
            queue_command = self._queue_command(envelope, command_key, spec)
            projection, _attempt = self._repository.admit_queued_attempt(
                envelope,
                admit_command,
                queue_command,
                responsibility_profile="core_service",
                seam=spec.adapter_id,
                lane=spec.lane,
                worker_id=spec.adapter_id,
            )
            context = WorkerContext(
                execution_id=envelope.execution_id,
                fence=envelope.execution_fence,
                lane=spec.lane,
                worker_id=spec.adapter_id,
            )
            self._workers[str(envelope.execution_id)] = _WorkerRecord(spec, context)
            try:
                self._lanes.submit_reserved(
                    reservation, lambda: self._run_adapter(spec, context)
                )
            except BaseException as exc:
                self._workers.pop(str(envelope.execution_id), None)
                self._repository.apply_observation(
                    self._system_observation(
                        context,
                        WorkerObservationKind.INTERRUPTED,
                        detail=type(exc).__name__,
                        outcome=TerminalOutcome(
                            TerminalState.INTERRUPTED,
                            "worker submission failed after durable admission",
                            blockers=("no process-local worker accepted the durable attempt",),
                            limitations=(type(exc).__name__,),
                            decisions=("rerun may be required",),
                        ),
                    )
                )
                raise
            return projection
        except BaseException:
            reservation.cancel()
            raise

    def _system_observation(
        self,
        context: WorkerContext,
        kind: WorkerObservationKind,
        *,
        detail: str = "",
        outcome: TerminalOutcome | None = None,
    ) -> WorkerObservation:
        serial = next(self._observation_ids)
        return WorkerObservation(
            observation_id=RequestId(
                f"core-{kind.value}-{context.execution_id}-{serial}"
            ),
            execution_id=context.execution_id,
            fence=context.fence,
            kind=kind,
            detail=detail,
            outcome=outcome,
        )

    def _emit_system(
        self,
        context: WorkerContext,
        kind: WorkerObservationKind,
        *,
        detail: str = "",
        outcome: TerminalOutcome | None = None,
    ) -> ExecutionProjection:
        return self._call(
            lambda: self._repository.apply_observation(
                self._system_observation(
                    context, kind, detail=detail, outcome=outcome
                )
            ),
            internal=True,
        )

    def _run_adapter(self, spec: AdapterSpec, context: WorkerContext) -> None:
        try:
            self._emit_system(context, WorkerObservationKind.STARTING)
            self._emit_system(context, WorkerObservationKind.RUNNING)
            spec.adapter.start(context, self.submit_worker_observation)
            projection = self._call(
                lambda: self._repository.query(context.execution_id), internal=True
            )
            if projection is not None and projection.execution_phase is not ExecutionPhase.TERMINAL:
                self._emit_system(
                    context,
                    WorkerObservationKind.FAILED,
                    detail="adapter returned without terminal outcome",
                    outcome=TerminalOutcome(
                        TerminalState.FAILED,
                        "worker adapter returned without terminal outcome",
                    ),
                )
        except (ServiceNotStarted, ServiceNotAccepting, TerminalImmutable):
            pass
        except BaseException as exc:
            try:
                projection = self._call(
                    lambda: self._repository.query(context.execution_id), internal=True
                )
                if projection is not None and projection.execution_phase is not ExecutionPhase.TERMINAL:
                    self._emit_system(
                        context,
                        WorkerObservationKind.FAILED,
                        detail=type(exc).__name__,
                        outcome=TerminalOutcome(
                            TerminalState.FAILED,
                            f"worker adapter failed: {type(exc).__name__}",
                        ),
                    )
            except BaseException:
                pass
        finally:
            try:
                spec.adapter.close()
            finally:
                try:
                    self._call(
                        lambda: self._workers.pop(str(context.execution_id), None),
                        internal=True,
                    )
                except CoreServiceError:
                    pass

    def query(self, execution_id: ExecutionId) -> ExecutionProjection | None:
        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        return self._call(
            lambda: self._repository.query(execution_id), allow_stopped=True
        )

    def submit_worker_observation(
        self, observation: WorkerObservation
    ) -> ExecutionProjection:
        if type(observation) is not WorkerObservation:
            raise TypeError("observation must be an exact WorkerObservation")
        return self._call(
            lambda: self._repository.apply_observation(observation), internal=True
        )

    def request_cancel(
        self,
        execution_id: ExecutionId,
        command_key: CommandKey,
        request_id: RequestId,
        *,
        reason: str = "requested",
    ) -> ExecutionProjection:
        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        if type(command_key) is not CommandKey or type(request_id) is not RequestId:
            raise TypeError("command_key and request_id must be exact C1 identities")
        if type(reason) is not str or not reason:
            raise ValueError("reason must be non-empty")
        return self._call(
            lambda: self._cancel_on_control(
                execution_id, command_key, request_id, reason
            )
        )

    def _cancel_on_control(
        self,
        execution_id: ExecutionId,
        command_key: CommandKey,
        request_id: RequestId,
        reason: str,
    ) -> ExecutionProjection:
        if not self._accepting:
            raise ServiceNotAccepting("Core service is not accepting commands")
        record = self._workers.get(str(execution_id))
        command = CoreCommand(
            command_key=command_key,
            execution_id=execution_id,
            kind=CommandKind.REQUEST_CANCEL,
            request_fingerprint=sha256_bytes(
                canonical_json_bytes((request_id, reason))
            ),
        )
        before = self._repository.query(execution_id)
        projection = self._repository.apply_command(command)
        command_fingerprint = command.fingerprint()
        if command_fingerprint in self._signaled_cancel_commands:
            return projection
        if before is not None and before.cancel_phase in {
            CancelPhase.CANCEL_REQUESTED,
            CancelPhase.CANCELLING,
        }:
            return projection
        if record is None:
            return projection
        self._signaled_cancel_commands.add(command_fingerprint)
        projection = self._repository.apply_observation(
            self._system_observation(
                record.context,
                WorkerObservationKind.CANCEL_STARTED,
                detail=reason,
            )
        )
        if self._signals is None:
            return projection
        try:
            self._signals.submit(
                lambda: self._signal_cancel(record, reason)
            )
        except (LaneCapacityExceeded, LaneNotAccepting):
            projection = self._repository.apply_observation(
                self._system_observation(
                    record.context,
                    WorkerObservationKind.CANCEL_FAILED,
                    detail="cancel signal capacity exhausted",
                )
            )
        return projection

    def _signal_cancel(self, record: _WorkerRecord, reason: str) -> None:
        try:
            observation = record.spec.adapter.request_cancel(record.context, reason)
            self.submit_worker_observation(observation)
        except (TerminalImmutable, StaleAttemptFence, ServiceNotStarted):
            return
        except BaseException:
            try:
                self._emit_system(
                    record.context,
                    WorkerObservationKind.CANCEL_FAILED,
                    detail="cancel signal failed",
                )
            except BaseException:
                pass

    def wait_terminal(
        self,
        execution_id: ExecutionId,
        *,
        timeout: float,
        poll_interval: float = 0.01,
    ) -> ExecutionProjection:
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            projection = self.query(execution_id)
            if projection is None:
                raise RepositoryConflict(f"execution not found: {execution_id}")
            if projection.execution_phase is ExecutionPhase.TERMINAL:
                return projection
            if time.monotonic() >= deadline:
                raise TimeoutError(f"execution did not become terminal: {execution_id}")
            time.sleep(poll_interval)

    def stop(self, *, drain: bool, timeout: float) -> None:
        with self._lifecycle_lock:
            if not self._running:
                return
        self._call(lambda: setattr(self, "_accepting", False), internal=True)
        deadline = time.monotonic() + max(0.0, timeout)
        if self._lanes is not None:
            self._lanes.shutdown(
                drain=drain,
                timeout=max(0.0, deadline - time.monotonic()),
            )
        self._call(self._interrupt_unreturned_workers, internal=True)
        if self._signals is not None:
            self._signals.shutdown(
                drain=False,
                timeout=max(0.0, deadline - time.monotonic()),
            )
        with self._lifecycle_lock:
            self._running = False
        try:
            self._control_queue.put_nowait(_STOP)
        except Full:
            self._control_queue.put(_STOP)
        thread = self._control_thread
        if thread is not None:
            thread.join(max(0.0, deadline - time.monotonic()))

    def _interrupt_unreturned_workers(self) -> None:
        for record in tuple(self._workers.values()):
            projection = self._repository.query(record.context.execution_id)
            if projection is None or projection.execution_phase is ExecutionPhase.TERMINAL:
                continue
            try:
                self._repository.apply_observation(
                    self._system_observation(
                        record.context,
                        WorkerObservationKind.INTERRUPTED,
                        detail="bounded Core shutdown",
                        outcome=TerminalOutcome(
                            TerminalState.INTERRUPTED,
                            "execution interrupted during bounded Core shutdown",
                            limitations=("worker thread was not claimed to be killed",),
                        ),
                    )
                )
            except (TerminalImmutable, StaleAttemptFence):
                pass
