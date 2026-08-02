from __future__ import annotations

from threading import Event
import time

import pytest

from agent.core_runtime.workers import (
    BoundedWorkerLanes,
    LaneCapacityExceeded,
    LaneLimits,
    WorkerLane,
)


def test_lane_limits_reject_unbounded_or_invalid_values():
    with pytest.raises(ValueError):
        LaneLimits(max_active=0, max_queued=1)
    with pytest.raises(ValueError):
        LaneLimits(max_active=1, max_queued=-1)


def test_lane_capacity_is_bounded_and_released_after_work_finishes():
    release = Event()
    started = Event()
    lane = WorkerLane("agent_io", LaneLimits(max_active=1, max_queued=1))
    try:
        lane.submit(lambda: (started.set(), release.wait(2)))
        assert started.wait(1)
        lane.submit(lambda: None)
        with pytest.raises(LaneCapacityExceeded):
            lane.submit(lambda: None)
        release.set()
        assert lane.wait_idle(1)
        lane.submit(lambda: None)
        assert lane.wait_idle(1)
    finally:
        release.set()
        lane.shutdown(drain=False, timeout=0.2)


def test_independent_lanes_make_progress_when_agent_lane_is_blocked():
    release = Event()
    agent_started = Event()
    maintenance_ran = Event()
    lanes = BoundedWorkerLanes(
        {
            "agent_io": LaneLimits(1, 0),
            "maintenance": LaneLimits(1, 0),
            "external_io": LaneLimits(1, 0),
        }
    )
    try:
        lanes.submit("agent_io", lambda: (agent_started.set(), release.wait(2)))
        assert agent_started.wait(1)
        lanes.submit("maintenance", maintenance_ran.set)
        assert maintenance_ran.wait(0.5)
        assert lanes.snapshot()["agent_io"].active == 1
        assert lanes.snapshot()["maintenance"].active == 0
    finally:
        release.set()
        lanes.shutdown(drain=False, timeout=0.2)


def test_shutdown_is_bounded_even_when_daemon_worker_does_not_return():
    never = Event()
    started = Event()
    lane = WorkerLane("external_io", LaneLimits(1, 0))
    lane.submit(lambda: (started.set(), never.wait(30)))
    assert started.wait(1)

    before = time.monotonic()
    drained = lane.shutdown(drain=True, timeout=0.05)
    elapsed = time.monotonic() - before

    assert not drained
    assert elapsed < 0.5
    assert lane.worker_threads_are_daemon
    never.set()


def test_shutdown_consumes_one_end_to_end_deadline(monkeypatch):
    lane = WorkerLane("external_io", LaneLimits(1, 0))
    real_threads = lane._threads
    wait_deadlines: list[float] = []
    join_timeouts: list[float] = []

    class FakeThread:
        def join(self, timeout):
            join_timeouts.append(timeout)

        def is_alive(self):
            return True

    times = iter((100.0, 100.05))
    monkeypatch.setattr(
        "agent.core_runtime.workers.time.monotonic", lambda: next(times)
    )
    monkeypatch.setattr(
        lane,
        "_wait_idle_until",
        lambda deadline: wait_deadlines.append(deadline) or False,
    )
    monkeypatch.setattr(lane, "wait_idle", lambda timeout=None: False)
    lane._threads = [FakeThread()]
    try:
        assert not lane.shutdown(drain=True, timeout=0.2)
        assert wait_deadlines == [pytest.approx(100.2)]
        assert join_timeouts == [pytest.approx(0.15)]
    finally:
        lane._threads = real_threads
        lane._stop.set()
