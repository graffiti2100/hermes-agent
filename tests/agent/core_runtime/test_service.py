from __future__ import annotations

from concurrent.futures import Future
from dataclasses import replace
from inspect import signature
from threading import Event, Lock, Thread, current_thread
import time

import pytest

from agent.core_contracts import (
    AgentGeneration,
    CapabilityManifestRevision,
    CommandKey,
    CredentialGrantId,
    CredentialGrantRevision,
    EXECUTION_ENVELOPE_SCHEMA_VERSION,
    ExecutionAdmissionEnvelope,
    ExecutionAttemptId,
    ExecutionClass,
    ExecutionFence,
    ExecutionId,
    ExecutionProfileRevision,
    OwnerGeneration,
    RequestId,
    ResourceBindingRevision,
    RuntimeDomainId,
    RuntimeEpoch,
    ThreadKey,
    sha256_bytes,
)
from agent.core_runtime.models import (
    CancelPhase,
    ExecutionPhase,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)
from agent.core_runtime.repository import CoreExecutionRepository, StaleAttemptFence
from agent.core_runtime.service import (
    AdapterSpec,
    ControlQueueFull,
    CoreExecutionService,
    ServiceControlFailed,
    ServiceNotAccepting,
)
from agent.core_runtime.workers import LaneCapacityExceeded, LaneLimits, LaneNotAccepting
from hermes_state import SessionDB


DIGEST = "d" * 64


def _fence(execution: str, *, owner_generation: int = 1) -> ExecutionFence:
    return ExecutionFence(
        ExecutionAttemptId(f"attempt-{execution}"),
        RuntimeEpoch(1),
        OwnerGeneration(owner_generation),
        AgentGeneration(1),
    )


def _envelope(execution: str, lane_class=ExecutionClass.MANAGED_ROOT):
    return ExecutionAdmissionEnvelope(
        schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION,
        execution_class=lane_class,
        runtime_domain_id=RuntimeDomainId("domain-1"),
        execution_id=ExecutionId(execution),
        request_id=RequestId(f"admit-{execution}"),
        thread_key=(
            ThreadKey(f"thread-{execution}")
            if lane_class is ExecutionClass.MANAGED_ROOT
            else None
        ),
        parent_execution_id=None,
        child_invocation_id=None,
        execution_fence=_fence(execution),
        execution_profile_revision=ExecutionProfileRevision("profile-1", 1, DIGEST),
        resource_binding_revision=ResourceBindingRevision("resources-1", 1, DIGEST),
        capability_manifest_revision=CapabilityManifestRevision("capabilities-1", 1, DIGEST),
        credential_grant_revision=CredentialGrantRevision(
            CredentialGrantId("credential-grant-1"), 1, DIGEST
        ),
        payload_fingerprint=sha256_bytes(execution.encode()),
    )


def _command_key(execution: str, suffix: str = "admit") -> CommandKey:
    return CommandKey(RuntimeDomainId("core-domain"), RequestId(f"{suffix}-{execution}"))


def _observation(context, kind, suffix, terminal_state=None):
    outcome = None
    if terminal_state is not None:
        outcome = TerminalOutcome(terminal_state, f"{terminal_state.value} {suffix}")
    return WorkerObservation(
        observation_id=RequestId(f"{suffix}-{context.execution_id}"),
        execution_id=context.execution_id,
        fence=context.fence,
        kind=kind,
        outcome=outcome,
    )


class CompletingAdapter:
    def __init__(self):
        self.started = Event()
        self.closed = Event()

    def start(self, context, observation_sink):
        self.started.set()
        observation_sink(
            _observation(
                context,
                WorkerObservationKind.COMPLETED,
                "completed",
                TerminalState.COMPLETED,
            )
        )

    def request_cancel(self, context, reason):
        return _observation(
            context,
            WorkerObservationKind.CANCEL_FAILED,
            "cancel-failed",
        )

    def close(self):
        self.closed.set()


class BlockingAdapter:
    def __init__(self, *, acknowledge_cancel=True):
        self.started = Event()
        self.release = Event()
        self.acknowledge_cancel = acknowledge_cancel
        self.cancel_calls = 0
        self.context = None
        self.sink = None

    def start(self, context, observation_sink):
        self.context = context
        self.sink = observation_sink
        self.started.set()
        self.release.wait(30)

    def request_cancel(self, context, reason):
        self.cancel_calls += 1
        if self.acknowledge_cancel:
            self.release.set()
            return _observation(
                context,
                WorkerObservationKind.CANCEL_ACKNOWLEDGED,
                "cancelled",
                TerminalState.CANCELLED,
            )
        return _observation(context, WorkerObservationKind.CANCEL_FAILED, "cancel-failed")

    def complete(self):
        self.release.set()
        self.sink(
            _observation(
                self.context,
                WorkerObservationKind.COMPLETED,
                "completed",
                TerminalState.COMPLETED,
            )
        )

    def close(self):
        self.release.set()


class BlockingCancelAdapter(BlockingAdapter):
    def __init__(self):
        super().__init__()
        self.cancel_started = Event()
        self.release_cancel = Event()

    def request_cancel(self, context, reason):
        self.cancel_started.set()
        self.release_cancel.wait(5)
        return _observation(
            context,
            WorkerObservationKind.CANCEL_ACKNOWLEDGED,
            "cancelled",
            TerminalState.CANCELLED,
        )


class FailingAdapter(BlockingAdapter):
    def start(self, context, observation_sink):
        self.context = context
        self.sink = observation_sink
        self.started.set()
        self.release.wait(5)
        raise RuntimeError("adapter failed during shutdown")


class FailingCancelAdapter(BlockingCancelAdapter):
    def request_cancel(self, context, reason):
        self.cancel_started.set()
        self.release_cancel.wait(5)
        raise RuntimeError("cancel failed during shutdown")


@pytest.fixture()
def service(tmp_path):
    db = SessionDB(db_path=tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    core = CoreExecutionService(
        repo,
        lane_limits={
            "agent_io": LaneLimits(1, 0),
            "maintenance": LaneLimits(1, 1),
            "external_io": LaneLimits(1, 0),
        },
        control_queue_capacity=16,
    )
    core.start()
    yield core
    core.stop(drain=False, timeout=0.2)
    db.close()


def test_service_runs_adapter_and_exposes_repository_projection_only(service):
    adapter = CompletingAdapter()
    projection = service.admit(
        _envelope("one"), AdapterSpec("adapter-one", "agent_io", adapter), _command_key("one")
    )
    assert projection.execution_phase in {ExecutionPhase.QUEUED, ExecutionPhase.STARTING, ExecutionPhase.RUNNING}
    terminal = service.wait_terminal(ExecutionId("one"), timeout=2)
    assert terminal.terminal_state is TerminalState.COMPLETED
    assert terminal.outcome.summary == "completed completed"
    assert not hasattr(terminal, "worker")
    assert not hasattr(terminal, "adapter")


def test_capacity_exhaustion_rejects_before_durable_admission(service):
    blocked = BlockingAdapter()
    service.admit(
        _envelope("blocked"),
        AdapterSpec("blocked", "agent_io", blocked),
        _command_key("blocked"),
    )
    assert blocked.started.wait(1)
    duplicate = service.admit(
        _envelope("blocked"),
        AdapterSpec("blocked", "agent_io", blocked),
        _command_key("blocked"),
    )
    assert duplicate.execution_phase is ExecutionPhase.RUNNING

    with pytest.raises(LaneCapacityExceeded):
        service.admit(
            _envelope("rejected"),
            AdapterSpec("rejected", "agent_io", CompletingAdapter()),
            _command_key("rejected"),
        )
    assert service.query(ExecutionId("rejected")) is None
    blocked.release.set()


def test_blocked_worker_does_not_block_query_other_lane_admission_or_cancel(service):
    blocked = BlockingAdapter()
    service.admit(
        _envelope("blocked"),
        AdapterSpec("blocked", "agent_io", blocked),
        _command_key("blocked"),
    )
    assert blocked.started.wait(1)

    before = time.monotonic()
    assert service.query(ExecutionId("blocked")).execution_phase is ExecutionPhase.RUNNING
    service.admit(
        _envelope("maintenance", ExecutionClass.MAINTENANCE_JOB),
        AdapterSpec("maintenance", "maintenance", CompletingAdapter()),
        _command_key("maintenance"),
    )
    cancel_projection = service.request_cancel(
        ExecutionId("blocked"), _command_key("blocked", "cancel"), RequestId("cancel-blocked")
    )
    assert time.monotonic() - before < 0.75
    assert cancel_projection.cancel_phase in {
        CancelPhase.CANCEL_REQUESTED,
        CancelPhase.CANCELLING,
        CancelPhase.ACKNOWLEDGED,
    }
    assert service.wait_terminal(ExecutionId("blocked"), timeout=2).terminal_state is TerminalState.CANCELLED
    assert service.wait_terminal(ExecutionId("maintenance"), timeout=2).terminal_state is TerminalState.COMPLETED


def test_duplicate_callback_is_idempotent_and_stale_generation_fails_closed(service):
    blocked = BlockingAdapter(acknowledge_cancel=False)
    service.admit(
        _envelope("observe"),
        AdapterSpec("observe", "agent_io", blocked),
        _command_key("observe"),
    )
    assert blocked.started.wait(1)
    progress = _observation(blocked.context, WorkerObservationKind.PROGRESS, "progress")
    first = service.submit_worker_observation(progress)
    assert service.submit_worker_observation(progress) == first

    stale = replace(
        progress,
        observation_id=RequestId("stale-observe"),
        fence=_fence("observe", owner_generation=2),
    )
    with pytest.raises(StaleAttemptFence):
        service.submit_worker_observation(stale)
    blocked.complete()


def test_duplicate_cancel_command_does_not_signal_adapter_twice(service):
    blocked = BlockingAdapter(acknowledge_cancel=False)
    service.admit(
        _envelope("cancel-idempotent"),
        AdapterSpec("cancel-idempotent", "agent_io", blocked),
        _command_key("cancel-idempotent"),
    )
    assert blocked.started.wait(1)
    command_key = _command_key("cancel-idempotent", "cancel")
    request_id = RequestId("cancel-idempotent")
    service.request_cancel(ExecutionId("cancel-idempotent"), command_key, request_id)
    deadline = time.monotonic() + 1
    while blocked.cancel_calls < 1 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert blocked.cancel_calls == 1

    service.request_cancel(ExecutionId("cancel-idempotent"), command_key, request_id)
    time.sleep(0.05)
    assert blocked.cancel_calls == 1
    blocked.complete()


def test_cancel_command_has_one_canonical_command_identity(service):
    blocked = BlockingAdapter(acknowledge_cancel=False)
    service.admit(
        _envelope("canonical-cancel"),
        AdapterSpec("canonical-cancel", "agent_io", blocked),
        _command_key("canonical-cancel"),
    )
    assert blocked.started.wait(1)
    command_key = _command_key("canonical-cancel", "cancel")

    projection = service.request_cancel_command(
        ExecutionId("canonical-cancel"),
        command_key,
        reason="user_requested:bounded",
    )
    assert projection.cancel_phase in {
        CancelPhase.CANCEL_REQUESTED,
        CancelPhase.CANCELLING,
        CancelPhase.CANCEL_FAILED,
    }
    assert tuple(signature(service.request_cancel_command).parameters) == (
        "execution_id",
        "command_key",
        "reason",
    )
    blocked.complete()


def test_completion_wins_cancellation_race_without_false_cancelled(service):
    blocked = BlockingAdapter(acknowledge_cancel=True)
    service.admit(
        _envelope("race"), AdapterSpec("race", "agent_io", blocked), _command_key("race")
    )
    assert blocked.started.wait(1)
    blocked.complete()
    terminal = service.wait_terminal(ExecutionId("race"), timeout=2)
    assert terminal.terminal_state is TerminalState.COMPLETED

    with pytest.raises(Exception):
        service.request_cancel(
            ExecutionId("race"), _command_key("race", "late-cancel"), RequestId("late-cancel")
        )
    assert service.query(ExecutionId("race")).terminal_state is TerminalState.COMPLETED


def test_bounded_shutdown_persists_interrupted_for_unreturned_worker(service):
    blocked = BlockingAdapter(acknowledge_cancel=False)
    service.admit(
        _envelope("shutdown"),
        AdapterSpec("shutdown", "external_io", blocked),
        _command_key("shutdown"),
    )
    assert blocked.started.wait(1)

    before = time.monotonic()
    service.stop(drain=True, timeout=0.05)
    assert time.monotonic() - before < 0.75
    projection = service.query(ExecutionId("shutdown"))
    assert projection.terminal_state is TerminalState.INTERRUPTED
    with pytest.raises(ServiceNotAccepting):
        service.admit(
            _envelope("late"), AdapterSpec("late", "maintenance", CompletingAdapter()), _command_key("late")
        )


def test_submit_failure_terminalizes_durable_attempt_and_replay_is_idempotent(
    service, monkeypatch
):
    envelope = _envelope("submit-failure")
    command_key = _command_key("submit-failure")
    spec = AdapterSpec("submit-failure", "agent_io", CompletingAdapter())

    def fail_submit(_reservation, _work):
        raise LaneNotAccepting("simulated post-commit submit failure")

    monkeypatch.setattr(service._lanes, "submit_reserved", fail_submit)
    with pytest.raises(LaneNotAccepting):
        service.admit(envelope, spec, command_key)

    terminal = service.query(envelope.execution_id)
    assert terminal.terminal_state is TerminalState.INTERRUPTED
    assert str(envelope.execution_id) not in service._workers
    assert service.admit(envelope, spec, command_key) == terminal


def test_internal_terminal_truth_survives_full_ordinary_control_capacity(tmp_path):
    db = SessionDB(db_path=tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    core = CoreExecutionService(
        repo,
        lane_limits={
            "agent_io": LaneLimits(1, 0),
            "maintenance": LaneLimits(1, 0),
            "external_io": LaneLimits(1, 0),
        },
        control_queue_capacity=1,
    )
    core.start()
    blocked = BlockingAdapter()
    execution_id = ExecutionId("control-saturated")
    hold_started = Event()
    release_control = Event()
    holder = Thread(
        target=lambda: core._call(
            lambda: (hold_started.set(), release_control.wait(5))[1]
        )
    )
    ordinary = Thread(target=lambda: core.query(execution_id))
    terminal = Thread(target=blocked.complete)
    try:
        core.admit(
            _envelope("control-saturated"),
            AdapterSpec("control-saturated", "agent_io", blocked),
            _command_key("control-saturated"),
        )
        assert blocked.started.wait(1)
        holder.start()
        assert hold_started.wait(1)
        ordinary.start()
        deadline = time.monotonic() + 1
        while core._control_queue.qsize() != 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert core._control_queue.qsize() == 1

        terminal.start()
        deadline = time.monotonic() + 1
        while core._control_queue.qsize() < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert 2 <= core._control_queue.qsize() <= core._control_queue.maxsize
        with pytest.raises(ControlQueueFull):
            core.query(execution_id)

        release_control.set()
        terminal.join(2)
        assert not terminal.is_alive()
        projection = core.wait_terminal(execution_id, timeout=2)
        assert projection.terminal_state is TerminalState.COMPLETED
        assert core._ordinary_control_capacity == 1
        assert core._control_queue.maxsize == 1 + core._reserved_control_capacity
    finally:
        release_control.set()
        if holder.is_alive():
            holder.join(2)
        if ordinary.is_alive():
            ordinary.join(2)
        if terminal.is_alive():
            terminal.join(2)
        core.stop(drain=False, timeout=0.2)
        db.close()


def test_cancel_ack_uses_reserved_ingress_when_ordinary_capacity_is_full(tmp_path):
    db = SessionDB(db_path=tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    core = CoreExecutionService(repo, control_queue_capacity=1)
    core.start()
    blocked = BlockingCancelAdapter()
    execution_id = ExecutionId("cancel-saturated")
    release_control = Event()
    hold_started = Event()
    holder = Thread(
        target=lambda: core._call(
            lambda: (hold_started.set(), release_control.wait(5))[1]
        )
    )
    ordinary = Thread(target=lambda: core.query(execution_id))
    try:
        core.admit(
            _envelope("cancel-saturated"),
            AdapterSpec("cancel-saturated", "agent_io", blocked),
            _command_key("cancel-saturated"),
        )
        assert blocked.started.wait(1)
        core.request_cancel(
            execution_id,
            _command_key("cancel-saturated", "cancel"),
            RequestId("cancel-saturated"),
        )
        assert blocked.cancel_started.wait(1)
        holder.start()
        assert hold_started.wait(1)
        ordinary.start()
        deadline = time.monotonic() + 1
        while core._control_queue.qsize() != 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert core._control_queue.qsize() == 1

        blocked.release_cancel.set()
        deadline = time.monotonic() + 1
        while core._control_queue.qsize() != 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert core._control_queue.qsize() == 2
        release_control.set()
        ordinary.join(2)
        assert not ordinary.is_alive()
        projection = core.wait_terminal(execution_id, timeout=2)
        assert projection.terminal_state is TerminalState.CANCELLED
    finally:
        blocked.release_cancel.set()
        blocked.release.set()
        release_control.set()
        holder.join(2)
        ordinary.join(2)
        core.stop(drain=False, timeout=0.2)
        db.close()


def test_stop_uses_reserved_ingress_and_interrupts_saturated_worker(tmp_path):
    db = SessionDB(db_path=tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    core = CoreExecutionService(repo, control_queue_capacity=1)
    core.start()
    blocked = BlockingAdapter()
    execution_id = ExecutionId("stop-saturated")
    release_control = Event()
    hold_started = Event()
    holder = Thread(
        target=lambda: core._call(
            lambda: (hold_started.set(), release_control.wait(5))[1]
        )
    )
    ordinary = Thread(target=lambda: core.query(execution_id))
    stopper = Thread(target=lambda: core.stop(drain=False, timeout=1))
    try:
        core.admit(
            _envelope("stop-saturated"),
            AdapterSpec("stop-saturated", "agent_io", blocked),
            _command_key("stop-saturated"),
        )
        assert blocked.started.wait(1)
        holder.start()
        assert hold_started.wait(1)
        ordinary.start()
        deadline = time.monotonic() + 1
        while core._control_queue.qsize() != 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert core._control_queue.qsize() == 1

        stopper.start()
        deadline = time.monotonic() + 1
        while core._control_queue.qsize() != 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert core._control_queue.qsize() == 2
        with pytest.raises(ServiceNotAccepting):
            core.query(execution_id)
        release_control.set()
        stopper.join(2)
        assert not stopper.is_alive()
        assert core.query(execution_id).terminal_state is TerminalState.INTERRUPTED
    finally:
        release_control.set()
        blocked.release.set()
        holder.join(2)
        ordinary.join(2)
        stopper.join(2)
        core.stop(drain=False, timeout=0.2)
        db.close()


def test_accepted_call_is_enqueued_before_stop_sentinel(tmp_path, monkeypatch):
    db = SessionDB(db_path=tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    core = CoreExecutionService(repo, control_queue_capacity=1)
    core.start()
    reached_enqueue = Event()
    release_enqueue = Event()
    original_put_nowait = core._control_queue.put_nowait
    results = []
    errors = []
    stop_errors = []

    def gate_ordinary_enqueue(item):
        if type(item).__name__ == "_ControlCall":
            reached_enqueue.set()
            release_enqueue.wait(5)
        return original_put_nowait(item)

    monkeypatch.setattr(core._control_queue, "put_nowait", gate_ordinary_enqueue)

    def make_call():
        try:
            results.append(core._call(lambda: "accepted"))
        except BaseException as exc:
            errors.append(exc)

    def stop_service():
        try:
            core.stop(drain=False, timeout=1)
        except BaseException as exc:
            stop_errors.append(exc)

    caller = Thread(target=make_call, name="late-call")
    stopper = Thread(target=stop_service, name="stopper")
    try:
        caller.start()
        assert reached_enqueue.wait(1)
        stopper.start()
        time.sleep(0.1)

        # Once a call has passed lifecycle acceptance, stop must not be able to
        # close the lifecycle or place its sentinel ahead of that call.
        assert core._running is True
        assert stopper.is_alive()

        release_enqueue.set()
        caller.join(2)
        stopper.join(2)
        assert not caller.is_alive()
        assert not stopper.is_alive()
        assert results == ["accepted"]
        assert errors == []
        assert stop_errors == []
    finally:
        release_enqueue.set()
        stopper.join(2)
        caller.join(0.2)
        if caller.is_alive():
            # Current RED behavior leaves the call behind a consumed sentinel;
            # a fresh control thread is used only to make test cleanup bounded.
            core.start()
            caller.join(2)
        core.stop(drain=False, timeout=0.2)
        db.close()


def test_stop_timeout_bounds_initial_control_wait(tmp_path):
    db = SessionDB(db_path=tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    core = CoreExecutionService(repo)
    core.start()
    control_entered = Event()
    release_control = Event()
    stop_errors = []

    holder = Thread(
        target=lambda: core._call(
            lambda: (control_entered.set(), release_control.wait(5))[1]
        ),
        name="control-holder",
    )

    def stop_with_deadline():
        try:
            core.stop(drain=False, timeout=0.05)
        except BaseException as exc:
            stop_errors.append(exc)

    stopper = Thread(target=stop_with_deadline, name="deadline-stopper")
    try:
        holder.start()
        assert control_entered.wait(1)
        started = time.monotonic()
        stopper.start()
        stopper.join(0.3)
        elapsed = time.monotonic() - started

        assert not stopper.is_alive()
        assert elapsed < 0.3
        assert len(stop_errors) == 1
        assert isinstance(stop_errors[0], TimeoutError)
        with pytest.raises(ServiceNotAccepting):
            core.start()

        release_control.set()
        holder.join(2)
        deadline = time.monotonic() + 2
        while core._control_thread is not None and time.monotonic() < deadline:
            time.sleep(0.01)
        assert core._control_thread is None
        core.start()
        assert core._call(lambda: "restarted") == "restarted"
    finally:
        release_control.set()
        holder.join(2)
        stopper.join(2)
        core.stop(drain=False, timeout=0.2)
        db.close()


def test_concurrent_stop_callers_share_one_stop_request_and_restart_cleanly(
    tmp_path, monkeypatch
):
    db = SessionDB(db_path=tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    core = CoreExecutionService(repo)
    core.start()
    control_entered = Event()
    release_control = Event()
    stop_requests = []
    stop_errors = []
    original_put_nowait = core._control_queue.put_nowait

    def count_stop_requests(item):
        if type(item).__name__ == "_StopRequest":
            stop_requests.append(item)
        return original_put_nowait(item)

    monkeypatch.setattr(core._control_queue, "put_nowait", count_stop_requests)
    holder = Thread(
        target=lambda: core._call(
            lambda: (control_entered.set(), release_control.wait(5))[1]
        )
    )

    def stop_service():
        try:
            core.stop(drain=False, timeout=1)
        except BaseException as exc:
            stop_errors.append(exc)

    stoppers = [Thread(target=stop_service) for _ in range(2)]
    try:
        holder.start()
        assert control_entered.wait(1)
        for stopper in stoppers:
            stopper.start()
        deadline = time.monotonic() + 1
        while not stop_requests and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(stop_requests) == 1
        with pytest.raises(ServiceNotAccepting):
            core.start()

        release_control.set()
        holder.join(2)
        for stopper in stoppers:
            stopper.join(2)
            assert not stopper.is_alive()
        assert stop_errors == []
        assert core._control_thread is None
        assert core._control_queue.empty()

        core.start()
        assert core._call(lambda: "fresh-owner") == "fresh-owner"
    finally:
        release_control.set()
        holder.join(2)
        for stopper in stoppers:
            stopper.join(2)
        core.stop(drain=False, timeout=0.2)
        db.close()


@pytest.mark.parametrize(
    ("adapter_type", "execution_name", "expected_health_category"),
    (
        (BlockingAdapter, "return-during-stop", "worker-callback-rejected"),
        (
            FailingAdapter,
            "exception-during-stop",
            "adapter-failure-disposition-failed",
        ),
    ),
)
def test_adapter_fallback_during_stop_is_durably_interrupted_and_cleaned(
    tmp_path, adapter_type, execution_name, expected_health_category
):
    db = SessionDB(db_path=tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    core = CoreExecutionService(repo)
    core.start()
    blocked = adapter_type()
    execution_id = ExecutionId(execution_name)
    control_entered = Event()
    release_control = Event()
    stop_errors = []
    holder = Thread(
        target=lambda: core._call(
            lambda: (control_entered.set(), release_control.wait(5))[1]
        )
    )

    def stop_service():
        try:
            core.stop(drain=False, timeout=1)
        except BaseException as exc:
            stop_errors.append(exc)

    stopper = Thread(target=stop_service)
    try:
        core.admit(
            _envelope(execution_name),
            AdapterSpec(execution_name, "agent_io", blocked),
            _command_key(execution_name),
        )
        assert blocked.started.wait(1)
        holder.start()
        assert control_entered.wait(1)
        stopper.start()
        deadline = time.monotonic() + 1
        while not core._stop_enqueued and time.monotonic() < deadline:
            time.sleep(0.01)
        assert core._stop_enqueued

        blocked.release.set()
        release_control.set()
        holder.join(2)
        stopper.join(2)
        assert not stopper.is_alive()
        assert stop_errors == []
        projection = core.query(execution_id)
        assert projection.terminal_state is TerminalState.INTERRUPTED
        assert core._workers == {}
        categories = {issue.category for issue in core.health_issues()}
        assert expected_health_category in categories
        assert "worker-cleanup-rejected" in categories
    finally:
        blocked.release.set()
        release_control.set()
        holder.join(2)
        stopper.join(2)
        core.stop(drain=False, timeout=0.2)
        db.close()


def test_cancel_callback_during_stop_is_durably_interrupted(tmp_path):
    db = SessionDB(db_path=tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    core = CoreExecutionService(repo)
    core.start()
    blocked = FailingCancelAdapter()
    execution_id = ExecutionId("cancel-during-stop")
    control_entered = Event()
    release_control = Event()
    stop_errors = []
    holder = Thread(
        target=lambda: core._call(
            lambda: (control_entered.set(), release_control.wait(5))[1]
        )
    )

    def stop_service():
        try:
            core.stop(drain=False, timeout=1)
        except BaseException as exc:
            stop_errors.append(exc)

    stopper = Thread(target=stop_service)
    try:
        core.admit(
            _envelope("cancel-during-stop"),
            AdapterSpec("cancel-during-stop", "agent_io", blocked),
            _command_key("cancel-during-stop"),
        )
        assert blocked.started.wait(1)
        core.request_cancel(
            execution_id,
            _command_key("cancel-during-stop", "cancel"),
            RequestId("cancel-during-stop"),
        )
        assert blocked.cancel_started.wait(1)
        holder.start()
        assert control_entered.wait(1)
        stopper.start()
        deadline = time.monotonic() + 1
        while not core._stop_enqueued and time.monotonic() < deadline:
            time.sleep(0.01)
        assert core._stop_enqueued

        blocked.release_cancel.set()
        release_control.set()
        holder.join(2)
        stopper.join(2)
        assert not stopper.is_alive()
        assert stop_errors == []
        projection = core.query(execution_id)
        assert projection.terminal_state is TerminalState.INTERRUPTED
        categories = {issue.category for issue in core.health_issues()}
        assert "cancel-failure-disposition-failed" in categories
    finally:
        blocked.release_cancel.set()
        blocked.release.set()
        release_control.set()
        holder.join(2)
        stopper.join(2)
        core.stop(drain=False, timeout=0.2)
        db.close()


def test_unexpected_control_exit_fails_pending_call_and_restores_permit(tmp_path):
    db = SessionDB(db_path=tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    core = CoreExecutionService(repo, control_queue_capacity=1)
    core.start()
    control_entered = Event()
    release_control = Event()
    caller_errors = []
    holder = Thread(
        target=lambda: core._call(
            lambda: (control_entered.set(), release_control.wait(5))[1]
        )
    )

    def pending_call():
        try:
            core._call(lambda: "must-not-run")
        except BaseException as exc:
            caller_errors.append(exc)

    caller = Thread(target=pending_call)
    try:
        holder.start()
        assert control_entered.wait(1)
        core._control_queue.put_nowait(object())
        caller.start()
        deadline = time.monotonic() + 1
        while core._control_queue.qsize() != 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert core._control_queue.qsize() == 2

        release_control.set()
        holder.join(2)
        caller.join(2)
        assert not caller.is_alive()
        assert len(caller_errors) == 1
        assert isinstance(caller_errors[0], ServiceControlFailed)
        assert core._control_thread is None
        assert core._control_queue.empty()
        assert any(
            issue.category == "control-owner-exited"
            for issue in core.health_issues()
        )

        assert core._ordinary_control_permits.acquire(blocking=False)
        assert not core._ordinary_control_permits.acquire(blocking=False)
        core._ordinary_control_permits.release()
        core.start()
        assert core._call(lambda: "recovered") == "recovered"
    finally:
        release_control.set()
        holder.join(2)
        caller.join(2)
        core.stop(drain=False, timeout=0.2)
        db.close()


def test_unexpected_exit_closes_acceptance_before_final_queue_drain(
    tmp_path, monkeypatch
):
    db = SessionDB(db_path=tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    core = CoreExecutionService(repo, control_queue_capacity=1)
    core.start()
    drain_finished = Event()
    release_finalizer = Event()
    caller_errors = []
    original_drain = core._fail_pending_control_calls

    def barrier_after_drain(failure):
        original_drain(failure)
        drain_finished.set()
        assert release_finalizer.wait(2)

    monkeypatch.setattr(core, "_fail_pending_control_calls", barrier_after_drain)
    core._control_queue.put_nowait(object())
    assert drain_finished.wait(1)

    def late_call():
        try:
            core._call(lambda: "must-not-run")
        except BaseException as exc:
            caller_errors.append(exc)

    caller = Thread(target=late_call)
    try:
        caller.start()
        caller.join(0.2)
        assert not caller.is_alive()
        assert len(caller_errors) == 1
        assert isinstance(caller_errors[0], (ServiceControlFailed, ServiceNotAccepting))
    finally:
        release_finalizer.set()
        deadline = time.monotonic() + 1
        while core._control_thread is not None and time.monotonic() < deadline:
            time.sleep(0.01)
        original_drain(ServiceControlFailed("test cleanup"))
        caller.join(1)
        core.stop(drain=False, timeout=0.2)
        db.close()


def test_unexpected_exit_retires_captured_owner_generation_before_restart(tmp_path):
    db = SessionDB(db_path=tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    core = CoreExecutionService(repo)
    blocked = BlockingAdapter()
    core.start()
    old_lanes = core._lanes
    old_signals = core._signals
    assert old_lanes is not None
    assert old_signals is not None
    execution_id = ExecutionId("unexpected-owner-generation")
    try:
        core.admit(
            _envelope("unexpected-owner-generation"),
            AdapterSpec("unexpected-owner-generation", "agent_io", blocked),
            _command_key("unexpected-owner-generation"),
        )
        assert blocked.started.wait(1)
        core._control_queue.put_nowait(object())
        deadline = time.monotonic() + 1
        while core._control_thread is not None and time.monotonic() < deadline:
            time.sleep(0.01)
        assert core._control_thread is None

        projection = core.query(execution_id)
        assert projection.terminal_state is TerminalState.INTERRUPTED
        assert core._workers == {}
        assert all(not item.accepting for item in old_lanes.snapshot().values())
        assert not old_signals.snapshot().accepting

        core.start()
        assert core._lanes is not old_lanes
        assert core._signals is not old_signals
        assert core._call(lambda: "fresh-generation") == "fresh-generation"
    finally:
        blocked.release.set()
        core.stop(drain=False, timeout=0.2)
        db.close()


def test_stop_during_unexpected_finalizer_gets_bounded_typed_outcome(
    tmp_path, monkeypatch
):
    db = SessionDB(db_path=tmp_path / "state.db")
    core = CoreExecutionService(CoreExecutionRepository(db))
    core.start()
    finalizer_entered = Event()
    release_finalizer = Event()
    errors: list[BaseException] = []

    def blocked_interrupt():
        finalizer_entered.set()
        assert release_finalizer.wait(2)

    monkeypatch.setattr(core, "_interrupt_unreturned_workers", blocked_interrupt)
    core._control_queue.put_nowait(object())
    assert finalizer_entered.wait(1)

    started = time.monotonic()
    try:
        core.stop(drain=False, timeout=0.05)
    except BaseException as exc:
        errors.append(exc)
    elapsed = time.monotonic() - started
    try:
        assert elapsed < 0.2
        assert len(errors) == 1
        assert isinstance(errors[0], (TimeoutError, ServiceControlFailed))
        assert not isinstance(errors[0], AssertionError)
    finally:
        release_finalizer.set()
        deadline = time.monotonic() + 1
        while core._control_thread is not None and time.monotonic() < deadline:
            time.sleep(0.01)
        db.close()


def test_stop_request_interruption_failure_retires_unready_generation(
    tmp_path, monkeypatch
):
    db = SessionDB(db_path=tmp_path / "state.db")
    core = CoreExecutionService(CoreExecutionRepository(db))
    core.start()
    old_lanes = core._lanes
    old_signals = core._signals
    assert old_lanes is not None
    assert old_signals is not None
    leader_entered_retirement = Event()
    release_leader = Event()
    stop_errors: list[BaseException] = []
    original_shutdown = old_lanes.shutdown

    def fail_interruption():
        raise RuntimeError("injected interruption failure")

    def controlled_shutdown(*, drain, timeout, _deadline=None):
        if current_thread().name == "stop-leader":
            leader_entered_retirement.set()
            assert release_leader.wait(2)
        return original_shutdown(drain=drain, timeout=timeout, _deadline=_deadline)

    monkeypatch.setattr(core, "_interrupt_unreturned_workers", fail_interruption)
    monkeypatch.setattr(old_lanes, "shutdown", controlled_shutdown)

    def run_stop():
        try:
            core.stop(drain=False, timeout=1)
        except BaseException as exc:
            stop_errors.append(exc)

    stopper = Thread(target=run_stop, name="stop-leader")
    stopper.start()
    assert leader_entered_retirement.wait(1)
    try:
        deadline = time.monotonic() + 1
        while core._control_thread is not None and time.monotonic() < deadline:
            time.sleep(0.01)
        assert all(not item.accepting for item in old_lanes.snapshot().values())
        assert not old_signals.snapshot().accepting
    finally:
        release_leader.set()
        stopper.join(2)
        if core._lifecycle_state.value != "stopped":
            original_shutdown(drain=False, timeout=0.0)
            old_signals.shutdown(drain=False, timeout=0.0)
        db.close()


def test_retirement_exception_still_disposes_pending_calls_and_permits(
    tmp_path, monkeypatch
):
    db = SessionDB(db_path=tmp_path / "state.db")
    core = CoreExecutionService(CoreExecutionRepository(db), control_queue_capacity=1)
    core.start()
    old_lanes = core._lanes
    old_signals = core._signals
    assert old_lanes is not None
    assert old_signals is not None
    control_entered = Event()
    release_control = Event()
    caller_errors: list[BaseException] = []
    original_shutdown = old_lanes.shutdown
    original_drain = core._fail_pending_control_calls

    def hold_control():
        control_entered.set()
        assert release_control.wait(2)

    def fail_retirement(*, drain, timeout, _deadline=None):
        raise RuntimeError("injected retirement failure")

    holder = Thread(target=lambda: core._call(hold_control))

    def pending_call():
        try:
            core._call(lambda: "must-not-run")
        except BaseException as exc:
            caller_errors.append(exc)

    caller = Thread(target=pending_call)
    monkeypatch.setattr(old_lanes, "shutdown", fail_retirement)
    holder.start()
    assert control_entered.wait(1)
    core._control_queue.put_nowait(object())
    caller.start()
    deadline = time.monotonic() + 1
    while core._control_queue.qsize() != 2 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert core._control_queue.qsize() == 2
    try:
        release_control.set()
        holder.join(2)
        caller.join(0.3)
        assert not caller.is_alive()
        assert len(caller_errors) == 1
        assert isinstance(caller_errors[0], ServiceControlFailed)
        assert core._ordinary_control_permits.acquire(blocking=False)
        assert not core._ordinary_control_permits.acquire(blocking=False)
        core._ordinary_control_permits.release()
        assert core._lifecycle_state.value == "stopping"
    finally:
        release_control.set()
        holder.join(2)
        original_drain(ServiceControlFailed("test cleanup"))
        caller.join(1)
        original_shutdown(drain=False, timeout=0.0)
        old_signals.shutdown(drain=False, timeout=0.0)
        db.close()


def test_interruption_failure_does_not_hide_later_worker_truth(tmp_path, monkeypatch):
    db = SessionDB(db_path=tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    core = CoreExecutionService(repo)
    first = BlockingAdapter()
    second = BlockingAdapter()
    first_id = ExecutionId("interrupt-failure-first")
    second_id = ExecutionId("interrupt-failure-second")
    core.start()
    old_lanes = core._lanes
    old_signals = core._signals
    assert old_lanes is not None
    assert old_signals is not None
    core.admit(
        _envelope("interrupt-failure-first"),
        AdapterSpec("interrupt-failure-first", "agent_io", first),
        _command_key("interrupt-failure-first"),
    )
    core.admit(
        _envelope("interrupt-failure-second"),
        AdapterSpec("interrupt-failure-second", "agent_io", second),
        _command_key("interrupt-failure-second"),
    )
    assert first.started.wait(1)
    assert second.started.wait(1)
    assert len(core._workers) == 2
    original_query = repo.query

    def fail_first_query(execution_id):
        if execution_id == first_id and current_thread().name == "core-control":
            raise RuntimeError("injected first-worker query failure")
        return original_query(execution_id)

    monkeypatch.setattr(repo, "query", fail_first_query)
    errors: list[BaseException] = []

    def run_stop():
        try:
            core.stop(drain=False, timeout=0.3)
        except BaseException as exc:
            errors.append(exc)

    stopper = Thread(target=run_stop)
    stopper.start()
    stopper.join(1)
    try:
        assert not stopper.is_alive()
        assert len(errors) == 1
        assert isinstance(errors[0], (TimeoutError, ServiceControlFailed))
        deadline = time.monotonic() + 1
        while core._control_thread is not None and time.monotonic() < deadline:
            time.sleep(0.01)
        assert core._control_thread is None
        assert original_query(second_id).terminal_state is TerminalState.INTERRUPTED
        assert all(not item.accepting for item in old_lanes.snapshot().values())
        assert not old_signals.snapshot().accepting
    finally:
        first.release.set()
        second.release.set()
        stopper.join(1)
        db.close()


def test_normal_retirement_failure_uses_control_fallback(tmp_path, monkeypatch):
    db = SessionDB(db_path=tmp_path / "state.db")
    core = CoreExecutionService(CoreExecutionRepository(db))
    core.start()
    old_lanes = core._lanes
    old_signals = core._signals
    assert old_lanes is not None
    assert old_signals is not None
    original_shutdown = old_lanes.shutdown
    errors: list[BaseException] = []

    def fail_leader_only(*, drain, timeout, _deadline=None):
        if current_thread().name == "stop-leader":
            raise RuntimeError("injected leader retirement failure")
        return original_shutdown(drain=drain, timeout=timeout, _deadline=_deadline)

    monkeypatch.setattr(old_lanes, "shutdown", fail_leader_only)

    def run_stop():
        try:
            core.stop(drain=False, timeout=0.3)
        except BaseException as exc:
            errors.append(exc)

    stopper = Thread(target=run_stop, name="stop-leader")
    stopper.start()
    stopper.join(1)
    deadline = time.monotonic() + 1
    while core._control_thread is not None and time.monotonic() < deadline:
        time.sleep(0.01)
    try:
        assert not stopper.is_alive()
        assert len(errors) == 1
        assert isinstance(errors[0], ServiceControlFailed)
        assert all(not item.accepting for item in old_lanes.snapshot().values())
        assert not old_signals.snapshot().accepting
    finally:
        original_shutdown(drain=False, timeout=0.0)
        old_signals.shutdown(drain=False, timeout=0.0)
        db.close()


def test_shared_stop_future_has_one_completion_authority(tmp_path, monkeypatch):
    import agent.core_runtime.service as service_module

    class RacingFuture(Future):
        def __init__(self):
            super().__init__()
            self._test_lock = Lock()
            self._done_calls = 0
            self._second_done = Event()
            self._finalizer_set = Event()
            self.set_threads: list[str] = []

        def done(self):
            if current_thread().name not in {"stop-leader", "core-control"}:
                return super().done()
            observed = super().done()
            with self._test_lock:
                self._done_calls += 1
                call_number = self._done_calls
            if call_number == 1:
                self._second_done.wait(0.3)
            else:
                self._second_done.set()
            return observed

        def set_exception(self, exception):
            name = current_thread().name
            self.set_threads.append(name)
            if name == "stop-leader":
                self._finalizer_set.wait(0.3)
            result = super().set_exception(exception)
            if name == "core-control":
                self._finalizer_set.set()
            return result

    db = SessionDB(db_path=tmp_path / "state.db")
    core = CoreExecutionService(CoreExecutionRepository(db))
    core.start()
    old_lanes = core._lanes
    old_signals = core._signals
    assert old_lanes is not None
    assert old_signals is not None
    original_shutdown = old_lanes.shutdown
    errors: list[BaseException] = []

    def fail_interruption():
        raise RuntimeError("injected interruption failure")

    def fail_leader_retirement(*, drain, timeout, _deadline=None):
        if current_thread().name == "stop-leader":
            raise RuntimeError("injected leader retirement failure")
        return original_shutdown(drain=drain, timeout=timeout, _deadline=_deadline)

    monkeypatch.setattr(service_module, "Future", RacingFuture)
    monkeypatch.setattr(core, "_interrupt_unreturned_workers", fail_interruption)
    monkeypatch.setattr(old_lanes, "shutdown", fail_leader_retirement)

    def run_stop():
        try:
            core.stop(drain=False, timeout=1)
        except BaseException as exc:
            errors.append(exc)

    stopper = Thread(target=run_stop, name="stop-leader")
    stopper.start()
    stopper.join(2)
    deadline = time.monotonic() + 1
    while core._control_thread is not None and time.monotonic() < deadline:
        time.sleep(0.01)
    try:
        assert not stopper.is_alive()
        assert len(errors) == 1
        assert isinstance(errors[0], ServiceControlFailed)
        assert core._stop_future is not None
        deadline = time.monotonic() + 1
        while not core._stop_future.done() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert core._stop_future.done()
        assert core._stop_future.set_threads == ["core-control"]
        assert core._lifecycle_state.value == "stopping"
        assert all(not item.accepting for item in old_lanes.snapshot().values())
        assert not old_signals.snapshot().accepting
    finally:
        original_shutdown(drain=False, timeout=0.0)
        old_signals.shutdown(drain=False, timeout=0.0)
        db.close()


def test_pending_stop_drain_does_not_complete_shared_future(tmp_path):
    import agent.core_runtime.service as service_module

    db = SessionDB(db_path=tmp_path / "state.db")
    core = CoreExecutionService(CoreExecutionRepository(db))
    shared: Future[None] = Future()
    core._control_queue.put_nowait(service_module._StopRequest(shared, Event()))
    try:
        core._fail_pending_control_calls(ServiceControlFailed("injected finalizer"))
        assert core._control_queue.empty()
        assert not shared.done()
    finally:
        shared.set_exception(ServiceControlFailed("test cleanup"))
        db.close()


@pytest.mark.parametrize("release_during_new_stop", [False, True])
def test_stale_stop_leader_cannot_poison_new_generation(
    tmp_path, monkeypatch, release_during_new_stop
):
    db = SessionDB(db_path=tmp_path / "state.db")
    core = CoreExecutionService(CoreExecutionRepository(db))
    core.start()
    old_lanes = core._lanes
    assert old_lanes is not None
    original_interrupt = core._interrupt_unreturned_workers
    original_old_shutdown = old_lanes.shutdown
    old_leader_entered = Event()
    release_old_leader = Event()
    old_errors: list[BaseException] = []
    interruption_calls = 0

    def fail_first_interruption_only():
        nonlocal interruption_calls
        interruption_calls += 1
        if interruption_calls == 1:
            raise RuntimeError("injected old-generation interruption failure")
        return original_interrupt()

    def delayed_old_shutdown(*, drain, timeout, _deadline=None):
        if current_thread().name == "old-stop-leader":
            old_leader_entered.set()
            release_old_leader.wait(2)
            raise RuntimeError("injected delayed old leader failure")
        return original_old_shutdown(
            drain=drain, timeout=timeout, _deadline=_deadline
        )

    monkeypatch.setattr(
        core, "_interrupt_unreturned_workers", fail_first_interruption_only
    )
    monkeypatch.setattr(old_lanes, "shutdown", delayed_old_shutdown)

    def stop_old_generation():
        try:
            core.stop(drain=False, timeout=2)
        except BaseException as exc:
            old_errors.append(exc)

    old_stopper = Thread(target=stop_old_generation, name="old-stop-leader")
    old_stopper.start()
    assert old_leader_entered.wait(1)
    deadline = time.monotonic() + 1
    while core._lifecycle_state.value != "stopped" and time.monotonic() < deadline:
        time.sleep(0.01)
    assert core._lifecycle_state.value == "stopped"
    assert old_stopper.is_alive()

    core.start()
    assert core._call(lambda: "fresh-generation") == "fresh-generation"
    new_lanes = core._lanes
    assert new_lanes is not None
    new_errors: list[BaseException] = []
    release_new_leader = Event()
    new_leader_entered = Event()
    original_new_shutdown = new_lanes.shutdown

    if release_during_new_stop:
        def delayed_new_shutdown(*, drain, timeout, _deadline=None):
            if current_thread().name == "new-stop-leader":
                new_leader_entered.set()
                release_new_leader.wait(2)
            return original_new_shutdown(
                drain=drain, timeout=timeout, _deadline=_deadline
            )

        monkeypatch.setattr(new_lanes, "shutdown", delayed_new_shutdown)

        def stop_new_generation():
            try:
                core.stop(drain=False, timeout=2)
            except BaseException as exc:
                new_errors.append(exc)

        new_stopper = Thread(target=stop_new_generation, name="new-stop-leader")
        new_stopper.start()
        assert new_leader_entered.wait(1)
        assert core._lifecycle_state.value == "stopping"
    else:
        new_stopper = None

    try:
        release_old_leader.set()
        old_stopper.join(1)
        assert not old_stopper.is_alive()
        assert len(old_errors) == 1
        assert isinstance(old_errors[0], ServiceControlFailed)
        assert core._stop_retirement_failure is None

        if new_stopper is None:
            core.stop(drain=False, timeout=1)
        else:
            release_new_leader.set()
            new_stopper.join(2)
            assert not new_stopper.is_alive()
            assert new_errors == []
        assert core._lifecycle_state.value == "stopped"
    finally:
        release_old_leader.set()
        release_new_leader.set()
        old_stopper.join(1)
        if new_stopper is not None:
            new_stopper.join(1)
        db.close()
