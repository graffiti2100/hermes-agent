from __future__ import annotations

from dataclasses import replace
from threading import Event, Thread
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
        while core._control_queue.qsize() != 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert core._control_queue.qsize() == 2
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
    stopper = Thread(target=lambda: core.stop(drain=False, timeout=0.2))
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
        with pytest.raises(ControlQueueFull):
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
