from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from threading import Event
import time

import pytest

from agent.core_contracts import (
    AgentGeneration,
    CapabilityManifestRevision,
    ChildInvocationId,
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
from agent.core_runtime.completion import CoreCompletionBridge
from agent.core_runtime.models import (
    CancelPhase,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)
from agent.core_runtime.projection import CoreProjectionReader
from agent.core_runtime.reconcile import CoreStartupReconciler
from agent.core_runtime.repository import CoreExecutionRepository, StaleAttemptFence
from agent.core_runtime.service import AdapterSpec, CoreExecutionService
from agent.core_runtime.workers import LaneLimits
from hermes_cli.shared_completion import SharedCompletionManager
from hermes_state import SessionDB


DIGEST = "d" * 64
LANE_LIMITS = {
    "agent_io": LaneLimits(4, 4),
    "maintenance": LaneLimits(1, 2),
    "external_io": LaneLimits(2, 2),
}


def _fence(execution_id: str, *, epoch: int = 1, owner: int = 1) -> ExecutionFence:
    return ExecutionFence(
        ExecutionAttemptId(f"attempt-{execution_id}"),
        RuntimeEpoch(epoch),
        OwnerGeneration(owner),
        AgentGeneration(1),
    )


def _envelope(
    execution_id: str,
    execution_class: ExecutionClass,
    *,
    parent_execution_id: str | None = None,
    child_invocation_id: str | None = None,
    epoch: int = 1,
) -> ExecutionAdmissionEnvelope:
    managed = execution_class in {
        ExecutionClass.MANAGED_ROOT,
        ExecutionClass.MANAGED_CHILD,
        ExecutionClass.DETACHED_JOB,
        ExecutionClass.MAINTENANCE_JOB,
    }
    return ExecutionAdmissionEnvelope(
        schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION,
        execution_class=execution_class,
        runtime_domain_id=RuntimeDomainId("integration-domain") if managed else None,
        execution_id=ExecutionId(execution_id),
        request_id=RequestId(f"request-{execution_id}"),
        thread_key=(
            ThreadKey("integration-thread")
            if execution_class is ExecutionClass.MANAGED_ROOT
            else None
        ),
        parent_execution_id=(
            ExecutionId(parent_execution_id) if parent_execution_id is not None else None
        ),
        child_invocation_id=(
            ChildInvocationId(child_invocation_id) if child_invocation_id is not None else None
        ),
        execution_fence=_fence(execution_id, epoch=epoch),
        execution_profile_revision=ExecutionProfileRevision("profile-1", 1, DIGEST),
        resource_binding_revision=ResourceBindingRevision("resources-1", 1, DIGEST),
        capability_manifest_revision=CapabilityManifestRevision("capabilities-1", 1, DIGEST),
        credential_grant_revision=CredentialGrantRevision(
            CredentialGrantId("credential-grant-1"), 1, DIGEST
        ),
        payload_fingerprint=sha256_bytes(execution_id.encode()),
    )


def _command_key(execution_id: str, operation: str = "admit") -> CommandKey:
    return CommandKey(
        RuntimeDomainId("integration-core"),
        RequestId(f"{operation}-{execution_id}"),
    )


def _terminal_observation(context, *, suffix: str = "completed") -> WorkerObservation:
    return WorkerObservation(
        observation_id=RequestId(f"{suffix}-{context.execution_id}"),
        execution_id=context.execution_id,
        fence=context.fence,
        kind=WorkerObservationKind.COMPLETED,
        outcome=TerminalOutcome(
            TerminalState.COMPLETED,
            f"synthetic {context.execution_id} completed",
            verification=("temporary SQLite repository exercised",),
            limitations=("synthetic workload",),
            artifact_handles=(f"artifact://integration/{context.execution_id}",),
        ),
    )


class CompletingAdapter:
    def start(self, context, observation_sink):
        observation_sink(_terminal_observation(context))

    def request_cancel(self, context, reason):
        return WorkerObservation(
            observation_id=RequestId(f"cancel-failed-{context.execution_id}"),
            execution_id=context.execution_id,
            fence=context.fence,
            kind=WorkerObservationKind.CANCEL_FAILED,
            detail=reason,
        )

    def close(self):
        return None


class BlockingAdapter:
    def __init__(self):
        self.started = Event()
        self.release = Event()
        self.context = None
        self.sink = None

    def start(self, context, observation_sink):
        self.context = context
        self.sink = observation_sink
        self.started.set()
        self.release.wait(10)

    def request_cancel(self, context, reason):
        self.release.set()
        return WorkerObservation(
            observation_id=RequestId(f"cancelled-{context.execution_id}"),
            execution_id=context.execution_id,
            fence=context.fence,
            kind=WorkerObservationKind.CANCEL_ACKNOWLEDGED,
            detail=reason,
            outcome=TerminalOutcome(TerminalState.CANCELLED, "synthetic cancellation acknowledged"),
        )

    def close(self):
        self.release.set()


@pytest.fixture()
def stack(tmp_path):
    path = tmp_path / "state.db"
    db = SessionDB(path)
    repository = CoreExecutionRepository(db)
    service = CoreExecutionService(repository, lane_limits=LANE_LIMITS)
    service.start()
    yield path, db, repository, service
    service.stop(drain=False, timeout=0.2)
    db.close()


@pytest.mark.parametrize(
    ("execution_id", "execution_class", "lane"),
    (
        ("root", ExecutionClass.MANAGED_ROOT, "agent_io"),
        ("child", ExecutionClass.MANAGED_CHILD, "agent_io"),
        ("detached", ExecutionClass.DETACHED_JOB, "agent_io"),
        ("maintenance", ExecutionClass.MAINTENANCE_JOB, "maintenance"),
        ("standalone", ExecutionClass.STANDALONE_ISOLATED, "external_io"),
    ),
)
def test_synthetic_execution_classes_use_real_sqlite_projection_and_completion(
    stack, execution_id, execution_class, lane
):
    _path, db, repository, service = stack
    if execution_class is ExecutionClass.MANAGED_CHILD:
        root = _envelope("parent", ExecutionClass.MANAGED_ROOT)
        service.admit(root, AdapterSpec("parent", "agent_io", CompletingAdapter()), _command_key("parent"))
        service.wait_terminal(root.execution_id, timeout=2)
        envelope = _envelope(
            execution_id,
            execution_class,
            parent_execution_id="parent",
            child_invocation_id="child-call",
        )
    else:
        envelope = _envelope(execution_id, execution_class)

    service.admit(
        envelope,
        AdapterSpec(f"adapter-{execution_id}", lane, CompletingAdapter()),
        _command_key(execution_id),
    )
    terminal = service.wait_terminal(envelope.execution_id, timeout=2)
    completion = CoreCompletionBridge(
        repository, SharedCompletionManager(db)
    ).publish(envelope.execution_id)
    page = CoreProjectionReader(repository).query_since(
        envelope.execution_id, since_sequence=0
    )

    assert terminal.terminal_state is TerminalState.COMPLETED
    assert completion is not None
    assert page.projection.terminal_state is TerminalState.COMPLETED
    assert page.events[-1].kind == "completed"
    assert completion.outcome_reference["execution_class"] == execution_class.value


def test_blocked_worker_keeps_new_admission_query_and_cancel_responsive(stack):
    _path, _db, _repository, service = stack
    blocked = BlockingAdapter()
    blocked_envelope = _envelope("blocked", ExecutionClass.MANAGED_ROOT)
    service.admit(
        blocked_envelope,
        AdapterSpec("blocked", "agent_io", blocked),
        _command_key("blocked"),
    )
    assert blocked.started.wait(1)

    started = time.monotonic()
    assert service.query(blocked_envelope.execution_id) is not None
    maintenance = _envelope("parallel-maintenance", ExecutionClass.MAINTENANCE_JOB)
    service.admit(
        maintenance,
        AdapterSpec("parallel-maintenance", "maintenance", CompletingAdapter()),
        _command_key("parallel-maintenance"),
    )
    cancel = service.request_cancel(
        blocked_envelope.execution_id,
        _command_key("blocked", "cancel"),
        RequestId("cancel-blocked"),
    )

    assert time.monotonic() - started < 0.75
    assert cancel.cancel_phase in {
        CancelPhase.CANCEL_REQUESTED,
        CancelPhase.CANCELLING,
        CancelPhase.ACKNOWLEDGED,
    }
    assert service.wait_terminal(blocked_envelope.execution_id, timeout=2).terminal_state is TerminalState.CANCELLED
    assert service.wait_terminal(maintenance.execution_id, timeout=2).terminal_state is TerminalState.COMPLETED


def test_parent_child_retry_identity_and_stale_fence_fail_closed(stack):
    _path, db, repository, service = stack
    root = _envelope("lineage-root", ExecutionClass.MANAGED_ROOT)
    service.admit(root, AdapterSpec("lineage-root", "agent_io", CompletingAdapter()), _command_key("lineage-root"))
    service.wait_terminal(root.execution_id, timeout=2)

    completion_ids = []
    for retry in (1, 2):
        child = _envelope(
            f"lineage-child-{retry}",
            ExecutionClass.MANAGED_CHILD,
            parent_execution_id="lineage-root",
            child_invocation_id="same-child-call",
            epoch=retry,
        )
        blocker = BlockingAdapter()
        service.admit(
            child,
            AdapterSpec(f"lineage-child-{retry}", "agent_io", blocker),
            _command_key(str(child.execution_id)),
        )
        assert blocker.started.wait(1)
        stale = replace(
            _terminal_observation(blocker.context, suffix=f"stale-{retry}"),
            fence=_fence(str(child.execution_id), epoch=retry, owner=2),
        )
        with pytest.raises(StaleAttemptFence):
            service.submit_worker_observation(stale)
        service.submit_worker_observation(
            _terminal_observation(blocker.context, suffix=f"retry-{retry}")
        )
        blocker.release.set()
        service.wait_terminal(child.execution_id, timeout=2)
        projection = CoreProjectionReader(repository).get(child.execution_id)
        completion = CoreCompletionBridge(
            repository, SharedCompletionManager(db)
        ).publish(child.execution_id)
        assert projection.parent_execution_id == root.execution_id
        assert projection.child_invocation_id == ChildInvocationId("same-child-call")
        completion_ids.append(completion.completion_event_id)

    assert len(set(completion_ids)) == 2


def test_fresh_client_reconnect_and_restart_preserve_terminal_delivery_truth(stack):
    path, db, repository, service = stack
    envelope = _envelope("restartable", ExecutionClass.MANAGED_ROOT)
    service.admit(
        envelope,
        AdapterSpec("restartable", "agent_io", CompletingAdapter()),
        _command_key("restartable"),
    )
    service.wait_terminal(envelope.execution_id, timeout=2)
    expected_sequence = CoreProjectionReader(repository).get(
        envelope.execution_id
    ).latest_important_event_sequence

    service.stop(drain=True, timeout=1)
    db.close()
    restarted_db = SessionDB(path)
    restarted_repository = CoreExecutionRepository(restarted_db)
    manager = SharedCompletionManager(restarted_db)
    report = CoreStartupReconciler(
        restarted_repository,
        CoreCompletionBridge(restarted_repository, manager),
    ).reconcile(RuntimeEpoch(2))
    fresh_page = CoreProjectionReader(restarted_repository).query_since(
        envelope.execution_id, since_sequence=0
    )

    try:
        assert fresh_page.projection.terminal_state is TerminalState.COMPLETED
        assert fresh_page.projection.latest_important_event_sequence == expected_sequence
        assert fresh_page.events[-1].kind == "completed"
        assert len(report.completion_event_ids) == 1
        event_id = report.completion_event_ids[0]
        claim = manager.claim_exact(
            completion_event_id=event_id,
            origin_session_id="integration-thread",
            origin_session_generation="core-owner:1:agent:1:epoch:1",
            claimant_id="fresh-client",
        )
        assert claim is not None
        assert manager.record_disposition(event_id, claim.claim_id, disposition="inbox_only")
        assert manager.ack(event_id, claim.claim_id)
    finally:
        restarted_db.close()
