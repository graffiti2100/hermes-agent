from __future__ import annotations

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
from agent.core_runtime.completion import CoreCompletionBridge
from agent.core_runtime.models import (
    CommandKind,
    CoreCommand,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)
from agent.core_runtime.reconcile import CoreStartupReconciler
from agent.core_runtime.repository import CoreExecutionRepository
from hermes_cli.shared_completion import SharedCompletionManager
from hermes_state import SessionDB

DIGEST = "d" * 64


def _envelope(execution_id: str, *, epoch: int) -> ExecutionAdmissionEnvelope:
    return ExecutionAdmissionEnvelope(
        schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION,
        execution_class=ExecutionClass.MANAGED_ROOT,
        runtime_domain_id=RuntimeDomainId("domain-1"),
        execution_id=ExecutionId(execution_id),
        request_id=RequestId(f"request-{execution_id}"),
        thread_key=ThreadKey("session-origin"),
        parent_execution_id=None,
        child_invocation_id=None,
        execution_fence=ExecutionFence(
            ExecutionAttemptId(f"attempt-{execution_id}"),
            RuntimeEpoch(epoch),
            OwnerGeneration(1),
            AgentGeneration(1),
        ),
        execution_profile_revision=ExecutionProfileRevision("profile-1", 1, DIGEST),
        resource_binding_revision=ResourceBindingRevision("resources-1", 1, DIGEST),
        capability_manifest_revision=CapabilityManifestRevision("capabilities-1", 1, DIGEST),
        credential_grant_revision=CredentialGrantRevision(
            CredentialGrantId("credential-grant-1"), 1, DIGEST
        ),
        payload_fingerprint=sha256_bytes(execution_id.encode()),
    )


def _command(envelope: ExecutionAdmissionEnvelope, kind: CommandKind) -> CoreCommand:
    label = f"{envelope.execution_id}:{kind.value}"
    return CoreCommand(
        command_key=CommandKey(RuntimeDomainId("core-domain"), RequestId(f"command-{label}")),
        execution_id=envelope.execution_id,
        kind=kind,
        request_fingerprint=sha256_bytes(label.encode()),
    )


def _admit_active(repository: CoreExecutionRepository, envelope: ExecutionAdmissionEnvelope) -> None:
    repository.admit(envelope, _command(envelope, CommandKind.ADMIT))
    repository.apply_command(_command(envelope, CommandKind.QUEUE))
    repository.allocate_attempt(
        envelope.execution_id,
        envelope.execution_fence,
        lane="agent_io",
        worker_id=f"worker-{envelope.execution_id}",
    )


@pytest.fixture()
def stack(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    repository = CoreExecutionRepository(db)
    manager = SharedCompletionManager(db)
    yield db, repository, manager
    db.close()


def test_startup_reconcile_interrupts_only_prior_epoch_and_publishes_completion(stack):
    db, repository, manager = stack
    prior = _envelope("prior", epoch=1)
    current = _envelope("current", epoch=2)
    future = _envelope("future", epoch=3)
    for envelope in (prior, current, future):
        _admit_active(repository, envelope)

    report = CoreStartupReconciler(
        repository, CoreCompletionBridge(repository, manager)
    ).reconcile(RuntimeEpoch(2))

    interrupted = repository.query(prior.execution_id)
    assert interrupted.terminal_state is TerminalState.INTERRUPTED
    assert interrupted.outcome.summary == "execution interrupted after prior Core process epoch ended"
    assert interrupted.outcome.verification == ()
    assert interrupted.outcome.blockers == ("durable active attempt belonged to a prior runtime epoch",)
    assert interrupted.outcome.limitations == ("worker outcome after process loss is unknown",)
    assert interrupted.outcome.decisions == ("rerun may be required",)
    assert interrupted.outcome.artifact_handles == ()
    assert repository.query(current.execution_id).terminal_state is None
    assert repository.query(future.execution_id).terminal_state is None

    attempt = db._conn.execute(
        "SELECT active, phase, terminal_state FROM core_execution_attempts "
        "WHERE execution_attempt_id=?",
        (str(prior.execution_fence.execution_attempt_id),),
    ).fetchone()
    assert dict(attempt) == {"active": 0, "phase": "terminal", "terminal_state": "interrupted"}
    assert report.interrupted_execution_ids == (prior.execution_id,)
    assert len(report.completion_event_ids) == 1
    assert manager.get(report.completion_event_ids[0]) is not None
    assert repository.list_terminal_without_completion() == []


def test_atomic_admission_commit_is_recoverable_after_process_loss(stack):
    _db, repository, manager = stack
    envelope = _envelope("atomic-prior", epoch=1)
    projection, attempt = repository.admit_queued_attempt(
        envelope,
        _command(envelope, CommandKind.ADMIT),
        _command(envelope, CommandKind.QUEUE),
        lane="agent_io",
        worker_id="worker-atomic-prior",
    )
    assert projection.execution_phase.value == "queued"
    assert attempt.active

    report = CoreStartupReconciler(
        repository, CoreCompletionBridge(repository, manager)
    ).reconcile(RuntimeEpoch(2))

    terminal = repository.query(envelope.execution_id)
    assert report.interrupted_execution_ids == (envelope.execution_id,)
    assert terminal.terminal_state is TerminalState.INTERRUPTED
    assert terminal.outcome.summary == "execution interrupted after prior Core process epoch ended"


def test_startup_reconcile_recovers_terminal_truth_with_missing_completion_marker(stack):
    _db, repository, manager = stack
    completed = _envelope("completed", epoch=1)
    _admit_active(repository, completed)
    repository.apply_observation(
        WorkerObservation(
            observation_id=RequestId("completed-observation"),
            execution_id=completed.execution_id,
            fence=completed.execution_fence,
            kind=WorkerObservationKind.COMPLETED,
            outcome=TerminalOutcome(TerminalState.COMPLETED, "already durable"),
        )
    )
    assert len(repository.list_terminal_without_completion()) == 1

    report = CoreStartupReconciler(
        repository, CoreCompletionBridge(repository, manager)
    ).reconcile(RuntimeEpoch(2))

    assert report.interrupted_execution_ids == ()
    assert len(report.completion_event_ids) == 1
    assert manager.get(report.completion_event_ids[0]) is not None
    assert repository.list_terminal_without_completion() == []


def test_startup_reconcile_is_idempotent(stack):
    _db, repository, manager = stack
    prior = _envelope("prior", epoch=1)
    _admit_active(repository, prior)
    reconciler = CoreStartupReconciler(
        repository, CoreCompletionBridge(repository, manager)
    )

    first = reconciler.reconcile(RuntimeEpoch(2))
    second = reconciler.reconcile(RuntimeEpoch(2))

    assert first.interrupted_execution_ids == (prior.execution_id,)
    assert len(first.completion_event_ids) == 1
    assert second.interrupted_execution_ids == ()
    assert second.completion_event_ids == ()
    assert len(repository.events(prior.execution_id)) == 4


def test_reconciler_requires_exact_epoch_and_bounded_limit(stack):
    _db, repository, manager = stack
    reconciler = CoreStartupReconciler(
        repository, CoreCompletionBridge(repository, manager)
    )

    with pytest.raises(TypeError):
        reconciler.reconcile(2)
    with pytest.raises(ValueError):
        reconciler.reconcile(RuntimeEpoch(2), limit=0)
    with pytest.raises(ValueError):
        reconciler.reconcile(RuntimeEpoch(2), limit=1001)
