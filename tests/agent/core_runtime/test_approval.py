from __future__ import annotations

import sqlite3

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
from agent.core_runtime.adoption import (
    AcquisitionReason,
    AdoptionCoordinator,
    AdoptionMode,
)
from agent.core_runtime.models import (
    CommandKind,
    CoreCommand,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)
from agent.core_runtime.repository import (
    ApprovalConflict,
    CoreExecutionRepository,
    StaleAttemptFence,
)
from agent.core_runtime.service import CoreExecutionService
from hermes_state import SessionDB


DIGEST = "d" * 64


def _fence(owner_generation: int = 1):
    return ExecutionFence(
        ExecutionAttemptId("attempt-1"),
        RuntimeEpoch(1),
        OwnerGeneration(owner_generation),
        AgentGeneration(1),
    )


def _envelope():
    return ExecutionAdmissionEnvelope(
        schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION,
        execution_class=ExecutionClass.MANAGED_ROOT,
        runtime_domain_id=RuntimeDomainId("domain-1"),
        execution_id=ExecutionId("execution-1"),
        request_id=RequestId("admit-1"),
        thread_key=ThreadKey("thread-1"),
        parent_execution_id=None,
        child_invocation_id=None,
        execution_fence=_fence(),
        execution_profile_revision=ExecutionProfileRevision("profile-1", 1, DIGEST),
        resource_binding_revision=ResourceBindingRevision("resources-1", 1, DIGEST),
        capability_manifest_revision=CapabilityManifestRevision("capabilities-1", 1, DIGEST),
        credential_grant_revision=CredentialGrantRevision(
            CredentialGrantId("credential-1"), 1, DIGEST
        ),
        payload_fingerprint=sha256_bytes(b"payload"),
    )


def _command(kind):
    return CoreCommand(
        CommandKey(RuntimeDomainId("domain-1"), RequestId(f"command-{kind.value}")),
        ExecutionId("execution-1"),
        kind,
        sha256_bytes(kind.value.encode()),
    )


def _observation(kind, terminal=False):
    return WorkerObservation(
        RequestId(f"observation-{kind.value}"),
        ExecutionId("execution-1"),
        _fence(),
        kind,
        outcome=(
            TerminalOutcome(TerminalState.COMPLETED, "done") if terminal else None
        ),
    )


@pytest.fixture()
def approval_stack(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    envelope = _envelope()
    repo.admit(envelope, _command(CommandKind.ADMIT))
    repo.apply_command(_command(CommandKind.QUEUE))
    repo.allocate_attempt(
        envelope.execution_id,
        envelope.execution_fence,
        lane="agent_io",
        worker_id="worker-1",
    )
    repo.apply_observation(_observation(WorkerObservationKind.STARTING))
    service = CoreExecutionService(repo)
    service.start()
    yield db, repo, service
    service.stop(drain=False, timeout=1)
    db.close()


def test_approval_create_and_response_are_exactly_idempotent(approval_stack):
    _db, _repo, service = approval_stack
    created = service.create_approval(
        execution_id=ExecutionId("execution-1"),
        approval_id="approval-1",
        fence=_fence(),
        choices=("once", "deny"),
        public_detail="Allow bounded action?",
    )
    duplicate = service.create_approval(
        execution_id=ExecutionId("execution-1"),
        approval_id="approval-1",
        fence=_fence(),
        choices=("once", "deny"),
        public_detail="Allow bounded action?",
    )
    assert duplicate == created
    with pytest.raises(ApprovalConflict):
        service.create_approval(
            execution_id=ExecutionId("execution-1"),
            approval_id="approval-1",
            fence=_fence(),
            choices=("always", "deny"),
            public_detail="Allow bounded action?",
        )

    resolved = service.respond_approval(
        execution_id=ExecutionId("execution-1"),
        approval_id="approval-1",
        approval_revision=created.approval_revision,
        expected_execution_revision=created.execution_revision,
        command_key=CommandKey(RuntimeDomainId("domain-1"), RequestId("approval-response-1")),
        choice="once",
    )
    assert resolved.state == "resolved"
    assert service.respond_approval(
        execution_id=ExecutionId("execution-1"),
        approval_id="approval-1",
        approval_revision=created.approval_revision,
        expected_execution_revision=created.execution_revision,
        command_key=CommandKey(RuntimeDomainId("domain-1"), RequestId("approval-response-1")),
        choice="once",
    ) == resolved
    with pytest.raises(ApprovalConflict):
        service.respond_approval(
            execution_id=ExecutionId("execution-1"),
            approval_id="approval-1",
            approval_revision=created.approval_revision,
            expected_execution_revision=created.execution_revision,
            command_key=CommandKey(RuntimeDomainId("domain-1"), RequestId("approval-response-1")),
            choice="deny",
        )


def test_approval_stale_fence_revision_and_terminal_race_fail_closed(approval_stack):
    _db, repo, service = approval_stack
    with pytest.raises(StaleAttemptFence):
        service.create_approval(
            execution_id=ExecutionId("execution-1"),
            approval_id="stale",
            fence=_fence(owner_generation=2),
            choices=("once", "deny"),
            public_detail="stale",
        )
    created = service.create_approval(
        execution_id=ExecutionId("execution-1"),
        approval_id="approval-1",
        fence=_fence(),
        choices=("once", "deny"),
        public_detail="bounded",
    )
    with pytest.raises(ApprovalConflict):
        service.respond_approval(
            execution_id=ExecutionId("execution-1"),
            approval_id="approval-1",
            approval_revision=created.approval_revision + 1,
            expected_execution_revision=created.execution_revision,
            command_key=CommandKey(RuntimeDomainId("domain-1"), RequestId("stale-revision")),
            choice="once",
        )
    repo.apply_observation(_observation(WorkerObservationKind.COMPLETED, terminal=True))
    with pytest.raises(ApprovalConflict):
        service.create_approval(
            execution_id=ExecutionId("execution-1"),
            approval_id="late",
            fence=_fence(),
            choices=("once", "deny"),
            public_detail="late",
        )


def test_same_transaction_authority_triggers_fence_delayed_and_unbound_writers(tmp_path):
    path = tmp_path / "state.db"
    owner_db = SessionDB(path)
    owner_repo = CoreExecutionRepository(owner_db)
    adoption = AdoptionCoordinator(owner_repo)
    initial = adoption.initialize_domain(
        "domain-1",
        mode=AdoptionMode.CORE_AUTHORITY,
        contract_digest="a" * 64,
        registry_digest="b" * 64,
    )
    owner_a = adoption.acquire_owner(
        "domain-1",
        candidate_owner_instance_id="owner-a",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=initial,
    )
    owner_repo.admit(_envelope(), _command(CommandKind.ADMIT))
    owner_repo.apply_command(_command(CommandKind.QUEUE))

    stale_db = SessionDB(path)
    stale_repo = CoreExecutionRepository(stale_db)
    with pytest.raises(sqlite3.DatabaseError, match="core authority fence failed"):
        stale_repo.apply_command(_command(CommandKind.REQUEST_CANCEL))

    released = adoption.release_owner(owner_a)
    with pytest.raises(sqlite3.DatabaseError, match="core authority fence failed"):
        owner_repo.apply_command(_command(CommandKind.REQUEST_CANCEL))
    owner_b = adoption.acquire_owner(
        "domain-1",
        candidate_owner_instance_id="owner-b",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=released,
    )
    assert owner_b.runtime_epoch == owner_a.runtime_epoch + 1
    owner_repo.apply_command(_command(CommandKind.REQUEST_CANCEL))
    with pytest.raises(sqlite3.DatabaseError, match="core authority fence failed"):
        stale_repo.apply_command(
            CoreCommand(
                CommandKey(RuntimeDomainId("domain-1"), RequestId("stale-other")),
                ExecutionId("execution-1"),
                CommandKind.REQUEST_CANCEL,
                sha256_bytes(b"stale-other"),
            )
        )
    stale_db.close()
    owner_db.close()


def test_approval_versions_and_set_revision_survive_restart(approval_stack):
    db, repo, service = approval_stack
    created = service.create_approval(
        execution_id=ExecutionId("execution-1"),
        approval_id="approval-1",
        fence=_fence(),
        choices=("once", "deny"),
        public_detail="bounded",
    )
    assert repo.approval_set_revision(RuntimeDomainId("domain-1")) == 1
    resolved = service.respond_approval(
        execution_id=ExecutionId("execution-1"),
        approval_id="approval-1",
        approval_revision=created.approval_revision,
        expected_execution_revision=created.execution_revision,
        command_key=CommandKey(RuntimeDomainId("domain-1"), RequestId("approval-response-1")),
        choice="once",
    )
    assert resolved.state == "resolved"
    assert repo.approval_set_revision(RuntimeDomainId("domain-1")) == 2
    versions = repo.list_approval_versions(RuntimeDomainId("domain-1"))
    assert [version.state for version in versions] == ["pending", "resolved"]
    assert [version.approval_set_revision for version in versions] == [1, 2]
    assert db._conn.execute("SELECT COUNT(*) FROM core_approval_versions").fetchone()[0] == 2


def test_terminal_transition_invalidates_all_pending_approvals_atomically(approval_stack):
    _db, repo, service = approval_stack
    for approval_id in ("approval-1", "approval-2"):
        service.create_approval(
            execution_id=ExecutionId("execution-1"),
            approval_id=approval_id,
            fence=_fence(),
            choices=("once", "deny"),
            public_detail="bounded",
        )
    repo.apply_observation(_observation(WorkerObservationKind.COMPLETED, terminal=True))
    approvals = repo.list_approvals(ExecutionId("execution-1"))
    assert {approval.state for approval in approvals} == {"invalidated"}
    versions = repo.list_approval_versions(RuntimeDomainId("domain-1"))
    assert [version.state for version in versions][-2:] == ["invalidated", "invalidated"]
