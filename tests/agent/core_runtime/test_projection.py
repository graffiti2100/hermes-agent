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
from agent.core_runtime.models import (
    CommandKind,
    CoreCommand,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)
from agent.core_runtime.projection import CoreProjectionReader, ProjectionNotFound
from agent.core_runtime.repository import CoreExecutionRepository
from hermes_state import SessionDB

DIGEST = "d" * 64


def _envelope() -> ExecutionAdmissionEnvelope:
    return ExecutionAdmissionEnvelope(
        schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION,
        execution_class=ExecutionClass.MANAGED_ROOT,
        runtime_domain_id=RuntimeDomainId("domain-1"),
        execution_id=ExecutionId("execution-1"),
        request_id=RequestId("request-1"),
        thread_key=ThreadKey("thread-1"),
        parent_execution_id=None,
        child_invocation_id=None,
        execution_fence=ExecutionFence(
            ExecutionAttemptId("attempt-1"),
            RuntimeEpoch(1),
            OwnerGeneration(2),
            AgentGeneration(3),
        ),
        execution_profile_revision=ExecutionProfileRevision("profile-1", 1, DIGEST),
        resource_binding_revision=ResourceBindingRevision("resources-1", 1, DIGEST),
        capability_manifest_revision=CapabilityManifestRevision("capabilities-1", 1, DIGEST),
        credential_grant_revision=CredentialGrantRevision(
            CredentialGrantId("credential-secret-name"), 7, DIGEST
        ),
        payload_fingerprint=sha256_bytes(b"private payload"),
    )


def _command(envelope: ExecutionAdmissionEnvelope, kind: CommandKind) -> CoreCommand:
    label = kind.value
    return CoreCommand(
        command_key=CommandKey(RuntimeDomainId("core-domain"), RequestId(f"command-{label}")),
        execution_id=envelope.execution_id,
        kind=kind,
        request_fingerprint=sha256_bytes(label.encode()),
    )


@pytest.fixture()
def reader_stack(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    repository = CoreExecutionRepository(db)
    reader = CoreProjectionReader(repository)
    yield repository, reader
    db.close()


def _terminal_execution(repository: CoreExecutionRepository) -> ExecutionAdmissionEnvelope:
    envelope = _envelope()
    repository.admit(envelope, _command(envelope, CommandKind.ADMIT))
    repository.apply_command(_command(envelope, CommandKind.QUEUE))
    repository.allocate_attempt(
        envelope.execution_id,
        envelope.execution_fence,
        lane="agent_io",
        worker_id="private-worker-id",
    )
    repository.apply_observation(
        WorkerObservation(
            RequestId("starting"),
            envelope.execution_id,
            envelope.execution_fence,
            WorkerObservationKind.STARTING,
            detail="private tool log",
        )
    )
    repository.apply_observation(
        WorkerObservation(
            RequestId("completed"),
            envelope.execution_id,
            envelope.execution_fence,
            WorkerObservationKind.COMPLETED,
            detail="private retry and queue plumbing",
            outcome=TerminalOutcome(
                TerminalState.COMPLETED,
                "bounded public summary",
                verification=("tests passed",),
                blockers=("none",),
                limitations=("synthetic",),
                decisions=("ship later",),
                artifact_handles=("artifact://safe/1",),
            ),
        )
    )
    return envelope


def test_projection_exposes_only_bounded_identity_lineage_and_protected_outcome(reader_stack):
    repository, reader = reader_stack
    envelope = _terminal_execution(repository)

    projection = reader.get(envelope.execution_id)

    assert projection.execution_id == envelope.execution_id
    assert projection.execution_class is ExecutionClass.MANAGED_ROOT
    assert projection.runtime_domain_id == RuntimeDomainId("domain-1")
    assert projection.request_id == RequestId("request-1")
    assert projection.thread_key == ThreadKey("thread-1")
    assert projection.parent_execution_id is None
    assert projection.child_invocation_id is None
    assert projection.execution_phase.value == "terminal"
    assert projection.cancel_phase.value == "none"
    assert projection.terminal_state is TerminalState.COMPLETED
    assert projection.terminal_revision == 1
    assert projection.latest_important_event_sequence == 5
    assert projection.summary == "bounded public summary"
    assert projection.verification == ("tests passed",)
    assert projection.blockers == ("none",)
    assert projection.limitations == ("synthetic",)
    assert projection.decisions == ("ship later",)
    assert projection.artifact_handles == ("artifact://safe/1",)

    public_bytes = projection.canonical_bytes()
    for private_value in (
        b"credential-secret-name",
        b"private payload",
        b"private tool log",
        b"private retry",
        b"private-worker-id",
        b"command:queue",
        b"attempt:allocated",
    ):
        assert private_value not in public_bytes
    assert not hasattr(projection, "envelope")
    assert not hasattr(projection, "credential_grant_revision")


def test_query_since_sequence_filters_plumbing_and_pages_public_events(reader_stack):
    repository, reader = reader_stack
    envelope = _terminal_execution(repository)

    page = reader.query_since(envelope.execution_id, since_sequence=0, limit=10)
    assert [(event.sequence, event.kind) for event in page.events] == [
        (1, "admitted"),
        (4, "starting"),
        (5, "completed"),
    ]
    assert page.next_sequence == 5
    assert page.has_more is False
    assert page.projection.latest_important_event_sequence == 5

    paged = reader.query_since(envelope.execution_id, since_sequence=1, limit=1)
    assert [(event.sequence, event.kind) for event in paged.events] == [(4, "starting")]
    assert paged.next_sequence == 4
    assert paged.has_more is True
    final = reader.query_since(envelope.execution_id, since_sequence=paged.next_sequence, limit=1)
    assert [(event.sequence, event.kind) for event in final.events] == [(5, "completed")]
    assert final.has_more is False


def test_projection_reader_fails_closed_for_missing_or_unbounded_queries(reader_stack):
    _repository, reader = reader_stack

    assert reader.get(ExecutionId("missing")) is None
    with pytest.raises(ProjectionNotFound):
        reader.query_since(ExecutionId("missing"), since_sequence=0)
    with pytest.raises(TypeError):
        reader.get("execution-1")
    with pytest.raises(ValueError):
        reader.query_since(ExecutionId("missing"), since_sequence=-1)
    with pytest.raises(ValueError):
        reader.query_since(ExecutionId("missing"), since_sequence=0, limit=0)
    with pytest.raises(ValueError):
        reader.query_since(ExecutionId("missing"), since_sequence=0, limit=101)
