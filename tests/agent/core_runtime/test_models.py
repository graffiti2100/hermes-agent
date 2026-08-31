from dataclasses import FrozenInstanceError, replace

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
    CommandKind,
    CoreCommand,
    ExecutionPhase,
    ExecutionProjection,
    RuntimeModelError,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)


DIGEST = "d" * 64


def _fence(attempt: str = "attempt-1") -> ExecutionFence:
    return ExecutionFence(
        ExecutionAttemptId(attempt),
        RuntimeEpoch(1),
        OwnerGeneration(1),
        AgentGeneration(1),
    )


def _envelope() -> ExecutionAdmissionEnvelope:
    return ExecutionAdmissionEnvelope(
        schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION,
        execution_class=ExecutionClass.MANAGED_ROOT,
        runtime_domain_id=RuntimeDomainId("domain-1"),
        execution_id=ExecutionId("execution-1"),
        request_id=RequestId("admission-request-1"),
        thread_key=ThreadKey("thread-1"),
        parent_execution_id=None,
        child_invocation_id=None,
        execution_fence=_fence(),
        execution_profile_revision=ExecutionProfileRevision("profile-1", 1, DIGEST),
        resource_binding_revision=ResourceBindingRevision("resources-1", 1, DIGEST),
        capability_manifest_revision=CapabilityManifestRevision(
            "capabilities-1", 1, DIGEST
        ),
        credential_grant_revision=CredentialGrantRevision(
            CredentialGrantId("credential-grant-1"), 1, DIGEST
        ),
        payload_fingerprint=sha256_bytes(b"payload"),
    )


def _command(kind: CommandKind = CommandKind.ADMIT) -> CoreCommand:
    return CoreCommand(
        command_key=CommandKey(
            RuntimeDomainId("core-domain"), RequestId(f"{kind.value}-request")
        ),
        execution_id=ExecutionId("execution-1"),
        kind=kind,
        request_fingerprint=sha256_bytes(kind.value.encode()),
    )


def test_runtime_enums_have_exact_stable_values():
    assert [phase.value for phase in ExecutionPhase] == [
        "admitted",
        "queued",
        "starting",
        "running",
        "waiting_for_user",
        "terminal",
    ]
    assert [phase.value for phase in CancelPhase] == [
        "none",
        "cancel_requested",
        "cancelling",
        "acknowledged",
        "cancel_failed",
    ]
    assert [state.value for state in TerminalState] == [
        "completed",
        "failed",
        "cancelled",
        "interrupted",
        "rejected",
    ]


def test_command_is_frozen_and_has_deterministic_canonical_bytes():
    command = _command()

    assert command.canonical_bytes() == command.canonical_bytes()
    assert command.fingerprint() == sha256_bytes(command.canonical_bytes())
    assert b"execution-1" in command.canonical_bytes()
    with pytest.raises(FrozenInstanceError):
        command.kind = CommandKind.QUEUE


def test_command_rejects_wrong_identity_and_fingerprint_types():
    with pytest.raises(RuntimeModelError):
        replace(_command(), execution_id="execution-1")
    with pytest.raises(RuntimeModelError):
        replace(_command(), kind="admit")
    with pytest.raises(RuntimeModelError):
        replace(_command(), request_fingerprint="not-a-digest")


def test_terminal_outcome_is_immutable_and_structured():
    outcome = TerminalOutcome(
        terminal_state=TerminalState.COMPLETED,
        summary="done",
        verification=("tests passed",),
        blockers=(),
        limitations=("synthetic workload only",),
        decisions=("no surface migration",),
        artifact_handles=("artifact://result",),
    )

    assert b"tests passed" in outcome.canonical_bytes()
    assert outcome.fingerprint() == sha256_bytes(outcome.canonical_bytes())
    with pytest.raises(RuntimeModelError):
        replace(outcome, verification=["mutable"])
    with pytest.raises(RuntimeModelError):
        replace(outcome, summary="")


def test_terminal_outcome_result_reference_is_exact_and_all_or_none():
    outcome = TerminalOutcome(
        terminal_state=TerminalState.COMPLETED,
        summary="bounded preview",
        result_message_id=42,
        result_sha256="a" * 64,
        result_utf8_bytes=5116,
    )

    assert outcome.result_message_id == 42
    assert outcome.result_sha256 == "a" * 64
    assert outcome.result_utf8_bytes == 5116
    with pytest.raises(RuntimeModelError):
        replace(outcome, result_sha256=None)
    with pytest.raises(RuntimeModelError):
        replace(outcome, result_message_id=0)


def test_worker_terminal_observation_requires_matching_outcome():
    outcome = TerminalOutcome(TerminalState.COMPLETED, "done")
    observation = WorkerObservation(
        observation_id=RequestId("observation-1"),
        execution_id=ExecutionId("execution-1"),
        fence=_fence(),
        kind=WorkerObservationKind.COMPLETED,
        outcome=outcome,
    )
    assert observation.fingerprint() == sha256_bytes(observation.canonical_bytes())

    with pytest.raises(RuntimeModelError):
        replace(observation, outcome=None)
    with pytest.raises(RuntimeModelError):
        replace(
            observation,
            outcome=TerminalOutcome(TerminalState.FAILED, "failed"),
        )
    with pytest.raises(RuntimeModelError):
        WorkerObservation(
            observation_id=RequestId("observation-2"),
            execution_id=ExecutionId("execution-1"),
            fence=_fence(),
            kind=WorkerObservationKind.RUNNING,
            outcome=outcome,
        )


def test_cancelled_outcome_is_only_valid_for_cancel_acknowledgment():
    cancelled = TerminalOutcome(TerminalState.CANCELLED, "worker acknowledged")
    WorkerObservation(
        observation_id=RequestId("cancel-ack"),
        execution_id=ExecutionId("execution-1"),
        fence=_fence(),
        kind=WorkerObservationKind.CANCEL_ACKNOWLEDGED,
        outcome=cancelled,
    )

    with pytest.raises(RuntimeModelError):
        WorkerObservation(
            observation_id=RequestId("direct-cancel"),
            execution_id=ExecutionId("execution-1"),
            fence=_fence(),
            kind=WorkerObservationKind.COMPLETED,
            outcome=cancelled,
        )


def test_projection_is_frozen_and_canonical():
    projection = ExecutionProjection(
        envelope=_envelope(),
        execution_phase=ExecutionPhase.RUNNING,
        cancel_phase=CancelPhase.NONE,
        terminal_state=None,
        terminal_revision=0,
        latest_event_sequence=3,
        outcome=None,
    )

    assert b"managed_root" in projection.canonical_bytes()
    assert projection.fingerprint() == sha256_bytes(projection.canonical_bytes())
    with pytest.raises(RuntimeModelError):
        replace(projection, terminal_revision=-1)
    with pytest.raises(RuntimeModelError):
        replace(projection, latest_event_sequence=True)
    with pytest.raises(RuntimeModelError):
        replace(
            projection,
            execution_phase=ExecutionPhase.TERMINAL,
            terminal_state=TerminalState.COMPLETED,
            terminal_revision=0,
            outcome=TerminalOutcome(TerminalState.COMPLETED, "done"),
        )
    with pytest.raises(RuntimeModelError):
        replace(
            projection,
            execution_phase=ExecutionPhase.TERMINAL,
            cancel_phase=CancelPhase.NONE,
            terminal_state=TerminalState.CANCELLED,
            terminal_revision=1,
            outcome=TerminalOutcome(TerminalState.CANCELLED, "cancelled"),
        )
