from dataclasses import replace

import pytest

from agent.core_contracts import (
    AgentGeneration,
    CapabilityManifestRevision,
    CommandKey,
    ContractConflict,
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
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)
from agent.core_runtime.reducer import (
    DuplicateObservationConflict,
    IllegalTransition,
    StaleObservation,
    admit_execution,
    apply_command,
    apply_observation,
    project_execution,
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


def _command(kind: CommandKind, suffix: str = "1") -> CoreCommand:
    return CoreCommand(
        command_key=CommandKey(
            RuntimeDomainId("core-domain"), RequestId(f"{kind.value}-{suffix}")
        ),
        execution_id=ExecutionId("execution-1"),
        kind=kind,
        request_fingerprint=sha256_bytes(f"{kind.value}:{suffix}".encode()),
    )


def _observation(
    kind: WorkerObservationKind,
    suffix: str = "1",
    *,
    fence: ExecutionFence | None = None,
    terminal_state: TerminalState | None = None,
) -> WorkerObservation:
    outcome = None
    if terminal_state is not None:
        outcome = TerminalOutcome(terminal_state, f"{terminal_state.value} outcome")
    return WorkerObservation(
        observation_id=RequestId(f"observation-{suffix}"),
        execution_id=ExecutionId("execution-1"),
        fence=fence or _fence(),
        kind=kind,
        outcome=outcome,
    )


def _running_state():
    state = admit_execution(_envelope(), _command(CommandKind.ADMIT))
    state = apply_command(state, _command(CommandKind.QUEUE))
    state = apply_observation(state, _observation(WorkerObservationKind.STARTING))
    return apply_observation(
        state, _observation(WorkerObservationKind.RUNNING, suffix="2")
    )


def test_admit_queue_start_run_wait_and_resume():
    state = admit_execution(_envelope(), _command(CommandKind.ADMIT))
    assert state.execution_phase is ExecutionPhase.ADMITTED

    state = apply_command(state, _command(CommandKind.QUEUE))
    assert state.execution_phase is ExecutionPhase.QUEUED
    state = apply_observation(state, _observation(WorkerObservationKind.STARTING))
    assert state.execution_phase is ExecutionPhase.STARTING
    state = apply_observation(
        state, _observation(WorkerObservationKind.RUNNING, suffix="2")
    )
    assert state.execution_phase is ExecutionPhase.RUNNING
    state = apply_observation(
        state, _observation(WorkerObservationKind.WAITING_FOR_USER, suffix="3")
    )
    assert state.execution_phase is ExecutionPhase.WAITING_FOR_USER
    state = apply_observation(
        state, _observation(WorkerObservationKind.RUNNING, suffix="4")
    )
    assert state.execution_phase is ExecutionPhase.RUNNING


def test_illegal_phase_transition_rejects():
    state = admit_execution(_envelope(), _command(CommandKind.ADMIT))
    with pytest.raises(IllegalTransition):
        apply_observation(state, _observation(WorkerObservationKind.RUNNING))
    with pytest.raises(IllegalTransition):
        apply_command(state, _command(CommandKind.ADMIT, suffix="again"))


def test_duplicate_command_is_idempotent_and_conflicting_fingerprint_fails_closed():
    command = _command(CommandKind.ADMIT)
    state = admit_execution(_envelope(), command)

    assert apply_command(state, command) is state
    with pytest.raises(ContractConflict):
        apply_command(
            state,
            replace(command, request_fingerprint=sha256_bytes(b"different")),
        )


def test_stale_fence_cannot_mutate_state():
    state = _running_state()
    stale = _observation(
        WorkerObservationKind.COMPLETED,
        fence=_fence("attempt-stale"),
        terminal_state=TerminalState.COMPLETED,
    )

    with pytest.raises(StaleObservation):
        apply_observation(state, stale)


def test_cancel_request_is_not_terminal_until_worker_acknowledges():
    state = _running_state()
    state = apply_command(state, _command(CommandKind.REQUEST_CANCEL))

    assert state.cancel_phase is CancelPhase.CANCEL_REQUESTED
    assert state.execution_phase is ExecutionPhase.RUNNING
    assert state.terminal_state is None

    state = apply_observation(
        state, _observation(WorkerObservationKind.CANCEL_STARTED, suffix="cancel-start")
    )
    assert state.cancel_phase is CancelPhase.CANCELLING
    assert state.terminal_state is None

    state = apply_observation(
        state,
        _observation(
            WorkerObservationKind.CANCEL_ACKNOWLEDGED,
            suffix="cancel-ack",
            terminal_state=TerminalState.CANCELLED,
        ),
    )
    assert state.execution_phase is ExecutionPhase.TERMINAL
    assert state.cancel_phase is CancelPhase.ACKNOWLEDGED
    assert state.terminal_state is TerminalState.CANCELLED


def test_cancel_failure_remains_nonterminal_and_may_be_retried():
    state = apply_command(_running_state(), _command(CommandKind.REQUEST_CANCEL))
    state = apply_observation(
        state, _observation(WorkerObservationKind.CANCEL_FAILED, suffix="cancel-failed")
    )

    assert state.cancel_phase is CancelPhase.CANCEL_FAILED
    assert state.execution_phase is ExecutionPhase.RUNNING
    assert state.terminal_state is None

    state = apply_command(state, _command(CommandKind.REQUEST_CANCEL, suffix="retry"))
    assert state.cancel_phase is CancelPhase.CANCEL_REQUESTED


def test_terminal_outcome_is_immutable_and_late_cancel_ack_rejects():
    state = apply_command(_running_state(), _command(CommandKind.REQUEST_CANCEL))
    state = apply_observation(
        state,
        _observation(
            WorkerObservationKind.COMPLETED,
            suffix="complete",
            terminal_state=TerminalState.COMPLETED,
        ),
    )

    assert state.terminal_revision == 1
    assert state.terminal_state is TerminalState.COMPLETED
    assert state.cancel_phase is CancelPhase.CANCEL_REQUESTED
    duplicate_cancel = _command(CommandKind.REQUEST_CANCEL)
    assert apply_command(state, duplicate_cancel) is state
    with pytest.raises(IllegalTransition):
        apply_command(state, _command(CommandKind.REQUEST_CANCEL, suffix="late"))
    with pytest.raises(IllegalTransition):
        apply_observation(
            state,
            _observation(
                WorkerObservationKind.CANCEL_ACKNOWLEDGED,
                suffix="late-cancel",
                terminal_state=TerminalState.CANCELLED,
            ),
        )


def test_duplicate_observation_is_idempotent_but_conflict_rejects():
    state = _running_state()
    observation = _observation(WorkerObservationKind.PROGRESS, suffix="progress")
    applied = apply_observation(state, observation)

    assert apply_observation(applied, observation) is applied
    with pytest.raises(DuplicateObservationConflict):
        apply_observation(
            applied,
            replace(observation, detail="different progress"),
        )


def test_projection_contains_only_public_execution_truth():
    state = _running_state()
    projection = project_execution(state, latest_event_sequence=7)

    assert projection.envelope == _envelope()
    assert projection.execution_phase is ExecutionPhase.RUNNING
    assert projection.latest_event_sequence == 7
    assert not hasattr(projection, "worker")
    assert not hasattr(projection, "repository")
