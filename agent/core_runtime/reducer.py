"""Pure lifecycle reducer for immutable Core runtime records."""

from __future__ import annotations

from dataclasses import replace

from agent.core_contracts import ContractConflict, assert_payload_compatible

from .models import (
    CancelPhase,
    CommandKind,
    CommandReceipt,
    CoreCommand,
    ExecutionPhase,
    ExecutionProjection,
    ExecutionState,
    ObservationReceipt,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)


class RuntimeTransitionError(ValueError):
    """Base class for fail-closed reducer transition failures."""


class IllegalTransition(RuntimeTransitionError):
    """The requested transition is not legal from the current state."""


class StaleObservation(RuntimeTransitionError):
    """A worker observation does not match the active attempt fence."""


class DuplicateObservationConflict(RuntimeTransitionError):
    """One observation identity was reused with different content."""


def _command_receipt(command: CoreCommand) -> CommandReceipt:
    return CommandReceipt(
        command_key=command.command_key,
        kind=command.kind,
        request_fingerprint=command.request_fingerprint,
    )


def _observation_receipt(observation: WorkerObservation) -> ObservationReceipt:
    return ObservationReceipt(
        observation_id=observation.observation_id,
        observation_fingerprint=observation.fingerprint(),
    )


def admit_execution(envelope, command: CoreCommand) -> ExecutionState:
    """Create the immutable admitted state for one accepted C1 envelope."""

    from agent.core_contracts import ExecutionAdmissionEnvelope

    if type(envelope) is not ExecutionAdmissionEnvelope:
        raise IllegalTransition("envelope must be an exact ExecutionAdmissionEnvelope")
    if type(command) is not CoreCommand:
        raise IllegalTransition("command must be an exact CoreCommand")
    if command.kind is not CommandKind.ADMIT:
        raise IllegalTransition("initial command must be admit")
    if command.execution_id != envelope.execution_id:
        raise IllegalTransition("admit command execution identity mismatch")
    return ExecutionState(
        envelope=envelope,
        execution_phase=ExecutionPhase.ADMITTED,
        cancel_phase=CancelPhase.NONE,
        terminal_state=None,
        terminal_revision=0,
        outcome=None,
        command_receipts=(_command_receipt(command),),
        observation_receipts=(),
    )


def _find_command_receipt(
    state: ExecutionState, command: CoreCommand
) -> CommandReceipt | None:
    for receipt in state.command_receipts:
        if receipt.command_key == command.command_key:
            return receipt
    return None


def _check_duplicate_command(
    state: ExecutionState, command: CoreCommand
) -> ExecutionState | None:
    receipt = _find_command_receipt(state, command)
    if receipt is None:
        return None
    assert_payload_compatible(
        command.command_key,
        receipt.request_fingerprint,
        command.request_fingerprint,
    )
    if receipt.kind is not command.kind:
        raise ContractConflict("CommandKey already exists for a different command kind")
    return state


def apply_command(state: ExecutionState, command: CoreCommand) -> ExecutionState:
    """Apply one idempotent Core command to immutable execution state."""

    if type(state) is not ExecutionState or type(command) is not CoreCommand:
        raise IllegalTransition("state and command must be exact runtime records")
    if command.execution_id != state.envelope.execution_id:
        raise IllegalTransition("command execution identity mismatch")
    duplicate = _check_duplicate_command(state, command)
    if duplicate is not None:
        return duplicate
    if state.execution_phase is ExecutionPhase.TERMINAL:
        raise IllegalTransition("terminal execution is immutable")

    receipts = state.command_receipts + (_command_receipt(command),)
    if command.kind is CommandKind.QUEUE:
        if state.execution_phase is not ExecutionPhase.ADMITTED:
            raise IllegalTransition("queue requires admitted phase")
        return replace(
            state,
            execution_phase=ExecutionPhase.QUEUED,
            command_receipts=receipts,
        )
    if command.kind is CommandKind.REQUEST_CANCEL:
        if state.cancel_phase in (CancelPhase.NONE, CancelPhase.CANCEL_FAILED):
            cancel_phase = CancelPhase.CANCEL_REQUESTED
        elif state.cancel_phase in (
            CancelPhase.CANCEL_REQUESTED,
            CancelPhase.CANCELLING,
        ):
            cancel_phase = state.cancel_phase
        else:
            raise IllegalTransition("cancellation is already terminally acknowledged")
        return replace(
            state,
            cancel_phase=cancel_phase,
            command_receipts=receipts,
        )
    raise IllegalTransition(f"{command.kind.value} is not legal after admission")


def _check_duplicate_observation(
    state: ExecutionState, observation: WorkerObservation
) -> ExecutionState | None:
    fingerprint = observation.fingerprint()
    for receipt in state.observation_receipts:
        if receipt.observation_id != observation.observation_id:
            continue
        if receipt.observation_fingerprint != fingerprint:
            raise DuplicateObservationConflict(
                "observation identity already exists with different content"
            )
        return state
    return None


def _record_observation(
    state: ExecutionState, observation: WorkerObservation, **changes
) -> ExecutionState:
    return replace(
        state,
        observation_receipts=state.observation_receipts
        + (_observation_receipt(observation),),
        **changes,
    )


def _require_phase(state: ExecutionState, *phases: ExecutionPhase) -> None:
    if state.execution_phase not in phases:
        expected = ", ".join(phase.value for phase in phases)
        raise IllegalTransition(
            f"{state.execution_phase.value} phase cannot transition; expected {expected}"
        )


def _terminalize(
    state: ExecutionState,
    observation: WorkerObservation,
    *,
    cancel_phase: CancelPhase | None = None,
) -> ExecutionState:
    if observation.outcome is None:
        raise IllegalTransition("terminal observation is missing outcome")
    return _record_observation(
        state,
        observation,
        execution_phase=ExecutionPhase.TERMINAL,
        cancel_phase=cancel_phase or state.cancel_phase,
        terminal_state=observation.outcome.terminal_state,
        terminal_revision=state.terminal_revision + 1,
        outcome=observation.outcome,
    )


def apply_observation(
    state: ExecutionState, observation: WorkerObservation
) -> ExecutionState:
    """Apply a fenced worker observation without allowing stale mutation."""

    if type(state) is not ExecutionState or type(observation) is not WorkerObservation:
        raise IllegalTransition("state and observation must be exact runtime records")
    if observation.execution_id != state.envelope.execution_id:
        raise IllegalTransition("observation execution identity mismatch")
    if observation.fence != state.envelope.execution_fence:
        raise StaleObservation("worker observation fence is stale")
    duplicate = _check_duplicate_observation(state, observation)
    if duplicate is not None:
        return duplicate
    if state.execution_phase is ExecutionPhase.TERMINAL:
        raise IllegalTransition("terminal execution is immutable")

    kind = observation.kind
    if kind is WorkerObservationKind.STARTING:
        _require_phase(state, ExecutionPhase.QUEUED)
        return _record_observation(
            state, observation, execution_phase=ExecutionPhase.STARTING
        )
    if kind is WorkerObservationKind.RUNNING:
        _require_phase(
            state, ExecutionPhase.STARTING, ExecutionPhase.WAITING_FOR_USER
        )
        return _record_observation(
            state, observation, execution_phase=ExecutionPhase.RUNNING
        )
    if kind is WorkerObservationKind.WAITING_FOR_USER:
        _require_phase(state, ExecutionPhase.RUNNING)
        return _record_observation(
            state, observation, execution_phase=ExecutionPhase.WAITING_FOR_USER
        )
    if kind is WorkerObservationKind.PROGRESS:
        _require_phase(
            state,
            ExecutionPhase.STARTING,
            ExecutionPhase.RUNNING,
            ExecutionPhase.WAITING_FOR_USER,
        )
        return _record_observation(state, observation)
    if kind is WorkerObservationKind.CANCEL_STARTED:
        if state.cancel_phase is not CancelPhase.CANCEL_REQUESTED:
            raise IllegalTransition("cancel_started requires cancel_requested")
        return _record_observation(
            state, observation, cancel_phase=CancelPhase.CANCELLING
        )
    if kind is WorkerObservationKind.CANCEL_FAILED:
        if state.cancel_phase not in (
            CancelPhase.CANCEL_REQUESTED,
            CancelPhase.CANCELLING,
        ):
            raise IllegalTransition(
                "cancel_failed requires cancel_requested or cancelling"
            )
        return _record_observation(
            state, observation, cancel_phase=CancelPhase.CANCEL_FAILED
        )
    if kind is WorkerObservationKind.CANCEL_ACKNOWLEDGED:
        if state.cancel_phase not in (
            CancelPhase.CANCEL_REQUESTED,
            CancelPhase.CANCELLING,
        ):
            raise IllegalTransition(
                "cancel acknowledgement requires an active cancellation request"
            )
        return _terminalize(
            state, observation, cancel_phase=CancelPhase.ACKNOWLEDGED
        )
    if kind in (WorkerObservationKind.COMPLETED, WorkerObservationKind.FAILED):
        _require_phase(
            state,
            ExecutionPhase.QUEUED,
            ExecutionPhase.STARTING,
            ExecutionPhase.RUNNING,
            ExecutionPhase.WAITING_FOR_USER,
        )
        return _terminalize(state, observation)
    if kind is WorkerObservationKind.INTERRUPTED:
        return _terminalize(state, observation)
    if kind is WorkerObservationKind.REJECTED:
        _require_phase(state, ExecutionPhase.ADMITTED, ExecutionPhase.QUEUED)
        return _terminalize(state, observation)
    raise IllegalTransition(f"unhandled observation kind: {kind.value}")


def project_execution(
    state: ExecutionState, *, latest_event_sequence: int = 0
) -> ExecutionProjection:
    """Return bounded public truth without repository or worker objects."""

    return ExecutionProjection(
        envelope=state.envelope,
        execution_phase=state.execution_phase,
        cancel_phase=state.cancel_phase,
        terminal_state=state.terminal_state,
        terminal_revision=state.terminal_revision,
        latest_event_sequence=latest_event_sequence,
        outcome=state.outcome,
    )
