"""Immutable, process-neutral runtime records for the Phase 4 Core service."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import re

from agent.core_contracts import (
    CommandKey,
    ExecutionAdmissionEnvelope,
    ExecutionFence,
    ExecutionId,
    RequestId,
    canonical_json_bytes as c1_canonical_json_bytes,
    sha256_bytes,
)


_DIGEST = re.compile(r"[0-9a-f]{64}")
_MAX_TEXT = 16_384


class RuntimeModelError(ValueError):
    """A runtime record is malformed or internally inconsistent."""


class ExecutionPhase(str, Enum):
    ADMITTED = "admitted"
    QUEUED = "queued"
    STARTING = "starting"
    RUNNING = "running"
    WAITING_FOR_USER = "waiting_for_user"
    TERMINAL = "terminal"


class CancelPhase(str, Enum):
    NONE = "none"
    CANCEL_REQUESTED = "cancel_requested"
    CANCELLING = "cancelling"
    ACKNOWLEDGED = "acknowledged"
    CANCEL_FAILED = "cancel_failed"


class TerminalState(str, Enum):
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    INTERRUPTED = "interrupted"
    REJECTED = "rejected"


class CommandKind(str, Enum):
    ADMIT = "admit"
    QUEUE = "queue"
    REQUEST_CANCEL = "request_cancel"
    RESPOND_APPROVAL = "respond_approval"


class WorkerObservationKind(str, Enum):
    STARTING = "starting"
    RUNNING = "running"
    WAITING_FOR_USER = "waiting_for_user"
    PROGRESS = "progress"
    CANCEL_STARTED = "cancel_started"
    CANCEL_ACKNOWLEDGED = "cancel_acknowledged"
    CANCEL_FAILED = "cancel_failed"
    COMPLETED = "completed"
    FAILED = "failed"
    INTERRUPTED = "interrupted"
    REJECTED = "rejected"


_TERMINAL_OBSERVATIONS = {
    WorkerObservationKind.CANCEL_ACKNOWLEDGED: TerminalState.CANCELLED,
    WorkerObservationKind.COMPLETED: TerminalState.COMPLETED,
    WorkerObservationKind.FAILED: TerminalState.FAILED,
    WorkerObservationKind.INTERRUPTED: TerminalState.INTERRUPTED,
    WorkerObservationKind.REJECTED: TerminalState.REJECTED,
}


def _canonical_bytes(value: object) -> bytes:
    canonical_value = value.canonical_value()  # type: ignore[attr-defined]
    return c1_canonical_json_bytes(canonical_value)


def _fingerprint(value: object) -> str:
    return sha256_bytes(_canonical_bytes(value))


def _require_exact(value: object, expected: type, label: str) -> None:
    if type(value) is not expected:
        raise RuntimeModelError(f"{label} must be exactly {expected.__name__}")


def _require_digest(value: object, label: str) -> None:
    if type(value) is not str or _DIGEST.fullmatch(value) is None:
        raise RuntimeModelError(f"{label} must be lowercase SHA-256 hex")


def _require_text(value: object, label: str, *, allow_empty: bool = False) -> None:
    if type(value) is not str:
        raise RuntimeModelError(f"{label} must be a string")
    if not allow_empty and not value:
        raise RuntimeModelError(f"{label} must be non-empty")
    if len(value) > _MAX_TEXT:
        raise RuntimeModelError(f"{label} exceeds {_MAX_TEXT} characters")


def _require_text_tuple(value: object, label: str) -> None:
    if type(value) is not tuple:
        raise RuntimeModelError(f"{label} must be an immutable tuple")
    for index, item in enumerate(value):
        _require_text(item, f"{label}[{index}]")


@dataclass(frozen=True, slots=True)
class CoreCommand:
    command_key: CommandKey
    execution_id: ExecutionId
    kind: CommandKind
    request_fingerprint: str

    def __post_init__(self) -> None:
        _require_exact(self.command_key, CommandKey, "command_key")
        _require_exact(self.execution_id, ExecutionId, "execution_id")
        _require_exact(self.kind, CommandKind, "kind")
        _require_digest(self.request_fingerprint, "request_fingerprint")

    def canonical_value(self) -> tuple[tuple[str, object], ...]:
        return (
            ("command_key", self.command_key),
            ("execution_id", self.execution_id),
            ("kind", self.kind.value),
            ("request_fingerprint", self.request_fingerprint),
        )

    def canonical_bytes(self) -> bytes:
        return _canonical_bytes(self)

    def fingerprint(self) -> str:
        return _fingerprint(self)


@dataclass(frozen=True, slots=True)
class TerminalOutcome:
    terminal_state: TerminalState
    summary: str
    verification: tuple[str, ...] = ()
    blockers: tuple[str, ...] = ()
    limitations: tuple[str, ...] = ()
    decisions: tuple[str, ...] = ()
    artifact_handles: tuple[str, ...] = ()
    result_message_id: int | None = None
    result_sha256: str | None = None
    result_utf8_bytes: int | None = None

    def __post_init__(self) -> None:
        _require_exact(self.terminal_state, TerminalState, "terminal_state")
        _require_text(self.summary, "summary")
        _require_text_tuple(self.verification, "verification")
        _require_text_tuple(self.blockers, "blockers")
        _require_text_tuple(self.limitations, "limitations")
        _require_text_tuple(self.decisions, "decisions")
        _require_text_tuple(self.artifact_handles, "artifact_handles")
        result_fields = (
            self.result_message_id,
            self.result_sha256,
            self.result_utf8_bytes,
        )
        if any(value is not None for value in result_fields):
            if not all(value is not None for value in result_fields):
                raise RuntimeModelError("result reference fields must be exactly present together")
            if type(self.result_message_id) is not int or self.result_message_id <= 0:
                raise RuntimeModelError("result_message_id must be a positive integer")
            _require_digest(self.result_sha256, "result_sha256")
            if type(self.result_utf8_bytes) is not int or self.result_utf8_bytes < 0:
                raise RuntimeModelError("result_utf8_bytes must be a non-negative integer")

    def canonical_value(self) -> tuple[tuple[str, object], ...]:
        return (
            ("terminal_state", self.terminal_state.value),
            ("summary", self.summary),
            ("verification", self.verification),
            ("blockers", self.blockers),
            ("limitations", self.limitations),
            ("decisions", self.decisions),
            ("artifact_handles", self.artifact_handles),
            ("result_message_id", self.result_message_id),
            ("result_sha256", self.result_sha256),
            ("result_utf8_bytes", self.result_utf8_bytes),
        )

    def canonical_bytes(self) -> bytes:
        return _canonical_bytes(self)

    def fingerprint(self) -> str:
        return _fingerprint(self)


@dataclass(frozen=True, slots=True)
class WorkerObservation:
    observation_id: RequestId
    execution_id: ExecutionId
    fence: ExecutionFence
    kind: WorkerObservationKind
    detail: str = ""
    outcome: TerminalOutcome | None = None

    def __post_init__(self) -> None:
        _require_exact(self.observation_id, RequestId, "observation_id")
        _require_exact(self.execution_id, ExecutionId, "execution_id")
        _require_exact(self.fence, ExecutionFence, "fence")
        _require_exact(self.kind, WorkerObservationKind, "kind")
        _require_text(self.detail, "detail", allow_empty=True)
        expected_terminal = _TERMINAL_OBSERVATIONS.get(self.kind)
        if expected_terminal is None:
            if self.outcome is not None:
                raise RuntimeModelError(
                    f"{self.kind.value} observation cannot contain a terminal outcome"
                )
            return
        _require_exact(self.outcome, TerminalOutcome, "outcome")
        if self.outcome.terminal_state is not expected_terminal:
            raise RuntimeModelError(
                f"{self.kind.value} requires {expected_terminal.value} outcome"
            )

    @property
    def is_terminal(self) -> bool:
        return self.kind in _TERMINAL_OBSERVATIONS

    def canonical_value(self) -> tuple[tuple[str, object], ...]:
        return (
            ("observation_id", self.observation_id),
            ("execution_id", self.execution_id),
            ("fence", self.fence),
            ("kind", self.kind.value),
            ("detail", self.detail),
            (
                "outcome",
                None if self.outcome is None else self.outcome.canonical_value(),
            ),
        )

    def canonical_bytes(self) -> bytes:
        return _canonical_bytes(self)

    def fingerprint(self) -> str:
        return _fingerprint(self)


@dataclass(frozen=True, slots=True)
class CommandReceipt:
    command_key: CommandKey
    kind: CommandKind
    request_fingerprint: str

    def __post_init__(self) -> None:
        _require_exact(self.command_key, CommandKey, "command_key")
        _require_exact(self.kind, CommandKind, "kind")
        _require_digest(self.request_fingerprint, "request_fingerprint")

    def canonical_value(self) -> tuple[tuple[str, object], ...]:
        return (
            ("command_key", self.command_key),
            ("kind", self.kind.value),
            ("request_fingerprint", self.request_fingerprint),
        )


@dataclass(frozen=True, slots=True)
class ObservationReceipt:
    observation_id: RequestId
    observation_fingerprint: str

    def __post_init__(self) -> None:
        _require_exact(self.observation_id, RequestId, "observation_id")
        _require_digest(self.observation_fingerprint, "observation_fingerprint")

    def canonical_value(self) -> tuple[tuple[str, object], ...]:
        return (
            ("observation_id", self.observation_id),
            ("observation_fingerprint", self.observation_fingerprint),
        )


@dataclass(frozen=True, slots=True)
class ExecutionState:
    envelope: ExecutionAdmissionEnvelope
    execution_phase: ExecutionPhase
    cancel_phase: CancelPhase
    terminal_state: TerminalState | None
    terminal_revision: int
    outcome: TerminalOutcome | None
    command_receipts: tuple[CommandReceipt, ...]
    observation_receipts: tuple[ObservationReceipt, ...]

    def __post_init__(self) -> None:
        _require_exact(self.envelope, ExecutionAdmissionEnvelope, "envelope")
        _require_exact(self.execution_phase, ExecutionPhase, "execution_phase")
        _require_exact(self.cancel_phase, CancelPhase, "cancel_phase")
        if self.terminal_state is not None:
            _require_exact(self.terminal_state, TerminalState, "terminal_state")
        if type(self.terminal_revision) is not int or self.terminal_revision < 0:
            raise RuntimeModelError("terminal_revision must be a non-negative integer")
        if type(self.command_receipts) is not tuple or not all(
            type(item) is CommandReceipt for item in self.command_receipts
        ):
            raise RuntimeModelError("command_receipts must contain exact CommandReceipt values")
        if type(self.observation_receipts) is not tuple or not all(
            type(item) is ObservationReceipt for item in self.observation_receipts
        ):
            raise RuntimeModelError(
                "observation_receipts must contain exact ObservationReceipt values"
            )
        if self.execution_phase is ExecutionPhase.TERMINAL:
            _require_exact(self.terminal_state, TerminalState, "terminal_state")
            _require_exact(self.outcome, TerminalOutcome, "outcome")
            if self.terminal_revision < 1:
                raise RuntimeModelError("terminal state requires a positive revision")
            if self.outcome.terminal_state is not self.terminal_state:
                raise RuntimeModelError("outcome terminal state mismatch")
            if (
                self.terminal_state is TerminalState.CANCELLED
                and self.cancel_phase is not CancelPhase.ACKNOWLEDGED
            ):
                raise RuntimeModelError(
                    "cancelled terminal state requires acknowledged cancellation"
                )
            if (
                self.cancel_phase is CancelPhase.ACKNOWLEDGED
                and self.terminal_state is not TerminalState.CANCELLED
            ):
                raise RuntimeModelError(
                    "acknowledged cancellation requires cancelled terminal state"
                )
        elif self.terminal_state is not None or self.outcome is not None:
            raise RuntimeModelError("non-terminal state cannot contain terminal truth")
        elif self.cancel_phase is CancelPhase.ACKNOWLEDGED:
            raise RuntimeModelError(
                "acknowledged cancellation requires a terminal execution"
            )


@dataclass(frozen=True, slots=True)
class ExecutionProjection:
    envelope: ExecutionAdmissionEnvelope
    execution_phase: ExecutionPhase
    cancel_phase: CancelPhase
    terminal_state: TerminalState | None
    terminal_revision: int
    latest_event_sequence: int
    outcome: TerminalOutcome | None

    def __post_init__(self) -> None:
        _require_exact(self.envelope, ExecutionAdmissionEnvelope, "envelope")
        _require_exact(self.execution_phase, ExecutionPhase, "execution_phase")
        _require_exact(self.cancel_phase, CancelPhase, "cancel_phase")
        if self.terminal_state is not None:
            _require_exact(self.terminal_state, TerminalState, "terminal_state")
        if type(self.terminal_revision) is not int or self.terminal_revision < 0:
            raise RuntimeModelError("terminal_revision must be a non-negative integer")
        if type(self.latest_event_sequence) is not int or self.latest_event_sequence < 0:
            raise RuntimeModelError(
                "latest_event_sequence must be a non-negative integer"
            )
        if self.execution_phase is ExecutionPhase.TERMINAL:
            _require_exact(self.terminal_state, TerminalState, "terminal_state")
            _require_exact(self.outcome, TerminalOutcome, "outcome")
            if self.terminal_revision < 1:
                raise RuntimeModelError("terminal projection requires a positive revision")
            if self.outcome.terminal_state is not self.terminal_state:
                raise RuntimeModelError("projection outcome terminal state mismatch")
            if (
                self.terminal_state is TerminalState.CANCELLED
                and self.cancel_phase is not CancelPhase.ACKNOWLEDGED
            ):
                raise RuntimeModelError(
                    "cancelled projection requires acknowledged cancellation"
                )
            if (
                self.cancel_phase is CancelPhase.ACKNOWLEDGED
                and self.terminal_state is not TerminalState.CANCELLED
            ):
                raise RuntimeModelError(
                    "acknowledged cancellation requires cancelled projection"
                )
        elif self.terminal_state is not None or self.outcome is not None:
            raise RuntimeModelError("non-terminal projection cannot contain terminal truth")
        elif self.cancel_phase is CancelPhase.ACKNOWLEDGED:
            raise RuntimeModelError(
                "acknowledged cancellation requires a terminal projection"
            )

    def canonical_value(self) -> tuple[tuple[str, object], ...]:
        return (
            ("envelope", self.envelope),
            ("execution_phase", self.execution_phase.value),
            ("cancel_phase", self.cancel_phase.value),
            (
                "terminal_state",
                None if self.terminal_state is None else self.terminal_state.value,
            ),
            ("terminal_revision", self.terminal_revision),
            ("latest_event_sequence", self.latest_event_sequence),
            (
                "outcome",
                None if self.outcome is None else self.outcome.canonical_value(),
            ),
        )

    def canonical_bytes(self) -> bytes:
        return _canonical_bytes(self)

    def fingerprint(self) -> str:
        return _fingerprint(self)
