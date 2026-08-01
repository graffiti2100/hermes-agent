"""Universal Core execution foundation without surface wiring."""

from .models import (
    CancelPhase,
    CommandKind,
    CoreCommand,
    ExecutionPhase,
    ExecutionProjection,
    ExecutionState,
    RuntimeModelError,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)
from .reducer import (
    DuplicateObservationConflict,
    IllegalTransition,
    RuntimeTransitionError,
    StaleObservation,
    admit_execution,
    apply_command,
    apply_observation,
    project_execution,
)


__all__ = (
    "CancelPhase",
    "CommandKind",
    "CoreCommand",
    "DuplicateObservationConflict",
    "ExecutionPhase",
    "ExecutionProjection",
    "ExecutionState",
    "IllegalTransition",
    "RuntimeModelError",
    "RuntimeTransitionError",
    "StaleObservation",
    "TerminalOutcome",
    "TerminalState",
    "WorkerObservation",
    "WorkerObservationKind",
    "admit_execution",
    "apply_command",
    "apply_observation",
    "project_execution",
)
