"""Explicit Core startup reconciliation for crash-interrupted durable work."""

from __future__ import annotations

from dataclasses import dataclass

from agent.core_contracts import ExecutionId, RequestId, RuntimeEpoch

from .completion import CoreCompletionBridge
from .models import TerminalOutcome, TerminalState, WorkerObservation, WorkerObservationKind
from .repository import (
    CoreExecutionRepository,
    RepositoryNotFound,
    StaleAttemptFence,
    TerminalImmutable,
)


@dataclass(frozen=True, slots=True)
class StartupReconciliationReport:
    interrupted_execution_ids: tuple[ExecutionId, ...]
    completion_event_ids: tuple[str, ...]

    def __post_init__(self) -> None:
        if type(self.interrupted_execution_ids) is not tuple or not all(
            type(item) is ExecutionId for item in self.interrupted_execution_ids
        ):
            raise TypeError("interrupted_execution_ids must contain exact ExecutionId values")
        if type(self.completion_event_ids) is not tuple or not all(
            type(item) is str and item for item in self.completion_event_ids
        ):
            raise TypeError("completion_event_ids must contain non-empty strings")


class CoreStartupReconciler:
    """Restore truthful terminal/outbox state during an explicit Core startup."""

    _MAX_LIMIT = 1000

    def __init__(
        self,
        repository: CoreExecutionRepository,
        completion_bridge: CoreCompletionBridge,
    ) -> None:
        if type(repository) is not CoreExecutionRepository:
            raise TypeError("repository must be an exact CoreExecutionRepository")
        if type(completion_bridge) is not CoreCompletionBridge:
            raise TypeError("completion_bridge must be an exact CoreCompletionBridge")
        self._repository = repository
        self._completion_bridge = completion_bridge

    def reconcile(
        self,
        current_runtime_epoch: RuntimeEpoch,
        *,
        limit: int = 100,
    ) -> StartupReconciliationReport:
        """Interrupt prior-epoch active attempts, then repair missing outbox markers."""

        if type(current_runtime_epoch) is not RuntimeEpoch:
            raise TypeError("current_runtime_epoch must be an exact RuntimeEpoch")
        if type(limit) is not int or not 1 <= limit <= self._MAX_LIMIT:
            raise ValueError(f"limit must be between 1 and {self._MAX_LIMIT}")

        interrupted: list[ExecutionId] = []
        attempts = self._repository.list_active_attempts_before_epoch(
            current_runtime_epoch,
            limit=limit,
        )
        for attempt in attempts:
            observation = WorkerObservation(
                observation_id=RequestId(
                    f"reconcile-interrupted-{attempt.execution_attempt_id}"
                ),
                execution_id=attempt.execution_id,
                fence=attempt.fence,
                kind=WorkerObservationKind.INTERRUPTED,
                detail="prior Core process epoch ended without durable terminal outcome",
                outcome=TerminalOutcome(
                    TerminalState.INTERRUPTED,
                    "execution interrupted after prior Core process epoch ended",
                    blockers=(
                        "durable active attempt belonged to a prior runtime epoch",
                    ),
                    limitations=("worker outcome after process loss is unknown",),
                    decisions=("rerun may be required",),
                ),
            )
            try:
                projection = self._repository.apply_observation(observation)
            except (RepositoryNotFound, StaleAttemptFence, TerminalImmutable):
                continue
            if projection.terminal_state is TerminalState.INTERRUPTED:
                interrupted.append(attempt.execution_id)

        completion_ids = self._completion_bridge.reconcile_startup(limit=limit)
        return StartupReconciliationReport(tuple(interrupted), tuple(completion_ids))
