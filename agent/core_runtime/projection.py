"""Bounded, credential-free query projections for future Core clients."""

from __future__ import annotations

from dataclasses import dataclass

from agent.core_contracts import (
    ChildInvocationId,
    ExecutionClass,
    ExecutionId,
    RequestId,
    RuntimeDomainId,
    ThreadKey,
    canonical_json_bytes,
    sha256_bytes,
)

from .models import CancelPhase, ExecutionPhase, TerminalState
from .repository import CoreExecutionRepository


class ProjectionError(RuntimeError):
    """Base class for fail-closed public projection errors."""


class ProjectionNotFound(ProjectionError):
    """The requested durable execution does not exist."""


_PUBLIC_EVENT_KINDS = {
    "command:admit": "admitted",
    "command:request_cancel": "cancel_requested",
    "observation:starting": "starting",
    "observation:running": "running",
    "observation:waiting_for_user": "waiting_for_user",
    "observation:progress": "progress",
    "observation:cancel_started": "cancelling",
    "observation:cancel_acknowledged": "cancelled",
    "observation:cancel_failed": "cancel_failed",
    "observation:completed": "completed",
    "observation:failed": "failed",
    "observation:interrupted": "interrupted",
    "observation:rejected": "rejected",
}


def _optional_exact(value: object, expected: type, label: str) -> None:
    if value is not None and type(value) is not expected:
        raise TypeError(f"{label} must be an exact {expected.__name__} or None")


@dataclass(frozen=True, slots=True)
class BoundedExecutionProjection:
    """Public durable truth without admission secrets or process-local plumbing."""

    execution_id: ExecutionId
    execution_class: ExecutionClass
    runtime_domain_id: RuntimeDomainId | None
    request_id: RequestId
    thread_key: ThreadKey | None
    parent_execution_id: ExecutionId | None
    child_invocation_id: ChildInvocationId | None
    execution_phase: ExecutionPhase
    cancel_phase: CancelPhase
    terminal_state: TerminalState | None
    terminal_revision: int
    latest_important_event_sequence: int
    summary: str | None
    verification: tuple[str, ...]
    blockers: tuple[str, ...]
    limitations: tuple[str, ...]
    decisions: tuple[str, ...]
    artifact_handles: tuple[str, ...]

    def __post_init__(self) -> None:
        if type(self.execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        if type(self.execution_class) is not ExecutionClass:
            raise TypeError("execution_class must be an exact ExecutionClass")
        _optional_exact(self.runtime_domain_id, RuntimeDomainId, "runtime_domain_id")
        if type(self.request_id) is not RequestId:
            raise TypeError("request_id must be an exact RequestId")
        _optional_exact(self.thread_key, ThreadKey, "thread_key")
        _optional_exact(self.parent_execution_id, ExecutionId, "parent_execution_id")
        _optional_exact(self.child_invocation_id, ChildInvocationId, "child_invocation_id")
        if type(self.execution_phase) is not ExecutionPhase:
            raise TypeError("execution_phase must be an exact ExecutionPhase")
        if type(self.cancel_phase) is not CancelPhase:
            raise TypeError("cancel_phase must be an exact CancelPhase")
        _optional_exact(self.terminal_state, TerminalState, "terminal_state")
        if type(self.terminal_revision) is not int or self.terminal_revision < 0:
            raise ValueError("terminal_revision must be a non-negative integer")
        if (
            type(self.latest_important_event_sequence) is not int
            or self.latest_important_event_sequence < 0
        ):
            raise ValueError("latest_important_event_sequence must be non-negative")
        if self.summary is not None and type(self.summary) is not str:
            raise TypeError("summary must be a string or None")
        for label in (
            "verification",
            "blockers",
            "limitations",
            "decisions",
            "artifact_handles",
        ):
            value = getattr(self, label)
            if type(value) is not tuple or not all(type(item) is str for item in value):
                raise TypeError(f"{label} must be an immutable tuple of strings")
        if self.terminal_state is None:
            if self.summary is not None or any(
                (
                    self.verification,
                    self.blockers,
                    self.limitations,
                    self.decisions,
                    self.artifact_handles,
                )
            ):
                raise ValueError("non-terminal projection cannot expose terminal outcome fields")
        elif self.summary is None:
            raise ValueError("terminal projection requires a protected summary")

    def canonical_value(self) -> tuple[tuple[str, object], ...]:
        return (
            ("execution_id", self.execution_id),
            ("execution_class", self.execution_class.value),
            ("runtime_domain_id", self.runtime_domain_id),
            ("request_id", self.request_id),
            ("thread_key", self.thread_key),
            ("parent_execution_id", self.parent_execution_id),
            ("child_invocation_id", self.child_invocation_id),
            ("execution_phase", self.execution_phase.value),
            ("cancel_phase", self.cancel_phase.value),
            ("terminal_state", None if self.terminal_state is None else self.terminal_state.value),
            ("terminal_revision", self.terminal_revision),
            ("latest_important_event_sequence", self.latest_important_event_sequence),
            ("summary", self.summary),
            ("verification", self.verification),
            ("blockers", self.blockers),
            ("limitations", self.limitations),
            ("decisions", self.decisions),
            ("artifact_handles", self.artifact_handles),
        )

    def canonical_bytes(self) -> bytes:
        return canonical_json_bytes(self.canonical_value())

    def fingerprint(self) -> str:
        return sha256_bytes(self.canonical_bytes())


@dataclass(frozen=True, slots=True)
class ProjectionEvent:
    sequence: int
    kind: str
    created_at: float

    def __post_init__(self) -> None:
        if type(self.sequence) is not int or self.sequence < 1:
            raise ValueError("sequence must be a positive integer")
        if type(self.kind) is not str or not self.kind:
            raise ValueError("kind must be non-empty")
        if type(self.created_at) not in {int, float}:
            raise TypeError("created_at must be numeric")


@dataclass(frozen=True, slots=True)
class ProjectionPage:
    projection: BoundedExecutionProjection
    events: tuple[ProjectionEvent, ...]
    next_sequence: int
    has_more: bool

    def __post_init__(self) -> None:
        if type(self.projection) is not BoundedExecutionProjection:
            raise TypeError("projection must be exact bounded public truth")
        if type(self.events) is not tuple or not all(
            type(item) is ProjectionEvent for item in self.events
        ):
            raise TypeError("events must be an immutable tuple of ProjectionEvent values")
        if type(self.next_sequence) is not int or self.next_sequence < 0:
            raise ValueError("next_sequence must be non-negative")
        if type(self.has_more) is not bool:
            raise TypeError("has_more must be boolean")


class CoreProjectionReader:
    """Read-only projection facade suitable for later reconnect/SSE clients."""

    _MAX_PAGE_SIZE = 100
    _MAX_EVENT_SCAN = 1000

    def __init__(self, repository: CoreExecutionRepository) -> None:
        if type(repository) is not CoreExecutionRepository:
            raise TypeError("repository must be an exact CoreExecutionRepository")
        self._repository = repository

    def _public_events(
        self, execution_id: ExecutionId, *, since_sequence: int
    ) -> tuple[list[ProjectionEvent], int, bool]:
        rows = self._repository.events(
            execution_id,
            since_sequence=since_sequence,
            limit=self._MAX_EVENT_SCAN,
        )
        events = [
            ProjectionEvent(
                sequence=row["sequence"],
                kind=_PUBLIC_EVENT_KINDS[row["event_kind"]],
                created_at=float(row["created_at"]),
            )
            for row in rows
            if row["event_kind"] in _PUBLIC_EVENT_KINDS and bool(row["important"])
        ]
        scanned_through = rows[-1]["sequence"] if rows else since_sequence
        return events, scanned_through, len(rows) == self._MAX_EVENT_SCAN

    def get(self, execution_id: ExecutionId) -> BoundedExecutionProjection | None:
        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        durable = self._repository.query(execution_id)
        if durable is None:
            return None
        latest = self._repository.latest_important_event_sequence(execution_id)
        envelope = durable.envelope
        outcome = durable.outcome
        return BoundedExecutionProjection(
            execution_id=envelope.execution_id,
            execution_class=envelope.execution_class,
            runtime_domain_id=envelope.runtime_domain_id,
            request_id=envelope.request_id,
            thread_key=envelope.thread_key,
            parent_execution_id=envelope.parent_execution_id,
            child_invocation_id=envelope.child_invocation_id,
            execution_phase=durable.execution_phase,
            cancel_phase=durable.cancel_phase,
            terminal_state=durable.terminal_state,
            terminal_revision=durable.terminal_revision,
            latest_important_event_sequence=latest,
            summary=None if outcome is None else outcome.summary,
            verification=() if outcome is None else outcome.verification,
            blockers=() if outcome is None else outcome.blockers,
            limitations=() if outcome is None else outcome.limitations,
            decisions=() if outcome is None else outcome.decisions,
            artifact_handles=() if outcome is None else outcome.artifact_handles,
        )

    def query_since(
        self,
        execution_id: ExecutionId,
        *,
        since_sequence: int,
        limit: int = 100,
    ) -> ProjectionPage:
        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        if type(since_sequence) is not int or since_sequence < 0:
            raise ValueError("since_sequence must be a non-negative integer")
        if type(limit) is not int or not 1 <= limit <= self._MAX_PAGE_SIZE:
            raise ValueError(f"limit must be between 1 and {self._MAX_PAGE_SIZE}")
        projection = self.get(execution_id)
        if projection is None:
            raise ProjectionNotFound(str(execution_id))
        public_events, scanned_through, scan_has_more = self._public_events(
            execution_id,
            since_sequence=since_sequence,
        )
        page_events = tuple(public_events[:limit])
        page_is_full = len(page_events) == limit
        if page_is_full:
            next_sequence = page_events[-1].sequence
        else:
            next_sequence = scanned_through
        return ProjectionPage(
            projection=projection,
            events=page_events,
            next_sequence=next_sequence,
            has_more=len(public_events) > limit or scan_has_more,
        )
