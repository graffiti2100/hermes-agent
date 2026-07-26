"""Transport-neutral, shadow-only activity classification.

This module intentionally owns no timeout, cancellation, retry, delivery, or
watchdog policy.  It stores bounded metadata only; callers keep the original
request/result path authoritative and use the fail-open helpers below.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Optional


_TRANSPORT_ONLY = {
    "keepalive",
    "response.in_progress",
    "empty_delta",
    "status",
    "usage",
    "transport_activity",
}
_SEMANTIC_CONTENT = {"text_delta", "reasoning_delta"}
_TOOL_PROGRESS = {"tool_arguments", "tool_call", "tool_result"}
_TERMINAL = {"terminal_response"}


@dataclass(frozen=True)
class ActivityIdentity:
    """Stable identity shared by foreground turns and background children."""

    task_id: str
    run_id: str
    attempt_id: str
    execution_class: str
    producer_kind: Optional[str] = None
    work_id: Optional[str] = None

    def __post_init__(self) -> None:
        for field_name in ("task_id", "run_id", "attempt_id", "execution_class"):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name} must be a non-empty string")


@dataclass(frozen=True)
class ActivitySnapshot:
    """Bounded metadata snapshot; never contains response or tool payloads."""

    identity: ActivityIdentity
    last_transport_event_at: Optional[float]
    first_semantic_progress_at: Optional[float]
    last_semantic_progress_at: Optional[float]
    overall_deadline: Optional[float]
    semantic_cursor: int
    transport_event_count: int
    duplicate_event_count: int
    last_activity_kind: Optional[str]
    phase: Optional[str]
    expected_silence_until: Optional[float]
    completion_event_id: Optional[str]


class ShadowActivityTracker:
    """Small in-memory tracker with no enforcement side effects."""

    def __init__(
        self,
        identity: ActivityIdentity,
        *,
        overall_deadline: Optional[float] = None,
        expected_silence_until: Optional[float] = None,
        phase: Optional[str] = None,
        dedupe_capacity: int = 128,
        now: Optional[float] = None,
    ) -> None:
        if overall_deadline is not None and not isinstance(overall_deadline, (int, float)):
            raise ValueError("overall_deadline must be numeric or None")
        if dedupe_capacity < 1:
            raise ValueError("dedupe_capacity must be positive")
        self.identity = identity
        self._overall_deadline = float(overall_deadline) if overall_deadline is not None else None
        self._expected_silence_until = expected_silence_until
        self._phase = phase
        self._last_transport_event_at = float(now) if now is not None else None
        self._first_semantic_progress_at: Optional[float] = None
        self._last_semantic_progress_at: Optional[float] = None
        self._semantic_cursor = 0
        self._transport_event_count = 0
        self._duplicate_event_count = 0
        self._last_activity_kind: Optional[str] = None
        self._completion_event_id: Optional[str] = None
        self._dedupe_capacity = int(dedupe_capacity)
        self._recent_event_ids: deque[str] = deque()
        self._recent_event_id_set: set[str] = set()
        self._lock = threading.Lock()

    @property
    def overall_deadline(self) -> Optional[float]:
        return self._overall_deadline

    @property
    def dedupe_size(self) -> int:
        with self._lock:
            return len(self._recent_event_ids)

    def _remember_event_id(self, event_id: str) -> bool:
        if event_id in self._recent_event_id_set:
            return False
        if len(self._recent_event_ids) >= self._dedupe_capacity:
            expired = self._recent_event_ids.popleft()
            self._recent_event_id_set.discard(expired)
        self._recent_event_ids.append(event_id)
        self._recent_event_id_set.add(event_id)
        return True

    def record(
        self,
        event_type: str,
        *,
        event_id: Optional[str] = None,
        has_payload: bool = False,
        now: Optional[float] = None,
        phase: Optional[str] = None,
        expected_silence_until: Optional[float] = None,
    ) -> bool:
        """Record one event and return whether semantic cursor advanced.

        Unknown and malformed event types remain transport-only.  ``event_id``
        is used only for bounded dedupe and is never included in snapshots.
        """
        event_at = time.monotonic() if now is None else float(now)
        normalized = event_type.strip().lower() if isinstance(event_type, str) else ""
        semantic_candidate = (
            (normalized in _SEMANTIC_CONTENT and bool(has_payload))
            or (normalized in _TOOL_PROGRESS and bool(has_payload))
            or normalized in _TERMINAL
        )

        with self._lock:
            self._last_transport_event_at = event_at
            self._transport_event_count += 1
            if phase is not None:
                self._phase = phase
            if expected_silence_until is not None:
                self._expected_silence_until = float(expected_silence_until)

            if not semantic_candidate:
                self._last_activity_kind = "transport_activity"
                return False

            if event_id:
                normalized_event_id = str(event_id)
                if not self._remember_event_id(normalized_event_id):
                    self._duplicate_event_count += 1
                    self._last_activity_kind = "transport_activity"
                    return False

            self._semantic_cursor += 1
            if self._first_semantic_progress_at is None:
                self._first_semantic_progress_at = event_at
            self._last_semantic_progress_at = event_at
            if normalized in _TOOL_PROGRESS:
                self._last_activity_kind = "tool_call_progress"
            elif normalized in _TERMINAL:
                self._last_activity_kind = "terminal_response"
            else:
                self._last_activity_kind = "semantic_progress"
            return True

    def link_completion(self, completion_event_id: str) -> None:
        if not isinstance(completion_event_id, str) or not completion_event_id.strip():
            return
        with self._lock:
            self._completion_event_id = completion_event_id

    def snapshot(self) -> ActivitySnapshot:
        with self._lock:
            return ActivitySnapshot(
                identity=self.identity,
                last_transport_event_at=self._last_transport_event_at,
                first_semantic_progress_at=self._first_semantic_progress_at,
                last_semantic_progress_at=self._last_semantic_progress_at,
                overall_deadline=self._overall_deadline,
                semantic_cursor=self._semantic_cursor,
                transport_event_count=self._transport_event_count,
                duplicate_event_count=self._duplicate_event_count,
                last_activity_kind=self._last_activity_kind,
                phase=self._phase,
                expected_silence_until=self._expected_silence_until,
                completion_event_id=self._completion_event_id,
            )


def safe_record_activity(
    tracker: Any,
    event_type: str,
    **kwargs: Any,
) -> bool:
    """Fail-open wrapper: instrumentation errors never reach the caller."""
    try:
        if tracker is None:
            return False
        return bool(tracker.record(event_type, **kwargs))
    except Exception:
        return False


def bind_agent_activity_tracker(
    agent: Any,
    *,
    attempt_id: str,
    overall_deadline: Optional[float] = None,
) -> Optional[ShadowActivityTracker]:
    """Bind the common tracker to any AIAgent-like object.

    Foreground and background adapters set the same generic ``_activity_*``
    attributes; this common layer has no dependency on delegation modules.
    """
    try:
        raw_task_id = getattr(agent, "_current_task_id", None)
        raw_run_id = getattr(agent, "_current_turn_id", None)
        if not isinstance(raw_task_id, str) or not raw_task_id.strip():
            return None
        if not isinstance(raw_run_id, str) or not raw_run_id.strip():
            return None
        identity = ActivityIdentity(
            task_id=raw_task_id,
            run_id=raw_run_id,
            attempt_id=str(attempt_id),
            execution_class=str(
                getattr(agent, "_activity_execution_class", "foreground_turn")
            ),
            producer_kind=getattr(agent, "_activity_producer_kind", None),
            work_id=getattr(agent, "_activity_work_id", None),
        )
        tracker = ShadowActivityTracker(
            identity,
            overall_deadline=overall_deadline,
            phase="model_request",
        )
        agent._shadow_activity_tracker = tracker
        return tracker
    except Exception:
        return None


def record_agent_activity(agent: Any, event_type: str, **kwargs: Any) -> bool:
    try:
        tracker = getattr(agent, "_shadow_activity_tracker", None)
    except Exception:
        return False
    return safe_record_activity(tracker, event_type, **kwargs)


__all__ = [
    "ActivityIdentity",
    "ActivitySnapshot",
    "ShadowActivityTracker",
    "bind_agent_activity_tracker",
    "record_agent_activity",
    "safe_record_activity",
]
