"""Fail-closed policy for Goal-owned background continuation leases.

The SQLite methods provide atomicity; this module owns validation, typed
results, and the rule that every exception denies Agent wake authority.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import logging
import time
import uuid
from typing import Any, Optional

from hermes_cli.shared_completion import (
    CompletionClaim,
    CompletionEnvelope,
    CompletionEvent,
    SharedCompletionManager,
)

logger = logging.getLogger(__name__)


class LeaseState(str, Enum):
    ARMED = "armed"
    TRIGGERED = "triggered"
    CLAIMED = "claimed"
    RUNNING = "running"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
    EXPIRED = "expired"


class OwnerType(str, Enum):
    PROCESS_SESSION = "process_session"
    TIMER = "timer"


class EventType(str, Enum):
    COMPLETION = "completion"
    WATCH_MATCH = "watch_match"
    TIMER = "timer"


@dataclass(frozen=True)
class ContinuationLease:
    lease_id: str
    session_id: str
    goal_id: str
    epoch_id: str
    owner_type: str
    owner_id: str
    source: str
    event_type: str
    event_id: Optional[str]
    budget_remaining: int
    state: str
    expires_at: float

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> "ContinuationLease":
        return cls(**{name: row.get(name) for name in cls.__dataclass_fields__})


@dataclass(frozen=True)
class AuthorizationResult:
    authorized: bool
    reason: str
    lease: Optional[ContinuationLease] = None


class ContinuationLeaseManager:
    """Typed, fail-closed facade over ``SessionDB`` lease operations."""

    def __init__(self, db: Any):
        self.db = db

    @staticmethod
    def _value(value: Any) -> str:
        return value.value if isinstance(value, Enum) else str(value or "")

    def _arm(
        self, *, session_id: str, goal_id: str, epoch_id: str,
        owner_type: OwnerType, owner_id: str, source: str,
        event_type: EventType, budget_remaining: int, ttl_seconds: float,
    ) -> Optional[ContinuationLease]:
        try:
            ttl = float(ttl_seconds)
            budget = int(budget_remaining)
            if ttl <= 0 or budget <= 0:
                return None
            lease_id = f"lease_{uuid.uuid4().hex}"
            ok = self.db.arm_continuation_lease(
                lease_id=lease_id,
                session_id=str(session_id or ""),
                goal_id=str(goal_id or ""),
                epoch_id=str(epoch_id or ""),
                owner_type=owner_type.value,
                owner_id=str(owner_id or ""),
                source=str(source or ""),
                event_type=event_type.value,
                budget_remaining=budget,
                expires_at=time.time() + ttl,
            )
            if not ok:
                return None
            row = self.db.get_continuation_lease(lease_id)
            return ContinuationLease.from_row(row) if row else None
        except Exception as exc:
            logger.warning("continuation lease arm denied: %s", exc)
            return None

    def arm_process_session(
        self, *, session_id: str, goal_id: str, epoch_id: str,
        process_session_id: str, event_type: EventType,
        budget_remaining: int, ttl_seconds: float = 86400,
    ) -> Optional[ContinuationLease]:
        if event_type not in {EventType.COMPLETION, EventType.WATCH_MATCH}:
            return None
        return self._arm(
            session_id=session_id, goal_id=goal_id, epoch_id=epoch_id,
            owner_type=OwnerType.PROCESS_SESSION, owner_id=process_session_id,
            source="process_registry", event_type=event_type,
            budget_remaining=budget_remaining, ttl_seconds=ttl_seconds,
        )

    def arm_timer(
        self, *, session_id: str, goal_id: str, epoch_id: str,
        timer_id: str, budget_remaining: int, ttl_seconds: float,
    ) -> Optional[ContinuationLease]:
        """Arm schema/domain authority only; Phase 5 owns timer scheduling."""
        return self._arm(
            session_id=session_id, goal_id=goal_id, epoch_id=epoch_id,
            owner_type=OwnerType.TIMER, owner_id=timer_id, source="goal_timer",
            event_type=EventType.TIMER, budget_remaining=budget_remaining,
            ttl_seconds=ttl_seconds,
        )

    def trigger(self, **event: Any) -> bool:
        try:
            return bool(self.db.trigger_continuation_lease(**event))
        except Exception as exc:
            logger.warning("continuation lease trigger denied: %s", exc)
            return False

    def authorize_and_claim(
        self, *, session_id: str, goal_id: str, epoch_id: str,
        owner_type: str, owner_id: str, source: str, event_type: str,
        event_id: str,
    ) -> AuthorizationResult:
        try:
            row = self.db.claim_continuation_lease(
                session_id=session_id, goal_id=goal_id, epoch_id=epoch_id,
                owner_type=self._value(owner_type), owner_id=owner_id,
                source=source, event_type=self._value(event_type), event_id=event_id,
            )
            if not row:
                return AuthorizationResult(False, "no exact live triggered lease")
            lease = ContinuationLease.from_row(row)
            if lease.state != LeaseState.CLAIMED.value:
                return AuthorizationResult(False, "claim returned invalid state")
            return AuthorizationResult(True, "authorized", lease)
        except Exception as exc:
            logger.warning("continuation lease authorization denied: %s", exc)
            return AuthorizationResult(False, f"authorization error: {exc}")

    def mark_running(self, lease_id: str) -> bool:
        try:
            return bool(self.db.mark_continuation_lease_running(lease_id))
        except Exception:
            return False

    def complete(self, lease_id: str) -> bool:
        try:
            return bool(self.db.complete_continuation_lease(lease_id))
        except Exception:
            return False

    def cancel(self, lease_id: str, reason: str = "cancelled") -> bool:
        try:
            return bool(self.db.cancel_continuation_lease(lease_id, reason=reason))
        except Exception:
            return False

    def cancel_goal(self, session_id: str, goal_id: str, reason: str = "goal cancelled") -> int:
        try:
            return int(self.db.cancel_continuation_leases(
                session_id=session_id, goal_id=goal_id, reason=reason
            ))
        except Exception:
            return 0

    def cancel_session(self, session_id: str, reason: str = "session cancelled") -> int:
        try:
            return int(self.db.cancel_continuation_leases(
                session_id=session_id, reason=reason
            ))
        except Exception:
            return 0

    def expire(self) -> int:
        try:
            return int(self.db.expire_continuation_leases())
        except Exception:
            return 0

    def list_goal_leases(
        self, *, session_id: str, goal_id: Optional[str] = None, states: Optional[tuple[str, ...]] = None,
    ) -> list[ContinuationLease]:
        try:
            rows = self.db.list_continuation_leases(
                session_id=session_id,
                goal_id=goal_id,
                states=states,
            )
            return [ContinuationLease.from_row(row) for row in rows]
        except Exception as exc:
            logger.warning("continuation lease list denied: %s", exc)
            return []

    def migrate_session(self, old_session_id: str, new_session_id: str) -> bool:
        try:
            result = int(self.db.migrate_continuation_leases(
                old_session_id=old_session_id,
                new_session_id=new_session_id,
            ))
            return result >= 0
        except Exception as exc:
            logger.warning("continuation lease migration denied: %s", exc)
            return False

    def release_stale_claims(self, *, session_id: str, now: Optional[float] = None, stale_after_seconds: float = 30.0) -> int:
        try:
            return int(self.db.release_stale_claimed_continuation_leases(
                session_id=session_id,
                now=now,
                stale_after_seconds=stale_after_seconds,
            ))
        except Exception as exc:
            logger.warning("continuation lease stale-claim release denied: %s", exc)
            return 0

    def list_due_timers(self, *, session_id: str, now: Optional[float] = None) -> list[ContinuationLease]:
        try:
            rows = self.db.list_due_timer_continuation_leases(
                session_id=session_id,
                now=now,
            )
            due: list[ContinuationLease] = []
            current = float(time.time() if now is None else now)
            for row in rows:
                lease = ContinuationLease.from_row(row)
                timer_deadline = self._parse_timer_deadline(lease.owner_id)
                if timer_deadline is not None and timer_deadline <= current:
                    due.append(lease)
            return due
        except Exception as exc:
            logger.warning("continuation due-timer scan denied: %s", exc)
            return []

    @staticmethod
    def timer_event_id(lease: ContinuationLease) -> Optional[str]:
        deadline = ContinuationLeaseManager._parse_timer_deadline(lease.owner_id)
        if deadline is None:
            return None
        return f"timer:{lease.lease_id}:{int(deadline * 1000)}"

    @staticmethod
    def _parse_timer_deadline(timer_id: str) -> Optional[float]:
        raw = str(timer_id or "")
        if not raw.startswith("timer:"):
            return None
        try:
            return float(raw.rsplit(":", 1)[-1])
        except (TypeError, ValueError):
            return None
