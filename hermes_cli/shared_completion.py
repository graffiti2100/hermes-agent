"""Transport-neutral durable background completion protocol.

Adapters persist immutable completion envelopes here.  UI/gateway wake signals
are only hints; acknowledgement follows a durable visible or explicit terminal
disposition.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import logging
import uuid
from typing import Any, Optional

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CompletionEnvelope:
    completion_event_id: str
    work_type: str
    work_id: str
    terminal_revision: int
    origin_session_id: str
    origin_session_generation: str
    spawn_turn_id: str
    goal_id: Optional[str]
    epoch_id: Optional[str]
    terminal_state: str
    outcome_reference: dict[str, Any]
    created_at: float


@dataclass(frozen=True)
class CompletionEvent:
    envelope: CompletionEnvelope
    delivery_state: str
    claim_id: Optional[str] = None
    claimant_id: Optional[str] = None
    claim_expires_at: Optional[float] = None
    user_visible_disposition: Optional[str] = None
    message_id: Optional[str] = None
    cleanup_state: Optional[str] = None
    cleanup_error_category: Optional[str] = None


@dataclass(frozen=True)
class CompletionClaim:
    claim_id: str
    event: CompletionEvent


class SharedCompletionManager:
    """Fail-closed typed facade over ``SessionDB`` completion operations."""

    _DISPOSITIONS = {"visible", "inbox_only", "orphaned", "superseded", "failed"}

    def __init__(self, db: Any):
        self.db = db

    @staticmethod
    def _canonical_payload(envelope: CompletionEnvelope) -> dict[str, Any]:
        return {
            "completion_event_id": envelope.completion_event_id,
            "work_type": envelope.work_type,
            "work_id": envelope.work_id,
            "terminal_revision": envelope.terminal_revision,
            "origin_session_id": envelope.origin_session_id,
            "origin_session_generation": envelope.origin_session_generation,
            "spawn_turn_id": envelope.spawn_turn_id,
            "goal_id": envelope.goal_id,
            "epoch_id": envelope.epoch_id,
            "terminal_state": envelope.terminal_state,
            "outcome_reference": envelope.outcome_reference,
            "created_at": envelope.created_at,
        }

    @classmethod
    def _serialize(cls, envelope: CompletionEnvelope) -> Optional[dict[str, Any]]:
        required = (
            envelope.completion_event_id,
            envelope.work_type,
            envelope.work_id,
            envelope.origin_session_id,
            envelope.origin_session_generation,
            envelope.spawn_turn_id,
            envelope.terminal_state,
        )
        if any(not isinstance(value, str) or not value.strip() for value in required):
            return None
        if not isinstance(envelope.terminal_revision, int) or envelope.terminal_revision <= 0:
            return None
        if not isinstance(envelope.outcome_reference, dict):
            return None
        try:
            created_at = float(envelope.created_at)
            canonical = json.dumps(
                cls._canonical_payload(envelope),
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            )
            outcome_json = json.dumps(
                envelope.outcome_reference,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            )
        except (TypeError, ValueError):
            return None
        return {
            "completion_event_id": envelope.completion_event_id,
            "work_type": envelope.work_type,
            "work_id": envelope.work_id,
            "terminal_revision": envelope.terminal_revision,
            "origin_session_id": envelope.origin_session_id,
            "origin_session_generation": envelope.origin_session_generation,
            "spawn_turn_id": envelope.spawn_turn_id,
            "goal_id": envelope.goal_id,
            "epoch_id": envelope.epoch_id,
            "terminal_state": envelope.terminal_state,
            "outcome_reference_json": outcome_json,
            "immutable_fingerprint": hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
            "created_at": created_at,
        }

    @staticmethod
    def _from_row(row: Optional[dict[str, Any]]) -> Optional[CompletionEvent]:
        if not row:
            return None
        envelope = CompletionEnvelope(
            completion_event_id=row["completion_event_id"],
            work_type=row["work_type"],
            work_id=row["work_id"],
            terminal_revision=int(row["terminal_revision"]),
            origin_session_id=row["origin_session_id"],
            origin_session_generation=row["origin_session_generation"],
            spawn_turn_id=row["spawn_turn_id"],
            goal_id=row.get("goal_id"),
            epoch_id=row.get("epoch_id"),
            terminal_state=row["terminal_state"],
            outcome_reference=json.loads(row["outcome_reference_json"]),
            created_at=float(row["created_at"]),
        )
        return CompletionEvent(
            envelope=envelope,
            delivery_state=row["delivery_state"],
            claim_id=row.get("claim_id"),
            claimant_id=row.get("claimant_id"),
            claim_expires_at=row.get("claim_expires_at"),
            user_visible_disposition=row.get("user_visible_disposition"),
            message_id=row.get("message_id"),
            cleanup_state=row.get("cleanup_state"),
            cleanup_error_category=row.get("cleanup_error_category"),
        )

    def enqueue(self, envelope: CompletionEnvelope) -> bool:
        try:
            payload = self._serialize(envelope)
            return bool(payload and self.db.enqueue_completion_event(payload))
        except Exception as exc:
            logger.warning("completion enqueue denied: %s", exc)
            return False

    def get(self, completion_event_id: str) -> Optional[CompletionEvent]:
        try:
            return self._from_row(self.db.get_completion_event(completion_event_id))
        except Exception as exc:
            logger.warning("completion lookup denied: %s", exc)
            return None

    def claim_next(
        self,
        *,
        origin_session_id: str,
        origin_session_generation: str,
        claimant_id: str,
        lease_seconds: float = 30.0,
    ) -> Optional[CompletionClaim]:
        claim_id = f"completion_claim_{uuid.uuid4().hex}"
        try:
            row = self.db.claim_next_completion_event(
                origin_session_id=origin_session_id,
                origin_session_generation=origin_session_generation,
                claimant_id=claimant_id,
                claim_id=claim_id,
                lease_seconds=lease_seconds,
            )
            event = self._from_row(row)
            return CompletionClaim(claim_id=claim_id, event=event) if event else None
        except Exception as exc:
            logger.warning("completion claim denied: %s", exc)
            return None

    def record_disposition(
        self,
        completion_event_id: str,
        claim_id: str,
        *,
        disposition: str,
        message_id: Optional[str] = None,
    ) -> bool:
        if disposition not in self._DISPOSITIONS:
            return False
        if disposition == "visible" and not str(message_id or "").strip():
            return False
        try:
            return bool(
                self.db.record_completion_disposition(
                    completion_event_id,
                    claim_id,
                    disposition=disposition,
                    message_id=message_id,
                )
            )
        except Exception:
            return False

    def record_cleanup_state(
        self,
        completion_event_id: str,
        cleanup_state: str,
        *,
        error_category: Optional[str] = None,
    ) -> bool:
        try:
            return bool(
                self.db.record_completion_cleanup_state(
                    completion_event_id,
                    cleanup_state,
                    error_category=error_category,
                )
            )
        except Exception:
            return False

    def ack(self, completion_event_id: str, claim_id: str) -> bool:
        try:
            return bool(self.db.acknowledge_completion_event(completion_event_id, claim_id))
        except Exception:
            return False
