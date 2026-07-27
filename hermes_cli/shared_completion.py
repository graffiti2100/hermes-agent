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
    producer_kind: str = "legacy"
    work_class: str = "finite_job"
    owner_scope: str = "session"
    event_kind: str = "terminal"
    definition_id: Optional[str] = None
    occurrence_id: Optional[str] = None
    delivery_mode: str = "session_inbox"
    delivery_targets: tuple[str, ...] = ()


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
    _WORK_CLASSES = {
        "finite_job", "recurring_run", "service_lifecycle",
        "watcher_result", "maintenance_job",
    }
    _OWNER_SCOPES = {"session", "system", "external"}
    _EVENT_KINDS = {"terminal", "lifecycle", "occurrence"}
    _DELIVERY_MODES = {
        "session_inbox", "configured_channel", "fanout",
        "local_only", "reconnect_retrieval",
    }
    _EXPECTED_EVENT_KIND = {
        "finite_job": "terminal",
        "recurring_run": "terminal",
        "service_lifecycle": "lifecycle",
        "watcher_result": "occurrence",
        "maintenance_job": "terminal",
    }

    def __init__(self, db: Any):
        self.db = db

    @staticmethod
    def _canonical_payload(envelope: CompletionEnvelope) -> dict[str, Any]:
        return {
            "completion_event_id": envelope.completion_event_id,
            "work_type": envelope.work_type,
            "work_id": envelope.work_id,
            "producer_kind": envelope.producer_kind,
            "work_class": envelope.work_class,
            "owner_scope": envelope.owner_scope,
            "event_kind": envelope.event_kind,
            "definition_id": envelope.definition_id,
            "occurrence_id": envelope.occurrence_id,
            "delivery_mode": envelope.delivery_mode,
            "delivery_targets": list(envelope.delivery_targets),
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
            envelope.producer_kind,
            envelope.terminal_state,
        )
        if any(not isinstance(value, str) or not value.strip() for value in required):
            return None
        if envelope.work_class not in cls._WORK_CLASSES:
            return None
        if envelope.owner_scope not in cls._OWNER_SCOPES:
            return None
        if envelope.event_kind not in cls._EVENT_KINDS:
            return None
        if envelope.delivery_mode not in cls._DELIVERY_MODES:
            return None
        if cls._EXPECTED_EVENT_KIND[envelope.work_class] != envelope.event_kind:
            return None
        if not isinstance(envelope.delivery_targets, tuple) or any(
            not isinstance(target, str) or not target.strip()
            for target in envelope.delivery_targets
        ):
            return None
        if len(set(envelope.delivery_targets)) != len(envelope.delivery_targets):
            return None
        origin_fields = (
            envelope.origin_session_id,
            envelope.origin_session_generation,
            envelope.spawn_turn_id,
        )
        if envelope.owner_scope == "session" or envelope.delivery_mode == "session_inbox":
            if any(not isinstance(value, str) or not value.strip() for value in origin_fields):
                return None
        elif any(origin_fields) and any(
            not isinstance(value, str) or not value.strip() for value in origin_fields
        ):
            return None
        if envelope.work_class != "finite_job" and (
            not str(envelope.definition_id or "").strip()
            or not str(envelope.occurrence_id or "").strip()
        ):
            return None
        target_count = len(envelope.delivery_targets)
        if envelope.delivery_mode in {"session_inbox", "local_only"} and target_count:
            return None
        if envelope.delivery_mode in {"configured_channel", "reconnect_retrieval"} and target_count != 1:
            return None
        if envelope.delivery_mode == "fanout" and target_count < 2:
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
            "producer_kind": envelope.producer_kind,
            "work_class": envelope.work_class,
            "owner_scope": envelope.owner_scope,
            "event_kind": envelope.event_kind,
            "definition_id": envelope.definition_id,
            "occurrence_id": envelope.occurrence_id,
            "delivery_mode": envelope.delivery_mode,
            "delivery_targets_json": json.dumps(
                list(envelope.delivery_targets),
                separators=(",", ":"),
                ensure_ascii=False,
            ),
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
            producer_kind=row.get("producer_kind") or "legacy",
            work_class=row.get("work_class") or "finite_job",
            owner_scope=row.get("owner_scope") or "session",
            event_kind=row.get("event_kind") or "terminal",
            definition_id=row.get("definition_id"),
            occurrence_id=row.get("occurrence_id"),
            delivery_mode=row.get("delivery_mode") or "session_inbox",
            delivery_targets=tuple(json.loads(row.get("delivery_targets_json") or "[]")),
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

    def list_pending(self, *, limit: int = 100) -> list[CompletionEvent]:
        try:
            rows = self.db.list_pending_completion_events(limit=limit)
            return [event for row in rows if (event := self._from_row(row)) is not None]
        except Exception as exc:
            logger.warning("completion pending-list denied: %s", exc)
            return []

    def claim_exact(
        self,
        *,
        completion_event_id: str,
        origin_session_id: str,
        origin_session_generation: str,
        claimant_id: str,
        lease_seconds: float = 300.0,
    ) -> Optional[CompletionClaim]:
        claim_id = f"completion_claim_{uuid.uuid4().hex}"
        try:
            row = self.db.claim_completion_event(
                completion_event_id=completion_event_id,
                origin_session_id=origin_session_id,
                origin_session_generation=origin_session_generation,
                claimant_id=claimant_id,
                claim_id=claim_id,
                lease_seconds=lease_seconds,
            )
            event = self._from_row(row)
            return CompletionClaim(claim_id=claim_id, event=event) if event else None
        except Exception as exc:
            logger.warning("completion exact-claim denied: %s", exc)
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
