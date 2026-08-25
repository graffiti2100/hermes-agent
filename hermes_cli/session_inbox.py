"""Durable session-inbox delivery helpers for background completions.

The completion ledger is authoritative. Volatile process-registry events are wake
hints only and are never used as outcome payloads here.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import logging
from typing import Optional

from hermes_cli.shared_completion import (
    CompletionClaim,
    CompletionEvent,
    SharedCompletionManager,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class InboxCandidate:
    event: CompletionEvent
    origin_tip_session_id: str


def _compression_tip(manager: SharedCompletionManager, origin_session_id: str) -> str:
    try:
        return str(manager.db.get_compression_tip(origin_session_id) or origin_session_id)
    except Exception:
        return origin_session_id


def list_session_inbox_candidates(
    manager: SharedCompletionManager,
    *,
    current_session_id: str,
    limit: int = 100,
) -> list[InboxCandidate]:
    """Return pending inboxes whose exact origin lineage ends at this live session."""
    if not str(current_session_id or "").strip():
        return []
    candidates: list[InboxCandidate] = []
    for event in manager.list_pending(limit=limit):
        envelope = event.envelope
        if envelope.delivery_mode != "session_inbox":
            continue
        tip = _compression_tip(manager, envelope.origin_session_id)
        if tip == current_session_id:
            candidates.append(
                InboxCandidate(event=event, origin_tip_session_id=tip)
            )
    return candidates


def claim_inbox_candidate(
    manager: SharedCompletionManager,
    candidate: InboxCandidate,
    *,
    current_session_id: str,
    claimant_id: str,
    lease_seconds: float = 300.0,
) -> Optional[CompletionClaim]:
    """Claim only after re-verifying exact origin-to-current lineage."""
    envelope = candidate.event.envelope
    if not str(claimant_id or "").strip():
        return None
    tip = _compression_tip(manager, envelope.origin_session_id)
    if tip != current_session_id or candidate.origin_tip_session_id != current_session_id:
        return None
    return manager.claim_exact(
        completion_event_id=envelope.completion_event_id,
        origin_session_id=envelope.origin_session_id,
        origin_session_generation=envelope.origin_session_generation,
        claimant_id=claimant_id,
        lease_seconds=lease_seconds,
    )


def format_inbox_completion(event: CompletionEvent) -> str:
    """Format from durable outcome truth, never from a volatile wake payload."""
    envelope = event.envelope
    outcome = envelope.outcome_reference
    nested_result = outcome.get("result")
    source = nested_result if isinstance(nested_result, dict) else outcome
    results = source.get("results")
    goals = source.get("goals") or outcome.get("goals") or []
    legacy_event = {
        "type": "async_delegation",
        "delegation_id": outcome.get("delegation_id") or envelope.work_id,
        "status": envelope.terminal_state,
        "is_batch": isinstance(results, list),
        "results": results if isinstance(results, list) else [],
        "goals": goals if isinstance(goals, list) else [],
        "error": source.get("error") or outcome.get("error"),
        "total_duration_seconds": (
            source.get("total_duration_seconds")
            or outcome.get("total_duration_seconds")
        ),
    }
    try:
        from tools.process_registry import format_process_notification

        text = format_process_notification(legacy_event)
        if isinstance(text, str) and text.strip():
            return text
    except Exception:
        logger.debug("Durable inbox formatter fallback", exc_info=True)
    return "[Background work completed]\n" + json.dumps(
        legacy_event["result"], ensure_ascii=False, sort_keys=True
    )


def inbox_completion_marker(event: CompletionEvent) -> str:
    """Stable transcript marker used for restart-safe logical deduplication."""
    event_id = event.envelope.completion_event_id
    return f"[HERMES_SESSION_INBOX:{event_id}]"


def build_inbox_completion_prompt(event: CompletionEvent) -> str:
    """Build the synthetic parent prompt from durable completion truth."""
    return f"{inbox_completion_marker(event)}\n{format_inbox_completion(event)}"


def find_committed_inbox_message(
    manager: SharedCompletionManager,
    *,
    current_session_id: str,
    event: CompletionEvent,
) -> Optional[str]:
    """Return the persisted assistant row after this completion's marker.

    A marker-only user row is not enough: the parent may have crashed before
    producing a user-visible result.  Only a later non-empty assistant row is a
    durable logical application that can safely be dispositioned and acked.
    """
    marker = inbox_completion_marker(event)
    try:
        messages = manager.db.get_messages(current_session_id)
    except Exception:
        return None
    marker_seen = False
    for message in messages:
        role = str(message.get("role") or "")
        content = message.get("content")
        if role == "user" and marker in str(content or ""):
            marker_seen = True
            continue
        if marker_seen and role == "assistant" and str(content or "").strip():
            message_id = message.get("id")
            return str(message_id) if message_id is not None else None
    return None


def finalize_inbox_delivery(
    manager: SharedCompletionManager,
    claim: CompletionClaim,
    *,
    committed: bool,
    message_id: str,
) -> bool:
    """Record visible disposition then ack, but only after message commit."""
    if not committed or not str(message_id or "").strip():
        return False
    event_id = claim.event.envelope.completion_event_id
    if not manager.record_disposition(
        event_id,
        claim.claim_id,
        disposition="visible",
        message_id=message_id,
    ):
        return False
    return manager.ack(event_id, claim.claim_id)


def orphan_deleted_session_inboxes(
    manager: SharedCompletionManager,
    *,
    claimant_id: str,
    limit: int = 100,
) -> int:
    """Durably disposition inboxes whose exact origin session no longer exists."""
    handled = 0
    for event in manager.list_pending(limit=limit):
        envelope = event.envelope
        if envelope.delivery_mode != "session_inbox":
            continue
        try:
            origin_exists = manager.db.get_session(envelope.origin_session_id) is not None
        except Exception:
            continue
        if origin_exists:
            continue
        claim = manager.claim_exact(
            completion_event_id=envelope.completion_event_id,
            origin_session_id=envelope.origin_session_id,
            origin_session_generation=envelope.origin_session_generation,
            claimant_id=claimant_id,
            lease_seconds=60.0,
        )
        if claim is None:
            continue
        if not manager.record_disposition(
            envelope.completion_event_id,
            claim.claim_id,
            disposition="orphaned",
        ):
            continue
        if manager.ack(envelope.completion_event_id, claim.claim_id):
            handled += 1
    return handled
