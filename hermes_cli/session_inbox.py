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


def _format_item(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    except (TypeError, ValueError):
        return str(value).strip()


def _append_non_empty_section(
    lines: list[str], label: str, values: object
) -> None:
    items = values if isinstance(values, (list, tuple)) else [values]
    rendered = [text for value in items if (text := _format_item(value))]
    if not rendered:
        return
    lines.append(f"{label}:")
    lines.extend(f"- {text}" for text in rendered)


def _format_core_execution_terminal(event: CompletionEvent) -> str:
    envelope = event.envelope
    reference = envelope.outcome_reference
    outcome = reference.get("outcome")
    if not isinstance(outcome, dict):
        outcome = {}

    execution_id = _format_item(reference.get("execution_id")) or envelope.work_id
    execution_class = _format_item(reference.get("execution_class"))
    terminal_state = (
        _format_item(outcome.get("terminal_state")) or envelope.terminal_state
    )
    heading_state = terminal_state.replace("_", " ").upper()
    summary = _format_item(outcome.get("summary"))
    lines = [
        f"[CORE EXECUTION {heading_state} — {execution_id}]",
    ]
    if execution_class:
        lines.append(f"Execution class: {execution_class}")
    lines.append(f"Terminal state: {terminal_state}")
    lines.extend(["Summary:", summary or "(none provided)"])

    for key, label in (
        ("verification", "Verification"),
        ("blockers", "Blockers"),
        ("limitations", "Limitations"),
        ("decisions", "Decisions"),
        ("artifact_handles", "Artifact handles"),
    ):
        _append_non_empty_section(lines, label, outcome.get(key))
    return "\n".join(lines)


def _is_async_delegation_completion(event: CompletionEvent) -> bool:
    envelope = event.envelope
    kind = str(envelope.outcome_reference.get("kind") or "")
    return (
        envelope.work_type == "async_delegation"
        or envelope.producer_kind == "async_delegation"
        or kind in {"async_delegation", "async_delegation_batch"}
    )


def _format_async_delegation_completion(event: CompletionEvent) -> str:
    envelope = event.envelope
    outcome = envelope.outcome_reference
    nested_result = outcome.get("result")
    source = nested_result if isinstance(nested_result, dict) else outcome
    results = source.get("results")
    goals = source.get("goals") or outcome.get("goals")
    is_batch = (
        outcome.get("kind") == "async_delegation_batch"
        or outcome.get("is_batch") is True
        or isinstance(results, list)
    )
    legacy_event = {
        "type": "async_delegation",
        "delegation_id": outcome.get("delegation_id") or envelope.work_id,
        "status": source.get("status") or outcome.get("status") or envelope.terminal_state,
        "is_batch": is_batch,
        "goal": source.get("goal") or outcome.get("goal"),
        "context": source.get("context") or outcome.get("context"),
        "toolsets": source.get("toolsets") or outcome.get("toolsets"),
        "role": source.get("role") or outcome.get("role"),
        "model": source.get("model") or outcome.get("model"),
        "summary": source.get("summary") or outcome.get("summary"),
        "error": source.get("error") or outcome.get("error"),
        "api_calls": source.get("api_calls") or outcome.get("api_calls") or 0,
        "duration_seconds": (
            source.get("duration_seconds") or outcome.get("duration_seconds")
        ),
        "total_duration_seconds": (
            source.get("total_duration_seconds")
            or outcome.get("total_duration_seconds")
        ),
        "dispatched_at": source.get("dispatched_at") or outcome.get("dispatched_at"),
        "completed_at": source.get("completed_at") or outcome.get("completed_at"),
    }
    if isinstance(results, list):
        legacy_event["results"] = results
    if isinstance(goals, list):
        legacy_event["goals"] = goals
    try:
        from tools.process_registry import format_process_notification

        text = format_process_notification(legacy_event)
        if isinstance(text, str) and text.strip():
            return text
    except Exception:
        logger.debug("Durable inbox formatter fallback", exc_info=True)
    return "[Background work completed]\n" + json.dumps(
        outcome, ensure_ascii=False, sort_keys=True
    )


def _format_generic_completion(event: CompletionEvent) -> str:
    envelope = event.envelope
    return (
        f"[BACKGROUND WORK {envelope.terminal_state.upper()} — {envelope.work_id}]\n"
        + json.dumps(envelope.outcome_reference, ensure_ascii=False, sort_keys=True)
    )


def format_inbox_completion(event: CompletionEvent) -> str:
    """Format from durable outcome truth, never from a volatile wake payload."""
    kind = event.envelope.outcome_reference.get("kind")
    if kind == "core_execution_terminal":
        return _format_core_execution_terminal(event)
    if _is_async_delegation_completion(event):
        return _format_async_delegation_completion(event)
    return _format_generic_completion(event)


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
