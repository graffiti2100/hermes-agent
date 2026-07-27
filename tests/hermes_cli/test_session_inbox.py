from __future__ import annotations

import time

from hermes_cli.session_inbox import (
    build_inbox_completion_prompt,
    claim_inbox_candidate,
    finalize_inbox_delivery,
    find_committed_inbox_message,
    format_inbox_completion,
    inbox_completion_marker,
    list_session_inbox_candidates,
    orphan_deleted_session_inboxes,
)
from hermes_cli.shared_completion import CompletionEnvelope, SharedCompletionManager
from hermes_state import SessionDB


def _enqueue(manager: SharedCompletionManager, *, event_id: str, origin: str) -> None:
    assert manager.enqueue(
        CompletionEnvelope(
            completion_event_id=event_id,
            work_type="async_delegation",
            work_id=f"work-{event_id}",
            terminal_revision=1,
            origin_session_id=origin,
            origin_session_generation=origin,
            spawn_turn_id=f"turn-{origin}",
            goal_id=None,
            epoch_id=None,
            terminal_state="completed",
            outcome_reference={
                "status": "completed",
                "result": {
                    "results": [
                        {
                            "goal": "inspect durable routing",
                            "status": "success",
                            "summary": "durable child result",
                            "required": True,
                        }
                    ]
                },
            },
            created_at=time.time(),
            producer_kind="async_delegation",
            work_class="finite_job",
            owner_scope="session",
            event_kind="terminal",
            definition_id="delegate_task",
            occurrence_id=f"{event_id}:terminal:1",
            delivery_mode="session_inbox",
        )
    )


def test_exact_claim_and_message_commit_before_ack(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "cli")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")

    candidates = list_session_inbox_candidates(manager, current_session_id="origin-1")
    assert [c.event.envelope.completion_event_id for c in candidates] == ["event-1"]

    assert claim_inbox_candidate(
        manager,
        candidates[0],
        current_session_id="wrong-session",
        claimant_id="tui:wrong",
    ) is None

    claim = claim_inbox_candidate(
        manager,
        candidates[0],
        current_session_id="origin-1",
        claimant_id="tui:window-1",
    )
    assert claim is not None
    assert manager.get("event-1").delivery_state == "claimed"

    # A failed/uncommitted agent turn must not disposition or acknowledge.
    assert not finalize_inbox_delivery(
        manager,
        claim,
        committed=False,
        message_id="completion:event-1:tui",
    )
    assert manager.get("event-1").delivery_state == "claimed"

    assert finalize_inbox_delivery(
        manager,
        claim,
        committed=True,
        message_id="completion:event-1:tui",
    )
    delivered = manager.get("event-1")
    assert delivered.delivery_state == "acknowledged"
    assert delivered.user_visible_disposition == "visible"
    assert delivered.message_id == "completion:event-1:tui"
    db.close()


def test_compression_descendant_can_retrieve_exact_origin_event(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "cli")
    db.end_session("origin-1", "compression")
    db.create_session("tip-1", "cli", parent_session_id="origin-1")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")

    candidates = list_session_inbox_candidates(manager, current_session_id="tip-1")
    assert len(candidates) == 1
    assert candidates[0].origin_tip_session_id == "tip-1"

    claim = claim_inbox_candidate(
        manager,
        candidates[0],
        current_session_id="tip-1",
        claimant_id="gateway:telegram:chat-1",
    )
    assert claim is not None
    assert claim.event.envelope.origin_session_id == "origin-1"
    db.close()


def test_restart_scan_uses_durable_truth_and_not_wake_hint_payload(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "telegram")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")

    # No volatile hint is supplied. A fresh manager (simulated restart) finds it.
    restarted = SharedCompletionManager(db)
    candidates = list_session_inbox_candidates(restarted, current_session_id="origin-1")
    assert len(candidates) == 1
    text = format_inbox_completion(candidates[0].event)
    assert "durable child result" in text
    assert "tampered wake hint" not in text
    db.close()


def test_busy_or_ended_session_does_not_claim_until_live_drain(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "cli")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")

    # Merely discovering a pending inbox (busy/ended session behavior) is read-only.
    assert list_session_inbox_candidates(manager, current_session_id="origin-1")
    assert manager.get("event-1").delivery_state == "pending"

    # Reconnect/live drain can claim later.
    candidate = list_session_inbox_candidates(
        manager, current_session_id="origin-1"
    )[0]
    assert claim_inbox_candidate(
        manager,
        candidate,
        current_session_id="origin-1",
        claimant_id="tui:reconnect",
    ) is not None
    db.close()


def test_deleted_origin_is_durably_orphaned_before_ack(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-orphan", origin="deleted-session")

    assert orphan_deleted_session_inboxes(manager, claimant_id="startup-orphan-reaper") == 1
    orphaned = manager.get("event-orphan")
    assert orphaned.delivery_state == "acknowledged"
    assert orphaned.user_visible_disposition == "orphaned"
    db.close()


def test_prompt_marker_and_committed_message_detection_are_deterministic(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "cli")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")
    event = manager.get("event-1")

    marker = inbox_completion_marker(event)
    prompt = build_inbox_completion_prompt(event)
    assert marker in prompt
    assert "durable child result" in prompt
    assert find_committed_inbox_message(
        manager, current_session_id="origin-1", event=event
    ) is None

    db.append_message("origin-1", role="user", content=prompt)
    assert find_committed_inbox_message(
        manager, current_session_id="origin-1", event=event
    ) is None

    assistant_id = db.append_message(
        "origin-1", role="assistant", content="Delivered durable result."
    )
    assert find_committed_inbox_message(
        manager, current_session_id="origin-1", event=event
    ) == str(assistant_id)
    db.close()
