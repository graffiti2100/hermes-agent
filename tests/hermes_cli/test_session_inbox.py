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


def _enqueue_core(
    manager: SharedCompletionManager,
    *,
    event_id: str,
    origin: str,
    terminal_state: str = "completed",
    include_structured_fields: bool = True,
) -> None:
    outcome = {
        "terminal_state": terminal_state,
        "summary": f"{terminal_state} durable Core result",
    }
    if include_structured_fields:
        outcome.update(
            {
                "verification": ["focused tests passed"],
                "blockers": (
                    ["blocked by operator"] if terminal_state == "failed" else []
                ),
                "limitations": ["synthetic workload"],
                "decisions": ["keep delivery durable"],
                "artifact_handles": ["artifact://result/1"],
            }
        )
    assert manager.enqueue(
        CompletionEnvelope(
            completion_event_id=event_id,
            work_type="core_execution",
            work_id=f"core-{event_id}",
            terminal_revision=1,
            origin_session_id=origin,
            origin_session_generation=f"generation-{origin}",
            spawn_turn_id=f"request-{event_id}",
            goal_id=None,
            epoch_id="7",
            terminal_state=terminal_state,
            outcome_reference={
                "schema_version": 1,
                "kind": "core_execution_terminal",
                "execution_id": f"core-{event_id}",
                "execution_class": "managed_root",
                "request_id": f"request-{event_id}",
                "terminal_key": {"execution_id": f"core-{event_id}"},
                "outcome": outcome,
            },
            created_at=time.time(),
            producer_kind="core_runtime",
            work_class="finite_job",
            owner_scope="session",
            event_kind="terminal",
            definition_id="core_execution",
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


def test_core_completion_uses_structured_formatter_with_all_non_empty_fields(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "cli")
    manager = SharedCompletionManager(db)
    _enqueue_core(manager, event_id="core-event-1", origin="origin-1")

    event = list_session_inbox_candidates(
        manager, current_session_id="origin-1"
    )[0].event
    text = format_inbox_completion(event)

    assert "CORE EXECUTION COMPLETED" in text
    assert "core-core-event-1" in text
    assert "Execution class: managed_root" in text
    assert "Terminal state: completed" in text
    assert "completed durable Core result" in text
    assert "Verification:\n- focused tests passed" in text
    assert "Limitations:\n- synthetic workload" in text
    assert "Decisions:\n- keep delivery durable" in text
    assert "Artifact handles:\n- artifact://result/1" in text
    assert "Blockers:" not in text
    assert "0 subagent(s)" not in text
    assert "ASYNC DELEGATION" not in text
    db.close()


def test_failed_core_completion_surfaces_failure_summary_and_blockers(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "cli")
    manager = SharedCompletionManager(db)
    _enqueue_core(
        manager,
        event_id="core-event-failed",
        origin="origin-1",
        terminal_state="failed",
    )

    event = manager.get("core-event-failed")
    text = format_inbox_completion(event)

    assert "CORE EXECUTION FAILED" in text
    assert "Terminal state: failed" in text
    assert "failed durable Core result" in text
    assert "Blockers:\n- blocked by operator" in text
    assert "0 subagent(s)" not in text
    assert "ASYNC DELEGATION" not in text
    db.close()


def test_core_completion_omits_absent_structured_fields(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "cli")
    manager = SharedCompletionManager(db)
    _enqueue_core(
        manager,
        event_id="core-event-minimal",
        origin="origin-1",
        include_structured_fields=False,
    )

    text = format_inbox_completion(manager.get("core-event-minimal"))

    assert "completed durable Core result" in text
    assert "Verification:" not in text
    assert "Blockers:" not in text
    assert "Limitations:" not in text
    assert "Decisions:" not in text
    assert "Artifact handles:" not in text
    assert "null" not in text
    db.close()


def test_legacy_single_delegation_does_not_gain_an_empty_results_batch(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "cli")
    manager = SharedCompletionManager(db)
    assert manager.enqueue(
        CompletionEnvelope(
            completion_event_id="legacy-single",
            work_type="async_delegation",
            work_id="delegation-single",
            terminal_revision=1,
            origin_session_id="origin-1",
            origin_session_generation="origin-1",
            spawn_turn_id="turn-origin-1",
            goal_id=None,
            epoch_id=None,
            terminal_state="completed",
            outcome_reference={
                "kind": "async_delegation",
                "delegation_id": "delegation-single",
                "goal": "inspect one result",
                "summary": "single durable result",
                "status": "completed",
            },
            created_at=time.time(),
            producer_kind="async_delegation",
            work_class="finite_job",
            owner_scope="session",
            event_kind="terminal",
            definition_id="delegate_task",
            occurrence_id="legacy-single:terminal:1",
            delivery_mode="session_inbox",
        )
    )

    text = format_inbox_completion(manager.get("legacy-single"))

    assert "ASYNC DELEGATION COMPLETE" in text
    assert "single durable result" in text
    assert "0 subagent(s)" not in text
    assert "BATCH COMPLETE" not in text
    db.close()


def test_genuine_empty_legacy_batch_remains_explicitly_a_batch(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "cli")
    manager = SharedCompletionManager(db)
    assert manager.enqueue(
        CompletionEnvelope(
            completion_event_id="legacy-empty-batch",
            work_type="async_delegation",
            work_id="delegation-empty-batch",
            terminal_revision=1,
            origin_session_id="origin-1",
            origin_session_generation="origin-1",
            spawn_turn_id="turn-origin-1",
            goal_id=None,
            epoch_id=None,
            terminal_state="completed",
            outcome_reference={
                "kind": "async_delegation_batch",
                "delegation_id": "delegation-empty-batch",
                "results": [],
                "goals": [],
                "total_duration_seconds": 0,
            },
            created_at=time.time(),
            producer_kind="async_delegation",
            work_class="finite_job",
            owner_scope="session",
            event_kind="terminal",
            definition_id="delegate_task",
            occurrence_id="legacy-empty-batch:terminal:1",
            delivery_mode="session_inbox",
        )
    )

    text = format_inbox_completion(manager.get("legacy-empty-batch"))

    assert "ASYNC DELEGATION BATCH COMPLETE" in text
    assert "0 subagent(s)" in text
    db.close()


def test_legacy_formatter_failure_falls_back_to_durable_payload(
    tmp_path, monkeypatch
):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "cli")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-formatter-failure", origin="origin-1")

    def fail_formatter(_event):
        raise RuntimeError("formatter unavailable")

    monkeypatch.setattr(
        "tools.process_registry.format_process_notification", fail_formatter
    )
    text = format_inbox_completion(manager.get("event-formatter-failure"))

    assert "Background work completed" in text
    assert "durable child result" in text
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
