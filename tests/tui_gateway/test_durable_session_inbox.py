from __future__ import annotations

import threading
import time

from hermes_cli.session_inbox import (
    build_inbox_completion_prompt,
    claim_inbox_candidate,
    list_session_inbox_candidates,
)
from hermes_cli.shared_completion import CompletionEnvelope, SharedCompletionManager
from hermes_state import SessionDB
from tui_gateway import server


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
                "kind": "async_delegation_batch",
                "delegation_id": f"work-{event_id}",
                "results": [
                    {
                        "task_index": 0,
                        "goal": "inspect durable routing",
                        "status": "success",
                        "summary": "durable child result",
                        "required": True,
                    }
                ],
                "goals": ["inspect durable routing"],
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


def _session(*, key: str = "origin-1", running: bool = False) -> dict:
    return {
        "agent": object(),
        "history": [],
        "history_lock": threading.Lock(),
        "running": running,
        "session_key": key,
    }


def test_busy_tui_session_leaves_durable_inbox_unclaimed(tmp_path, monkeypatch):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "cli")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")
    monkeypatch.setattr(server, "_get_session_inbox_manager", lambda: manager, raising=False)

    assert server._drain_session_inbox("rid", "sid", _session(running=True)) is False
    assert manager.get("event-1").delivery_state == "pending"
    db.close()


def test_idle_tui_session_claims_exact_inbox_and_dispatches(monkeypatch, tmp_path):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "cli")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")
    monkeypatch.setattr(server, "_get_session_inbox_manager", lambda: manager, raising=False)
    fired = {}
    monkeypatch.setattr(
        server,
        "_run_prompt_submit",
        lambda rid, sid, session, text, *, explicit_user_turn: fired.update(
            rid=rid,
            sid=sid,
            session=session,
            text=text,
            explicit_user_turn=explicit_user_turn,
        ),
    )
    session = _session()

    assert server._drain_session_inbox("rid", "sid", session) is True
    assert fired["rid"] == "rid"
    assert fired["sid"] == "sid"
    assert fired["explicit_user_turn"] is False
    assert "durable child result" in fired["text"]
    assert "[HERMES_SESSION_INBOX:event-1]" in fired["text"]
    assert session["running"] is True
    assert session["_active_session_inbox"]["claim"].event.envelope.completion_event_id == "event-1"
    assert manager.get("event-1").delivery_state == "claimed"
    db.close()


def test_tui_restart_replay_dedupes_committed_completion_without_model_turn(
    monkeypatch, tmp_path
):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "cli")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")
    event = manager.get("event-1")
    db.append_message("origin-1", role="user", content=build_inbox_completion_prompt(event))
    assistant_id = db.append_message(
        "origin-1", role="assistant", content="Already delivered."
    )
    monkeypatch.setattr(server, "_get_session_inbox_manager", lambda: manager, raising=False)
    monkeypatch.setattr(
        server,
        "_run_prompt_submit",
        lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("must dedupe")),
    )
    session = _session()

    assert server._drain_session_inbox("rid", "sid", session) is True
    delivered = manager.get("event-1")
    assert delivered.delivery_state == "acknowledged"
    assert delivered.user_visible_disposition == "visible"
    assert delivered.message_id == str(assistant_id)
    assert session["running"] is False
    db.close()


def test_tui_finalize_requires_persisted_assistant_message(monkeypatch, tmp_path):
    db = SessionDB(tmp_path / "state.db")
    db.create_session("origin-1", "cli")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")
    monkeypatch.setattr(server, "_get_session_inbox_manager", lambda: manager, raising=False)
    candidate = list_session_inbox_candidates(
        manager, current_session_id="origin-1"
    )[0]
    claim = claim_inbox_candidate(
        manager,
        candidate,
        current_session_id="origin-1",
        claimant_id="tui:sid",
    )
    session = _session(running=True)
    session["_active_session_inbox"] = {"claim": claim, "manager": manager}

    assert server._finalize_active_session_inbox(session) is False
    assert manager.get("event-1").delivery_state == "claimed"

    db.append_message(
        "origin-1",
        role="user",
        content=build_inbox_completion_prompt(claim.event),
    )
    assistant_id = db.append_message(
        "origin-1", role="assistant", content="Persisted parent synthesis."
    )
    assert server._finalize_active_session_inbox(session) is True
    delivered = manager.get("event-1")
    assert delivered.delivery_state == "acknowledged"
    assert delivered.message_id == str(assistant_id)
    db.close()
