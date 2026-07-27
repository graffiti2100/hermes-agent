from __future__ import annotations

import threading
import types

import pytest

from tui_gateway import server


class _TodoStore:
    def __init__(self, items):
        self._items = list(items)

    def read(self):
        return [dict(item) for item in self._items]


class _Compressor:
    threshold_tokens = 100

    def __init__(self, decision=True):
        self.decision = decision
        self.calls: list[int] = []

    def should_compress(self, rough_tokens):
        self.calls.append(rough_tokens)
        return self.decision


def _session(*, todos=(), enabled=True, decision=True, history=None):
    compressor = _Compressor(decision)
    agent = types.SimpleNamespace(
        _cached_system_prompt="system prompt",
        _todo_store=_TodoStore(todos),
        compression_enabled=enabled,
        context_compressor=compressor,
        tools=[{"type": "function", "function": {"name": "demo"}}],
    )
    return {
        "agent": agent,
        "history": history
        or [
            {"role": "user", "content": "question"},
            {"role": "assistant", "content": "answer"},
            {"role": "user", "content": "task"},
            {"role": "assistant", "content": "report"},
        ],
        "history_lock": threading.Lock(),
        "history_version": 4,
        "running": True,
        "session_key": "session-key",
    }


@pytest.mark.parametrize("status", ["interrupted", "error"])
def test_eligibility_rejects_abnormal_turn(status):
    session = _session(todos=[{"id": "1", "content": "next", "status": "pending"}])

    eligible, reason, rough = server._should_start_post_turn_compaction(
        session,
        result={"status": status, "final_response": "report"},
        goal_followup=None,
    )

    assert (eligible, reason, rough) == (False, "skip_abnormal_turn", 0)


def test_eligibility_requires_nonempty_final_response():
    session = _session(todos=[{"id": "1", "content": "next", "status": "pending"}])

    assert server._should_start_post_turn_compaction(
        session,
        result={"status": "complete", "final_response": ""},
        goal_followup=None,
    ) == (False, "skip_abnormal_turn", 0)


@pytest.mark.parametrize("todo_status", ["pending", "in_progress"])
def test_active_todo_over_threshold_is_eligible(todo_status):
    session = _session(
        todos=[{"id": "1", "content": "next", "status": todo_status}],
        decision=True,
    )

    eligible, reason, rough = server._should_start_post_turn_compaction(
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup=None,
    )

    assert eligible is True
    assert reason == "eligible_active_todo"
    assert rough > 0
    assert session["agent"].context_compressor.calls == [rough]


def test_goal_followup_is_independent_continuation_signal():
    session = _session(todos=[], decision=True)

    eligible, reason, rough = server._should_start_post_turn_compaction(
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup="continue goal",
    )

    assert eligible is True
    assert reason == "eligible_goal_followup"
    assert rough > 0


def test_completed_or_cancelled_todos_do_not_trigger():
    session = _session(
        todos=[
            {"id": "1", "content": "done", "status": "completed"},
            {"id": "2", "content": "dropped", "status": "cancelled"},
        ]
    )

    assert server._should_start_post_turn_compaction(
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup=None,
    ) == (False, "skip_no_followup", 0)


def test_compression_disabled_is_ineligible():
    session = _session(
        todos=[{"id": "1", "content": "next", "status": "pending"}],
        enabled=False,
    )

    assert server._should_start_post_turn_compaction(
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup=None,
    ) == (False, "skip_compression_disabled", 0)


def test_below_threshold_is_ineligible():
    session = _session(
        todos=[{"id": "1", "content": "next", "status": "pending"}],
        decision=False,
    )

    eligible, reason, rough = server._should_start_post_turn_compaction(
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup=None,
    )

    assert eligible is False
    assert reason == "skip_below_threshold"
    assert rough > 0


def test_estimate_includes_system_prompt_and_tools(monkeypatch):
    session = _session(todos=[{"id": "1", "content": "next", "status": "pending"}])
    captured = {}

    def fake_estimate(history, *, system_prompt, tools):
        captured.update(history=history, system_prompt=system_prompt, tools=tools)
        return 123

    monkeypatch.setattr("agent.model_metadata.estimate_request_tokens_rough", fake_estimate)

    eligible, _, rough = server._should_start_post_turn_compaction(
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup=None,
    )

    assert eligible is True
    assert rough == 123
    assert captured == {
        "history": session["history"],
        "system_prompt": "system prompt",
        "tools": session["agent"].tools,
    }


def test_eligibility_is_side_effect_free():
    session = _session(todos=[{"id": "1", "content": "next", "status": "pending"}])
    before_history = list(session["history"])
    before_todos = session["agent"]._todo_store.read()
    before_key = session["session_key"]

    server._should_start_post_turn_compaction(
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup=None,
    )

    assert session["history"] == before_history
    assert session["agent"]._todo_store.read() == before_todos
    assert session["session_key"] == before_key


def test_maintenance_prompt_queues_without_interrupt_or_steer(monkeypatch):
    calls = {"interrupt": 0, "steer": 0}
    agent = types.SimpleNamespace(
        interrupt=lambda: calls.__setitem__("interrupt", calls["interrupt"] + 1),
        steer=lambda _text: calls.__setitem__("steer", calls["steer"] + 1) or True,
    )
    session = {
        "agent": agent,
        "history": [],
        "history_lock": threading.Lock(),
        "history_version": 0,
        "running": True,
        "post_turn_compacting": True,
        "transport": None,
    }
    server._sessions["sid"] = session
    monkeypatch.setattr(server, "_load_busy_input_mode", lambda: "steer")

    try:
        response = server._methods["prompt.submit"](
            "r1", {"session_id": "sid", "text": "follow up"}
        )
    finally:
        server._sessions.pop("sid", None)

    assert response["result"] == {
        "status": "queued",
        "reason": "post_turn_compaction",
    }
    assert session["queued_prompt"]["text"] == "follow up"
    assert calls == {"interrupt": 0, "steer": 0}


def test_final_message_is_emitted_before_post_turn_compaction(monkeypatch):
    order: list[str] = []

    class _ImmediateThread:
        def __init__(self, target=None, daemon=None):
            self._target = target

        def start(self):
            self._target()

        def is_alive(self):
            return False

    agent = types.SimpleNamespace(
        session_id="session-key",
        clear_interrupt=lambda: None,
        run_conversation=lambda *_args, **_kwargs: {
            "final_response": "final report",
            "messages": [
                {"role": "user", "content": "task"},
                {"role": "assistant", "content": "final report"},
                {"role": "user", "content": "status"},
                {"role": "assistant", "content": "next"},
            ],
        },
    )
    session = {
        "agent": agent,
        "attached_images": [],
        "cols": 80,
        "history": [],
        "history_lock": threading.Lock(),
        "history_version": 0,
        "running": True,
        "session_key": "session-key",
        "show_reasoning": False,
        "tool_progress_mode": "all",
    }

    def fake_emit(event, _sid, _payload=None):
        if event == "message.complete":
            order.append("message.complete")

    def fake_post_turn(_sid, seen_session, **_kwargs):
        assert seen_session["running"] is True
        assert seen_session["post_turn_compacting"] is True
        order.append("compact")

    monkeypatch.setattr(server.threading, "Thread", _ImmediateThread)
    monkeypatch.setattr(server, "_emit", fake_emit)
    monkeypatch.setattr(server, "render_message", lambda *_args: None)
    monkeypatch.setattr(server, "_get_usage", lambda _agent: {})
    monkeypatch.setattr(server, "_sync_session_key_after_compress", lambda *_a, **_k: None)
    monkeypatch.setattr(
        server,
        "_run_post_turn_opportunistic_compaction",
        fake_post_turn,
        raising=False,
    )
    monkeypatch.setattr(server, "_voice_tts_enabled", lambda: False)
    monkeypatch.setattr(server, "_get_db", lambda: None)

    server._run_prompt_submit("rid", "sid", session, "task")

    assert order == ["message.complete", "compact"]
    assert session["running"] is False
    assert session["post_turn_compacting"] is False


def test_post_turn_compaction_syncs_rotation_and_logs_scalars(monkeypatch):
    session = _session(
        todos=[{"id": "1", "content": "next", "status": "pending"}],
        decision=True,
    )
    session["agent"].session_id = "parent"
    session["session_key"] = "parent"
    session["post_turn_compacting"] = True
    events = []
    logs = []

    def fake_compress(seen_session, *, approx_tokens=None, **_kwargs):
        assert seen_session is session
        assert approx_tokens and approx_tokens > 0
        seen_session["agent"].session_id = "child"
        return 3, {"total": 7}

    monkeypatch.setattr(server, "_compress_session_history", fake_compress)
    monkeypatch.setattr(
        server,
        "_sync_session_key_after_compress",
        lambda _sid, seen, **_kwargs: seen.__setitem__("session_key", seen["agent"].session_id),
    )
    monkeypatch.setattr(server, "_status_update", lambda sid, kind, text: events.append((kind, text)))
    monkeypatch.setattr(server.logger, "info", lambda *args: logs.append(args))

    server._run_post_turn_opportunistic_compaction(
        "sid",
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup=None,
    )

    assert session["session_key"] == "child"
    assert events[-1] == ("status", "ready")
    assert logs
    assert all("report" not in repr(entry) for entry in logs)


def test_post_turn_compaction_failure_keeps_parent_and_does_not_raise(monkeypatch):
    session = _session(
        todos=[{"id": "1", "content": "next", "status": "pending"}],
        decision=True,
    )
    session["agent"].session_id = "parent"
    session["session_key"] = "parent"
    original_history = list(session["history"])
    events = []

    monkeypatch.setattr(
        server,
        "_compress_session_history",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("boom")),
    )
    monkeypatch.setattr(server, "_status_update", lambda sid, kind, text: events.append((kind, text)))

    server._run_post_turn_opportunistic_compaction(
        "sid",
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup=None,
    )

    assert session["session_key"] == "parent"
    assert session["history"] == original_history
    assert events[-1] == ("status", "ready")


def test_followup_queues_while_compactor_is_blocked(monkeypatch):
    entered = threading.Event()
    release = threading.Event()
    calls = {"interrupt": 0, "steer": 0}
    session = _session(
        todos=[{"id": "1", "content": "next", "status": "pending"}],
        decision=True,
    )
    session["post_turn_compacting"] = True
    session["transport"] = None
    session["agent"].interrupt = lambda: calls.__setitem__(
        "interrupt", calls["interrupt"] + 1
    )
    session["agent"].steer = lambda _text: calls.__setitem__(
        "steer", calls["steer"] + 1
    ) or True

    def blocking_compress(*_args, **_kwargs):
        entered.set()
        assert release.wait(timeout=2)
        return 1, {}

    monkeypatch.setattr(server, "_compress_session_history", blocking_compress)
    monkeypatch.setattr(server, "_sync_session_key_after_compress", lambda *_a, **_k: None)
    monkeypatch.setattr(server, "_status_update", lambda *_args: None)
    monkeypatch.setattr(server, "_load_busy_input_mode", lambda: "steer")
    server._sessions["sid"] = session

    worker = threading.Thread(
        target=server._run_post_turn_opportunistic_compaction,
        args=("sid", session),
        kwargs={
            "result": {"status": "complete", "final_response": "report"},
            "goal_followup": None,
        },
    )
    worker.start()
    try:
        assert entered.wait(timeout=2)
        response = server._methods["prompt.submit"](
            "r1", {"session_id": "sid", "text": "quick question"}
        )
        assert response["result"]["status"] == "queued"
        assert session["queued_prompt"]["text"] == "quick question"
        assert calls == {"interrupt": 0, "steer": 0}
    finally:
        release.set()
        worker.join(timeout=2)
        server._sessions.pop("sid", None)

    assert not worker.is_alive()


def test_finish_turn_claims_queued_prompt_before_releasing_running():
    session = _session()
    session["post_turn_compacting"] = True
    session["queued_prompt"] = {"text": "first", "transport": "desktop"}
    session["inflight_turn"] = {"assistant": "done"}

    claimed = server._finish_turn_and_claim_queued_prompt(session)

    assert claimed == {"text": "first", "transport": "desktop"}
    assert session["queued_prompt"] is None
    assert session["running"] is True
    assert session["post_turn_compacting"] is True
    assert session["transport"] == "desktop"
    assert session["inflight_turn"] is None


def test_finish_turn_releases_running_when_nothing_is_queued():
    session = _session()
    session["post_turn_compacting"] = True

    assert server._finish_turn_and_claim_queued_prompt(session) is None
    assert session["running"] is False
    assert session["post_turn_compacting"] is False


def test_explicit_close_rejects_while_post_turn_compaction_is_active(monkeypatch):
    session = _session()
    session["post_turn_compacting"] = True
    session["running"] = True
    server._sessions["sid"] = session
    teardown_calls = []
    monkeypatch.setattr(
        server,
        "_close_session_by_id",
        lambda *_args, **_kwargs: teardown_calls.append(True) or True,
    )

    try:
        response = server._methods["session.close"](
            "r-close", {"session_id": "sid"}
        )
    finally:
        server._sessions.pop("sid", None)

    assert response["error"]["code"] == 4009
    assert "compaction" in response["error"]["message"]
    assert teardown_calls == []


def test_session_create_is_independent_of_old_session_compaction(monkeypatch, tmp_path):
    old_session = _session(
        todos=[{"id": "1", "content": "next", "status": "pending"}],
        decision=True,
    )
    old_session["post_turn_compacting"] = True
    server._sessions["old-sid"] = old_session
    monkeypatch.setattr(server, "_start_agent_build", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(server, "_completion_cwd", lambda params=None: str(tmp_path))

    try:
        response = server._methods["session.create"]("r-new", {"cols": 80})
        new_sid = response["result"]["session_id"]
        assert new_sid != "old-sid"
        assert server._sessions["old-sid"] is old_session
        assert old_session["post_turn_compacting"] is True
        assert server._sessions[new_sid]["running"] is False
    finally:
        for sid in list(server._sessions):
            if sid == "old-sid" or sid == locals().get("new_sid"):
                session = server._sessions.pop(sid, None)
                if session is not None:
                    server._teardown_session(session)
