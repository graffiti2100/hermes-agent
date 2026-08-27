from __future__ import annotations

import threading
import types
from unittest.mock import patch

import pytest

from agent.agent_init import _resolve_post_turn_compression_threshold
from agent.context_compressor import ContextCompressor
from hermes_cli.config import DEFAULT_CONFIG
from hermes_state import SessionDB
from run_agent import AIAgent
from tui_gateway import server


class _TodoStore:
    def __init__(self, items):
        self._items = list(items)

    def read(self):
        return [dict(item) for item in self._items]


class _Compressor:
    threshold_tokens = 1

    def __init__(self, decision=True):
        self.decision = decision
        self.calls: list[int] = []

    def should_compress(self, rough_tokens):
        self.calls.append(rough_tokens)
        return self.decision


class _ThresholdAwareCompressor:
    context_length = 372_000
    threshold_percent = 0.85
    threshold_tokens = 316_200
    max_tokens = None

    def __init__(self, *, blocked: bool = False):
        self.blocked = blocked
        self.calls: list[int] = []

    def threshold_tokens_for_percent(self, threshold_percent: float) -> int:
        return int(self.context_length * threshold_percent)

    def should_compress(self, rough_tokens: int) -> bool:
        self.calls.append(rough_tokens)
        return rough_tokens >= self.threshold_tokens and not self.blocked


def _threshold_session(*, post_turn_threshold=0.75, blocked=False):
    session = _session(
        todos=[{"id": "1", "content": "next", "status": "pending"}],
    )
    compressor = _ThresholdAwareCompressor(blocked=blocked)
    session["agent"].context_compressor = compressor
    if post_turn_threshold is not None:
        session["agent"].post_turn_compression_threshold_percent = post_turn_threshold
    return session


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


@pytest.mark.parametrize(
    ("rough_tokens", "expected_eligible"),
    [
        (290_968, True),
        (292_381, True),
        (296_640, True),
        (258_524, False),
    ],
)
def test_configured_post_turn_threshold_replays_observed_cases(
    monkeypatch, rough_tokens, expected_eligible
):
    session = _threshold_session(post_turn_threshold=0.75)
    monkeypatch.setattr(
        "agent.model_metadata.estimate_request_tokens_rough",
        lambda *_args, **_kwargs: rough_tokens,
    )

    eligible, reason, rough = server._should_start_post_turn_compaction(
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup=None,
    )

    assert eligible is expected_eligible
    assert rough == rough_tokens
    assert session["agent"].context_compressor.threshold_tokens == 316_200
    if expected_eligible:
        assert reason == "eligible_active_todo"
        # The canonical 85% gate is probed at its own threshold so cooldown and
        # anti-thrashing remain authoritative without lowering Pre-API policy.
        assert session["agent"].context_compressor.calls == [316_200]
    else:
        assert reason == "skip_below_threshold"
        assert session["agent"].context_compressor.calls == []


def test_provider_real_fit_defers_schema_heavy_post_turn_recompression(monkeypatch):
    """Replay: provider saw 123K while the rough estimator remained near 279K."""
    session = _threshold_session(post_turn_threshold=0.75)
    compressor = session["agent"].context_compressor
    compressor.last_real_prompt_tokens = 123_000
    compressor.last_rough_tokens_when_real_prompt_fit = 288_089
    compressor.last_compression_rough_tokens = 288_089
    compressor.should_defer_preflight_to_real_usage = (
        lambda rough, *, threshold_tokens=None: (
            rough >= int(threshold_tokens or compressor.threshold_tokens)
            and compressor.last_real_prompt_tokens < int(
                threshold_tokens or compressor.threshold_tokens
            )
            and rough - compressor.last_rough_tokens_when_real_prompt_fit
            <= max(4096, int((threshold_tokens or compressor.threshold_tokens) * 0.05))
        )
    )
    monkeypatch.setattr(
        "agent.model_metadata.estimate_request_tokens_rough",
        lambda *_args, **_kwargs: 279_717,
    )

    eligible, reason, rough = server._should_start_post_turn_compaction(
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup=None,
    )

    assert (eligible, reason, rough) == (
        False,
        "skip_provider_real_fit",
        279_717,
    )
    assert compressor.calls == []


def test_provider_real_defer_yields_to_material_rough_growth(monkeypatch):
    session = _threshold_session(post_turn_threshold=0.75)
    compressor = session["agent"].context_compressor
    compressor.last_real_prompt_tokens = 123_000
    compressor.last_rough_tokens_when_real_prompt_fit = 280_000
    compressor.last_compression_rough_tokens = 280_000
    compressor.should_defer_preflight_to_real_usage = (
        lambda rough, *, threshold_tokens=None: False
    )
    monkeypatch.setattr(
        "agent.model_metadata.estimate_request_tokens_rough",
        lambda *_args, **_kwargs: 310_000,
    )

    eligible, reason, rough = server._should_start_post_turn_compaction(
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup=None,
    )

    assert (eligible, reason, rough) == (True, "eligible_active_todo", 310_000)


@pytest.mark.parametrize("rough_tokens", [282_927, 278_442, 279_717, 275_012])
def test_incident_replay_does_not_repeat_post_turn_compaction(
    monkeypatch,
    rough_tokens,
):
    session = _threshold_session(post_turn_threshold=0.75)
    compressor = session["agent"].context_compressor
    compressor.last_real_prompt_tokens = 123_000
    compressor.last_rough_tokens_when_real_prompt_fit = 282_927
    compressor.last_compression_rough_tokens = 282_927
    compressor.should_defer_preflight_to_real_usage = (
        lambda rough, *, threshold_tokens=None: (
            rough >= int(threshold_tokens or compressor.threshold_tokens)
            and compressor.last_real_prompt_tokens
            < int(threshold_tokens or compressor.threshold_tokens)
            and max(0, rough - compressor.last_rough_tokens_when_real_prompt_fit)
            <= max(
                4096,
                int((threshold_tokens or compressor.threshold_tokens) * 0.05),
            )
        )
    )
    monkeypatch.setattr(
        "agent.model_metadata.estimate_request_tokens_rough",
        lambda *_args, **_kwargs: rough_tokens,
    )

    eligible, reason, rough = server._should_start_post_turn_compaction(
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup=None,
    )

    assert eligible is False
    assert rough == rough_tokens
    assert reason in {"skip_provider_real_fit", "skip_below_threshold"}
    assert compressor.calls == []


def test_missing_post_turn_setting_falls_back_to_main_threshold(monkeypatch):
    session = _threshold_session(post_turn_threshold=None)
    monkeypatch.setattr(
        "agent.model_metadata.estimate_request_tokens_rough",
        lambda *_args, **_kwargs: 290_968,
    )

    eligible, reason, rough = server._should_start_post_turn_compaction(
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup=None,
    )

    assert (eligible, reason, rough) == (False, "skip_below_threshold", 290_968)
    assert session["agent"].context_compressor.calls == []


def test_post_turn_threshold_does_not_bypass_compression_block(monkeypatch):
    session = _threshold_session(post_turn_threshold=0.75, blocked=True)
    monkeypatch.setattr(
        "agent.model_metadata.estimate_request_tokens_rough",
        lambda *_args, **_kwargs: 290_968,
    )

    eligible, reason, rough = server._should_start_post_turn_compaction(
        session,
        result={"status": "complete", "final_response": "report"},
        goal_followup=None,
    )

    assert (eligible, reason, rough) == (False, "skip_below_threshold", 290_968)
    assert session["agent"].context_compressor.calls == [316_200]


@pytest.mark.parametrize(
    ("compression_config", "expected"),
    [
        ({}, 0.85),
        ({"post_turn_threshold": None}, 0.85),
        ({"post_turn_threshold": 0.75}, 0.75),
        ({"post_turn_threshold": 0.90}, 0.85),
        ({"post_turn_threshold": "invalid"}, 0.85),
        ({"post_turn_threshold": float("nan")}, 0.85),
        ({"post_turn_threshold": 0}, 0.85),
    ],
)
def test_post_turn_threshold_resolution(compression_config, expected):
    assert _resolve_post_turn_compression_threshold(
        compression_config,
        pre_api_threshold=0.85,
    ) == expected


def test_default_config_preserves_missing_setting_fallback():
    assert DEFAULT_CONFIG["compression"]["post_turn_threshold"] is None


@pytest.mark.parametrize(
    ("post_turn_threshold", "expected"),
    [(None, None), (0.75, 0.75)],
)
def test_agent_init_wires_post_turn_threshold(
    monkeypatch,
    tmp_path,
    post_turn_threshold,
    expected,
):
    from hermes_cli import config as config_mod

    compression = {
        "enabled": True,
        "threshold": 0.85,
        "target_ratio": 0.20,
        "protect_first_n": 3,
        "protect_last_n": 20,
    }
    if post_turn_threshold is not None:
        compression["post_turn_threshold"] = post_turn_threshold
    monkeypatch.setattr(
        config_mod,
        "load_config",
        lambda: {
            "compression": compression,
            "prompt_caching": {"cache_ttl": "5m"},
            "sessions": {},
            "bedrock": {},
        },
    )

    agent = AIAgent(
        base_url="https://chatgpt.com/backend-api/codex",
        api_key="test-key",
        provider="openai-codex",
        model="gpt-5.6-sol",
        enabled_toolsets=[],
        disabled_toolsets=[],
        quiet_mode=True,
        skip_memory=True,
        session_db=SessionDB(db_path=tmp_path / "state.db"),
        session_id="post-turn-threshold-test",
    )

    assert agent.post_turn_compression_threshold_percent == expected
    compressor = agent.context_compressor
    assert compressor.threshold_tokens == int(compressor.context_length * 0.85)
    effective_post_turn_tokens = server._effective_post_turn_threshold_tokens(
        agent,
        compressor,
    )
    expected_ratio = 0.85 if expected is None else expected
    assert effective_post_turn_tokens == int(
        compressor.context_length * expected_ratio
    )


def test_builtin_compressor_resolves_post_turn_tokens_without_mutating_main():
    with patch(
        "agent.context_compressor.get_model_context_length",
        return_value=372_000,
    ):
        compressor = ContextCompressor(
            model="test/model",
            threshold_percent=0.85,
            quiet_mode=True,
        )

    assert compressor.threshold_tokens == 316_200
    assert compressor.threshold_tokens_for_percent(0.75) == 279_000
    assert compressor.threshold_tokens == 316_200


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

    server._run_prompt_submit(
        "rid",
        "sid",
        session,
        "task",
        explicit_user_turn=True,
    )

    assert order == ["message.complete", "compact"]
    assert session["running"] is False
    assert session["post_turn_compacting"] is False


def test_post_turn_compaction_syncs_rotation_and_logs_scalars(monkeypatch):
    session = _threshold_session(post_turn_threshold=0.75)
    session["agent"].session_id = "parent"
    session["session_key"] = "parent"
    session["post_turn_compacting"] = True
    events = []
    logs = []

    monkeypatch.setattr(
        "agent.model_metadata.estimate_request_tokens_rough",
        lambda *_args, **_kwargs: 290_968,
    )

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
    rendered_logs = " ".join(repr(entry) for entry in logs)
    assert "post_turn_threshold_tokens=%s" in rendered_logs
    assert "pre_api_threshold_tokens=%s" in rendered_logs
    assert "279000" in rendered_logs
    assert "316200" in rendered_logs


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
