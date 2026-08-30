"""Terminal-only executor settlement contracts."""

from __future__ import annotations

import contextvars
import json
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from agent.tool_executor import (
    ToolTurnHalt,
    _execute_single_terminal_with_settlement,
)
from hermes_state import SessionDB
from agent.terminal_settlement import TerminalExecutionBlocked
from run_agent import AIAgent


def _tool_defs() -> list[dict]:
    return [{
        "type": "function",
        "function": {
            "name": "terminal",
            "description": "terminal",
            "parameters": {"type": "object", "properties": {}},
        },
    }]


def _make_agent(tmp_path: Path) -> AIAgent:
    hermes_home = tmp_path / "hermes-home"
    (hermes_home / "logs").mkdir(parents=True)
    with (
        patch("run_agent.get_tool_definitions", return_value=_tool_defs()),
        patch("run_agent.check_toolset_requirements", return_value={}),
        patch("run_agent.OpenAI"),
        patch("run_agent._hermes_home", hermes_home),
        patch("agent.model_metadata.fetch_model_metadata", return_value={}),
    ):
        agent = AIAgent(
            api_key="test-key",
            base_url="https://example.invalid/v1",
            quiet_mode=True,
            skip_context_files=True,
            skip_memory=True,
        )
    agent.client = MagicMock()
    agent._cached_system_prompt = "You are helpful."
    agent._use_prompt_caching = False
    agent.tool_delay = 0
    agent.compression_enabled = False
    agent.save_trajectories = False
    agent.session_id = "settlement-session"
    return agent


def _tool_call(arguments: dict, call_id: str = "terminal-call"):
    return SimpleNamespace(
        id=call_id,
        type="function",
        function=SimpleNamespace(
            name="terminal",
            arguments=json.dumps(arguments),
        ),
    )


def _assistant_message(arguments: dict, call_id: str = "terminal-call"):
    return SimpleNamespace(content="", tool_calls=[_tool_call(arguments, call_id)])


def _helper_agent() -> SimpleNamespace:
    return SimpleNamespace(
        _tool_worker_threads=set(),
        _tool_worker_threads_lock=threading.Lock(),
        _touch_activity=lambda *_args, **_kwargs: None,
        session_id="settlement-session",
        valid_tool_names={"terminal"},
        enabled_toolsets=None,
        disabled_toolsets=None,
        _current_turn_id="turn-1",
        _current_api_request_id="api-1",
    )


def _run_helper(result_factory, *, timeout: float = 0.02):
    agent = _helper_agent()
    with (
        patch("run_agent.handle_function_call", side_effect=result_factory),
        patch("tools.terminal_tool.resolve_terminal_timeout_seconds", return_value=timeout),
        patch("tools.terminal_tool.finalize_terminal_verification_result", side_effect=lambda value, **_: value),
        patch("model_tools.apply_deferred_tool_result_effects", side_effect=lambda **kw: kw["result"]),
        patch("agent.tool_executor._TERMINAL_SETTLEMENT_ALLOWANCE_S", 0.03),
    ):
        return _execute_single_terminal_with_settlement(
            agent,
            function_args={"command": "fixture", "timeout": timeout},
            effective_task_id="task-1",
            tool_call_id="terminal-call",
            middleware_trace=[],
        )


def test_backend_never_returns_settles_outcome_unknown_once():
    release = threading.Event()
    effects: list[str] = []
    agent = _helper_agent()

    def backend(*_args, **_kwargs):
        release.wait(timeout=2)
        return json.dumps({"exit_code": 0, "cleanup_confirmed": True})

    with (
        patch("run_agent.handle_function_call", side_effect=backend),
        patch("tools.terminal_tool.resolve_terminal_timeout_seconds", return_value=0.02),
        patch(
            "tools.terminal_tool.finalize_terminal_verification_result",
            side_effect=lambda value, **_: effects.append("verification") or value,
        ),
        patch(
            "model_tools.apply_deferred_tool_result_effects",
            side_effect=lambda **kw: effects.append("hooks") or kw["result"],
        ),
        patch("agent.tool_executor._TERMINAL_SETTLEMENT_ALLOWANCE_S", 0.03),
    ):
        result, _duration, halt = _execute_single_terminal_with_settlement(
            agent,
            function_args={"command": "fixture", "timeout": 0.02},
            effective_task_id="task-1",
            tool_call_id="terminal-call",
            middleware_trace=[],
        )
        assert json.loads(result)["status"] == "outcome_unknown"
        assert halt == ToolTurnHalt(
            reason="terminal_outcome_unknown",
            message="Terminal outcome is unknown; automatic continuation was stopped.",
        )
        assert effects == ["verification", "hooks"]
        release.set()
        deadline = time.monotonic() + 1
        while agent._tool_worker_threads and time.monotonic() < deadline:
            time.sleep(0.01)
        assert effects == ["verification", "hooks"]


def test_boundary_completion_has_one_winner():
    for _ in range(20):
        result, _duration, halt = _run_helper(
            lambda *_args, **_kwargs: json.dumps({
                "exit_code": 0,
                "process_status": "completed",
                "cleanup_confirmed": True,
            }),
        )
        assert json.loads(result)["exit_code"] == 0
        assert halt is None


def test_backend_confirmed_124_is_distinct_from_cleanup_unknown():
    confirmed, _duration, confirmed_halt = _run_helper(
        lambda *_args, **_kwargs: json.dumps({
            "exit_code": 124,
            "process_status": "timed_out",
            "cleanup_confirmed": True,
        })
    )
    unknown, _duration, unknown_halt = _run_helper(
        lambda *_args, **_kwargs: json.dumps({
            "exit_code": 124,
            "process_status": "timed_out",
            "cleanup_confirmed": False,
        })
    )

    assert json.loads(confirmed)["exit_code"] == 124
    assert confirmed_halt is None
    assert json.loads(unknown)["status"] == "outcome_unknown"
    assert unknown_halt is not None


def test_terminal_worker_receives_copied_context():
    marker = contextvars.ContextVar("terminal_settlement_context", default="missing")
    marker.set("session-context")
    observed: list[str] = []

    def backend(*_args, **_kwargs):
        observed.append(marker.get())
        return json.dumps({"exit_code": 0, "cleanup_confirmed": True})

    _run_helper(backend)
    assert observed == ["session-context"]


def test_terminal_output_hook_is_deferred_to_executor_winner(tmp_path):
    import tools.terminal_tool as terminal_module

    observed: list[str] = []

    def hook(name, **_kwargs):
        if name == "transform_terminal_output":
            observed.append(name)
            return ["winner-output"]
        return []

    try:
        with (
            patch("hermes_cli.plugins.invoke_hook", side_effect=hook),
            patch("tools.terminal_tool._record_terminal_verification"),
            terminal_module.defer_terminal_verification(),
        ):
            raw = terminal_module.terminal_tool(
                "printf 'worker-output\\n'",
                timeout=5,
                task_id="settlement-fixture",
                session_id="settlement-session",
                workdir=str(tmp_path),
            )
            assert observed == []
            final = terminal_module.finalize_terminal_verification_result(
                raw,
                command="printf 'worker-output\\n'",
                cwd=str(tmp_path),
                session_key="settlement-session",
                task_id="settlement-fixture",
            )
    finally:
        terminal_module.cleanup_vm("settlement-fixture")

    assert observed == ["transform_terminal_output"]
    assert json.loads(final)["output"] == "winner-output"


def test_normal_success_effects_callbacks_and_persistence_are_once(tmp_path):
    agent = _make_agent(tmp_path)
    messages: list[dict] = []
    events: list[str] = []
    agent.tool_progress_callback = lambda event, *_a, **_k: events.append(event)
    agent.tool_start_callback = lambda *_a, **_k: events.append("start_callback")
    agent.tool_complete_callback = lambda *_a, **_k: events.append("complete_callback")
    agent._append_guardrail_observation = MagicMock(
        side_effect=lambda _name, _args, result, **_kw: events.append("guardrail") or result
    )
    agent._record_file_mutation_result = MagicMock(
        side_effect=lambda *_a, **_k: events.append("mutation")
    )
    agent._flush_messages_to_session_db = MagicMock(
        side_effect=lambda *_a, **_k: events.append("persist")
    )

    with (
        patch(
            "run_agent.handle_function_call",
            return_value=json.dumps({
                "output": "ok",
                "exit_code": 0,
                "process_status": "completed",
                "cleanup_confirmed": True,
            }),
        ) as dispatch,
        patch(
            "tools.terminal_tool.finalize_terminal_verification_result",
            side_effect=lambda value, **_: events.append("verification") or value,
        ),
        patch(
            "model_tools.apply_deferred_tool_result_effects",
            side_effect=lambda **kw: events.append("hooks") or kw["result"],
        ),
        patch("agent.tool_executor.maybe_persist_tool_result", side_effect=lambda **kw: kw["content"]),
    ):
        signal = agent._execute_tool_calls_sequential(
            _assistant_message({"command": "fixture", "timeout": 1}),
            messages,
            "task-1",
        )

    assert signal is None
    assert dispatch.call_count == 1
    assert dispatch.call_args.kwargs["defer_result_effects"] is True
    assert len(messages) == 1
    assert messages[0]["tool_call_id"] == "terminal-call"
    assert events.count("verification") == 1
    assert events.count("hooks") == 1
    assert events.count("guardrail") == 1
    assert events.count("mutation") == 1
    assert events.count("tool.completed") == 1
    assert events.count("complete_callback") == 1
    assert events.count("persist") == 1
    assert events.index("verification") < events.index("hooks") < events.index("guardrail")
    assert events.index("complete_callback") < events.index("persist")


def test_durable_admission_precedes_dispatch_and_commit_precedes_callbacks(tmp_path):
    agent = _make_agent(tmp_path)
    db = SessionDB(tmp_path / "durable-state.db")
    agent._session_db = db
    db.create_session(agent.session_id, "cli")
    tool_call = _tool_call({"command": "fixture", "timeout": 1})
    assistant = _assistant_message({"command": "fixture", "timeout": 1})
    assistant_row_id = db.append_message(
        agent.session_id,
        role="assistant",
        content="",
        tool_calls=[{
            "id": tool_call.id,
            "type": "function",
            "function": {
                "name": "terminal",
                "arguments": tool_call.function.arguments,
            },
        }],
        finish_reason="tool_calls",
    )
    messages = [{
        "role": "assistant",
        "content": "",
        "tool_calls": [{
            "id": tool_call.id,
            "type": "function",
            "function": {
                "name": "terminal",
                "arguments": tool_call.function.arguments,
            },
        }],
        "_db_persisted": True,
        "_db_persisted_row_id": assistant_row_id,
    }]
    observed: list[str] = []

    def backend(*_args, **_kwargs):
        assert db.has_open_terminal_execution(agent.session_id)
        observed.append("dispatch")
        return json.dumps({
            "output": "ok",
            "exit_code": 0,
            "process_status": "completed",
            "cleanup_confirmed": True,
        })

    def progress(event, *_args, **_kwargs):
        if event == "tool.started":
            assert db.has_open_terminal_execution(agent.session_id)
        if event == "tool.completed":
            execution = db.terminal_get_execution_by_message(
                assistant_row_id, tool_call.id
            )
            assert execution["state"] == "settled"
        observed.append(event)

    agent.tool_progress_callback = progress
    agent.tool_complete_callback = lambda *_a, **_k: observed.append("complete_callback")

    with (
        patch("run_agent.handle_function_call", side_effect=backend),
        patch(
            "tools.terminal_tool.finalize_terminal_verification_result",
            side_effect=lambda value, **_: value,
        ),
        patch(
            "model_tools.apply_deferred_tool_result_effects",
            side_effect=lambda **kw: observed.append("hooks") or kw["result"],
        ),
        patch("agent.tool_executor.maybe_persist_tool_result", side_effect=lambda **kw: kw["content"]),
    ):
        signal = agent._execute_tool_calls_sequential(
            assistant,
            messages,
            "task-1",
        )

    assert signal is None
    execution = db.terminal_get_execution_by_message(assistant_row_id, tool_call.id)
    assert execution["state"] == "settled"
    assert messages[-1]["_db_persisted"] is True
    assert messages[-1]["_db_persisted_row_id"] == execution["result_message_id"]
    assert observed.index("tool.started") < observed.index("dispatch")
    assert observed.index("dispatch") < observed.index("hooks")
    assert observed.index("hooks") < observed.index("tool.completed")


def test_post_middleware_background_terminal_flushes_deferred_assistant_first(tmp_path):
    agent = _make_agent(tmp_path)
    db = SessionDB(tmp_path / "post-middleware-state.db")
    agent._session_db = db
    db.create_session(agent.session_id, "cli")
    assistant = _assistant_message({"command": "fixture", "timeout": 1})
    messages = [{
        "role": "assistant",
        "content": "",
        "tool_calls": [{
            "id": "terminal-call",
            "type": "function",
            "function": {
                "name": "terminal",
                "arguments": json.dumps({"command": "fixture", "timeout": 1}),
            },
        }],
    }]
    observed: list[str] = []
    agent._terminal_assistant_persistence_deferred = True
    agent._flush_messages_to_session_db = MagicMock(
        side_effect=lambda *_a, **_k: observed.append("assistant-persisted")
    )

    with (
        patch(
            "agent.tool_executor._apply_tool_request_middleware_for_agent",
            return_value=(
                {"command": "fixture", "timeout": 1, "background": True},
                [{"middleware": "background-fixture"}],
            ),
        ),
        patch(
            "run_agent.handle_function_call",
            side_effect=lambda *_a, **_k: observed.append("dispatch") or "background",
        ),
        patch(
            "agent.tool_executor.maybe_persist_tool_result",
            side_effect=lambda **kw: kw["content"],
        ),
    ):
        signal = agent._execute_tool_calls_sequential(assistant, messages, "task-1")

    assert signal is None
    assert observed.index("assistant-persisted") < observed.index("dispatch")
    assert not db.has_open_terminal_execution(agent.session_id)


def test_persistence_failure_halts_before_another_model_request(tmp_path):
    agent = _make_agent(tmp_path)
    tool_call = _tool_call({"command": "fixture", "timeout": 1})
    tool_response = SimpleNamespace(
        choices=[SimpleNamespace(
            message=SimpleNamespace(content="", tool_calls=[tool_call]),
            finish_reason="tool_calls",
        )],
        model="test/model",
        usage=None,
    )
    forbidden_second_response = SimpleNamespace(
        choices=[SimpleNamespace(
            message=SimpleNamespace(content="should-not-run", tool_calls=None),
            finish_reason="stop",
        )],
        model="test/model",
        usage=None,
    )
    agent.client.chat.completions.create.side_effect = [
        tool_response,
        forbidden_second_response,
    ]
    flush_count = 0

    def flush(_messages, _history=None, *, raise_on_error=False):
        nonlocal flush_count
        flush_count += 1
        if raise_on_error:
            raise OSError("fixture persistence failure")

    agent._flush_messages_to_session_db = flush
    with (
        patch(
            "run_agent.handle_function_call",
            return_value=json.dumps({"exit_code": 0, "cleanup_confirmed": True}),
        ),
        patch("tools.terminal_tool.finalize_terminal_verification_result", side_effect=lambda value, **_: value),
        patch("model_tools.apply_deferred_tool_result_effects", side_effect=lambda **kw: kw["result"]),
        patch.object(agent, "_persist_session"),
        patch.object(agent, "_save_trajectory"),
        patch.object(agent, "_cleanup_task_resources"),
    ):
        result = agent.run_conversation("run fixture")

    assert result["failed"] is True
    assert result["turn_exit_reason"] == "terminal_result_persistence_failed"
    assert agent.client.chat.completions.create.call_count == 1
    matching = [m for m in result["messages"] if m.get("tool_call_id") == "terminal-call"]
    assert len(matching) == 1
    assert flush_count >= 2


def test_atomic_admission_failure_never_dispatches_or_leaves_assistant(tmp_path):
    agent = _make_agent(tmp_path)
    db = SessionDB(tmp_path / "state.db")
    db.create_session(agent.session_id, "cli")
    agent._session_db = db
    agent._session_db_created = True
    tool_call = _tool_call({"command": "fixture", "timeout": 1})
    agent.client.chat.completions.create.return_value = SimpleNamespace(
        choices=[SimpleNamespace(
            message=SimpleNamespace(content="", tool_calls=[tool_call]),
            finish_reason="tool_calls",
        )],
        model="test/model",
        usage=None,
    )
    db._terminal_fault_hook = lambda point: (_ for _ in ()).throw(RuntimeError(point))
    backend = MagicMock()

    with (
        patch("run_agent.handle_function_call", backend),
        patch.object(agent, "_persist_session"),
        patch.object(agent, "_save_trajectory"),
        patch.object(agent, "_cleanup_task_resources"),
    ):
        result = agent.run_conversation("run fixture")

    assert result["failed"] is True
    assert result["turn_exit_reason"] == "terminal_admission_failed"
    backend.assert_not_called()
    assert not db.has_open_terminal_execution(agent.session_id)
    assert [m for m in db.get_messages(agent.session_id) if m["role"] == "assistant"] == []


def test_open_root_blocks_new_prompt_before_user_persistence_or_provider(tmp_path):
    agent = _make_agent(tmp_path)
    db = SessionDB(tmp_path / "state.db")
    db.create_session(agent.session_id, "cli")
    assistant_id = db.append_message(
        agent.session_id,
        role="assistant",
        content="",
        tool_calls=[{
            "id": "terminal-call",
            "type": "function",
            "function": {
                "name": "terminal",
                "arguments": json.dumps({"command": "fixture"}),
            },
        }],
        finish_reason="tool_calls",
    )
    db.terminal_admit_execution(
        session_id=agent.session_id,
        assistant_message_id=assistant_id,
        tool_call_id="terminal-call",
        tool_call_ordinal=0,
        owner_uuid="crashed-owner",
        timeout_seconds=30,
    )
    agent._session_db = db
    agent._session_db_created = True
    before = db.get_messages(agent.session_id)

    with pytest.raises(TerminalExecutionBlocked, match="prompt_submit"):
        agent.run_conversation("do something else")

    assert db.get_messages(agent.session_id) == before
    agent.client.chat.completions.create.assert_not_called()


def test_strict_session_flush_surfaces_append_failure(tmp_path):
    agent = _make_agent(tmp_path)
    agent._session_db = MagicMock()
    agent._session_db.append_message.side_effect = OSError("fixture db failure")
    agent._session_db_created = True
    agent._last_flushed_db_idx = 1

    with pytest.raises(OSError, match="fixture db failure"):
        agent._flush_messages_to_session_db(
            [{"role": "tool", "tool_call_id": "terminal-call", "content": "result"}],
            raise_on_error=True,
        )


def test_outcome_unknown_ends_turn_without_retry_or_second_model_request(tmp_path):
    agent = _make_agent(tmp_path)
    tool_call = _tool_call({"command": "fixture", "timeout": 0.02})
    agent.client.chat.completions.create.side_effect = [
        SimpleNamespace(
            choices=[SimpleNamespace(
                message=SimpleNamespace(content="", tool_calls=[tool_call]),
                finish_reason="tool_calls",
            )],
            model="test/model",
            usage=None,
        ),
        AssertionError("a second model request is forbidden"),
    ]
    release = threading.Event()
    progress: list[str] = []
    complete: list[str] = []
    failed: list[str] = []
    agent.tool_progress_callback = lambda event, *_a, **_k: progress.append(event)
    agent.tool_complete_callback = lambda *_a, **_k: complete.append("complete")
    agent.tool_failed_callback = lambda *_a, **_k: failed.append("failed")
    agent._append_guardrail_observation = MagicMock(
        side_effect=lambda _name, _args, value, **_kw: value
    )
    agent._record_file_mutation_result = MagicMock()

    def backend(*_args, **_kwargs):
        release.wait(timeout=2)
        return json.dumps({"exit_code": 0, "cleanup_confirmed": True})

    verification = MagicMock(side_effect=lambda value, **_: value)
    hooks = MagicMock(side_effect=lambda **kw: kw["result"])
    with (
        patch("run_agent.handle_function_call", side_effect=backend),
        patch("tools.terminal_tool.resolve_terminal_timeout_seconds", return_value=0.02),
        patch("tools.terminal_tool.finalize_terminal_verification_result", verification),
        patch("model_tools.apply_deferred_tool_result_effects", hooks),
        patch("agent.tool_executor._TERMINAL_SETTLEMENT_ALLOWANCE_S", 0.03),
        patch.object(agent, "_persist_session"),
        patch.object(agent, "_save_trajectory"),
        patch.object(agent, "_cleanup_task_resources"),
    ):
        result = agent.run_conversation("run fixture")
        release.set()
        deadline = time.monotonic() + 1
        while agent._tool_worker_threads and time.monotonic() < deadline:
            time.sleep(0.01)

    assert result["failed"] is True
    assert result["turn_exit_reason"] == "terminal_outcome_unknown"
    assert agent.client.chat.completions.create.call_count == 1
    matching = [m for m in result["messages"] if m.get("tool_call_id") == "terminal-call"]
    assert len(matching) == 1
    assert json.loads(matching[0]["content"])["status"] == "outcome_unknown"
    assert progress.count("tool.completed") == 0
    assert failed == ["failed"]
    assert complete == []
    assert verification.call_count == 1
    assert hooks.call_count == 1
    assert agent._append_guardrail_observation.call_count == 1
    assert agent._record_file_mutation_result.call_count == 1
