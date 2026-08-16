from types import SimpleNamespace
from unittest.mock import patch

import pytest

from run_agent import AIAgent


def _agent():
    return SimpleNamespace(
        _current_turn_id="previous-turn",
        _current_task_id="previous-task",
        session_id="session-1",
        platform="tui",
        model="test-model",
    )


def _run(agent, result=None, error=None, assign_turn=True):
    def fake_conversation(*args, **kwargs):
        if assign_turn:
            agent._current_task_id = "task-1"
            agent._current_turn_id = "turn-1"
        if error is not None:
            raise error
        return result

    with (
        patch("agent.conversation_loop.run_conversation", side_effect=fake_conversation),
        patch("hermes_cli.plugins.has_hook", return_value=True),
        patch("hermes_cli.plugins.invoke_hook") as invoke_hook,
    ):
        if error is not None:
            with pytest.raises(type(error)):
                AIAgent.run_conversation(agent, "hello")
        else:
            assert AIAgent.run_conversation(agent, "hello") is result
    return invoke_hook


def test_emits_stable_completed_turn_event_once():
    invoke_hook = _run(_agent(), {"completed": True, "failed": False, "interrupted": False})

    invoke_hook.assert_called_once()
    hook_name, = invoke_hook.call_args.args
    event = invoke_hook.call_args.kwargs
    assert hook_name == "on_turn_end"
    assert event["event_scope"] == "turn"
    assert event["event_id"] == "turn:session-1:turn-1:end"
    assert event["turn_id"] == "turn-1"
    assert event["outcome"] == "completed"
    assert event["completed"] is True
    assert event["duration_ms"] >= 0


@pytest.mark.parametrize(
    ("result", "expected"),
    [
        ({"completed": False, "failed": True, "interrupted": False}, "failed"),
        ({"completed": False, "failed": False, "interrupted": True}, "interrupted"),
        ({}, "failed"),
    ],
)
def test_classifies_non_success_results(result, expected):
    invoke_hook = _run(_agent(), result)
    assert invoke_hook.call_args.kwargs["outcome"] == expected


def test_user_interrupt_result_is_classified_as_cancelled():
    invoke_hook = _run(
        _agent(),
        {
            "completed": False,
            "failed": False,
            "interrupted": True,
            "turn_exit_reason": "interrupted_by_user",
        },
    )
    event = invoke_hook.call_args.kwargs
    assert event["outcome"] == "cancelled"
    assert event["turn_exit_reason"] == "interrupted_by_user"


def test_keyboard_interrupt_is_classified_as_user_cancel_and_reraised():
    invoke_hook = _run(_agent(), error=KeyboardInterrupt())
    event = invoke_hook.call_args.kwargs
    assert event["outcome"] == "cancelled"
    assert event["turn_exit_reason"] == "keyboard_interrupt"


def test_system_exit_is_classified_as_abnormal_interruption_and_reraised():
    invoke_hook = _run(_agent(), error=SystemExit(1))
    event = invoke_hook.call_args.kwargs
    assert event["outcome"] == "interrupted"
    assert event["turn_exit_reason"] == "system_exit"


def test_non_user_interrupted_result_remains_abnormal():
    invoke_hook = _run(
        _agent(),
        {
            "completed": False,
            "failed": False,
            "interrupted": True,
            "turn_exit_reason": "worker_shutdown",
        },
    )
    event = invoke_hook.call_args.kwargs
    assert event["outcome"] == "interrupted"
    assert event["turn_exit_reason"] == "worker_shutdown"


def test_exception_after_turn_start_emits_failed_event_and_reraises():
    invoke_hook = _run(_agent(), error=RuntimeError("boom"))
    assert invoke_hook.call_args.kwargs["outcome"] == "failed"


def test_failure_before_turn_id_assignment_emits_nothing():
    invoke_hook = _run(_agent(), error=RuntimeError("boom"), assign_turn=False)
    invoke_hook.assert_not_called()


def test_hook_failure_is_fail_open():
    agent = _agent()

    def fake_conversation(*args, **kwargs):
        agent._current_turn_id = "turn-1"
        agent._current_task_id = "task-1"
        return {"completed": True, "failed": False, "interrupted": False}

    with (
        patch("agent.conversation_loop.run_conversation", side_effect=fake_conversation),
        patch("hermes_cli.plugins.has_hook", return_value=True),
        patch("hermes_cli.plugins.invoke_hook", side_effect=RuntimeError("plugin failed")),
    ):
        result = AIAgent.run_conversation(agent, "hello")

    assert result["completed"] is True
