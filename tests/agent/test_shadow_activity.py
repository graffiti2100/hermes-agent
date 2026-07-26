from __future__ import annotations

from types import SimpleNamespace

import pytest

from agent.shadow_activity import (
    ActivityIdentity,
    ShadowActivityTracker,
    bind_agent_activity_tracker,
    record_agent_activity,
    safe_record_activity,
)
from hermes_cli.shared_completion import CompletionEnvelope


def _identity(execution_class: str = "foreground_turn") -> ActivityIdentity:
    return ActivityIdentity(
        task_id="task-1",
        run_id="run-1",
        attempt_id="attempt-1",
        execution_class=execution_class,
        producer_kind="model_transport",
        work_id="work-1",
    )


def test_transport_only_events_never_advance_semantic_cursor():
    tracker = ShadowActivityTracker(_identity(), overall_deadline=500.0, now=100.0)

    for index, event_type in enumerate(
        ("keepalive", "response.in_progress", "empty_delta", "status", "usage")
    ):
        assert tracker.record(event_type, event_id=f"transport-{index}", now=101.0 + index) is False

    snapshot = tracker.snapshot()
    assert snapshot.semantic_cursor == 0
    assert snapshot.first_semantic_progress_at is None
    assert snapshot.last_semantic_progress_at is None
    assert snapshot.last_transport_event_at == 105.0
    assert snapshot.transport_event_count == 5
    assert snapshot.overall_deadline == 500.0


def test_duplicate_or_replayed_semantic_event_is_transport_only():
    tracker = ShadowActivityTracker(_identity(), now=100.0)

    assert tracker.record("text_delta", event_id="delta-1", has_payload=True, now=101.0)
    assert not tracker.record("text_delta", event_id="delta-1", has_payload=True, now=102.0)

    snapshot = tracker.snapshot()
    assert snapshot.semantic_cursor == 1
    assert snapshot.first_semantic_progress_at == 101.0
    assert snapshot.last_semantic_progress_at == 101.0
    assert snapshot.last_transport_event_at == 102.0
    assert snapshot.duplicate_event_count == 1


@pytest.mark.parametrize(
    ("event_type", "expected_kind"),
    (
        ("reasoning_delta", "semantic_progress"),
        ("text_delta", "semantic_progress"),
        ("tool_arguments", "tool_call_progress"),
        ("tool_call", "tool_call_progress"),
        ("tool_result", "tool_call_progress"),
        ("terminal_response", "terminal_response"),
    ),
)
def test_semantic_event_categories_advance_monotonically(event_type, expected_kind):
    tracker = ShadowActivityTracker(_identity(), now=10.0)

    assert tracker.record(event_type, event_id=f"event-{event_type}", has_payload=True, now=11.0)

    snapshot = tracker.snapshot()
    assert snapshot.semantic_cursor == 1
    assert snapshot.last_activity_kind == expected_kind
    assert snapshot.first_semantic_progress_at == 11.0
    assert snapshot.last_semantic_progress_at == 11.0


def test_empty_text_reasoning_and_tool_arguments_are_transport_only():
    tracker = ShadowActivityTracker(_identity(), now=10.0)

    for event_type in ("text_delta", "reasoning_delta", "tool_arguments"):
        assert not tracker.record(event_type, has_payload=False, now=11.0)

    assert tracker.snapshot().semantic_cursor == 0


def test_foreground_and_background_agents_bind_through_same_api():
    foreground = SimpleNamespace(
        _current_task_id="fg-task",
        _current_turn_id="fg-run",
        _activity_execution_class="foreground_turn",
        _activity_producer_kind="model_transport",
        _activity_work_id="foreground-work",
    )
    background = SimpleNamespace(
        _current_task_id="bg-task",
        _current_turn_id="bg-run",
        _activity_execution_class="background_child",
        _activity_producer_kind="async_delegation",
        _activity_work_id="delegation-1",
    )

    foreground_tracker = bind_agent_activity_tracker(foreground, attempt_id="fg-attempt")
    background_tracker = bind_agent_activity_tracker(background, attempt_id="bg-attempt")

    assert foreground_tracker.identity.execution_class == "foreground_turn"
    assert background_tracker.identity.execution_class == "background_child"
    assert foreground_tracker.identity.task_id == "fg-task"
    assert background_tracker.identity.task_id == "bg-task"
    assert record_agent_activity(foreground, "text_delta", has_payload=True)
    assert record_agent_activity(background, "text_delta", has_payload=True)


def test_deadline_is_immutable_and_snapshot_is_metadata_only():
    tracker = ShadowActivityTracker(_identity(), overall_deadline=900.0, now=100.0)
    tracker.record("text_delta", event_id="delta-1", has_payload=True, now=101.0)

    with pytest.raises(AttributeError):
        tracker.overall_deadline = 901.0

    snapshot = tracker.snapshot()
    assert snapshot.overall_deadline == 900.0
    assert not hasattr(snapshot, "content")
    assert not hasattr(snapshot, "arguments")
    assert "delta-1" not in repr(snapshot)


def test_fail_open_wrapper_never_changes_call_result():
    class BrokenTracker:
        def record(self, *args, **kwargs):
            raise RuntimeError("instrumentation failed")

    original_result = {"answer": "unchanged"}
    assert safe_record_activity(BrokenTracker(), "text_delta", has_payload=True) is False
    assert original_result == {"answer": "unchanged"}


def test_completion_linkage_does_not_mutate_terminal_outcome():
    tracker = ShadowActivityTracker(_identity(), now=100.0)
    outcome = {"status": "completed", "artifact": "artifact-1"}
    envelope = CompletionEnvelope(
        completion_event_id="completion-1",
        work_type="async_delegation",
        work_id="delegation-1",
        terminal_revision=1,
        origin_session_id="session-1",
        origin_session_generation="generation-1",
        spawn_turn_id="turn-1",
        goal_id=None,
        epoch_id=None,
        terminal_state="completed",
        outcome_reference=outcome,
        created_at=100.0,
    )

    tracker.link_completion(envelope.completion_event_id)

    assert tracker.snapshot().completion_event_id == "completion-1"
    assert envelope.terminal_state == "completed"
    assert envelope.outcome_reference == outcome


def test_recent_event_dedupe_state_is_bounded():
    tracker = ShadowActivityTracker(_identity(), dedupe_capacity=4, now=0.0)

    for index in range(10):
        tracker.record("text_delta", event_id=f"delta-{index}", has_payload=True, now=float(index + 1))

    assert tracker.snapshot().semantic_cursor == 10
    assert tracker.dedupe_size <= 4


def test_common_agent_stream_hooks_share_one_tracker_api(monkeypatch):
    from run_agent import AIAgent

    agent = object.__new__(AIAgent)
    agent._current_task_id = "task-1"
    agent._current_turn_id = "run-1"
    agent._activity_execution_class = "foreground_turn"
    agent._activity_producer_kind = "model_transport"
    agent._activity_work_id = "work-1"
    agent._last_activity_ts = 0.0
    agent._last_activity_desc = ""
    agent._stream_needs_break = False
    agent._stream_think_scrubber = None
    agent._stream_context_scrubber = None
    agent._current_streamed_assistant_text = ""
    agent.stream_delta_callback = None
    agent._stream_callback = None
    agent.reasoning_callback = None
    agent.tool_gen_callback = None
    monkeypatch.delenv("HERMES_KANBAN_TASK", raising=False)

    tracker = bind_agent_activity_tracker(agent, attempt_id="attempt-1")
    agent._touch_activity("receiving stream response")
    agent._fire_stream_delta("visible text")
    agent._fire_reasoning_delta("reasoning")
    agent._fire_tool_gen_started("read_file")

    snapshot = tracker.snapshot()
    assert snapshot.identity.execution_class == "foreground_turn"
    assert snapshot.semantic_cursor == 3
    assert snapshot.transport_event_count == 4
    assert snapshot.last_activity_kind == "tool_call_progress"
    assert snapshot.phase == "runtime_activity"


def test_missing_agent_identity_disables_shadow_tracking_fail_open():
    agent = SimpleNamespace(_current_task_id=None, _current_turn_id=None)

    assert bind_agent_activity_tracker(agent, attempt_id="attempt-1") is None
    assert not hasattr(agent, "_shadow_activity_tracker")


def test_common_agent_stream_hooks_remain_fail_open_with_broken_tracker():
    from run_agent import AIAgent

    class BrokenTracker:
        def record(self, *args, **kwargs):
            raise RuntimeError("broken shadow tracker")

    delivered = []
    agent = object.__new__(AIAgent)
    agent._shadow_activity_tracker = BrokenTracker()
    agent._stream_needs_break = False
    agent._stream_think_scrubber = None
    agent._stream_context_scrubber = None
    agent._current_streamed_assistant_text = ""
    agent.stream_delta_callback = delivered.append
    agent._stream_callback = None

    agent._fire_stream_delta("still delivered")

    assert delivered == ["still delivered"]
