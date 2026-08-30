from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from agent.core_contracts import (
    AgentGeneration,
    ExecutionAttemptId,
    ExecutionFence,
    ExecutionId,
    OwnerGeneration,
    RuntimeEpoch,
)
from agent.core_client_public.encoding import canonical_sha256
from gateway.platforms.api_server import _CoreManagedRootWorker
from hermes_state import SessionDB
from run_agent import AIAgent


def _model_response(text: str):
    message = SimpleNamespace(content=text, tool_calls=None)
    choice = SimpleNamespace(message=message, finish_reason="stop")
    return SimpleNamespace(choices=[choice], model="test/model", usage=None)


class _WorkerAdapter:
    def __init__(self, agent: AIAgent) -> None:
        self.agent = agent

    def _resolve_route(self, _model):
        return None

    def _create_agent(self, **_kwargs):
        self.agent.stream_delta_callback = _kwargs.get("stream_delta_callback")
        self.agent.tool_start_callback = _kwargs.get("tool_start_callback")
        self.agent.tool_complete_callback = _kwargs.get("tool_complete_callback")
        return self.agent

    def _conversation_history_for_session(self, session_id):
        return self.agent._session_db.get_messages_as_conversation(session_id)

    def _core_conversation_history_for_session(self, session_id):
        return self.agent._session_db.get_messages_as_conversation(session_id)

    def _bind_api_server_session(self, *, session_key):
        assert session_key == "execution-pwa-1"
        return []


class _ProjectionService:
    def __init__(self, timeline) -> None:
        self.timeline = timeline

    def append_projection_event(self, _execution_id, _fence, **event):
        self.timeline.append(("projection", event["event_kind"], event["public_data"]))
        return "applied"


def test_real_managed_worker_owns_exact_user_and_assistant_transcript(tmp_path):
    db = SessionDB(db_path=tmp_path / "state.db")
    session_id = "desktop-thread-1"
    user_text = "Continue this exact desktop conversation"
    assistant_text = "Canonical worker reply"
    try:
        with (
            patch("run_agent.get_tool_definitions", return_value=[]),
            patch("run_agent.check_toolset_requirements", return_value={}),
            patch("run_agent.OpenAI"),
        ):
            agent = AIAgent(
                api_key="test-key",
                base_url="https://openrouter.ai/api/v1",
                quiet_mode=True,
                skip_context_files=True,
                skip_memory=True,
                session_db=db,
                session_id=session_id,
                platform="api_server",
            )
        agent.client = MagicMock()
        agent.client.chat.completions.create.return_value = _model_response(assistant_text)
        agent._cached_system_prompt = "You are helpful."
        agent._use_prompt_caching = False
        agent.tool_delay = 0
        agent.compression_enabled = False
        agent.save_trajectories = False
        agent._save_trajectory = lambda *_args, **_kwargs: None
        agent._cleanup_task_resources = lambda *_args, **_kwargs: None

        db.create_session(session_id, "api_server")
        db.append_message(session_id, "user", "Prior PWA turn")
        db.append_message(session_id, "assistant", "Prior desktop reply")
        frozen_history = db.get_messages_as_conversation(session_id)

        bound = SimpleNamespace(
            registered_executor_id="api_session_managed_root",
            thread_key="desktop-thread-1",
            input={
                "input": user_text,
                "session_id": session_id,
                "metadata": {
                    "source": "mobile-pwa",
                },
                "conversation_history": frozen_history,
            },
        )
        context = SimpleNamespace(
            execution_id=ExecutionId("execution-pwa-1"),
            fence=ExecutionFence(
                ExecutionAttemptId("attempt-pwa-1"),
                RuntimeEpoch(1),
                OwnerGeneration(1),
                AgentGeneration(1),
            ),
        )
        observations = []
        timeline = []
        worker = _CoreManagedRootWorker(
            _WorkerAdapter(agent), bound, _ProjectionService(timeline)
        )

        def observe(value):
            timeline.append(("observation", value.kind.value))
            observations.append(value)

        worker.start(context, observe)

        rows = db.get_messages(session_id, include_inactive=True)
        conversational = [
            (row["role"], row["content"])
            for row in rows
            if row["role"] in {"user", "assistant"}
        ]
        assert conversational == [
            ("user", "Prior PWA turn"),
            ("assistant", "Prior desktop reply"),
            ("user", user_text),
            ("assistant", assistant_text),
        ]
        model_messages = agent.client.chat.completions.create.call_args.kwargs["messages"]
        assert any(message.get("content") == "Prior PWA turn" for message in model_messages)
        assert any(message.get("content") == "Prior desktop reply" for message in model_messages)
        assert observations[-1].kind.value == "completed"
        projection_indexes = [
            index for index, value in enumerate(timeline)
            if value[0] == "projection" and value[1] == "projection.text_delta"
        ]
        assert projection_indexes
        assert projection_indexes[0] < next(
            index for index, value in enumerate(timeline)
            if value == ("observation", "completed")
        )
    finally:
        db.close()


def test_legacy_managed_admission_without_frozen_history_fails_closed():
    bound = SimpleNamespace(
        registered_executor_id="api_session_managed_root",
        thread_key="desktop-thread-1",
        input={
            "input": "do not lose my context",
            "session_id": "desktop-thread-1",
            "metadata": {"source": "mobile-pwa", "history_source": "session_db"},
        },
    )
    context = SimpleNamespace(
        execution_id=ExecutionId("execution-legacy-1"),
        fence=ExecutionFence(
            ExecutionAttemptId("attempt-legacy-1"),
            RuntimeEpoch(1),
            OwnerGeneration(1),
            AgentGeneration(1),
        ),
    )
    worker = _CoreManagedRootWorker(SimpleNamespace(), bound, _ProjectionService([]))

    with pytest.raises(RuntimeError, match="no frozen conversation_history"):
        worker.start(context, lambda _value: None)


def test_managed_worker_resolves_and_verifies_full_durable_history_for_short_followup(
    tmp_path,
):
    db = SessionDB(db_path=tmp_path / "state.db")
    session_id = "desktop-semantic-followup"
    try:
        with (
            patch("run_agent.get_tool_definitions", return_value=[]),
            patch("run_agent.check_toolset_requirements", return_value={}),
            patch("run_agent.OpenAI"),
        ):
            agent = AIAgent(
                api_key="test-key",
                base_url="https://openrouter.ai/api/v1",
                quiet_mode=True,
                skip_context_files=True,
                skip_memory=True,
                session_db=db,
                session_id=session_id,
                platform="api_server",
            )
        agent.client = MagicMock()
        agent.client.chat.completions.create.return_value = _model_response(
            "You selected preserve authority Y"
        )
        agent._cached_system_prompt = "Use the conversation to resolve terse replies."
        agent._use_prompt_caching = False
        agent.tool_delay = 0
        agent.compression_enabled = False
        agent.save_trajectories = False
        agent._save_trajectory = lambda *_args, **_kwargs: None
        agent._cleanup_task_resources = lambda *_args, **_kwargs: None

        db.create_session(session_id, "tui")
        db.append_message(
            session_id,
            "user",
            "Long-running session context: " + "x" * 100_000,
        )
        db.append_message(session_id, "user", "Remember the Phase 4 authority choice.")
        db.append_message(
            session_id,
            "assistant",
            "1. Preserve authority Y\n2. Clear all authority",
        )
        history = db.get_messages_as_conversation(session_id)
        normalized = [
            {key: value for key, value in message.items() if key != "timestamp"}
            for message in history
        ]

        bound = SimpleNamespace(
            registered_executor_id="tui_foreground_managed_root",
            thread_key=session_id,
            input={
                "input": "1",
                "session_id": session_id,
                "metadata": {
                    "source": "tui_foreground_managed_root",
                    "history_source": "session_db",
                    "history_count": len(history),
                    "history_digest": canonical_sha256(normalized),
                },
            },
        )
        context = SimpleNamespace(
            execution_id=ExecutionId("execution-semantic-1"),
            fence=ExecutionFence(
                ExecutionAttemptId("attempt-semantic-1"),
                RuntimeEpoch(1),
                OwnerGeneration(1),
                AgentGeneration(1),
            ),
        )
        adapter = _WorkerAdapter(agent)
        adapter._bind_api_server_session = lambda *, session_key: []
        worker = _CoreManagedRootWorker(adapter, bound, _ProjectionService([]))

        worker.start(context, lambda _value: None)

        model_messages = agent.client.chat.completions.create.call_args.kwargs["messages"]
        assert sum(
            len(str(message.get("content") or "")) for message in model_messages
        ) > 100_000
        assert any(
            message.get("content") == "1. Preserve authority Y\n2. Clear all authority"
            for message in model_messages
        )
        assert any(message.get("content") == "1" for message in model_messages)
    finally:
        db.close()


def test_managed_worker_fails_closed_when_durable_history_digest_changed(tmp_path):
    db = SessionDB(db_path=tmp_path / "state.db")
    session_id = "desktop-history-mismatch"
    try:
        db.create_session(session_id, "tui")
        db.append_message(session_id, "assistant", "Current authoritative history")
        agent = MagicMock()
        adapter = _WorkerAdapter(agent)
        agent._session_db = db
        bound = SimpleNamespace(
            registered_executor_id="tui_foreground_managed_root",
            thread_key=session_id,
            input={
                "input": "1",
                "session_id": session_id,
                "metadata": {
                    "history_source": "session_db",
                    "history_count": 1,
                    "history_digest": "0" * 64,
                },
            },
        )
        context = SimpleNamespace(
            execution_id=ExecutionId("execution-semantic-mismatch"),
            fence=ExecutionFence(
                ExecutionAttemptId("attempt-semantic-mismatch"),
                RuntimeEpoch(1),
                OwnerGeneration(1),
                AgentGeneration(1),
            ),
        )

        with pytest.raises(RuntimeError, match="durable conversation history mismatch"):
            _CoreManagedRootWorker(adapter, bound, _ProjectionService([])).start(
                context, lambda _value: None
            )
        agent.run_conversation.assert_not_called()
    finally:
        db.close()
