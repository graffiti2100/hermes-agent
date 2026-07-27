from __future__ import annotations

import time
from unittest.mock import AsyncMock

import pytest

from gateway.platforms.base import MessageEvent
from gateway.run import GatewayRunner
from gateway.session import Platform
from hermes_cli.session_inbox import build_inbox_completion_prompt
from hermes_cli.shared_completion import CompletionEnvelope, SharedCompletionManager
from hermes_state import AsyncSessionDB, SessionDB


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
                        "goal": "inspect gateway routing",
                        "status": "success",
                        "summary": "gateway durable result",
                    }
                ],
                "goals": ["inspect gateway routing"],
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


class _Adapter:
    def __init__(self):
        self.events: list[MessageEvent] = []
        self.callbacks = {}
        self._active_sessions = {}

    async def handle_message(self, event: MessageEvent):
        self.events.append(event)

    def register_post_delivery_callback(self, session_key, callback, *, generation=None):
        self.callbacks[session_key] = callback


def _runner(db: SessionDB, adapter: _Adapter) -> GatewayRunner:
    runner = object.__new__(GatewayRunner)
    runner._session_db = db
    runner.adapters = {Platform.TELEGRAM: adapter}
    runner._running = True
    return runner


def _create_gateway_session(db: SessionDB, session_id: str, *, ended: bool = False):
    db.create_session(
        session_id,
        "telegram",
        session_key="agent:main:telegram:dm:12345",
        chat_id="12345",
        chat_type="dm",
        thread_id="678",
    )
    if ended:
        db.end_session(session_id, "user_exit")


@pytest.mark.asyncio
async def test_gateway_idle_inbox_claims_exact_origin_and_registers_commit_callback(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    _create_gateway_session(db, "origin-1")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")
    adapter = _Adapter()
    runner = _runner(db, adapter)

    assert await runner._drain_durable_session_inboxes(limit=20) == 1
    assert len(adapter.events) == 1
    event = adapter.events[0]
    assert event.internal is True
    assert event.source.chat_id == "12345"
    assert event.source.thread_id == "678"
    assert "gateway durable result" in event.text
    assert manager.get("event-1").delivery_state == "claimed"

    db.append_message("origin-1", role="user", content=event.text)
    assistant_id = db.append_message(
        "origin-1", role="assistant", content="Gateway delivered synthesis."
    )
    callback = adapter.callbacks["agent:main:telegram:dm:12345"]
    result = callback()
    if hasattr(result, "__await__"):
        await result
    delivered = manager.get("event-1")
    assert delivered.delivery_state == "acknowledged"
    assert delivered.message_id == str(assistant_id)
    db.close()


@pytest.mark.asyncio
async def test_gateway_idle_inbox_supports_production_async_session_db(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    _create_gateway_session(db, "origin-1")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")
    adapter = _Adapter()
    runner = _runner(AsyncSessionDB(db), adapter)

    assert await runner._drain_durable_session_inboxes(limit=20) == 1
    assert len(adapter.events) == 1
    assert manager.get("event-1").delivery_state == "claimed"
    event = adapter.events[0]
    db.append_message("origin-1", role="user", content=event.text)
    assistant_id = db.append_message(
        "origin-1", role="assistant", content="Gateway delivered synthesis."
    )
    await adapter.callbacks["agent:main:telegram:dm:12345"]()
    delivered = manager.get("event-1")
    assert delivered.delivery_state == "acknowledged"
    assert delivered.message_id == str(assistant_id)
    db.close()


@pytest.mark.asyncio
async def test_gateway_async_session_db_leaves_ended_origin_pending(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    _create_gateway_session(db, "origin-1", ended=True)
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")
    adapter = _Adapter()
    runner = _runner(AsyncSessionDB(db), adapter)

    assert await runner._drain_durable_session_inboxes(limit=20) == 0
    assert adapter.events == []
    assert manager.get("event-1").delivery_state == "pending"
    db.close()


@pytest.mark.asyncio
async def test_gateway_async_session_db_dedupes_restart_replay(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    _create_gateway_session(db, "origin-1")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")
    event = manager.get("event-1")
    db.append_message("origin-1", role="user", content=build_inbox_completion_prompt(event))
    assistant_id = db.append_message(
        "origin-1", role="assistant", content="Already delivered."
    )
    adapter = _Adapter()
    runner = _runner(AsyncSessionDB(db), adapter)

    assert await runner._drain_durable_session_inboxes(limit=20) == 1
    assert adapter.events == []
    delivered = manager.get("event-1")
    assert delivered.delivery_state == "acknowledged"
    assert delivered.message_id == str(assistant_id)
    db.close()


@pytest.mark.asyncio
async def test_gateway_ended_origin_is_inbox_only_and_not_resurrected(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    _create_gateway_session(db, "origin-1", ended=True)
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")
    adapter = _Adapter()
    runner = _runner(db, adapter)

    assert await runner._drain_durable_session_inboxes(limit=20) == 0
    assert adapter.events == []
    assert manager.get("event-1").delivery_state == "pending"
    db.close()


@pytest.mark.asyncio
async def test_gateway_restart_replay_dedupes_committed_completion(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    _create_gateway_session(db, "origin-1")
    manager = SharedCompletionManager(db)
    _enqueue(manager, event_id="event-1", origin="origin-1")
    event = manager.get("event-1")
    db.append_message("origin-1", role="user", content=build_inbox_completion_prompt(event))
    assistant_id = db.append_message(
        "origin-1", role="assistant", content="Already delivered."
    )
    adapter = _Adapter()
    runner = _runner(db, adapter)

    assert await runner._drain_durable_session_inboxes(limit=20) == 1
    assert adapter.events == []
    delivered = manager.get("event-1")
    assert delivered.delivery_state == "acknowledged"
    assert delivered.message_id == str(assistant_id)
    db.close()
