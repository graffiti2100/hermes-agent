"""Regression tests for immutable delegation-origin capture."""

import json
import threading
from unittest.mock import MagicMock

from gateway.session_context import (
    clear_session_vars,
    set_current_session_id,
    set_session_vars,
)
from tools import async_delegation as ad


def test_background_dispatch_freezes_parent_identity_before_child_build(
    monkeypatch,
):
    """Child construction must not replace the parent delivery address.

    A real AIAgent child calls set_current_session_id(child.session_id) during
    initialization.  The background dispatch metadata must already be frozen
    from the parent before that mutation occurs.
    """
    import tools.delegate_tool as dt

    parent = MagicMock()
    parent._delegate_depth = 0
    parent.session_id = "parent-agent-session"
    parent._interrupt_requested = False
    parent._active_children = []
    parent._active_children_lock = threading.Lock()

    child = MagicMock()
    child._delegate_role = "leaf"
    child._subagent_id = "child-1"

    creds = {
        "model": "m",
        "provider": None,
        "base_url": None,
        "api_key": None,
        "api_mode": None,
        "command": None,
        "args": None,
    }
    captured = {}

    def build_child_and_clobber_parent_context(**_kwargs):
        set_current_session_id("child-session")
        return child

    def capture_dispatch(**kwargs):
        captured.update(kwargs)
        return {"status": "dispatched", "delegation_id": "deleg_origin_test"}

    monkeypatch.setenv("HERMES_SESSION_ID", "pre-test-session")
    tokens = set_session_vars(
        platform="desktop",
        source="tui",
        session_key="parent-agent-session",
        session_id="parent-context-session",
        message_id="parent-turn-42",
        async_delivery=True,
    )
    monkeypatch.setattr(dt, "_build_child_agent", build_child_and_clobber_parent_context)
    monkeypatch.setattr(dt, "_resolve_delegation_credentials", lambda *_a, **_k: creds)
    monkeypatch.setattr(ad, "dispatch_async_delegation_batch", capture_dispatch)

    try:
        result = json.loads(
            dt.delegate_task(
                goal="origin regression",
                background=True,
                parent_agent=parent,
            )
        )
    finally:
        clear_session_vars(tokens)

    assert result["status"] == "dispatched"
    assert captured["origin_session_id"] == "parent-agent-session"
    assert captured["origin_session_generation"] == "parent-agent-session"
    assert captured["spawn_turn_id"] == "parent-turn-42"


def test_api_origin_helper_survives_child_session_clobber(monkeypatch):
    """API request chat binding remains stable when child identity changes."""
    monkeypatch.setenv("HERMES_SESSION_ID", "pre-test-session")
    tokens = set_session_vars(
        platform="api_server",
        source="gateway",
        chat_id="raw-api-parent",
        session_id="parent-agent-session",
        message_id="api-turn-7",
        async_delivery=False,
    )
    try:
        assert ad._current_origin_session_id() == "raw-api-parent"
        set_current_session_id("child-session")
        assert ad._current_origin_session_id() == "raw-api-parent"
    finally:
        clear_session_vars(tokens)
