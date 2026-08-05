from __future__ import annotations

import ast
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock


ROOT = Path(__file__).resolve().parents[2]


def _direct_calls(path: Path, name: str):
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    return [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == name
    ]


def test_registered_gateway_and_feishu_roots_replace_direct_constructors():
    gateway = ROOT / "gateway" / "run.py"
    feishu = ROOT / "plugins" / "platforms" / "feishu" / "feishu_comment.py"

    assert _direct_calls(gateway, "AIAgent") == []  # M8 routes hygiene through Core
    assert _direct_calls(feishu, "AIAgent") == []
    assert len(_direct_calls(gateway, "create_managed_root_agent")) == 1
    assert len(_direct_calls(feishu, "create_managed_root_agent")) == 1


def test_request_identity_is_stable_for_redelivery_and_distinct_for_resume():
    from gateway.run import _gateway_core_request_id

    event = SimpleNamespace(message_id="platform-message-7", text="hello")
    assert _gateway_core_request_id(event, "session-1", None) == _gateway_core_request_id(
        event, "session-1", None
    )
    assert _gateway_core_request_id(event, "session-1", None).startswith("gateway-request-")

    resume_a = _gateway_core_request_id(
        SimpleNamespace(message_id=None, text=""), "session-1", "2026-08-04T01:00:00Z"
    )
    resume_b = _gateway_core_request_id(
        SimpleNamespace(message_id=None, text=""), "session-1", "2026-08-04T02:00:00Z"
    )
    assert resume_a != resume_b


def test_post_delivery_callback_is_generation_scoped_and_composable():
    from gateway.run import _register_core_delivery_ack

    callbacks = []

    class Adapter:
        def register_post_delivery_callback(self, session_key, callback, *, generation):
            callbacks.append((session_key, callback, generation))

    agent = SimpleNamespace(core_managed_root=True, ack_core_delivery=lambda: callbacks.append("ack"))
    assert _register_core_delivery_ack(Adapter(), "thread-1", 9, agent) is True
    assert callbacks[0][0::2] == ("thread-1", 9)
    callbacks[0][1]()
    assert callbacks[-1] == "ack"


def test_feishu_managed_response_defers_ack_until_delivery():
    from plugins.platforms.feishu.feishu_comment import _ManagedCommentResponse

    acknowledgements = []
    response = _ManagedCommentResponse("durable result", lambda: acknowledgements.append(1))

    assert str(response) == "durable result"
    assert acknowledgements == []
    response.ack_core_delivery()
    assert acknowledgements == [1]


def test_api_server_factory_injects_managed_root_query_and_shadow_bindings(monkeypatch):
    from gateway.config import Platform, PlatformConfig
    from gateway.run import GatewayRunner

    query = object()
    control = object()
    recorder = object()
    closer = MagicMock()
    bindings = SimpleNamespace(
        query_client=query,
        control_client=control,
        shadow_recorder=recorder,
        close=closer,
    )
    monkeypatch.setattr(
        "agent.core_runtime.managed_root.create_managed_root_api_bindings",
        MagicMock(return_value=bindings),
    )
    adapter_type = MagicMock(return_value=object())
    monkeypatch.setattr("gateway.platforms.api_server.APIServerAdapter", adapter_type)
    monkeypatch.setattr(
        "gateway.platforms.api_server.check_api_server_requirements",
        lambda: True,
    )
    runner = GatewayRunner.__new__(GatewayRunner)
    runner.config = SimpleNamespace(
        group_sessions_per_user=False,
        thread_sessions_per_user=False,
    )
    runner._session_db = SimpleNamespace(_db=object())
    config = PlatformConfig(enabled=True, extra={"key": "test-api-key"})

    runner._create_adapter(Platform.API_SERVER, config)

    call = adapter_type.call_args
    assert call.args[0].extra["core_candidate_commit"] == ""
    assert call.args[0].extra["core_candidate_tree"] == ""
    assert call.kwargs == {
        "core_query_client": query,
        "core_control_client": control,
        "core_shadow_recorder": recorder,
        "core_close": closer,
    }
