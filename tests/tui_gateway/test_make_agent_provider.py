"""Desktop/TUI construction tests for the Phase 4 Core authority boundary."""

from unittest.mock import MagicMock, patch


def _build(*, config=None, model_override=None, session_db=None):
    client = MagicMock(name="core-client")
    with (
        patch("tui_gateway.server._load_cfg", return_value=config or {"agent": {}, "model": {"default": "default-model"}}),
        patch("tui_gateway.server._resolve_startup_runtime", return_value=("default-model", "ignored-provider")),
        patch("agent.core_surface_runtime.create_local_core_http_client", return_value=client),
        patch("agent.core_client_public.CoreManagedSurfaceAgent") as surface,
    ):
        from tui_gateway.server import _make_agent

        _make_agent(
            "sid-1",
            "thread-1",
            session_id="session-1",
            session_db=session_db,
            model_override=model_override,
        )
    return client, surface.call_args.kwargs


def test_make_agent_uses_fixed_core_executor_and_client():
    client, kwargs = _build()
    assert kwargs["client"] is client
    assert kwargs["registered_executor_id"] == "tui_foreground_managed_root"
    assert kwargs["thread_key"] == "thread-1"
    assert kwargs["session_id"] == "session-1"
    assert kwargs["platform"] == "tui"


def test_make_agent_passes_durable_operation_store_to_managed_surface():
    session_db = object()
    _client, kwargs = _build(session_db=session_db)
    assert kwargs["session_db"] is session_db


def test_make_agent_accepts_model_but_not_provider_authority_fields():
    _client, kwargs = _build(model_override={
        "model": "zai/glm-5.1",
        "provider": "zai",
        "base_url": "https://untrusted.example/v1",
        "api_key": "must-not-cross",
        "api_mode": "chat_completions",
    })
    assert kwargs["model"] == "zai/glm-5.1"
    for forbidden in ("provider", "base_url", "api_key", "api_mode", "credential_pool", "enabled_toolsets"):
        assert forbidden not in kwargs


def test_make_agent_forwards_only_bounded_system_instructions():
    _client, kwargs = _build(config={"agent": {"system_prompt": ["one", "two"]}})
    assert kwargs["ephemeral_system_prompt"] == "one\ntwo"


def test_make_agent_tolerates_null_config_sections():
    _client, kwargs = _build(config={"agent": None, "display": None, "model": None})
    assert kwargs["ephemeral_system_prompt"] is None


def test_probe_config_health_still_flags_null_sections():
    from tui_gateway.server import _probe_config_health

    assert _probe_config_health({"agent": {"x": 1}}) == ""
    message = _probe_config_health({"agent": None, "display": None, "model": {}})
    assert "agent" in message and "display" in message
