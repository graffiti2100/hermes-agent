from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from cli import HermesCLI


IDENTITY = {
    "execution_id": "exec-cli-1",
    "runtime_domain_id": "domain-cli",
    "profile_id": "managed-profile",
    "profile_revision": 4,
    "profile_digest": "5" * 64,
    "runtime_epoch": 6,
    "owner_generation": 10,
    "factory_digest": "6" * 64,
}


def _cli(session_meta, factory=None):
    value = HermesCLI.__new__(HermesCLI)
    value.session_id = session_meta["id"]
    value._resumed = True
    value._session_db = MagicMock()
    value._session_db.get_session.return_value = session_meta
    value._session_db.resolve_resume_session_id.return_value = session_meta["id"]
    value.conversation_history = []
    value.agent = None
    value._core_managed_root_factory = factory
    value._console_print = MagicMock()
    value._restore_session_cwd = MagicMock()
    return value


def _meta(session_id="cli-managed"):
    return {
        "id": session_id,
        "title": "Managed",
        "model_config": {"cwd": "/work", "core_managed_identity_v1": IDENTITY},
    }


def test_preload_rejects_managed_session_without_factory_and_local_history():
    value = _cli(_meta())

    assert value._preload_resumed_session() is False
    value._session_db.get_messages_as_conversation.assert_not_called()
    assert value.agent is None


def test_preload_adopts_after_factory_revalidation_without_local_creator():
    from agent.core_client_public import ManagedRootAdoptionV1

    managed_agent = object()
    snapshot = SimpleNamespace(
        execution_id=IDENTITY["execution_id"],
        runtime_domain_id=IDENTITY["runtime_domain_id"],
        execution_class=SimpleNamespace(value="managed_root"),
    )
    factory = MagicMock()
    factory.adopt.side_effect = lambda identity: ManagedRootAdoptionV1(
        identity=identity,
        snapshot=snapshot,
        agent=managed_agent,
    )
    value = _cli(_meta(), factory)

    assert value._preload_resumed_session() is True
    assert value.agent is managed_agent
    assert value._core_execution_snapshot is snapshot
    value._session_db.get_messages_as_conversation.assert_not_called()


def test_resume_stale_managed_cache_fails_before_switching_or_ending_current():
    value = _cli(_meta("current"))
    value._resumed = False
    value.session_id = "current"
    value._session_db.get_session.return_value = _meta("target")
    value._session_db.resolve_resume_session_id.return_value = "target"
    value._core_managed_root_factory = MagicMock()
    value._core_managed_root_factory.adopt.side_effect = RuntimeError("stale cache")
    value._pending_resume_sessions = None

    with (
        patch("hermes_cli.main._resolve_session_by_name_or_id", return_value="target"),
        patch("cli._cprint"),
    ):
        value._handle_resume_command("/resume target")

    assert value.session_id == "current"
    value._session_db.end_session.assert_not_called()
    value._session_db.get_messages_as_conversation.assert_not_called()


def test_resume_from_managed_to_legacy_drops_managed_transport():
    value = _cli(_meta("current"))
    value._resumed = False
    value.session_id = "current"
    value.agent = MagicMock()
    value._core_managed_identity = object()
    value._core_execution_snapshot = object()
    value._session_db.get_session.return_value = {
        "id": "legacy-target",
        "title": "Legacy",
        "model_config": {"cwd": "/work"},
    }
    value._session_db.resolve_resume_session_id.return_value = "legacy-target"
    value._session_db.get_messages_as_conversation.return_value = []
    value._pending_resume_sessions = None

    with (
        patch(
            "hermes_cli.main._resolve_session_by_name_or_id",
            return_value="legacy-target",
        ),
        patch("cli._cprint"),
        patch("cli._sync_process_session_id"),
    ):
        value._handle_resume_command("/resume legacy-target")

    assert value.session_id == "legacy-target"
    assert value.agent is None
    assert value._core_managed_identity is None
    assert value._core_execution_snapshot is None
