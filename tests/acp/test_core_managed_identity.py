import json
from types import SimpleNamespace
from unittest.mock import MagicMock

from acp_adapter.session import SessionManager
from hermes_state import SessionDB


IDENTITY = {
    "execution_id": "exec-acp-1",
    "runtime_domain_id": "domain-acp",
    "profile_id": "managed-profile",
    "profile_revision": 2,
    "profile_digest": "3" * 64,
    "runtime_epoch": 5,
    "owner_generation": 9,
    "factory_digest": "4" * 64,
}


def _persist_managed_session(db, session_id="acp-managed"):
    db.create_session(
        session_id=session_id,
        source="acp",
        model="managed",
        model_config={"cwd": "/work", "core_managed_identity_v1": IDENTITY},
    )
    return session_id


def test_restore_rejects_managed_identity_without_registered_factory(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    session_id = _persist_managed_session(db)
    local_factory = MagicMock()
    manager = SessionManager(agent_factory=local_factory, db=db)

    assert manager.get_session(session_id) is None
    local_factory.assert_not_called()


def test_restore_and_memory_reconnect_revalidate_through_managed_factory(tmp_path):
    from agent.core_client_public import ManagedRootAdoptionV1

    db = SessionDB(tmp_path / "state.db")
    session_id = _persist_managed_session(db)
    managed_agent = SimpleNamespace(model="managed", session_id=session_id)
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
    local_factory = MagicMock()
    manager = SessionManager(
        agent_factory=local_factory,
        db=db,
        managed_root_factory=factory,
    )

    restored = manager.get_session(session_id)
    assert restored is not None
    assert restored.agent is managed_agent
    assert restored.core_snapshot is snapshot
    assert restored.managed_identity.runtime_epoch == 5
    assert factory.adopt.call_count == 1
    local_factory.assert_not_called()

    reconnected = manager.get_session(session_id)
    assert reconnected is restored
    assert factory.adopt.call_count == 2
    local_factory.assert_not_called()


def test_persist_preserves_exact_managed_identity_cache(tmp_path):
    from agent.core_client_public import ManagedRootAdoptionV1

    db = SessionDB(tmp_path / "state.db")
    session_id = _persist_managed_session(db)
    agent = SimpleNamespace(model="managed", session_id=session_id)
    snapshot = SimpleNamespace(
        execution_id=IDENTITY["execution_id"],
        runtime_domain_id=IDENTITY["runtime_domain_id"],
        execution_class=SimpleNamespace(value="managed_root"),
    )
    factory = MagicMock()
    factory.adopt.side_effect = lambda identity: ManagedRootAdoptionV1(
        identity=identity,
        snapshot=snapshot,
        agent=agent,
    )
    manager = SessionManager(db=db, managed_root_factory=factory)
    state = manager.get_session(session_id)

    manager.save_session(session_id)

    row = db.get_session(session_id)
    model_config = json.loads(row["model_config"])
    assert model_config["core_managed_identity_v1"] == IDENTITY


def test_managed_cancel_returns_receipt_without_setting_local_cancel(tmp_path):
    from agent.core_client_public import (
        CommandKeyV1,
        CommandKindV1,
        CONTRACT_VERSION,
        ControlReceiptV1,
        ManagedRootAdoptionV1,
        ReceiptDispositionV1,
    )

    db = SessionDB(tmp_path / "state.db")
    session_id = _persist_managed_session(db)
    agent = SimpleNamespace(model="managed", session_id=session_id)
    snapshot = SimpleNamespace(
        execution_id=IDENTITY["execution_id"],
        runtime_domain_id=IDENTITY["runtime_domain_id"],
        execution_class=SimpleNamespace(value="managed_root"),
    )
    factory = MagicMock()
    factory.adopt.side_effect = lambda identity: ManagedRootAdoptionV1(
        identity=identity,
        snapshot=snapshot,
        agent=agent,
    )
    factory.cancel.return_value = ControlReceiptV1(
        contract_version=CONTRACT_VERSION,
        command_key=CommandKeyV1(IDENTITY["runtime_domain_id"], "cancel-1"),
        command_fingerprint="7" * 64,
        disposition=ReceiptDispositionV1.APPLIED,
        command_kind=CommandKindV1.CANCEL,
        execution_id=IDENTITY["execution_id"],
        execution_revision=8,
        adoption_generation=IDENTITY["owner_generation"],
        accepted_at="2026-08-04T00:00:00.000Z",
        terminal_state=None,
    )
    manager = SessionManager(db=db, managed_root_factory=factory)
    state = manager.get_session(session_id)

    receipt = manager.cancel_managed_session(state)

    assert receipt.execution_id == IDENTITY["execution_id"]
    assert not state.cancel_event.is_set()
    factory.cancel.assert_called_once_with(state.managed_identity)
