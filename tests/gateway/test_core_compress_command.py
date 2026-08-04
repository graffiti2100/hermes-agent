from __future__ import annotations

import ast
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from agent.core_contracts.contract_binding import CONTRACT_DIGEST
from agent.core_runtime.adoption import (
    AcquisitionReason,
    AdoptionCoordinator,
    AdoptionMode,
)
from agent.core_runtime.compression import CoreCompressionCoordinator
from agent.core_runtime.repository import CoreExecutionRepository
from gateway.config import GatewayConfig, Platform, PlatformConfig
from gateway.platforms.base import MessageEvent
from gateway.session import SessionEntry, SessionSource, build_session_key
from hermes_state import SessionDB


ROOT = Path(__file__).resolve().parents[2]
CONTRACT = CONTRACT_DIGEST
REGISTRY = "067a18fa55f517da31a32a84d44d77e02bd478061aad2a19a14454a5f8303931"


def _direct_calls(path: Path, name: str):
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    return [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == name
    ]


def test_gateway_hygiene_and_slash_compress_have_no_local_agent_constructor():
    assert _direct_calls(ROOT / "gateway" / "run.py", "AIAgent") == []
    assert _direct_calls(ROOT / "gateway" / "slash_commands.py", "AIAgent") == []
    assert len(
        _direct_calls(
            ROOT / "gateway" / "run.py",
            "admit_gateway_compression_if_authoritative",
        )
    ) == 1
    assert len(
        _direct_calls(
            ROOT / "gateway" / "slash_commands.py",
            "admit_gateway_compression_if_authoritative",
        )
    ) == 1


@pytest.mark.asyncio
async def test_slash_compress_uses_one_core_command_and_null_thread_key(tmp_path):
    from gateway.run import GatewayRunner

    db = SessionDB(tmp_path / "state.db")
    repository = CoreExecutionRepository(db)
    state = AdoptionCoordinator(repository).initialize_domain(
        "gateway-managed-root-v1",
        mode=AdoptionMode.CORE_AUTHORITY,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    AdoptionCoordinator(repository).acquire_owner(
        "gateway-managed-root-v1",
        candidate_owner_instance_id="compress-gateway-fixture",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=state,
    )
    db.create_session("sess-core", "gateway")
    source = SessionSource(
        platform=Platform.TELEGRAM,
        user_id="u1",
        chat_id="c1",
        user_name="tester",
        chat_type="dm",
    )
    entry = SessionEntry(
        session_key=build_session_key(source),
        session_id="sess-core",
        created_at=datetime.now(),
        updated_at=datetime.now(),
        platform=Platform.TELEGRAM,
        chat_type="dm",
    )
    history = [
        {"role": "user", "content": "one"},
        {"role": "assistant", "content": "two"},
        {"role": "user", "content": "three"},
        {"role": "assistant", "content": "four"},
    ]
    runner = object.__new__(GatewayRunner)
    runner.config = GatewayConfig(
        platforms={Platform.TELEGRAM: PlatformConfig(enabled=True, token="***")}
    )
    runner._session_db = db
    runner.session_store = MagicMock()
    runner.session_store.get_or_create_session.return_value = entry
    runner.session_store.load_transcript.return_value = history
    runner.session_store.update_session = MagicMock()

    agent = MagicMock()
    agent.session_id = "sess-core"
    agent._last_compaction_in_place = True
    agent._cached_system_prompt = ""
    agent.tools = None
    agent.context_compressor.has_content_to_compress.return_value = True
    agent._compress_context.return_value = (list(history), "")

    with (
        patch("gateway.run._resolve_runtime_agent_kwargs", return_value={"api_key": "fixture"}),
        patch("gateway.run._resolve_gateway_model", return_value="fixture-model"),
        patch("run_agent.AIAgent", return_value=agent),
        patch("agent.model_metadata.estimate_request_tokens_rough", return_value=100),
    ):
        result = await runner._handle_compress_command(
            MessageEvent(text="/compress", source=source, message_id="compress-event-1")
        )

    snapshot = CoreCompressionCoordinator(db).query("sess-core")
    execution = db._conn.execute(
        "SELECT execution_id,thread_key FROM core_executions"
    ).fetchone()
    operation = db._conn.execute(
        "SELECT execution_id FROM core_compression_operations"
    ).fetchone()
    assert "Approx request size" in result
    assert snapshot.state.value == "succeeded"
    assert execution["thread_key"] is None
    assert operation["execution_id"] == execution["execution_id"]
    assert db._conn.execute("SELECT count(*) FROM core_execution_commands").fetchone()[0] == 1
    db.close()
