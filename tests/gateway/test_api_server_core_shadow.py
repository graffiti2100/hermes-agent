"""Wave 3A M4 contract tests for the inert API Core adapter."""

from __future__ import annotations

import asyncio
import threading
from unittest.mock import MagicMock, patch

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from agent.core_client_public import (
    AdoptionModeV1,
    CancelReasonCodeV1,
    CancelRequestV1,
    CommandKeyV1,
    CommandKindV1,
    ControlHeaderV1,
    ControlReceiptV1,
    CoreCapabilitiesV1,
    FeatureV1,
    ReceiptDispositionV1,
    canonical_json_bytes,
)
from gateway.config import PlatformConfig
from gateway.platforms.api_server import APIServerAdapter


CONTRACT_DIGEST = "a7601130ef348b09c29fa42f78edbf8ea99bf28b843cf2d52a1d748c590482b7"
REGISTRY_DIGEST = "067a18fa55f517da31a32a84d44d77e02bd478061aad2a19a14454a5f8303931"


class _QueryClient:
    def __init__(self, mode: AdoptionModeV1 = AdoptionModeV1.LEGACY_AUTHORITY):
        self.mode = mode

    def capabilities(self) -> CoreCapabilitiesV1:
        return CoreCapabilitiesV1(
            contract_version="1",
            contract_digest=CONTRACT_DIGEST,
            server_instance_id="server-test",
            runtime_domain_id="domain.main",
            adoption_mode=self.mode,
            adoption_generation=1,
            registry_digest=REGISTRY_DIGEST,
            max_page_size=100,
            features=(
                FeatureV1.APPROVAL,
                FeatureV1.COMPRESSION,
                FeatureV1.CURSOR,
                FeatureV1.LEGACY_DRAIN_PROJECTION,
            ),
        )


def _cancel_request() -> CancelRequestV1:
    return CancelRequestV1(
        header=ControlHeaderV1(
            contract_version="1",
            contract_digest=CONTRACT_DIGEST,
            runtime_domain_id="domain.main",
            expected_adoption_generation=1,
            expected_registry_digest=REGISTRY_DIGEST,
            command_key=CommandKeyV1("domain.main", "cancel-1"),
        ),
        execution_id="exec-1",
        reason_code=CancelReasonCodeV1.USER_REQUESTED,
        reason_detail="requested by API client",
        expected_execution_revision=3,
    )


def _cancel_receipt() -> ControlReceiptV1:
    return ControlReceiptV1(
        contract_version="1",
        command_key=CommandKeyV1("domain.main", "cancel-1"),
        command_fingerprint="0" * 64,
        disposition=ReceiptDispositionV1.APPLIED,
        command_kind=CommandKindV1.CANCEL,
        execution_id="exec-1",
        execution_revision=4,
        adoption_generation=1,
        accepted_at="2026-08-04T00:00:00.000Z",
        terminal_state=None,
    )


def _app(adapter: APIServerAdapter) -> web.Application:
    app = web.Application()
    app.router.add_post("/v1/runs", adapter._handle_runs)
    app.router.add_get("/v1/runs", adapter._handle_list_runs)
    app.router.add_get("/v1/runs/{run_id}", adapter._handle_get_run)
    app.router.add_post("/v1/runs/{run_id}/stop", adapter._handle_stop_run)
    adapter._register_core_routes(app)
    return app


@pytest.mark.asyncio
async def test_core_capabilities_route_uses_injected_client_and_existing_auth() -> None:
    query = _QueryClient()
    adapter = APIServerAdapter(
        PlatformConfig(
            enabled=True,
            extra={
                "key": "sk-secret",
                "core_candidate_commit": "c" * 40,
                "core_candidate_tree": "d" * 40,
            },
        ),
        core_query_client=query,
        core_control_client=MagicMock(),
    )
    async with TestClient(TestServer(_app(adapter))) as client:
        denied = await client.get("/v1/core/capabilities")
        denied_data = await denied.json()
        accepted = await client.get(
            "/v1/core/capabilities",
            headers={"Authorization": "Bearer sk-secret"},
        )
        accepted_data = await accepted.json()

    assert denied.status == 401
    assert denied_data["code"] == "unauthenticated"
    assert accepted.status == 200
    assert accepted_data["adoption_mode"] == "LEGACY_AUTHORITY"
    assert accepted.headers["X-Hermes-Core-Candidate-Commit"] == "c" * 40
    assert accepted.headers["X-Hermes-Core-Candidate-Tree"] == "d" * 40


@pytest.mark.asyncio
async def test_core_shadow_records_evidence_without_core_admission() -> None:
    query = _QueryClient(AdoptionModeV1.CORE_SHADOW)
    control = MagicMock()
    shadow = MagicMock()
    adapter = APIServerAdapter(
        PlatformConfig(enabled=True, extra={}),
        core_query_client=query,
        core_control_client=control,
        core_shadow_recorder=shadow,
    )
    mock_agent = MagicMock()
    mock_agent.run_conversation.return_value = {"final_response": "done"}
    mock_agent.session_prompt_tokens = 0
    mock_agent.session_completion_tokens = 0
    mock_agent.session_total_tokens = 0

    async with TestClient(TestServer(_app(adapter))) as client:
        with patch.object(adapter, "_create_agent", return_value=mock_agent):
            response = await client.post("/v1/runs", json={"input": "hello"})
            run_id = (await response.json())["run_id"]
            for _ in range(40):
                if run_id not in adapter._active_run_tasks:
                    break
                await asyncio.sleep(0.025)

    assert response.status == 202
    control.admit.assert_not_called()
    assert shadow.call_count >= 2
    states = [call.args[0]["state"] for call in shadow.call_args_list]
    assert states[0] == "observed"
    assert states[-1] == "terminal"


@pytest.mark.asyncio
async def test_core_cancel_route_requires_canonical_v1_and_returns_receipt() -> None:
    control = MagicMock()
    control.cancel.return_value = _cancel_receipt()
    adapter = APIServerAdapter(
        PlatformConfig(enabled=True, extra={}),
        core_query_client=_QueryClient(),
        core_control_client=control,
    )
    request = _cancel_request()

    async with TestClient(TestServer(_app(adapter))) as client:
        rejected = await client.post(
            "/v1/core/commands/cancel",
            json={
                "execution_id": "exec-1",
                "expected_execution_revision": 3,
                "header": {},
                "reason_code": "user_requested",
                "reason_detail": "requested by API client",
            },
        )
        accepted = await client.post(
            "/v1/core/commands/cancel",
            data=canonical_json_bytes(request),
            headers={"Content-Type": "application/json"},
        )
        accepted_data = await accepted.json()

    assert rejected.status == 400
    assert accepted.status == 200
    assert accepted_data["terminal_state"] is None
    control.cancel.assert_called_once_with(request)


@pytest.mark.asyncio
async def test_core_outage_fails_closed_without_legacy_cache_write() -> None:
    adapter = APIServerAdapter(PlatformConfig(enabled=True, extra={}))
    before = dict(adapter._run_statuses)

    async with TestClient(TestServer(_app(adapter))) as client:
        response = await client.get("/v1/core/capabilities")

    assert response.status == 503
    assert adapter._run_statuses == before


@pytest.mark.asyncio
async def test_core_authority_retires_legacy_run_cache_without_get_or_outage_writes() -> None:
    adapter = APIServerAdapter(
        PlatformConfig(enabled=True, extra={}),
        core_query_client=_QueryClient(AdoptionModeV1.CORE_AUTHORITY),
        core_control_client=MagicMock(),
    )
    adapter._run_statuses["legacy-active"] = {
        "run_id": "legacy-active",
        "status": "running",
        "created_at": 1.0,
        "updated_at": 2.0,
    }
    before = {key: dict(value) for key, value in adapter._run_statuses.items()}

    async with TestClient(TestServer(_app(adapter))) as client:
        detail = await client.get("/v1/runs/legacy-active")
        detail_data = await detail.json()
        listing = await client.get("/v1/runs")
        list_data = await listing.json()
        admit = await client.post("/v1/runs", json={"input": "must not dispatch"})
        stop = await client.post("/v1/runs/legacy-active/stop")

    assert detail_data["status"] == "interrupted"
    assert detail_data["truth_state"] == "unknown"
    assert detail_data["authority_source"] == "legacy_history"
    assert list_data["data"][0] == detail_data
    assert admit.status == 409
    assert stop.status == 409
    assert adapter._run_statuses == before


@pytest.mark.asyncio
async def test_local_task_cancel_is_not_terminal_cancelled_while_worker_lives() -> None:
    adapter = APIServerAdapter(PlatformConfig(enabled=True, extra={}))
    ready = threading.Event()
    release = threading.Event()
    mock_agent = MagicMock()

    def _run_conversation(**_kwargs):
        ready.set()
        release.wait(timeout=5)
        return {"final_response": "worker finished"}

    mock_agent.run_conversation.side_effect = _run_conversation
    mock_agent.interrupt.side_effect = lambda *_args: None
    mock_agent.session_prompt_tokens = 0
    mock_agent.session_completion_tokens = 0
    mock_agent.session_total_tokens = 0

    try:
        async with TestClient(TestServer(_app(adapter))) as client:
            with patch.object(adapter, "_create_agent", return_value=mock_agent):
                started = await client.post("/v1/runs", json={"input": "hello"})
                run_id = (await started.json())["run_id"]
                assert ready.wait(timeout=2)
                stopped = await client.post(f"/v1/runs/{run_id}/stop")
                assert stopped.status == 200
                assert adapter._run_statuses[run_id]["status"] == "stopping"
    finally:
        release.set()
