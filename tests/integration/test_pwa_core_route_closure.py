from __future__ import annotations

import asyncio
import os
from pathlib import Path
import socket
import subprocess
import threading
import time

from aiohttp import ClientSession, web
import pytest

from agent.core_contracts.contract_binding import CONTRACT_DIGEST
from agent.core_runtime.adoption import (
    AcquisitionReason,
    AdoptionCoordinator,
    AdoptionMode,
)
from agent.core_runtime.managed_root import (
    REGISTRY_DIGEST,
    RUNTIME_DOMAIN,
    create_managed_root_api_bindings,
)
from agent.core_runtime.repository import CoreExecutionRepository
from gateway.config import PlatformConfig
from gateway.platforms.api_server import APIServerAdapter
from hermes_state import SessionDB


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


async def _wait_for_health(base_url: str, process: subprocess.Popen[str]) -> None:
    deadline = time.monotonic() + 15
    async with ClientSession() as client:
        while time.monotonic() < deadline:
            if process.poll() is not None:
                stdout, stderr = process.communicate()
                raise AssertionError(f"PWA exited early\n{stdout}\n{stderr}")
            try:
                async with client.get(f"{base_url}/api/health") as response:
                    if response.status == 200:
                        return
            except Exception:
                pass
            await asyncio.sleep(0.05)
    raise AssertionError("PWA health endpoint did not become ready")


@pytest.mark.asyncio
async def test_real_pwa_core_http_worker_owns_delayed_interleaved_transcript(tmp_path):
    pwa_root = Path(os.environ.get("PHASE4_PWA_ROOT", r"D:\hwt\p4close-pwa"))
    if not (pwa_root / "src/server/index.js").is_file():
        pytest.skip("Phase 4 PWA candidate is not available")

    state_path = tmp_path / "state.db"
    session_id = "integration-session"
    mobile_message = "mobile exact instruction"
    assistant_message = "assistant exact response"
    db = SessionDB(state_path)
    db.create_session(session_id, "api_server", cwd=str(tmp_path))
    db.append_message(session_id, "user", "desktop before admission")

    repository = CoreExecutionRepository(db)
    coordinator = AdoptionCoordinator(repository)
    state = coordinator.initialize_domain(
        str(RUNTIME_DOMAIN),
        mode=AdoptionMode.CORE_AUTHORITY,
        contract_digest=CONTRACT_DIGEST,
        registry_digest=REGISTRY_DIGEST,
    )
    coordinator.acquire_owner(
        str(RUNTIME_DOMAIN),
        candidate_owner_instance_id="pwa-route-closure-test",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=state,
    )

    worker_started = threading.Event()
    allow_worker_write = threading.Event()
    projection_emitted = threading.Event()
    allow_terminal = threading.Event()

    class DelayedPersistingAgent:
        def __init__(self, *, stream_delta_callback=None, session_id=None, **_kwargs):
            self._stream_delta_callback = stream_delta_callback
            self._session_id = session_id

        def run_conversation(self, user_message, conversation_history=None, **_kwargs):
            assert any(
                item.get("content") == "desktop before admission"
                for item in (conversation_history or [])
            )
            assert not any(
                item.get("content") == "desktop during admission"
                for item in (conversation_history or [])
            )
            worker_started.set()
            assert allow_worker_write.wait(10)
            db.append_message(self._session_id, "user", user_message)
            if self._stream_delta_callback is not None:
                self._stream_delta_callback("live projection delta")
            projection_emitted.set()
            assert allow_terminal.wait(10)
            db.append_message(self._session_id, "assistant", assistant_message)
            return {"final_response": assistant_message}

        def interrupt(self, _reason):
            return True

        def close(self):
            return None

    adapter_holder = {}

    def executor_factory_builder(service):
        def executor_factory(bound, context):
            return adapter_holder["adapter"].create_core_managed_root_worker(
                bound, context, service
            )

        return executor_factory

    bindings = create_managed_root_api_bindings(
        db,
        cursor_secret=b"phase4-integration-secret",
        executor_factory_builder=executor_factory_builder,
    )
    assert bindings is not None and bindings.control_client is not None
    adapter = APIServerAdapter(
        PlatformConfig(
            enabled=True,
            extra={
                "key": "phase4-integration-secret",
                "core_candidate_commit": "0" * 40,
                "core_candidate_tree": "0" * 40,
            },
        ),
        core_query_client=bindings.query_client,
        core_control_client=bindings.control_client,
        core_shadow_recorder=bindings.shadow_recorder,
        core_close=bindings.close,
    )
    adapter._session_db = db
    adapter._create_agent = lambda **kwargs: DelayedPersistingAgent(**kwargs)
    adapter_holder["adapter"] = adapter

    core_app = web.Application()
    adapter._register_core_routes(core_app)
    runner = web.AppRunner(core_app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    core_port = int(runner.addresses[0][1])

    pwa_port = _free_port()
    env = {
        **os.environ,
        "PORT": str(pwa_port),
        "APP_TOKEN": "",
        "HERMES_STATE_DB": str(state_path),
        "THREAD_RUNS_FILE": str(tmp_path / "thread-runs.json"),
        "LEGACY_TASKS_FILE": str(tmp_path / "tasks.json"),
        "TRACKING_BINDING_FILE": str(tmp_path / "tracking.json"),
        "HERMES_API_URL": f"http://127.0.0.1:{core_port}",
        "HERMES_API_KEY": "phase4-integration-secret",
        "HERMES_MODEL": "hermes-agent",
        "DESKTOP_SESSION_SOURCES": "api_server",
        "DESKTOP_NOTIFY_WATCH_MS": "0",
    }
    pwa = subprocess.Popen(
        ["node", "src/server/index.js"],
        cwd=pwa_root,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    pwa_url = f"http://127.0.0.1:{pwa_port}"
    try:
        await _wait_for_health(pwa_url, pwa)
        async with ClientSession() as client:
            async with client.post(
                f"{pwa_url}/api/threads/{session_id}/message",
                json={"message": mobile_message},
            ) as response:
                payload = await response.json()
                assert response.status == 202, payload

            assert worker_started.wait(5)
            db.append_message(session_id, "user", "desktop during admission")
            before = db.get_messages_as_conversation(session_id)
            assert [item["content"] for item in before] == [
                "desktop before admission",
                "desktop during admission",
            ]

            allow_worker_write.set()
            assert projection_emitted.wait(5)
            projection_deadline = time.monotonic() + 3
            projected = None
            while time.monotonic() < projection_deadline:
                async with client.get(f"{pwa_url}/api/threads/{session_id}") as response:
                    projected = await response.json()
                    assert response.status == 200
                if "live projection delta" in projected["thread"]["run"]["output"]:
                    break
                await asyncio.sleep(0.05)
            assert projected is not None
            assert "live projection delta" in projected["thread"]["run"]["output"]
            mid = db.get_messages_as_conversation(session_id)
            assert [item["content"] for item in mid].count(mobile_message) == 1
            assert assistant_message not in [item["content"] for item in mid]

            allow_terminal.set()
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                messages = db.get_messages_as_conversation(session_id)
                if assistant_message in [item["content"] for item in messages]:
                    break
                await asyncio.sleep(0.05)
            contents = [item["content"] for item in messages]
            assert contents == [
                "desktop before admission",
                "desktop during admission",
                mobile_message,
                assistant_message,
            ]
            assert contents.count(mobile_message) == 1
            assert contents.count(assistant_message) == 1

            async with client.get(f"{pwa_url}/api/threads/{session_id}") as response:
                visible = await response.json()
                assert response.status == 200
            visible_contents = [
                item["content"] for item in visible["thread"]["messages"]
            ]
            assert visible_contents == contents
    finally:
        allow_worker_write.set()
        allow_terminal.set()
        pwa.terminate()
        try:
            await asyncio.to_thread(pwa.wait, 5)
        except subprocess.TimeoutExpired:
            pwa.kill()
            await asyncio.to_thread(pwa.wait, 5)
        await runner.cleanup()
        bindings.close()
        db.close()
