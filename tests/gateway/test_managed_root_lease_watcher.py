from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from gateway.run import GatewayRunner


@pytest.mark.asyncio
async def test_managed_root_lease_watcher_renews_while_running(monkeypatch):
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner._shutdown_event = asyncio.Event()
    runner._session_db = SimpleNamespace(_db=object())
    calls = []

    def renew(db):
        calls.append(db)
        runner._running = False
        return True

    monkeypatch.setattr(
        "agent.core_runtime.managed_root.renew_managed_root_owner",
        renew,
    )

    await runner._managed_root_owner_lease_watcher(interval=0)

    assert calls == [runner._session_db._db]


@pytest.mark.asyncio
async def test_managed_root_lease_conflict_stops_gateway_fail_closed(monkeypatch):
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner._shutdown_event = asyncio.Event()
    runner._session_db = SimpleNamespace(_db=object())
    runner._external_drain_active = False
    stopped = asyncio.Event()

    def renew(_db):
        raise RuntimeError("lease lost")

    async def stop():
        runner._running = False
        stopped.set()

    runner.stop = stop
    monkeypatch.setattr(
        "agent.core_runtime.managed_root.renew_managed_root_owner",
        renew,
    )

    await runner._managed_root_owner_lease_watcher(interval=0)
    await asyncio.wait_for(stopped.wait(), timeout=1)

    assert runner._external_drain_active is True
