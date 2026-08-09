from __future__ import annotations

import asyncio
import sqlite3
import threading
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
    event_loop_thread = threading.get_ident()

    def renew(db):
        calls.append((db, threading.get_ident()))
        runner._running = False
        return True

    monkeypatch.setattr(
        "agent.core_runtime.managed_root.renew_managed_root_owner",
        renew,
    )

    await runner._managed_root_owner_lease_watcher(interval=0)

    assert len(calls) == 1
    assert calls[0][0] is runner._session_db._db
    assert calls[0][1] != event_loop_thread


@pytest.mark.asyncio
async def test_managed_root_lease_contention_retries_before_safety_margin(
    monkeypatch,
):
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner._shutdown_event = asyncio.Event()
    runner._session_db = SimpleNamespace(_db=object())
    runner._external_drain_active = False
    calls = 0

    def renew(_db):
        nonlocal calls
        calls += 1
        if calls == 1:
            exc = sqlite3.OperationalError("database is locked")
            exc.sqlite_errorcode = sqlite3.SQLITE_BUSY
            raise exc
        runner._running = False
        return True

    async def stop():
        raise AssertionError("transient contention must not stop Gateway")

    runner.stop = stop
    monkeypatch.setattr(
        "agent.core_runtime.managed_root.renew_managed_root_owner",
        renew,
    )

    await runner._managed_root_owner_lease_watcher(interval=0)

    assert calls == 2
    assert runner._external_drain_active is False


@pytest.mark.asyncio
async def test_managed_root_lease_contention_stops_at_safety_margin(monkeypatch):
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner._shutdown_event = asyncio.Event()
    runner._session_db = SimpleNamespace(_db=object())
    runner._external_drain_active = False
    stopped = asyncio.Event()

    def renew(_db):
        exc = sqlite3.OperationalError("database is locked")
        exc.sqlite_errorcode = sqlite3.SQLITE_LOCKED
        raise exc

    async def stop():
        runner._running = False
        stopped.set()

    runner.stop = stop
    monkeypatch.setattr(
        "gateway.run._MANAGED_ROOT_LEASE_SAFETY_MARGIN_SECONDS",
        31.0,
    )
    monkeypatch.setattr(
        "agent.core_runtime.managed_root.renew_managed_root_owner",
        renew,
    )

    await runner._managed_root_owner_lease_watcher(interval=0)
    await asyncio.wait_for(stopped.wait(), timeout=1)

    assert runner._external_drain_active is True


@pytest.mark.asyncio
async def test_managed_root_lease_false_exits_without_stopping(monkeypatch):
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner._shutdown_event = asyncio.Event()
    runner._session_db = SimpleNamespace(_db=object())
    runner._external_drain_active = False

    async def stop():
        raise AssertionError("non-authority watcher exit must not stop Gateway")

    runner.stop = stop
    monkeypatch.setattr(
        "agent.core_runtime.managed_root.renew_managed_root_owner",
        lambda _db: False,
    )

    await runner._managed_root_owner_lease_watcher(interval=0)

    assert runner._external_drain_active is False


@pytest.mark.asyncio
async def test_busy_word_without_sqlite_contention_code_fails_closed(monkeypatch):
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner._shutdown_event = asyncio.Event()
    runner._session_db = SimpleNamespace(_db=object())
    runner._external_drain_active = False
    stopped = asyncio.Event()

    def renew(_db):
        exc = sqlite3.OperationalError("busy device, not SQLite contention")
        exc.sqlite_errorcode = sqlite3.SQLITE_IOERR
        raise exc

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
