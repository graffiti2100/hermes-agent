from types import SimpleNamespace

import pytest

from agent.core_client_public import (
    CONTRACT_VERSION,
    CancelReasonCodeV1,
    CancelRequestV1,
    CommandKeyV1,
    CommandKindV1,
    ControlHeaderV1,
    ControlReceiptV1,
    ReceiptDispositionV1,
)
from tui_gateway import server


def _snapshot(*, phase="running", terminal_state=None, revision=3):
    return SimpleNamespace(
        execution_id="exec-tui-1",
        execution_class=SimpleNamespace(value="managed_root"),
        runtime_domain_id="domain-tui",
        execution_phase=SimpleNamespace(value=phase),
        terminal_state=(
            None if terminal_state is None else SimpleNamespace(value=terminal_state)
        ),
        execution_revision=revision,
        latest_important_event_sequence=revision,
    )


class QueryClient:
    def __init__(self):
        self.snapshot = _snapshot()
        self.events = ()
        self.get_calls = 0
        self.event_calls = 0

    def get_execution(self, execution_id):
        assert execution_id == "exec-tui-1"
        self.get_calls += 1
        return self.snapshot

    def read_events(self, query):
        assert query.execution_id == "exec-tui-1"
        self.event_calls += 1
        return SimpleNamespace(
            snapshot=self.snapshot,
            events=self.events,
            next_cursor=None,
            has_more=False,
        )


@pytest.fixture(autouse=True)
def _reset_core_clients():
    server._configure_core_clients(query_client=None, control_client=None)
    server._sessions.clear()
    yield
    server._configure_core_clients(query_client=None, control_client=None)
    server._sessions.clear()


def test_bind_and_reconnect_rebuild_from_durable_snapshot_and_events(monkeypatch):
    query = QueryClient()
    emitted = []
    monkeypatch.setattr(
        server,
        "_emit",
        lambda event_type, sid, payload=None: emitted.append(
            (event_type, sid, payload)
        ),
    )
    server._sessions["ui-1"] = {
        "session_key": "thread-1",
        "transport_generation": 4,
    }
    server._configure_core_clients(query_client=query, control_client=object())

    snapshot = server._bind_core_execution("ui-1", "exec-tui-1")
    assert snapshot is query.snapshot
    assert query.get_calls == 1
    assert query.event_calls == 1
    assert server._sessions["ui-1"]["core_projection_unknown"] is False
    assert emitted[0][0] == "core.execution.snapshot"

    server._mark_core_transport_unknown("ui-1")
    assert server._sessions["ui-1"]["core_projection_unknown"] is True
    assert server._sessions["ui-1"]["core_snapshot"] is query.snapshot

    query.snapshot = _snapshot(
        phase="terminal", terminal_state="completed", revision=6
    )
    refreshed = server._refresh_core_projection("ui-1")
    assert refreshed.terminal_state.value == "completed"
    assert server._sessions["ui-1"]["core_projection_unknown"] is False
    assert emitted[-1][2]["terminal_state"] == "completed"


def test_disconnect_or_query_failure_never_infers_terminal(monkeypatch):
    query = QueryClient()
    server._sessions["ui-1"] = {"session_key": "thread-1"}
    server._configure_core_clients(query_client=query, control_client=object())
    server._bind_core_execution("ui-1", "exec-tui-1")

    def unavailable(_execution_id):
        raise RuntimeError("transport unavailable")

    query.get_execution = unavailable
    assert server._refresh_core_projection("ui-1") is None
    session = server._sessions["ui-1"]
    assert session["core_projection_unknown"] is True
    assert session["core_snapshot"].terminal_state is None


def test_binding_fails_closed_without_typed_query_client():
    server._sessions["ui-1"] = {"session_key": "thread-1"}

    with pytest.raises(RuntimeError, match="Core query client"):
        server._bind_core_execution("ui-1", "exec-tui-1")


def _cancel_request():
    key = CommandKeyV1("domain-tui", "request-cancel-1")
    return CancelRequestV1(
        ControlHeaderV1(
            CONTRACT_VERSION,
            "a" * 64,
            "domain-tui",
            1,
            "b" * 64,
            key,
        ),
        "exec-tui-1",
        CancelReasonCodeV1.USER_REQUESTED,
        "desktop stop",
        3,
    )


def _cancel_receipt(request):
    return ControlReceiptV1(
        CONTRACT_VERSION,
        request.header.command_key,
        "c" * 64,
        ReceiptDispositionV1.APPLIED,
        CommandKindV1.CANCEL,
        request.execution_id,
        4,
        1,
        "2026-08-04T00:00:00.000Z",
        None,
    )


def test_cancel_uses_typed_control_and_recovers_response_loss_from_receipt():
    query = QueryClient()
    request = _cancel_request()
    receipt = _cancel_receipt(request)
    query.get_command_receipt = lambda key: receipt
    control = SimpleNamespace(cancel=lambda _request: (_ for _ in ()).throw(TimeoutError()))
    server._sessions["ui-1"] = {
        "core_execution_id": "exec-tui-1",
        "session_key": "thread-1",
    }
    server._configure_core_clients(query_client=query, control_client=control)

    assert server._cancel_core_execution("ui-1", request) is receipt
    assert query.get_calls == 1
    assert server._sessions["ui-1"]["core_projection_unknown"] is False


def test_cancel_rejects_local_or_wrong_execution_requests_before_control():
    query = QueryClient()
    control = SimpleNamespace(cancel=lambda _request: pytest.fail("must not cancel"))
    server._sessions["ui-1"] = {
        "core_execution_id": "exec-other",
        "session_key": "thread-1",
    }
    server._configure_core_clients(query_client=query, control_client=control)

    with pytest.raises(ValueError, match="identity mismatch"):
        server._cancel_core_execution("ui-1", _cancel_request())
