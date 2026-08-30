from types import SimpleNamespace

import pytest

from agent.core_client_public import (
    CommandKindV1,
    CoreManagedSurfaceAgent,
)
from agent.core_client_public.encoding import canonical_sha256
from agent.core_projection_public import ProjectionEventKindV1
from hermes_state import SessionDB


class _AmbiguousAdmitClient:
    def __init__(self) -> None:
        self.requests = []

    def capabilities(self):
        return SimpleNamespace(
            runtime_domain_id="domain-1",
            contract_digest="c" * 64,
            adoption_generation=1,
            registry_digest="d" * 64,
        )

    def projection_capabilities(self):
        return SimpleNamespace(protocol_version="projection_events_v1")

    def admit(self, request):
        self.requests.append(request)
        if len(self.requests) == 1:
            raise ConnectionError("response lost after durable admission")
        return SimpleNamespace(execution_id="execution-1", execution_revision=1)

    def get_execution(self, execution_id):
        assert execution_id == "execution-1"
        return SimpleNamespace(
            execution_revision=2,
            terminal_state=SimpleNamespace(value="COMPLETED"),
            summary="done",
        )

    def get_command_receipt(self, command_key):
        assert command_key == self.requests[0].header.command_key
        return SimpleNamespace(
            command_key=command_key,
            command_kind=CommandKindV1.ADMIT,
            command_fingerprint=canonical_sha256(self.requests[0]),
            execution_id="execution-1",
            execution_revision=1,
        )

    def read_projection_events(self, query):
        return SimpleNamespace(
            events=(), read_watermark=0, next_sequence=0, has_more=False
        )


class _PagedProjectionClient(_AmbiguousAdmitClient):
    def __init__(self) -> None:
        super().__init__()
        self.queries = []
        self.snapshot_reads = 0

    def admit(self, request):
        self.requests.append(request)
        return SimpleNamespace(execution_id="execution-1", execution_revision=1)

    def read_projection_events(self, query):
        self.queries.append(query)
        if len(self.queries) == 1:
            assert query.since_sequence == 0
            return SimpleNamespace(
                events=tuple(
                    SimpleNamespace(
                        sequence=sequence,
                        event_id=f"projection-{sequence}",
                        kind=ProjectionEventKindV1.TEXT_DELTA,
                        public_data={"text": str(sequence)},
                    )
                    for sequence in range(1, 101)
                ),
                read_watermark=101,
                next_sequence=100,
                has_more=True,
            )
        if len(self.queries) == 2:
            assert query.since_sequence == 100
            return SimpleNamespace(
                events=(
                    SimpleNamespace(
                        sequence=101,
                        event_id="projection-101",
                        kind=ProjectionEventKindV1.TEXT_DELTA,
                        public_data={"text": "101"},
                    ),
                ),
                read_watermark=101,
                next_sequence=101,
                has_more=False,
            )
        assert query.since_sequence == 101
        return SimpleNamespace(
            events=(), read_watermark=101, next_sequence=101, has_more=False
        )

    def get_execution(self, execution_id):
        self.snapshot_reads += 1
        return SimpleNamespace(
            execution_revision=1,
            terminal_state=SimpleNamespace(value="COMPLETED"),
            summary="done",
        )


class _AmbiguousCancelClient(_AmbiguousAdmitClient):
    def __init__(self) -> None:
        super().__init__()
        self.cancel_requests = []
        self.receipt_lookups = []

    def cancel(self, request):
        self.cancel_requests.append(request)
        raise ConnectionError("response lost after durable cancel")

    def get_command_receipt(self, command_key):
        self.receipt_lookups.append(command_key)
        request = self.cancel_requests[-1]
        return SimpleNamespace(
            command_key=command_key,
            command_kind=CommandKindV1.CANCEL,
            command_fingerprint=canonical_sha256(request),
            execution_id=request.execution_id,
        )


class _MismatchedReceiptClient(_AmbiguousAdmitClient):
    def get_command_receipt(self, command_key):
        receipt = super().get_command_receipt(command_key)
        receipt.command_fingerprint = "0" * 64
        return receipt


def test_surface_recovers_ambiguous_admit_with_stable_logical_identity():
    client = _AmbiguousAdmitClient()
    agent = CoreManagedSurfaceAgent(
        client=client,
        registered_executor_id="cli_managed_root",
        session_id="session-1",
        thread_key="session-1",
    )

    result = agent.run_conversation(
        "same logical turn",
        task_id="pending-turn-1",
        logical_operation_id="pending-turn-1",
    )

    assert result["core_execution_id"] == "execution-1"
    assert len(client.requests) == 1
    assert client.requests[0].header.command_key.request_id.startswith(
        "surface-cli_managed_root-"
    )


def test_surface_strips_storage_timestamp_before_canonical_admission():
    client = _AmbiguousAdmitClient()
    agent = CoreManagedSurfaceAgent(
        client=client,
        registered_executor_id="tui_foreground_managed_root",
        session_id="session-1",
        thread_key="session-1",
    )
    history = [
        {
            "role": "user",
            "content": "prior turn",
            "timestamp": 1788058448.5596218,
        }
    ]

    agent.run_conversation(
        "next turn",
        conversation_history=history,
        logical_operation_id="pending-turn-with-storage-timestamp",
    )

    assert list(client.requests[0].input["conversation_history"]) == [
        {"role": "user", "content": "prior turn"}
    ]
    assert history[0]["timestamp"] == 1788058448.5596218


def test_surface_does_not_silently_drop_unrelated_float_values():
    client = _AmbiguousAdmitClient()
    agent = CoreManagedSurfaceAgent(
        client=client,
        registered_executor_id="tui_foreground_managed_root",
        session_id="session-1",
        thread_key="session-1",
    )

    with pytest.raises(ValueError, match="unsupported canonical value: float"):
        agent.run_conversation(
            "next turn",
            conversation_history=[
                {"role": "user", "content": "prior turn", "score": 0.5}
            ],
            logical_operation_id="pending-turn-with-unsupported-float",
        )

    assert client.requests == []


def test_surface_references_full_durable_desktop_history_without_truncating(tmp_path):
    client = _AmbiguousAdmitClient()
    db = SessionDB(db_path=tmp_path / "state.db")
    session_id = "desktop-long-session"
    db.create_session(session_id, "tui")
    db.append_message(session_id, "user", "old decision " + "x" * 50_000)
    db.append_message(session_id, "assistant", "option one means preserve Y")
    db.append_message(session_id, "user", "latest complete turn")
    db.append_message(session_id, "assistant", "choose 1 or 2 " + "z" * 55_000)
    history = db.get_messages_as_conversation(session_id)
    agent = CoreManagedSurfaceAgent(
        client=client,
        registered_executor_id="tui_foreground_managed_root",
        session_id=session_id,
        thread_key=session_id,
        model="gpt-5.6-sol",
        session_db=db,
    )
    try:
        result = agent.run_conversation(
            "1",
            conversation_history=history,
            logical_operation_id="desktop-large-history-turn",
        )
    finally:
        db.close()

    admitted = client.requests[0].input
    assert "conversation_history" not in admitted
    assert admitted["metadata"]["history_source"] == "session_db"
    assert admitted["metadata"]["history_count"] == len(history)
    assert len(admitted["metadata"]["history_digest"]) == 64
    assert result["messages"] == history


def test_surface_keeps_all_desktop_replay_when_admission_fits():
    client = _AmbiguousAdmitClient()
    agent = CoreManagedSurfaceAgent(
        client=client,
        registered_executor_id="tui_foreground_managed_root",
        session_id="session-1",
        thread_key="session-1",
    )
    history = [
        {"role": "user", "content": "first"},
        {"role": "assistant", "content": "second"},
    ]

    agent.run_conversation(
        "next turn",
        conversation_history=history,
        logical_operation_id="desktop-small-history-turn",
    )

    assert list(client.requests[0].input["conversation_history"]) == history


def test_cli_pending_operation_identity_survives_database_reopen(tmp_path):
    path = tmp_path / "state.db"
    fingerprint = canonical_sha256({"input": "same logical turn"})
    first_db = SessionDB(db_path=path)
    try:
        first = first_db.reserve_surface_operation(
            ingress="cli",
            session_id="session-1",
            request_fingerprint=fingerprint,
        )
    finally:
        first_db.close()

    reopened = SessionDB(db_path=path)
    try:
        recovered = reopened.reserve_surface_operation(
            ingress="cli",
            session_id="session-1",
            request_fingerprint=fingerprint,
        )
        assert recovered == first
        reopened.complete_surface_operation(first, execution_id="execution-1")
        next_operation = reopened.reserve_surface_operation(
            ingress="cli",
            session_id="session-1",
            request_fingerprint=fingerprint,
        )
        assert next_operation != first
    finally:
        reopened.close()


def test_surface_projection_pagination_does_not_skip_events_above_page_limit():
    client = _PagedProjectionClient()
    emitted = []
    agent = CoreManagedSurfaceAgent(
        client=client,
        registered_executor_id="cli_managed_root",
        session_id="session-1",
        stream_delta_callback=emitted.append,
    )

    result = agent.run_conversation(
        "paged projection",
        logical_operation_id="pending-turn-paged",
    )

    assert result["completed"] is True
    assert emitted == [str(sequence) for sequence in range(1, 102)]
    assert [query.since_sequence for query in client.queries] == [0, 100, 101]
    assert client.snapshot_reads == 1


def test_surface_terminal_snapshot_final_drain_closes_last_delta_race():
    class _RacingClient(_AmbiguousAdmitClient):
        def __init__(self):
            super().__init__()
            self.page_reads = 0

        def admit(self, request):
            self.requests.append(request)
            return SimpleNamespace(execution_id="execution-1", execution_revision=1)

        def read_projection_events(self, _query):
            self.page_reads += 1
            if self.page_reads == 2:
                return SimpleNamespace(
                    events=(SimpleNamespace(
                        event_id="projection-last",
                        kind=ProjectionEventKindV1.TEXT_DELTA,
                        public_data={"text": "last delta"},
                    ),),
                    read_watermark=1,
                    next_sequence=1,
                    has_more=False,
                )
            return SimpleNamespace(
                events=(), read_watermark=0, next_sequence=0, has_more=False
            )

    client = _RacingClient()
    emitted = []
    agent = CoreManagedSurfaceAgent(
        client=client,
        registered_executor_id="cli_managed_root",
        session_id="session-1",
        stream_delta_callback=emitted.append,
    )

    result = agent.run_conversation(
        "projection race",
        logical_operation_id="pending-turn-race",
    )

    assert result["completed"] is True
    assert emitted == ["last delta"]
    assert client.page_reads == 2


def test_red_b3_surface_agent_delivers_tool_lifecycle_callbacks():
    class _ToolProjectionClient(_PagedProjectionClient):
        def __init__(self) -> None:
            super().__init__()
            self.page_reads = 0

        def read_projection_events(self, _query):
            self.page_reads += 1
            if self.page_reads == 1:
                return SimpleNamespace(
                    events=(
                        SimpleNamespace(
                            sequence=1,
                            event_id="tool-start",
                            kind=ProjectionEventKindV1.TOOL_STARTED,
                            public_data={
                                "tool_call_id": "call-1",
                                "tool_name": "terminal",
                                "preview": "run command",
                            },
                        ),
                        SimpleNamespace(
                            sequence=2,
                            event_id="tool-complete",
                            kind=ProjectionEventKindV1.TOOL_COMPLETED,
                            public_data={
                                "tool_call_id": "call-1",
                                "tool_name": "terminal",
                                "preview": "ok",
                            },
                        ),
                        SimpleNamespace(
                            sequence=3,
                            event_id="tool-failed",
                            kind=ProjectionEventKindV1.TOOL_FAILED,
                            public_data={
                                "tool_call_id": "call-2",
                                "tool_name": "web_search",
                                "preview": "network error",
                            },
                        ),
                    ),
                    read_watermark=3,
                    next_sequence=3,
                    has_more=False,
                )
            return SimpleNamespace(
                events=(), read_watermark=3, next_sequence=3, has_more=False
            )

    client = _ToolProjectionClient()
    started = []
    completed = []
    failed = []
    fallback = []
    agent = CoreManagedSurfaceAgent(
        client=client,
        registered_executor_id="tui_foreground_managed_root",
        session_id="session-1",
        tool_start_callback=lambda *args: started.append(args),
        tool_complete_callback=lambda *args: completed.append(args),
        tool_failed_callback=lambda *args: failed.append(args),
        tool_progress_callback=lambda *args, **kwargs: fallback.append((args, kwargs)),
    )

    result = agent.run_conversation(
        "run tools",
        logical_operation_id="pending-turn-tools",
    )

    assert result["completed"] is True
    assert started == [("call-1", "terminal", {})]
    assert completed == [("call-1", "terminal", {}, "ok")]
    assert failed == [("call-2", "web_search", {}, "network error")]
    assert fallback == []


def test_b3_surface_tool_failure_falls_back_only_to_typed_progress():
    fallback = []
    agent = CoreManagedSurfaceAgent(
        client=_AmbiguousAdmitClient(),
        registered_executor_id="cli_managed_root",
        session_id="session-1",
        tool_complete_callback=lambda *args: pytest.fail(f"failure became completion: {args}"),
        tool_progress_callback=lambda *args, **kwargs: fallback.append((args, kwargs)),
    )
    event = SimpleNamespace(
        event_id="tool-failed",
        kind=ProjectionEventKindV1.TOOL_FAILED,
        public_data={
            "tool_call_id": "call-2",
            "tool_name": "web_search",
            "preview": "network error",
        },
    )

    agent._emit_projection(event, None)

    assert fallback == [(
        ("tool.failed", "web_search", "network error", {}),
        {"tool_call_id": "call-2", "error": "network error"},
    )]


def test_surface_cancel_recovers_only_matching_receipt_with_stable_request():
    client = _AmbiguousCancelClient()
    agent = CoreManagedSurfaceAgent(
        client=client,
        registered_executor_id="cli_managed_root",
        session_id="session-1",
    )
    agent._core_execution_id = "execution-1"

    assert agent.interrupt("user stopped") is True
    assert len(client.cancel_requests) == 1
    request = client.cancel_requests[0]
    assert request.expected_execution_revision is None
    assert client.receipt_lookups == [request.header.command_key]


def test_surface_ambiguous_admit_rejects_mismatched_receipt():
    client = _MismatchedReceiptClient()
    agent = CoreManagedSurfaceAgent(
        client=client,
        registered_executor_id="cli_managed_root",
        session_id="session-1",
    )

    with pytest.raises(RuntimeError, match="receipt does not match"):
        agent.run_conversation(
            "same logical turn",
            logical_operation_id="pending-turn-mismatch",
        )
