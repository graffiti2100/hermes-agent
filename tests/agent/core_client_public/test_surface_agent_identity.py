from types import SimpleNamespace

from agent.core_client_public import CoreManagedSurfaceAgent, PublicEventKindV1
from agent.core_client_public.encoding import canonical_sha256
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
        return SimpleNamespace(execution_id="execution-1", execution_revision=1)

    def read_events(self, query):
        return SimpleNamespace(events=(), read_watermark=0, has_more=False)


class _PagedProjectionClient(_AmbiguousAdmitClient):
    def __init__(self) -> None:
        super().__init__()
        self.queries = []
        self.snapshot_reads = 0

    def admit(self, request):
        self.requests.append(request)
        return SimpleNamespace(execution_id="execution-1", execution_revision=1)

    def read_events(self, query):
        self.queries.append(query)
        if len(self.queries) == 1:
            assert query.since_sequence == 0
            return SimpleNamespace(
                events=tuple(
                    SimpleNamespace(
                        sequence=sequence,
                        event_id=f"projection-{sequence}",
                        kind=PublicEventKindV1.PROJECTION_TEXT_DELTA,
                        public_data={"text": str(sequence)},
                    )
                    for sequence in range(1, 101)
                ),
                read_watermark=101,
                has_more=True,
            )
        assert query.since_sequence == 100
        return SimpleNamespace(
            events=(
                SimpleNamespace(
                    sequence=101,
                    event_id="projection-101",
                    kind=PublicEventKindV1.PROJECTION_TEXT_DELTA,
                    public_data={"text": "101"},
                ),
            ),
            read_watermark=101,
            has_more=False,
        )

    def get_execution(self, execution_id):
        self.snapshot_reads += 1
        return SimpleNamespace(
            execution_revision=1,
            terminal_state=(
                None
                if self.snapshot_reads == 1
                else SimpleNamespace(value="COMPLETED")
            ),
            summary="done",
        )


class _RevisionConflict(Exception):
    code = SimpleNamespace(value="conflict")
    details = {"reason": "execution_revision"}


class _CancelRetryClient(_AmbiguousAdmitClient):
    def __init__(self) -> None:
        super().__init__()
        self.cancel_requests = []
        self.snapshot_revision = 0

    def get_execution(self, execution_id):
        self.snapshot_revision += 1
        return SimpleNamespace(execution_revision=self.snapshot_revision)

    def cancel(self, request):
        self.cancel_requests.append(request)
        if len(self.cancel_requests) == 1:
            raise _RevisionConflict("revision advanced before cancel")
        return SimpleNamespace(execution_id=request.execution_id)

    def get_command_receipt(self, _command_key):
        raise _RevisionConflict("conflicted command has no receipt")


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
    assert [query.since_sequence for query in client.queries] == [0, 100]


def test_surface_cancel_retries_revision_conflict_once_with_new_command_identity():
    client = _CancelRetryClient()
    agent = CoreManagedSurfaceAgent(
        client=client,
        registered_executor_id="cli_managed_root",
        session_id="session-1",
    )
    agent._core_execution_id = "execution-1"

    assert agent.interrupt("user stopped") is True
    assert len(client.cancel_requests) == 2
    assert [request.expected_execution_revision for request in client.cancel_requests] == [1, 2]
    assert (
        client.cancel_requests[0].header.command_key
        != client.cancel_requests[1].header.command_key
    )
