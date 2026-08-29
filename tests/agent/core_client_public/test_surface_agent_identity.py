from types import SimpleNamespace

from agent.core_client_public import CoreManagedSurfaceAgent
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
        return SimpleNamespace(events=(), read_watermark=0)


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
