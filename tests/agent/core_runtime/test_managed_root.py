from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import time
import pytest

from agent.core_contracts.contract_binding import CONTRACT_DIGEST
from agent.core_runtime.adoption import (
    AcquisitionReason,
    AdoptionCoordinator,
    AdoptionMode,
)
from agent.core_runtime.models import ExecutionPhase, TerminalState
from agent.core_runtime.repository import CoreExecutionRepository
from hermes_cli.shared_completion import SharedCompletionManager
from hermes_state import SessionDB


CONTRACT = CONTRACT_DIGEST
REGISTRY = "067a18fa55f517da31a32a84d44d77e02bd478061aad2a19a14454a5f8303931"


@pytest.fixture()
def stack(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    repository = CoreExecutionRepository(db)
    yield db, repository, SharedCompletionManager(db)
    db.close()


class FakeAgent:
    def __init__(self):
        self.calls = []

    def run_conversation(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        return {"final_response": "finished"}


def _domain(db, repository, mode):
    from agent.core_runtime.managed_root import RUNTIME_DOMAIN

    coordinator = AdoptionCoordinator(repository)
    state = coordinator.initialize_domain(
        str(RUNTIME_DOMAIN),
        mode=mode,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    if mode is AdoptionMode.CORE_AUTHORITY:
        state = coordinator.acquire_owner(
            str(RUNTIME_DOMAIN),
            candidate_owner_instance_id="gateway-fixture",
            reason=AcquisitionReason.BOOTSTRAP,
            expected=state,
        )
    return state


def test_legacy_mode_is_inert_and_creates_no_core_or_shadow_rows(stack):
    from agent.core_runtime.managed_root import create_managed_root_agent

    db, repository, _manager = stack
    _domain(db, repository, AdoptionMode.LEGACY_AUTHORITY)
    fake = FakeAgent()
    agent = create_managed_root_agent(
        "creator.gateway_messaging",
        thread_key="session-legacy",
        ledger_db=db,
        agent_factory=lambda **_kwargs: fake,
    )

    assert agent is fake
    assert repository.list_nonterminal_by_class.__self__ is repository
    assert db._conn.execute("SELECT count(*) FROM core_executions").fetchone()[0] == 0
    assert db._conn.execute("SELECT count(*) FROM core_shadow_executions").fetchone()[0] == 0


def test_shadow_records_bounded_evidence_without_dispatch_or_core_execution(stack):
    from agent.core_runtime.managed_root import create_managed_root_agent

    db, repository, _manager = stack
    _domain(db, repository, AdoptionMode.CORE_SHADOW)
    fake = FakeAgent()
    agent = create_managed_root_agent(
        "creator.gateway_messaging",
        thread_key="session-shadow",
        ledger_db=db,
        agent_factory=lambda **_kwargs: fake,
    )

    result = agent.run_conversation("hello", core_request_id="message-1")

    assert result["final_response"] == "finished"
    assert len(fake.calls) == 1
    assert db._conn.execute("SELECT count(*) FROM core_executions").fetchone()[0] == 0
    row = db._conn.execute(
        "SELECT shadow_state, legacy_terminal_state FROM core_shadow_executions"
    ).fetchone()
    assert tuple(row) == ("terminal", "completed")


def test_api_bindings_read_live_mode_and_persist_ordered_shadow_evidence(stack):
    from agent.core_client_public import AdoptionModeV1
    from agent.core_runtime.managed_root import create_managed_root_api_bindings

    db, repository, _manager = stack
    _domain(db, repository, AdoptionMode.CORE_SHADOW)
    bindings = create_managed_root_api_bindings(
        db,
        cursor_secret=b"test-api-key-with-enough-entropy",
    )

    assert bindings is not None
    assert (
        bindings.query_client.capabilities().adoption_mode
        is AdoptionModeV1.CORE_SHADOW
    )

    common = {
        "correlation_id": "run-api-shadow-1",
        "legacy_run_id": "run-api-shadow-1",
        "runtime_domain_id": "gateway-managed-root-v1",
        "observed_adoption_generation": 1,
        "contract_digest": CONTRACT,
        "registry_digest": REGISTRY,
        "payload_fingerprint": "a" * 64,
        "legacy_cancel_phase": "none",
    }
    bindings.shadow_recorder(
        {
            **common,
            "state": "observed",
            "legacy_phase": "queued",
            "legacy_terminal_state": None,
        }
    )
    bindings.shadow_recorder(
        {
            **common,
            "state": "running",
            "legacy_phase": "running",
            "legacy_terminal_state": None,
        }
    )
    bindings.shadow_recorder(
        {
            **common,
            "state": "terminal",
            "legacy_phase": "terminal",
            "legacy_terminal_state": "completed",
        }
    )

    row = db._conn.execute(
        "SELECT shadow_state, legacy_terminal_state FROM core_shadow_executions "
        "WHERE correlation_id='run-api-shadow-1'"
    ).fetchone()
    events = db._conn.execute(
        "SELECT event_kind FROM core_shadow_events "
        "WHERE correlation_id='run-api-shadow-1' ORDER BY sequence"
    ).fetchall()
    assert tuple(row) == ("terminal", "completed")
    assert [item[0] for item in events] == ["start", "observation", "terminal"]


def test_api_bindings_compose_authoritative_control_service_and_executor(stack):
    from agent.core_client_public import (
        AdmitRequestV1,
        CommandKeyV1,
        ControlHeaderV1,
        ExecutionClassV1,
        canonical_sha256,
    )
    from agent.core_contracts import ExecutionId, RequestId
    from agent.core_runtime.managed_root import (
        RUNTIME_DOMAIN,
        _PROCESS_INSTANCE_ID,
        create_managed_root_api_bindings,
    )
    from agent.core_runtime.models import (
        TerminalOutcome,
        WorkerObservation,
        WorkerObservationKind,
    )

    db, repository, _manager = stack
    coordinator = AdoptionCoordinator(repository)
    state = coordinator.initialize_domain(
        str(RUNTIME_DOMAIN),
        mode=AdoptionMode.CORE_AUTHORITY,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    coordinator.acquire_owner(
        str(RUNTIME_DOMAIN),
        candidate_owner_instance_id=_PROCESS_INSTANCE_ID,
        reason=AcquisitionReason.BOOTSTRAP,
        expected=state,
    )

    class CompletingAdapter:
        def start(self, context, observation_sink):
            observation_sink(
                WorkerObservation(
                    RequestId("api-worker-completed"),
                    context.execution_id,
                    context.fence,
                    WorkerObservationKind.COMPLETED,
                    outcome=TerminalOutcome(TerminalState.COMPLETED, "finished"),
                )
            )

        def request_cancel(self, context, reason):
            raise AssertionError("not cancelled")

        def close(self):
            return None

    bindings = create_managed_root_api_bindings(
        db,
        cursor_secret=b"test-api-key-with-enough-entropy",
        executor_factory_builder=lambda _service: (
            lambda _bound, _context: CompletingAdapter()
        ),
    )
    assert bindings is not None and bindings.control_client is not None
    capabilities = bindings.query_client.capabilities()
    value = {"input": "hello", "session_id": "thread-api"}
    request = AdmitRequestV1(
        header=ControlHeaderV1(
            "1",
            CONTRACT,
            str(RUNTIME_DOMAIN),
            capabilities.adoption_generation,
            REGISTRY,
            CommandKeyV1(str(RUNTIME_DOMAIN), "api-admit-1"),
        ),
        execution_class=ExecutionClassV1.MANAGED_ROOT,
        thread_key="thread-api",
        parent_execution_id=None,
        child_invocation_id=None,
        registered_executor_id="api_session_managed_root",
        input=value,
        payload_fingerprint=canonical_sha256(value),
    )

    receipt = bindings.control_client.admit(request)
    for _ in range(100):
        projection = repository.query(ExecutionId(receipt.execution_id))
        if projection is not None and projection.execution_phase is ExecutionPhase.TERMINAL:
            break
        time.sleep(0.01)
    assert projection is not None
    assert projection.terminal_state is TerminalState.COMPLETED
    bindings.close()
    bindings.close()


def test_authority_commits_terminal_before_delivery_and_acks_exactly_once(stack):
    from agent.core_runtime.managed_root import create_managed_root_agent

    db, repository, manager = stack
    _domain(db, repository, AdoptionMode.CORE_AUTHORITY)
    fake = FakeAgent()
    agent = create_managed_root_agent(
        "creator.gateway_messaging",
        thread_key="session-core",
        ledger_db=db,
        agent_factory=lambda **_kwargs: fake,
    )

    result = agent.run_conversation("hello", core_request_id="message-2")
    projection = repository.query(agent.core_execution_id)

    assert result["final_response"] == "finished"
    assert projection.execution_phase is ExecutionPhase.TERMINAL
    assert projection.terminal_state is TerminalState.COMPLETED
    event = manager.get(agent.core_completion_event_id)
    assert event.delivery_state == "claimed"
    agent.ack_core_delivery()
    assert manager.get(agent.core_completion_event_id).delivery_state == "acknowledged"
    agent.ack_core_delivery()
    assert manager.get(agent.core_completion_event_id).delivery_state == "acknowledged"


def test_duplicate_request_and_stale_process_do_not_create_second_physical_execution(stack):
    from agent.core_runtime.managed_root import (
        ManagedRootCoordinator,
        create_managed_root_agent,
    )

    db, repository, manager = stack
    binding = _domain(db, repository, AdoptionMode.CORE_AUTHORITY)
    first = FakeAgent()
    agent = create_managed_root_agent(
        "creator.gateway_messaging",
        thread_key="session-once",
        ledger_db=db,
        agent_factory=lambda **_kwargs: first,
    )
    agent.run_conversation("hello", core_request_id="message-once")

    second = FakeAgent()
    duplicate = create_managed_root_agent(
        "creator.gateway_messaging",
        thread_key="session-once",
        ledger_db=db,
        agent_factory=lambda **_kwargs: second,
    )
    # Simulate response loss by expiring the first direct-delivery lease.
    db._execute_write(
        lambda conn: conn.execute(
            "UPDATE completion_events SET claim_expires_at=0 "
            "WHERE completion_event_id=?",
            (agent.core_completion_event_id,),
        )
    )
    result = duplicate.run_conversation("hello", core_request_id="message-once")
    assert result["core_duplicate_terminal"] is True
    assert result["final_response"] == "finished"
    assert second.calls == []
    duplicate.ack_core_delivery()
    assert manager.get(agent.core_completion_event_id).delivery_state == "acknowledged"

    old = ManagedRootCoordinator(
        repository,
        manager,
        process_epoch=binding.runtime_epoch,
        owner_generation=binding.adoption_generation,
    )
    run = old.admit(
        "creator.gateway_messaging",
        "session-old",
        "message-old",
        b"payload",
    )
    current = ManagedRootCoordinator(
        repository,
        manager,
        process_epoch=binding.runtime_epoch + 11,
        owner_generation=binding.adoption_generation,
    )
    assert current.reconcile_process_loss(binding.runtime_epoch) == [run.execution_id]
    assert repository.query(run.execution_id).terminal_state is TerminalState.INTERRUPTED


def test_local_task_cancellation_is_not_committed_as_terminal_truth(stack):
    from agent.core_runtime.managed_root import create_managed_root_agent

    class CancelledAgent(FakeAgent):
        def run_conversation(self, *args, **kwargs):
            raise asyncio.CancelledError

    db, repository, _manager = stack
    _domain(db, repository, AdoptionMode.CORE_AUTHORITY)
    agent = create_managed_root_agent(
        "creator.gateway_messaging",
        thread_key="session-local-cancel",
        ledger_db=db,
        agent_factory=lambda **_kwargs: CancelledAgent(),
    )

    with pytest.raises(asyncio.CancelledError):
        agent.run_conversation("hello", core_request_id="message-local-cancel")

    projection = repository.query(agent.core_execution_id)
    assert projection.execution_phase is ExecutionPhase.RUNNING
    assert projection.terminal_state is None


def test_cached_agent_fails_closed_when_durable_registry_identity_drifts(stack):
    from agent.core_runtime.managed_root import (
        create_managed_root_agent,
        validate_managed_root_agent,
    )

    db, repository, _manager = stack
    _domain(db, repository, AdoptionMode.LEGACY_AUTHORITY)
    agent = create_managed_root_agent(
        "creator.gateway_messaging",
        thread_key="session-cache",
        ledger_db=db,
        agent_factory=lambda **_kwargs: FakeAgent(),
    )
    assert validate_managed_root_agent(agent, ledger_db=db) is True

    db._execute_write(
        lambda conn: conn.execute(
            "UPDATE core_adoption_domains SET registry_digest=? "
            "WHERE runtime_domain_id=?",
            ("f" * 64, "gateway-managed-root-v1"),
        )
    )
    assert validate_managed_root_agent(agent, ledger_db=db) is False


def test_existing_v19_attempt_trigger_is_reconciled_idempotently(tmp_path):
    path = tmp_path / "state.db"
    db = SessionDB(path)
    db._execute_write(
        lambda conn: (
            conn.execute("DROP TRIGGER core_authority_guard_attempt_update"),
            conn.execute(
                "CREATE TRIGGER core_authority_guard_attempt_update "
                "BEFORE UPDATE ON core_execution_attempts BEGIN SELECT 1; END"
            ),
        )
    )
    db.close()

    repaired = SessionDB(path)
    first = repaired._conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
        ("core_authority_guard_attempt_update",),
    ).fetchone()[0]
    assert "OLD.runtime_epoch<d.runtime_epoch" in first
    repaired.close()

    reopened = SessionDB(path)
    second = reopened._conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
        ("core_authority_guard_attempt_update",),
    ).fetchone()[0]
    assert second == first
    reopened.close()


def test_startup_takeover_is_generation_fenced_and_reconciles_old_epoch(stack):
    from agent.core_runtime.managed_root import (
        ManagedRootCoordinator,
        RUNTIME_DOMAIN,
        prepare_managed_root_startup,
    )

    db, repository, manager = stack
    coordinator = AdoptionCoordinator(repository)
    coordinator.initialize_domain(
        str(RUNTIME_DOMAIN),
        mode=AdoptionMode.CORE_AUTHORITY,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    assert prepare_managed_root_startup(
        db, candidate_owner_instance_id="gateway-old"
    ) == []
    old_binding = coordinator.get_domain(str(RUNTIME_DOMAIN))
    old = ManagedRootCoordinator(
        repository,
        manager,
        process_epoch=old_binding.runtime_epoch,
        owner_generation=old_binding.adoption_generation,
    )
    run = old.admit(
        "creator.gateway_messaging", "session-restart", "message-restart", b"payload"
    )

    db._execute_write(
        lambda conn: conn.execute(
            "UPDATE core_adoption_domains SET owner_lease_expires_at="
            "'2000-01-01T00:00:00.000Z' WHERE runtime_domain_id=?",
            (str(RUNTIME_DOMAIN),),
        )
    )
    recovered = prepare_managed_root_startup(
        db, candidate_owner_instance_id="gateway-new"
    )

    new_binding = coordinator.get_domain(str(RUNTIME_DOMAIN))
    assert new_binding.runtime_epoch > old_binding.runtime_epoch
    assert new_binding.owner_revision > old_binding.owner_revision
    assert recovered == [run.execution_id]
    assert repository.query(run.execution_id).terminal_state is TerminalState.INTERRUPTED


def test_gateway_owner_renewal_and_clean_release_are_process_fenced(
    stack, monkeypatch
):
    from agent.core_runtime.managed_root import (
        RUNTIME_DOMAIN,
        prepare_managed_root_startup,
        release_managed_root_owner,
        renew_managed_root_owner,
    )

    db, repository, _manager = stack
    AdoptionCoordinator(repository).initialize_domain(
        str(RUNTIME_DOMAIN),
        mode=AdoptionMode.CORE_AUTHORITY,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    assert prepare_managed_root_startup(
        db, candidate_owner_instance_id="gateway-live"
    ) == []
    before = AdoptionCoordinator(repository).get_domain(str(RUNTIME_DOMAIN))
    write_retry_limits = []
    execute_write = db._execute_write

    def capture_retry_limit(fn, *, max_retries=None):
        write_retry_limits.append(max_retries)
        return execute_write(fn, max_retries=max_retries)

    monkeypatch.setattr(db, "_execute_write", capture_retry_limit)

    assert renew_managed_root_owner(
        db, candidate_owner_instance_id="gateway-live"
    ) is True
    assert write_retry_limits == [3]
    renewed = AdoptionCoordinator(repository).get_domain(str(RUNTIME_DOMAIN))
    assert renewed.runtime_epoch == before.runtime_epoch
    assert renewed.owner_revision == before.owner_revision + 1

    assert release_managed_root_owner(
        db, candidate_owner_instance_id="gateway-live"
    ) is True
    released = AdoptionCoordinator(repository).get_domain(str(RUNTIME_DOMAIN))
    assert released.owner_instance_id is None
    assert released.owner_lease_expires_at is None


def test_session_writer_and_gateway_owner_renewer_share_state_db(tmp_path):
    """Desktop/TUI-style writes and lease renewals remain compatible."""
    from agent.core_runtime.managed_root import (
        RUNTIME_DOMAIN,
        prepare_managed_root_startup,
        renew_managed_root_owner,
    )

    db_path = tmp_path / "state.db"
    owner_db = SessionDB(db_path)
    repository = CoreExecutionRepository(owner_db)
    AdoptionCoordinator(repository).initialize_domain(
        str(RUNTIME_DOMAIN),
        mode=AdoptionMode.CORE_AUTHORITY,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    assert prepare_managed_root_startup(
        owner_db, candidate_owner_instance_id="gateway-live"
    ) == []
    before = AdoptionCoordinator(repository).get_domain(str(RUNTIME_DOMAIN))

    def write_session_metadata():
        writer_db = SessionDB(db_path)
        try:
            for index in range(40):
                writer_db.set_meta(f"desktop-writer-{index}", str(index))
        finally:
            writer_db.close()

    def renew_gateway_owner():
        for _ in range(20):
            assert renew_managed_root_owner(
                owner_db, candidate_owner_instance_id="gateway-live"
            ) is True

    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            writer = executor.submit(write_session_metadata)
            renewer = executor.submit(renew_gateway_owner)
            writer.result()
            renewer.result()

        after = AdoptionCoordinator(repository).get_domain(str(RUNTIME_DOMAIN))
        assert after.owner_revision == before.owner_revision + 20
        assert owner_db.get_meta("desktop-writer-39") == "39"
    finally:
        owner_db.close()


def test_gateway_owner_renewal_returns_false_only_outside_core_authority(stack):
    from agent.core_runtime.managed_root import (
        RUNTIME_DOMAIN,
        renew_managed_root_owner,
    )

    db, repository, _manager = stack
    AdoptionCoordinator(repository).initialize_domain(
        str(RUNTIME_DOMAIN),
        mode=AdoptionMode.CORE_SHADOW,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )

    assert renew_managed_root_owner(db) is False


def test_gateway_owner_renewal_missing_domain_is_a_conflict(stack):
    from agent.core_runtime.adoption import AdoptionConflict
    from agent.core_runtime.managed_root import renew_managed_root_owner

    db, _repository, _manager = stack

    with pytest.raises(AdoptionConflict, match="adoption domain not found"):
        renew_managed_root_owner(db)


def test_gateway_shutdown_records_creator_ack_after_shadow_drain(stack):
    from agent.core_runtime.adoption import CreatorManifestRow, TransitionPhase
    from agent.core_runtime.managed_root import (
        RUNTIME_DOMAIN,
        ack_managed_root_creator_shutdown,
    )

    db, repository, _manager = stack
    adoption = AdoptionCoordinator(repository)
    initial = adoption.initialize_domain(
        str(RUNTIME_DOMAIN),
        mode=AdoptionMode.CORE_SHADOW,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    owner = adoption.acquire_owner(
        str(RUNTIME_DOMAIN),
        candidate_owner_instance_id="operator",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=initial,
    )
    frozen = adoption.freeze(
        owner,
        creators=(
            CreatorManifestRow(
                "creator.gateway_messaging",
                "gateway",
                True,
                "gateway/run.py:create_managed_root_agent",
            ),
        ),
    )

    assert ack_managed_root_creator_shutdown(
        db, creator_instance_id="gateway-live"
    ) is True
    assert ack_managed_root_creator_shutdown(
        db, creator_instance_id="gateway-live"
    ) is True
    assert db._conn.execute(
        "SELECT COUNT(*) FROM core_adoption_fence_acks WHERE runtime_domain_id=?",
        (str(RUNTIME_DOMAIN),),
    ).fetchone()[0] == 1

    captured = adoption.capture_complete(frozen)
    assert captured.transition_phase is TransitionPhase.DRAINING
    assert captured.promotion_blocker_count == 0
