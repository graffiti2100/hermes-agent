from __future__ import annotations

import threading
from types import SimpleNamespace
from dataclasses import replace

import pytest

from agent.core_client_public import CompressionExecutorInputV1, CompressionStateV1
from agent.core_contracts.contract_binding import CONTRACT_DIGEST
from agent.core_runtime.adoption import (
    AcquisitionReason,
    AdoptionCoordinator,
    AdoptionMode,
)
from agent.core_runtime.repository import CoreExecutionRepository
from hermes_state import SessionDB


CONTRACT = CONTRACT_DIGEST
REGISTRY = "067a18fa55f517da31a32a84d44d77e02bd478061aad2a19a14454a5f8303931"
DOMAIN = "gateway-managed-root-v1"


@pytest.fixture()
def stack(tmp_path):
    from agent.core_runtime.compression import CoreCompressionCoordinator

    db = SessionDB(tmp_path / "state.db")
    repository = CoreExecutionRepository(db)
    state = AdoptionCoordinator(repository).initialize_domain(
        DOMAIN,
        mode=AdoptionMode.CORE_AUTHORITY,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    AdoptionCoordinator(repository).acquire_owner(
        DOMAIN,
        candidate_owner_instance_id="compression-fixture",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=state,
    )
    db.create_session("lineage-1", "gateway")
    yield db, repository, CoreCompressionCoordinator(db)
    db.close()


def _input(tip="lineage-1"):
    return CompressionExecutorInputV1("1", "session_compress", "lineage-1", tip)


def test_first_admission_is_generation_one_and_exact_receipt_replays(stack):
    db, repository, coordinator = stack
    receipt = coordinator.admit(_input(), request_id="compress-request-1")
    replay = coordinator.admit(_input(), request_id="compress-request-1")

    assert receipt == replay
    assert receipt.compression_operation_id == receipt.execution_id
    assert receipt.compression_generation == 1
    assert receipt.thread_key is None
    assert repository.query(receipt.execution_id) is not None
    assert db._conn.execute("SELECT count(*) FROM core_execution_commands").fetchone()[0] == 1


def test_same_command_changed_bytes_conflicts_without_mutation(stack):
    from agent.core_runtime.compression import CompressionConflict

    db, _repository, coordinator = stack
    coordinator.admit(_input(), request_id="compress-request-2")
    before = db._conn.total_changes
    with pytest.raises(CompressionConflict):
        coordinator.admit(
            CompressionExecutorInputV1(
                "1", "session_compress", "lineage-1", "different-tip"
            ),
            request_id="compress-request-2",
        )
    assert db._conn.total_changes == before


def test_same_lineage_concurrency_has_one_active_and_no_generation_gap(stack):
    from agent.core_runtime.compression import CompressionConflict

    db, _repository, coordinator = stack
    barrier = threading.Barrier(3)
    results = []

    def admit(request_id):
        barrier.wait()
        try:
            results.append(coordinator.admit(_input(), request_id=request_id))
        except CompressionConflict:
            results.append("conflict")

    threads = [
        threading.Thread(target=admit, args=("compress-a",)),
        threading.Thread(target=admit, args=("compress-b",)),
    ]
    for thread in threads:
        thread.start()
    barrier.wait()
    for thread in threads:
        thread.join()

    assert len([item for item in results if item != "conflict"]) == 1
    assert results.count("conflict") == 1
    lineage = db._conn.execute(
        "SELECT latest_generation,next_generation FROM core_compression_lineages"
    ).fetchone()
    assert tuple(lineage) == (1, 2)


def test_independent_lineages_admit_without_cross_lineage_blocking(stack):
    db, _repository, coordinator = stack
    db.create_session("lineage-other", "gateway")
    results = []
    barrier = threading.Barrier(3)

    def admit(input_value, request_id):
        barrier.wait()
        results.append(coordinator.admit(input_value, request_id=request_id))

    threads = [
        threading.Thread(target=admit, args=(_input(), "compress-lineage-one")),
        threading.Thread(
            target=admit,
            args=(
                CompressionExecutorInputV1(
                    "1", "session_compress", "lineage-other", "lineage-other"
                ),
                "compress-lineage-other",
            ),
        ),
    ]
    for thread in threads:
        thread.start()
    barrier.wait()
    for thread in threads:
        thread.join()

    assert sorted(item.compression_generation for item in results) == [1, 1]
    assert db._conn.execute(
        "SELECT count(*) FROM core_compression_lineages WHERE active_execution_id IS NOT NULL"
    ).fetchone()[0] == 2


def test_in_place_and_rotated_success_atomically_advance_lineage(stack):
    db, _repository, coordinator = stack
    first = coordinator.admit(_input(), request_id="compress-in-place")
    coordinator.mark_running(first)
    coordinator.succeed(first, result_tip_session_id="lineage-1")
    snapshot = coordinator.query("lineage-1")
    assert snapshot.state is CompressionStateV1.SUCCEEDED
    assert snapshot.current_tip_session_id == "lineage-1"

    second = coordinator.admit(
        CompressionExecutorInputV1(
            "1", "session_compress", "lineage-1", "lineage-1"
        ),
        request_id="compress-rotation",
    )
    coordinator.mark_running(second)
    db.create_session("lineage-2", "gateway", parent_session_id="lineage-1")
    db._execute_write(
        lambda conn: conn.execute(
            "UPDATE sessions SET end_reason='compression',ended_at=? WHERE id=?",
            (1.0, "lineage-1"),
        )
    )
    coordinator.succeed(second, result_tip_session_id="lineage-2")
    rotated = coordinator.query("lineage-1")
    assert rotated.compression_generation == 2
    assert rotated.current_tip_session_id == "lineage-2"
    transition = db._conn.execute(
        "SELECT transition_kind,predecessor_tip_session_id,successor_tip_session_id "
        "FROM core_compression_tip_transitions WHERE execution_id=?",
        (str(second.execution_id),),
    ).fetchone()
    assert tuple(transition) == ("rotation", "lineage-1", "lineage-2")


def test_failed_operation_preserves_tip_and_query_is_zero_write(stack):
    from agent.core_runtime.compression import CompressionOutcome

    db, _repository, coordinator = stack
    receipt = coordinator.admit(_input(), request_id="compress-failed")
    coordinator.mark_running(receipt)
    coordinator.terminal(
        receipt,
        state=CompressionStateV1.FAILED,
        outcome=CompressionOutcome("internal", "compressor failed"),
    )
    before = db._conn.total_changes
    snapshot = coordinator.query("lineage-1")
    assert db._conn.total_changes == before
    assert snapshot.state is CompressionStateV1.FAILED
    assert snapshot.current_tip_session_id == "lineage-1"
    assert snapshot.result_tip_session_id is None
    assert db._conn.execute(
        "SELECT count(*) FROM completion_events WHERE work_id=?",
        (str(receipt.execution_id),),
    ).fetchone()[0] == 1


@pytest.mark.parametrize(
    "boundary",
    (
        "after_lineage_reservation",
        "after_execution",
        "after_command",
        "after_attempt",
        "after_events",
        "after_operation",
        "after_active_pointer",
    ),
)
def test_admission_failure_boundaries_roll_back_without_generation_gap(stack, boundary):
    db, _repository, coordinator = stack
    with pytest.raises(RuntimeError, match="injected compression admission failure"):
        coordinator.admit(
            _input(),
            request_id=f"compress-failure-{boundary}",
            inject_failure_at=boundary,
        )

    for table in (
        "core_compression_lineages",
        "core_compression_operations",
        "core_compression_tip_transitions",
        "core_executions",
        "core_execution_commands",
        "core_execution_attempts",
        "core_execution_events",
    ):
        assert db._conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0

    receipt = coordinator.admit(
        _input(), request_id=f"compress-after-failure-{boundary}"
    )
    assert receipt.compression_generation == 1


def test_cancel_receipt_is_idempotent_and_late_success_remains_terminal_truth(stack):
    db, repository, coordinator = stack
    receipt = coordinator.admit(_input(), request_id="compress-cancel-race")
    coordinator.mark_running(receipt)
    assert coordinator.request_cancel(receipt, request_id="cancel-1") is True
    before = db._conn.total_changes
    assert coordinator.request_cancel(receipt, request_id="cancel-1") is False
    assert db._conn.total_changes == before
    snapshot = coordinator.query("lineage-1")
    assert snapshot.state is CompressionStateV1.CANCELLING
    assert repository.query(receipt.execution_id).terminal_state is None

    coordinator.succeed(receipt, result_tip_session_id="lineage-1")
    assert coordinator.query("lineage-1").state is CompressionStateV1.SUCCEEDED


def test_cancel_command_changed_bytes_conflicts_without_write(stack):
    from agent.core_runtime.compression import CompressionConflict

    db, _repository, coordinator = stack
    receipt = coordinator.admit(_input(), request_id="compress-cancel-conflict")
    coordinator.request_cancel(receipt, request_id="cancel-conflict", reason="user")
    before = db._conn.total_changes
    with pytest.raises(CompressionConflict):
        coordinator.request_cancel(
            receipt, request_id="cancel-conflict", reason="shutdown"
        )
    assert db._conn.total_changes == before


def test_core_persistence_port_owns_rotation_before_authoritative_tip(stack):
    db, _repository, coordinator = stack
    receipt = coordinator.admit(_input(), request_id="compress-persistence-port")
    coordinator.mark_running(receipt)
    db.create_session("lineage-port-2", "gateway", parent_session_id="lineage-1")
    db._execute_write(
        lambda conn: conn.execute(
            "UPDATE sessions SET end_reason='compression',ended_at=? WHERE id=?",
            (1.0, "lineage-1"),
        )
    )
    calls = []

    class Store:
        def rewrite_transcript(self, session_id, messages):
            calls.append(("rewrite", session_id, messages))
            return True

        def _save(self):
            calls.append(("save",))

    entry = SimpleNamespace(session_id="lineage-1")
    assert coordinator.persist_and_succeed(
        receipt,
        result_tip_session_id="lineage-port-2",
        compressed_messages=[{"role": "assistant", "content": "summary"}],
        session_store=Store(),
        session_entry=entry,
        in_place=False,
    ) is True
    assert calls[0][0] == "rewrite"
    assert calls[-1] == ("save",)
    assert entry.session_id == "lineage-port-2"
    assert coordinator.query("lineage-1").current_tip_session_id == "lineage-port-2"


@pytest.mark.parametrize(
    "boundary",
    (
        "after_execution",
        "after_event",
        "after_operation",
        "after_attempt",
        "after_transition",
        "after_lineage",
    ),
)
def test_rotation_terminal_failure_boundaries_are_all_or_nothing(stack, boundary):
    db, repository, coordinator = stack
    receipt = coordinator.admit(_input(), request_id=f"rotation-failure-{boundary}")
    coordinator.mark_running(receipt)
    db.create_session("lineage-failure-2", "gateway", parent_session_id="lineage-1")
    db._execute_write(
        lambda conn: conn.execute(
            "UPDATE sessions SET end_reason='compression',ended_at=? WHERE id=?",
            (1.0, "lineage-1"),
        )
    )

    with pytest.raises(RuntimeError, match="injected compression transition failure"):
        coordinator.succeed(
            receipt,
            result_tip_session_id="lineage-failure-2",
            inject_failure_at=boundary,
        )

    snapshot = coordinator.query("lineage-1")
    assert snapshot.state is CompressionStateV1.RUNNING
    assert snapshot.current_tip_session_id == "lineage-1"
    assert repository.query(receipt.execution_id).terminal_state is None
    assert db._conn.execute(
        "SELECT count(*) FROM core_compression_tip_transitions"
    ).fetchone()[0] == 0

    coordinator.succeed(receipt, result_tip_session_id="lineage-failure-2")
    assert coordinator.query("lineage-1").current_tip_session_id == "lineage-failure-2"


def test_stale_generation_and_owner_epoch_terminal_attempts_write_zero_state(stack):
    from agent.core_runtime.compression import CompressionConflict

    db, repository, coordinator = stack
    receipt = coordinator.admit(_input(), request_id="compression-stale-fence")
    coordinator.mark_running(receipt)

    stale_generation = replace(
        receipt, compression_generation=receipt.compression_generation + 1
    )
    before = db._conn.total_changes
    with pytest.raises(CompressionConflict):
        coordinator.succeed(stale_generation, result_tip_session_id="lineage-1")
    assert db._conn.total_changes == before

    adoption = AdoptionCoordinator(repository)
    current = adoption.get_domain(DOMAIN)
    db._execute_write(
        lambda conn: conn.execute(
            "UPDATE core_adoption_domains SET owner_lease_expires_at="
            "'2000-01-01T00:00:00.000Z' WHERE runtime_domain_id=?",
            (DOMAIN,),
        )
    )
    current = adoption.get_domain(DOMAIN)
    adoption.acquire_owner(
        DOMAIN,
        candidate_owner_instance_id="compression-new-owner",
        reason=AcquisitionReason.EXPIRED_TAKEOVER,
        expected=current,
    )
    before = db._conn.total_changes
    with pytest.raises(CompressionConflict, match="authority fence is stale"):
        coordinator.succeed(receipt, result_tip_session_id="lineage-1")
    assert db._conn.total_changes == before
