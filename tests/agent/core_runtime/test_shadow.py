from __future__ import annotations

from dataclasses import replace

import pytest

from agent.core_runtime.completion import CoreCompletionBridge
from agent.core_runtime.reconcile import CoreStartupReconciler
from agent.core_runtime.repository import CoreExecutionRepository
from agent.core_runtime.repository import RepositoryConflict
from agent.core_runtime.service import CoreExecutionService
from agent.core_runtime.shadow import ShadowObservation, ShadowState
from agent.core_contracts import RuntimeEpoch
from hermes_cli.shared_completion import SharedCompletionManager
from hermes_state import SessionDB


def _count(db, table):
    return db._conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def test_shadow_fifo_writes_only_separate_evidence_and_survives_restart(tmp_path):
    path = tmp_path / "state.db"
    db = SessionDB(path)
    repo = CoreExecutionRepository(db)
    service = CoreExecutionService(repo)
    service.start()
    before = {
        table: _count(db, table)
        for table in (
            "core_executions",
            "core_execution_attempts",
            "core_execution_commands",
            "core_execution_events",
            "completion_events",
        )
    }
    observation = ShadowObservation(
        correlation_id="correlation-1",
        legacy_run_id="legacy-run-1",
        runtime_domain_id="domain-1",
        observed_adoption_generation=1,
        contract_digest="a" * 64,
        registry_digest="b" * 64,
        payload_fingerprint="c" * 64,
        state=ShadowState.RUNNING,
        legacy_phase="running",
        legacy_cancel_phase="none",
        legacy_terminal_state=None,
    )
    try:
        first = service.record_shadow(observation)
        assert service.record_shadow(observation) == first
    finally:
        service.stop(drain=False, timeout=1)

    assert {
        table: _count(db, table)
        for table in before
    } == before
    assert _count(db, "core_shadow_executions") == 1
    db.close()

    reopened = SessionDB(path)
    reopened_repo = CoreExecutionRepository(reopened)
    rows = reopened_repo.list_shadow_observations("domain-1")
    assert rows == (first,)
    manager = SharedCompletionManager(reopened)
    bridge = CoreCompletionBridge(reopened_repo, manager)
    report = CoreStartupReconciler(reopened_repo, bridge).reconcile(RuntimeEpoch(2))
    assert report.interrupted_execution_ids == ()
    assert report.completion_event_ids == ()
    assert _count(reopened, "completion_events") == 0
    reopened.close()


def test_shadow_conflict_never_falls_back_to_authoritative_write(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    service = CoreExecutionService(repo)
    service.start()
    first = ShadowObservation(
        correlation_id="correlation-1",
        legacy_run_id="legacy-run-1",
        runtime_domain_id="domain-1",
        observed_adoption_generation=1,
        contract_digest="a" * 64,
        registry_digest="b" * 64,
        payload_fingerprint="c" * 64,
        state=ShadowState.RUNNING,
        legacy_phase="running",
        legacy_cancel_phase="none",
        legacy_terminal_state=None,
    )
    changed = ShadowObservation(
        correlation_id="correlation-1",
        legacy_run_id="legacy-run-1",
        runtime_domain_id="domain-1",
        observed_adoption_generation=1,
        contract_digest="a" * 64,
        registry_digest="b" * 64,
        payload_fingerprint="d" * 64,
        state=ShadowState.TERMINAL,
        legacy_phase="terminal",
        legacy_cancel_phase="none",
        legacy_terminal_state="completed",
    )
    try:
        service.record_shadow(first)
        try:
            service.record_shadow(changed)
        except Exception:
            pass
    finally:
        service.stop(drain=False, timeout=1)
    assert _count(db, "core_executions") == 0
    assert _count(db, "core_execution_attempts") == 0
    assert _count(db, "completion_events") == 0
    db.close()


def test_shadow_start_observation_terminal_have_durable_identities_and_restart_sequence(tmp_path):
    path = tmp_path / "state.db"
    db = SessionDB(path)
    service = CoreExecutionService(CoreExecutionRepository(db))
    service.start()
    start = ShadowObservation(
        correlation_id="correlation-1",
        observation_id="start-1",
        legacy_run_id="legacy-run-1",
        runtime_domain_id="domain-1",
        observed_adoption_generation=1,
        contract_digest="a" * 64,
        registry_digest="b" * 64,
        payload_fingerprint="c" * 64,
        state=ShadowState.OBSERVED,
        legacy_phase="queued",
        legacy_cancel_phase="none",
        legacy_terminal_state=None,
        proposed_execution_id="proposed-1",
        legacy_observed_at="2026-08-04T00:00:00.000Z",
    )
    try:
        first = service.record_shadow_start(start)
        assert first.sequence == 1
        duplicate = service.record_shadow_start(start)
        assert duplicate.sequence == first.sequence
        assert duplicate.evidence_fingerprint == first.evidence_fingerprint
        assert duplicate.exact_duplicate is True
        observation = replace(
            start,
            observation_id="observation-2",
            state=ShadowState.RUNNING,
            legacy_phase="running",
        )
        second = service.record_shadow_observation(observation)
        assert second.sequence == 2
    finally:
        service.stop(drain=False, timeout=1)
        db.close()

    reopened = SessionDB(path)
    restarted = CoreExecutionService(CoreExecutionRepository(reopened))
    restarted.start()
    try:
        terminal = replace(
            start,
            observation_id="terminal-3",
            state=ShadowState.TERMINAL,
            legacy_phase="terminal",
            legacy_terminal_state="completed",
        )
        receipt = restarted.record_shadow_terminal(terminal)
        assert receipt.sequence == 3
        with pytest.raises(RepositoryConflict):
            restarted.record_shadow_observation(
                replace(observation, observation_id="after-terminal")
            )
        with pytest.raises(RepositoryConflict):
            restarted.record_shadow_terminal(
                replace(terminal, legacy_terminal_state="failed")
            )
    finally:
        restarted.stop(drain=False, timeout=1)
        reopened.close()


def test_open_shadow_mismatch_updates_promotion_blocker_without_authoritative_rows(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    service = CoreExecutionService(repo)
    service.start()
    mismatch = ShadowObservation(
        correlation_id="correlation-1",
        observation_id="mismatch-1",
        legacy_run_id="legacy-run-1",
        runtime_domain_id="domain-1",
        observed_adoption_generation=1,
        contract_digest="a" * 64,
        registry_digest="b" * 64,
        payload_fingerprint="c" * 64,
        state=ShadowState.MISMATCH,
        legacy_phase="running",
        legacy_cancel_phase="none",
        legacy_terminal_state=None,
        mismatch_category="identity",
        expected_fingerprint="d" * 64,
        observed_fingerprint="e" * 64,
        mismatch_public_detail="identity mismatch",
    )
    try:
        service.record_shadow_start(
            replace(mismatch, observation_id="start-1", state=ShadowState.OBSERVED)
        )
        service.record_shadow_observation(mismatch)
    finally:
        service.stop(drain=False, timeout=1)
    assert _count(db, "core_shadow_mismatches") == 1
    assert repo.count_open_shadow_mismatches("domain-1") == 1
    assert _count(db, "core_executions") == 0
    db.close()
