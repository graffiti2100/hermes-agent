from __future__ import annotations

import sqlite3

import pytest

from agent.core_runtime.adoption import (
    AcquisitionReason,
    AdoptionConflict,
    AdoptionCoordinator,
    AdoptionMode,
    CreatorManifestRow,
    DrainCapture,
    TransitionPhase,
)
from agent.core_runtime.repository import CoreExecutionRepository
from hermes_state import SessionDB


CONTRACT = "a" * 64
REGISTRY = "b" * 64


@pytest.fixture()
def coordinator(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    value = AdoptionCoordinator(repo)
    yield db, value
    db.close()


def test_owner_acquisition_is_expected_current_and_monotonic(coordinator):
    _db, adoption = coordinator
    state = adoption.initialize_domain(
        "domain-1",
        mode=AdoptionMode.CORE_SHADOW,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    first = adoption.acquire_owner(
        "domain-1",
        candidate_owner_instance_id="owner-a",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=state,
    )
    assert first.runtime_epoch == 1
    assert first.owner_revision == 1

    with pytest.raises(AdoptionConflict):
        adoption.acquire_owner(
            "domain-1",
            candidate_owner_instance_id="owner-b",
            reason=AcquisitionReason.BOOTSTRAP,
            expected=state,
        )
    current = adoption.get_domain("domain-1")
    assert current.owner_instance_id == "owner-a"
    assert current.runtime_epoch == 1
    assert current.owner_revision == 1

    released = adoption.release_owner(first)
    second = adoption.acquire_owner(
        "domain-1",
        candidate_owner_instance_id="owner-b",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=released,
    )
    assert second.runtime_epoch == 2
    assert second.owner_revision == 3


def test_freeze_ack_capture_promote_is_generation_fenced_and_complete(coordinator):
    _db, adoption = coordinator
    initial = adoption.initialize_domain(
        "domain-1",
        mode=AdoptionMode.CORE_SHADOW,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    owner = adoption.acquire_owner(
        "domain-1",
        candidate_owner_instance_id="owner-a",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=initial,
    )
    creators = (
        CreatorManifestRow("creator-a", "gateway", True, "gateway.py:1"),
        CreatorManifestRow("creator-b", "cli", False, "cli.py:1"),
    )
    frozen = adoption.freeze(owner, creators=creators)
    assert frozen.mode is AdoptionMode.CORE_SHADOW
    assert frozen.transition_phase is TransitionPhase.FREEZING
    assert frozen.adoption_generation == 2
    assert frozen.promotion_blocker_count == 1

    with pytest.raises(AdoptionConflict):
        adoption.capture_complete(frozen)

    drain = DrainCapture(
        legacy_execution_id="legacy-1",
        creator_id="creator-a",
        creator_instance_id="creator-instance-a",
        captured_source_generation=1,
        legacy_execution_fence="legacy-fence-1",
        authority_kind="gateway_legacy_v1",
        adapter_version=1,
        adapter_registry_digest=REGISTRY,
        durable_control_locator={
            "adapter_version": 1,
            "creator_id": "creator-a",
            "locator_id": "locator-1",
        },
        can_query=True,
        can_cancel=True,
        can_respond_approval=False,
    )
    adoption.register_legacy_adapter(
        authority_kind="gateway_legacy_v1",
        adapter_version=1,
        creator_id="creator-a",
        registry_digest=REGISTRY,
    )
    adoption.ack_creator(
        frozen,
        creator_id="creator-a",
        creator_instance_id="creator-instance-a",
        creator_fence="fence-2",
        last_legacy_admission_serial=7,
        drains=(drain,),
    )
    captured = adoption.capture_complete(frozen)
    assert captured.transition_phase is TransitionPhase.DRAINING
    assert captured.legacy_capture_digest is not None
    assert captured.promotion_blocker_count == 0
    promoted = adoption.promote(captured)
    assert promoted.mode is AdoptionMode.CORE_AUTHORITY
    assert promoted.transition_phase is TransitionPhase.STABLE
    assert adoption.list_non_retired_drains("domain-1") == (drain,)


def test_stale_transition_performs_zero_mutation(coordinator):
    _db, adoption = coordinator
    state = adoption.initialize_domain(
        "domain-1",
        mode=AdoptionMode.CORE_SHADOW,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    owner = adoption.acquire_owner(
        "domain-1",
        candidate_owner_instance_id="owner-a",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=state,
    )
    stale = state
    with pytest.raises(AdoptionConflict):
        adoption.freeze(stale, creators=())
    assert adoption.get_domain("domain-1") == owner


def test_mode_phase_pairs_are_structural_and_promoting_is_not_persistable(coordinator):
    db, _adoption = coordinator
    assert "PROMOTING" not in TransitionPhase.__members__
    with pytest.raises(sqlite3.IntegrityError):
        db._conn.execute(
            "INSERT INTO core_adoption_domains "
            "(runtime_domain_id,mode,transition_phase,adoption_generation,"
            "contract_digest,registry_digest,updated_at) VALUES (?,?,?,?,?,?,?)",
            ("invalid-1", "LEGACY_AUTHORITY", "draining", 1, CONTRACT, REGISTRY, "now"),
        )
    with pytest.raises(sqlite3.IntegrityError):
        db._conn.execute(
            "INSERT INTO core_adoption_domains "
            "(runtime_domain_id,mode,transition_phase,adoption_generation,"
            "contract_digest,registry_digest,updated_at) VALUES (?,?,?,?,?,?,?)",
            ("invalid-2", "CORE_SHADOW", "promoting", 1, CONTRACT, REGISTRY, "now"),
        )


def test_owner_renewal_and_explicit_handoff_are_fenced(coordinator):
    _db, adoption = coordinator
    initial = adoption.initialize_domain(
        "domain-1",
        mode=AdoptionMode.CORE_SHADOW,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    owner = adoption.acquire_owner(
        "domain-1",
        candidate_owner_instance_id="owner-a",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=initial,
    )
    renewed = adoption.renew_owner(owner)
    assert renewed.runtime_epoch == owner.runtime_epoch
    assert renewed.owner_revision == owner.owner_revision + 1
    with pytest.raises(AdoptionConflict):
        adoption.renew_owner(owner)

    handoff = adoption.create_handoff(
        renewed,
        handoff_id="handoff-1",
        candidate_owner_instance_id="owner-b",
        requested_by_principal_id="operator-1",
        ttl_seconds=30,
    )
    assert handoff.state == "pending"
    acquired = adoption.acquire_owner(
        "domain-1",
        candidate_owner_instance_id="owner-b",
        reason=AcquisitionReason.EXPLICIT_HANDOFF,
        expected=renewed,
    )
    assert acquired.owner_instance_id == "owner-b"
    assert acquired.runtime_epoch == renewed.runtime_epoch + 1
    assert adoption.get_handoff("domain-1").state == "consumed"


def test_ack_exact_replay_is_idempotent_and_changed_replay_is_zero_write(coordinator):
    db, adoption = coordinator
    initial = adoption.initialize_domain(
        "domain-1",
        mode=AdoptionMode.CORE_SHADOW,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    owner = adoption.acquire_owner(
        "domain-1",
        candidate_owner_instance_id="owner-a",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=initial,
    )
    frozen = adoption.freeze(
        owner,
        creators=(CreatorManifestRow("creator-a", "gateway", True, "gateway.py:1"),),
    )
    adoption.register_legacy_adapter(
        authority_kind="gateway_legacy_v1",
        adapter_version=1,
        creator_id="creator-a",
        registry_digest=REGISTRY,
    )
    drain = DrainCapture(
        legacy_execution_id="legacy-1",
        creator_id="creator-a",
        creator_instance_id="creator-instance-a",
        captured_source_generation=1,
        legacy_execution_fence="legacy-fence-1",
        authority_kind="gateway_legacy_v1",
        adapter_version=1,
        adapter_registry_digest=REGISTRY,
        durable_control_locator={
            "adapter_version": 1,
            "creator_id": "creator-a",
            "locator_id": "locator-1",
        },
        can_query=True,
        can_cancel=True,
        can_respond_approval=False,
    )
    kwargs = dict(
        creator_id="creator-a",
        creator_instance_id="creator-instance-a",
        creator_fence="fence-1",
        last_legacy_admission_serial=4,
        drains=(drain,),
    )
    adoption.ack_creator(frozen, **kwargs)
    adoption.ack_creator(frozen, **kwargs)
    assert db._conn.execute("SELECT COUNT(*) FROM core_legacy_drain_executions").fetchone()[0] == 1
    with pytest.raises(AdoptionConflict):
        adoption.ack_creator(frozen, **{**kwargs, "creator_fence": "changed"})
    assert db._conn.execute("SELECT COUNT(*) FROM core_legacy_drain_executions").fetchone()[0] == 1
    db._conn.execute(
        "UPDATE core_legacy_drain_executions SET can_query=0 WHERE legacy_execution_id='legacy-1'"
    )
    with pytest.raises(AdoptionConflict):
        adoption.capture_complete(frozen)
    assert adoption.get_domain("domain-1").transition_phase is TransitionPhase.FREEZING


def test_adapter_disable_and_drain_retirement_require_durable_receipts(coordinator):
    _db, adoption = coordinator
    initial = adoption.initialize_domain(
        "domain-1",
        mode=AdoptionMode.CORE_SHADOW,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    owner = adoption.acquire_owner(
        "domain-1",
        candidate_owner_instance_id="owner-a",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=initial,
    )
    frozen = adoption.freeze(
        owner,
        creators=(CreatorManifestRow("creator-a", "gateway", True, "gateway.py:1"),),
    )
    adoption.register_legacy_adapter(
        authority_kind="gateway_legacy_v1",
        adapter_version=1,
        creator_id="creator-a",
        registry_digest=REGISTRY,
    )
    drain = DrainCapture(
        legacy_execution_id="legacy-1",
        creator_id="creator-a",
        creator_instance_id="creator-instance-a",
        captured_source_generation=1,
        legacy_execution_fence="legacy-fence-1",
        authority_kind="gateway_legacy_v1",
        adapter_version=1,
        adapter_registry_digest=REGISTRY,
        durable_control_locator={
            "adapter_version": 1,
            "creator_id": "creator-a",
            "locator_id": "locator-1",
        },
        can_query=True,
        can_cancel=True,
        can_respond_approval=False,
    )
    adoption.ack_creator(
        frozen,
        creator_id="creator-a",
        creator_instance_id="creator-instance-a",
        creator_fence="fence-1",
        last_legacy_admission_serial=4,
        drains=(drain,),
    )
    with pytest.raises(AdoptionConflict):
        adoption.set_legacy_adapter_enabled(
            authority_kind="gateway_legacy_v1",
            adapter_version=1,
            creator_id="creator-a",
            registry_digest=REGISTRY,
            enabled=False,
        )
    terminal = adoption.record_legacy_terminal(
        frozen,
        legacy_execution_id="legacy-1",
        expected_revision=1,
        terminal_state="completed",
        terminal_identity="terminal-1",
        terminal_revision=1,
    )
    reconciled = adoption.record_legacy_reconciliation(
        frozen,
        legacy_execution_id="legacy-1",
        expected_revision=terminal.revision,
        transcript_receipt="not_applicable",
        push_receipt="not_applicable",
    )
    retired = adoption.retire_legacy_execution(
        frozen,
        legacy_execution_id="legacy-1",
        expected_revision=reconciled.revision,
        disposition="completed",
    )
    assert retired.state == "retired"
    adoption.set_legacy_adapter_enabled(
        authority_kind="gateway_legacy_v1",
        adapter_version=1,
        creator_id="creator-a",
        registry_digest=REGISTRY,
        enabled=False,
    )
