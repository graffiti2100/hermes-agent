from __future__ import annotations

import pytest

from agent.core_runtime.adoption import (
    AcquisitionReason,
    AdoptionConflict,
    AdoptionCoordinator,
    AdoptionMode,
    CreatorManifestRow,
    TransitionPhase,
)
from agent.core_runtime.repository import CoreExecutionRepository
from hermes_state import SessionDB


CONTRACT = "a" * 64
REGISTRY = "b" * 64


def test_red_prepromotion_return_to_shadow_is_expected_current_and_auditable(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    adoption = AdoptionCoordinator(CoreExecutionRepository(db))
    initial = adoption.initialize_domain(
        "domain-1",
        mode=AdoptionMode.CORE_SHADOW,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    owner = adoption.acquire_owner(
        "domain-1",
        candidate_owner_instance_id="owner-1",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=initial,
    )
    frozen = adoption.freeze(
        owner,
        creators=(CreatorManifestRow("creator-1", "gateway", True, "gateway.py:1"),),
    )

    returned = adoption.return_to_shadow(frozen, reason="rehearsal_abort")
    assert returned.mode is AdoptionMode.CORE_SHADOW
    assert returned.transition_phase is TransitionPhase.STABLE
    assert returned.adoption_generation == frozen.adoption_generation
    assert returned.legacy_source_generation is None
    assert returned.legacy_capture_digest is None
    assert db._conn.execute(
        "SELECT COUNT(*) FROM core_adoption_creators WHERE runtime_domain_id='domain-1'"
    ).fetchone()[0] == 1

    with pytest.raises(AdoptionConflict):
        adoption.return_to_shadow(frozen, reason="stale_replay")
    db.close()


def test_red_core_authority_can_never_return_to_legacy_or_shadow(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    adoption = AdoptionCoordinator(CoreExecutionRepository(db))
    initial = adoption.initialize_domain(
        "domain-1",
        mode=AdoptionMode.CORE_SHADOW,
        contract_digest=CONTRACT,
        registry_digest=REGISTRY,
    )
    owner = adoption.acquire_owner(
        "domain-1",
        candidate_owner_instance_id="owner-1",
        reason=AcquisitionReason.BOOTSTRAP,
        expected=initial,
    )
    frozen = adoption.freeze(owner, creators=())
    captured = adoption.capture_complete(frozen)
    promoted = adoption.promote(captured)

    with pytest.raises(AdoptionConflict):
        adoption.return_to_shadow(promoted, reason="forbidden_after_promote")
    assert adoption.get_domain("domain-1").mode is AdoptionMode.CORE_AUTHORITY
    db.close()


def test_red_thread_query_index_exists_for_core_authoritative_projection(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    indexes = {
        row[0]
        for row in db._conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='core_executions'"
        )
    }
    assert "idx_core_executions_thread_projection" in indexes
    db.close()
