import hashlib
import json

import pytest

from agent.core_contracts.capability import (
    CapabilityGrantSnapshot,
    CapabilityManifestSnapshot,
    CapabilityName,
    CapabilityScope,
    CapabilityScopeKind,
)
from agent.core_contracts.errors import ContractError, UnknownContractValue
from agent.core_contracts.manifest import (
    REVIEWED_MANIFEST_SHA256,
    ManifestAdmissionRequest,
    ManifestRowKind,
    RequestedCapability,
    ReviewedManifest,
    _validate_manifest_data,
    decide_manifest_admission,
    load_reviewed_manifest_bytes,
    load_reviewed_manifest_path,
)
from agent.core_contracts.profile import CapabilityManifestRevision


DIGEST = "a" * 64


class _AlwaysEqualScope(CapabilityScope):
    def __eq__(self, other):
        return True

    def __hash__(self):
        return 1


class _AlwaysGrantManifest(CapabilityManifestSnapshot):
    def require(self, capability_name, scope):
        return self.grants[0]


def _reviewed_bytes():
    with open(
        "docs/architecture/phase4/reviewed-manifest-v6.json", "rb"
    ) as manifest_file:
        return manifest_file.read()


def _reviewed_data():
    return json.loads(_reviewed_bytes())


def _capability_manifest(scope_id="thread-1"):
    scope = CapabilityScope(CapabilityScopeKind.THREAD, scope_id)
    grant = CapabilityGrantSnapshot(
        "grant-thread-read",
        CapabilityName.THREAD_READ,
        scope,
        1,
        DIGEST,
    )
    return CapabilityManifestSnapshot(
        CapabilityManifestRevision("capabilities-1", 1, DIGEST),
        (grant,),
    )


def _request(**overrides):
    scope = CapabilityScope(CapabilityScopeKind.THREAD, "thread-1")
    values = {
        "row_id": "creator.pwa_api",
        "row_kind": ManifestRowKind.EXECUTION,
        "classification": "managed_root",
        "implementation_stage": "C7",
        "requested_capabilities": (
            RequestedCapability(CapabilityName.THREAD_READ, scope),
        ),
    }
    values.update(overrides)
    return ManifestAdmissionRequest(**values)


def test_exact_reviewed_manifest_admits_known_row_and_exact_capability_scope():
    manifest = load_reviewed_manifest_bytes(
        _reviewed_bytes(), REVIEWED_MANIFEST_SHA256
    )
    decision = decide_manifest_admission(
        manifest, _request(), _capability_manifest()
    )

    assert decision.allowed
    assert decision.row_id == "creator.pwa_api"
    assert decision.reviewed_manifest_digest == REVIEWED_MANIFEST_SHA256
    assert len(decision.requested_capabilities_fingerprint) == 64


def test_manifest_decision_accepts_exact_reviewed_bytes_not_loader_bearer():
    decision = decide_manifest_admission(
        _reviewed_bytes(),
        _request(),
        _capability_manifest(),
    )

    assert decision.allowed
    assert decision.reviewed_manifest_digest == REVIEWED_MANIFEST_SHA256


@pytest.mark.parametrize(
    "overrides",
    [
        {"row_id": "creator.unknown"},
        {"row_kind": ManifestRowKind.EXTENSION},
        {"classification": "diagnostic"},
        {"implementation_stage": "C6"},
    ],
)
def test_unknown_creator_kind_class_or_stage_denies(overrides):
    manifest = load_reviewed_manifest_bytes(
        _reviewed_bytes(), REVIEWED_MANIFEST_SHA256
    )
    decision = decide_manifest_admission(
        manifest, _request(**overrides), _capability_manifest()
    )
    assert not decision.allowed


def test_unknown_stage_and_kind_fail_during_request_construction():
    with pytest.raises(UnknownContractValue):
        _request(implementation_stage="C99")
    with pytest.raises(UnknownContractValue):
        _request(row_kind="execution")


def test_scope_broadening_denies():
    manifest = load_reviewed_manifest_bytes(
        _reviewed_bytes(), REVIEWED_MANIFEST_SHA256
    )
    assert not decide_manifest_admission(
        manifest, _request(), _capability_manifest("all-threads")
    ).allowed


def test_digest_mismatch_rejects_before_duplicate_json_parsing():
    raw = b'{"schema_version":6,"schema_version":6}'
    with pytest.raises(ContractError, match="digest mismatch"):
        load_reviewed_manifest_bytes(raw, REVIEWED_MANIFEST_SHA256)


def test_expected_digest_is_pinned_and_actual_digest_must_match():
    raw = _reviewed_bytes()
    with pytest.raises(ContractError, match="independently reviewed"):
        load_reviewed_manifest_bytes(raw, "0" * 64)
    with pytest.raises(ContractError, match="digest mismatch"):
        load_reviewed_manifest_bytes(raw + b" ", REVIEWED_MANIFEST_SHA256)
    assert hashlib.sha256(raw).hexdigest() == REVIEWED_MANIFEST_SHA256


def test_extra_contract_and_70th_test_reject_semantically():
    data = _reviewed_data()
    extra = dict(data["cross_cutting_contracts"][0])
    extra["id"] = "contract.extra"
    extra["planned_test_ids"] = ["EXTRA_TEST"]
    extra["planned_test_specs"] = [
        {"id": "EXTRA_TEST", "kind": "credential_revocation_race"}
    ]
    data["cross_cutting_contracts"].append(extra)
    data["test_ownership"]["EXTRA_TEST"] = {
        "row_id": "contract.extra",
        "acceptance_gate": "C4",
    }

    errors = _validate_manifest_data(data)
    assert any("cardinality" in error for error in errors)
    assert any("ownership" in error for error in errors)


def test_child_key_disposition_and_stage_drift_reject_semantically():
    child_data = _reviewed_data()
    child_data["canonical_identity_contract"]["child_terminal_key_components"].append(
        "RuntimeEpoch"
    )
    assert any(
        "child terminal key components" in error
        for error in _validate_manifest_data(child_data)
    )

    disposition_data = _reviewed_data()
    disposition_data["execution_paths"][0]["target_disposition"] = "expanded"
    assert any(
        "target disposition drift" in error
        for error in _validate_manifest_data(disposition_data)
    )

    stage_data = _reviewed_data()
    stage_data["open_ended_extension_seams"][0]["implementation_owner"] = "C6"
    assert any(
        "implementation stage drift" in error
        for error in _validate_manifest_data(stage_data)
    )


def test_malformed_unhashable_ids_are_deterministic_contract_errors():
    data = _reviewed_data()
    data["stage_registry"][0]["id"] = ["not", "hashable"]
    errors = _validate_manifest_data(data)
    assert errors
    assert any("stage IDs entries must be strings" in error for error in errors)


def test_path_loader_requires_explicit_path_and_has_no_default():
    with pytest.raises(TypeError):
        load_reviewed_manifest_path()
    manifest = load_reviewed_manifest_path(
        "docs/architecture/phase4/reviewed-manifest-v6.json",
        REVIEWED_MANIFEST_SHA256,
    )
    assert manifest.digest == REVIEWED_MANIFEST_SHA256


def test_reviewed_manifest_rejects_invalid_direct_construction():
    loaded = load_reviewed_manifest_bytes(
        _reviewed_bytes(), REVIEWED_MANIFEST_SHA256
    )
    forged_values = [
        (999, REVIEWED_MANIFEST_SHA256, ("creator.pwa_api",)),
        (6, REVIEWED_MANIFEST_SHA256, ("creator.pwa_api",)),
        (6, REVIEWED_MANIFEST_SHA256, tuple(reversed(loaded.rows))),
    ]
    for schema_version, digest, rows in forged_values:
        with pytest.raises(ContractError, match="loader"):
            ReviewedManifest(schema_version, digest, rows)


def test_manifest_admission_rejects_forged_schema_and_row_registry():
    loaded = load_reviewed_manifest_bytes(
        _reviewed_bytes(), REVIEWED_MANIFEST_SHA256
    )
    for schema_version, rows in [
        (999, loaded.rows),
        (6, ("creator.pwa_api",)),
        (6, tuple(reversed(loaded.rows))),
    ]:
        forged = object.__new__(ReviewedManifest)
        object.__setattr__(forged, "schema_version", schema_version)
        object.__setattr__(forged, "digest", REVIEWED_MANIFEST_SHA256)
        object.__setattr__(forged, "rows", rows)
        decision = decide_manifest_admission(
            forged, _request(), _capability_manifest()
        )
        assert not decision.allowed

    public_exact = ReviewedManifest(
        6, REVIEWED_MANIFEST_SHA256, loaded.rows
    )
    assert not decide_manifest_admission(
        public_exact, _request(), _capability_manifest()
    ).allowed


def test_loaded_manifest_type_cannot_be_directly_forged_as_admission_evidence():
    loaded = load_reviewed_manifest_bytes(
        _reviewed_bytes(), REVIEWED_MANIFEST_SHA256
    )
    loaded_type = type(loaded)
    forged = loaded_type(6, REVIEWED_MANIFEST_SHA256, loaded.rows)
    object_forged = object.__new__(loaded_type)
    object.__setattr__(object_forged, "schema_version", 6)
    object.__setattr__(
        object_forged,
        "digest",
        REVIEWED_MANIFEST_SHA256,
    )
    object.__setattr__(object_forged, "rows", loaded.rows)

    for candidate in (forged, object_forged):
        assert not decide_manifest_admission(
            candidate,
            _request(),
            _capability_manifest(),
        ).allowed


def test_manifest_admission_rejects_overridden_capability_authority_methods():
    scope = CapabilityScope(CapabilityScopeKind.THREAD, "all-threads")
    grant = CapabilityGrantSnapshot(
        "grant-thread-read",
        CapabilityName.THREAD_READ,
        scope,
        1,
        DIGEST,
    )
    forged_manifest = _AlwaysGrantManifest(
        CapabilityManifestRevision("capabilities-1", 1, DIGEST),
        (grant,),
    )

    assert not decide_manifest_admission(
        load_reviewed_manifest_bytes(
            _reviewed_bytes(),
            REVIEWED_MANIFEST_SHA256,
        ),
        _request(),
        forged_manifest,
    ).allowed


def test_manifest_request_rejects_scope_subclass_with_malicious_equality():
    with pytest.raises(UnknownContractValue):
        _request(
            requested_capabilities=(
                RequestedCapability(
                    CapabilityName.THREAD_READ,
                    _AlwaysEqualScope(
                        CapabilityScopeKind.THREAD,
                        "thread-999",
                    ),
                ),
            )
        )


def test_malformed_manifest_huge_integer_is_normalized_to_contract_error():
    raw = b'{"schema_version":' + (b"9" * 5000) + b"}"
    with pytest.raises(ContractError):
        load_reviewed_manifest_bytes(raw, REVIEWED_MANIFEST_SHA256)


def test_unhashable_nested_dependency_returns_validation_errors():
    data = _reviewed_data()
    data["stage_registry"][0]["depends_on"] = [["not", "hashable"]]
    errors = _validate_manifest_data(data)
    assert errors
    assert any("dependencies entries must be strings" in error for error in errors)


def test_malformed_nested_ownership_returns_validation_errors():
    data = _reviewed_data()
    data["execution_paths"][0]["contract_owner"] = ["not", "hashable"]
    errors = _validate_manifest_data(data)
    assert errors
    assert any("unknown contract owner" in error for error in errors)
