import pytest

from agent.core_contracts.errors import ContractError
from agent.core_contracts.extensions import (
    RPC_SCHEMA_VERSION,
    ExtensionAdmissionRequest,
    ExtensionSourceKind,
    ExtensionTrustMode,
    OSIsolationAttestation,
    SerializedRPCEnvelope,
    TCBManifest,
    TCBModuleRecord,
    compute_tcb_manifest_digest,
    decide_extension_admission,
)
from agent.core_contracts.identity import RequestId, canonical_json_bytes, sha256_bytes


DIGEST = "e" * 64
REVISION = "reviewed-schema-v6"


class _ForgedIsolationAttestation(OSIsolationAttestation):
    def proves_required_isolation(self):
        return True


class _TCBRecordSubclass(TCBModuleRecord):
    pass


class _AdmissionRequestSubclass(ExtensionAdmissionRequest):
    pass


class _TCBManifestSubclass(TCBManifest):
    pass


class _TupleSubclass(tuple):
    pass


def _manifest():
    records = (TCBModuleRecord("agent.safe_extension", DIGEST, REVISION),)
    return TCBManifest(records, compute_tcb_manifest_digest(records))


def _attestation(**overrides):
    values = {
        "os_identity": "isolated-account-1",
        "canonical_db_access": False,
        "vault_acl_access": False,
        "authenticated_rpc": True,
        "serialized_only": True,
        "same_user_only": False,
    }
    values.update(overrides)
    return OSIsolationAttestation(**values)


def _request(**overrides):
    values = {
        "extension_id": "extension-1",
        "module_name": "agent.safe_extension",
        "source_kind": ExtensionSourceKind.FIRST_PARTY_TCB,
        "requested_mode": ExtensionTrustMode.TRUSTED_FIRST_PARTY,
        "source_digest": DIGEST,
        "reviewed_manifest_revision": REVISION,
        "isolation_attestation": None,
    }
    values.update(overrides)
    return ExtensionAdmissionRequest(**values)


def test_in_process_requires_exact_digest_pinned_first_party_record():
    decision = decide_extension_admission(_request(), _manifest())
    assert decision.allowed
    assert decision.mode is ExtensionTrustMode.TRUSTED_FIRST_PARTY

    assert not decide_extension_admission(
        _request(source_digest="f" * 64), _manifest()
    ).allowed
    assert not decide_extension_admission(
        _request(reviewed_manifest_revision="unreviewed"), _manifest()
    ).allowed


@pytest.mark.parametrize(
    "source_kind",
    [
        ExtensionSourceKind.USER,
        ExtensionSourceKind.PROJECT,
        ExtensionSourceKind.PIP,
        ExtensionSourceKind.DYNAMIC_PROVIDER,
        ExtensionSourceKind.PLATFORM_ADAPTER,
        ExtensionSourceKind.ARBITRARY_TOOL,
    ],
)
def test_untrusted_sources_cannot_select_in_process_mode(source_kind):
    assert not decide_extension_admission(
        _request(source_kind=source_kind), _manifest()
    ).allowed


def test_untrusted_extension_requires_complete_os_isolation_attestation():
    request = _request(
        module_name="third_party.extension",
        source_kind=ExtensionSourceKind.PIP,
        requested_mode=ExtensionTrustMode.OS_ISOLATED_RPC,
        reviewed_manifest_revision=None,
        isolation_attestation=_attestation(),
    )
    decision = decide_extension_admission(request, _manifest())
    assert decision.allowed
    assert decision.mode is ExtensionTrustMode.OS_ISOLATED_RPC

    for attestation in [
        None,
        _attestation(canonical_db_access=True),
        _attestation(vault_acl_access=True),
        _attestation(authenticated_rpc=False),
        _attestation(serialized_only=False),
        _attestation(same_user_only=True),
    ]:
        assert not decide_extension_admission(
            _request(
                module_name="third_party.extension",
                source_kind=ExtensionSourceKind.PIP,
                requested_mode=ExtensionTrustMode.OS_ISOLATED_RPC,
                reviewed_manifest_revision=None,
                isolation_attestation=attestation,
            ),
            _manifest(),
        ).allowed


def test_isolation_attestation_method_override_cannot_forge_admission():
    forged = _ForgedIsolationAttestation(
        os_identity="same-user",
        canonical_db_access=True,
        vault_acl_access=True,
        authenticated_rpc=False,
        serialized_only=False,
        same_user_only=True,
    )
    decision = decide_extension_admission(
        _request(
            module_name="third_party.extension",
            source_kind=ExtensionSourceKind.PIP,
            requested_mode=ExtensionTrustMode.OS_ISOLATED_RPC,
            reviewed_manifest_revision=None,
            isolation_attestation=forged,
        ),
        _manifest(),
    )

    assert not decision.allowed


def test_tcb_manifest_rejects_record_and_tuple_subclasses():
    record = _TCBRecordSubclass("agent.safe_extension", DIGEST, REVISION)
    with pytest.raises(ContractError):
        TCBManifest((record,), compute_tcb_manifest_digest((record,)))

    exact_record = TCBModuleRecord("agent.safe_extension", DIGEST, REVISION)
    records = _TupleSubclass((exact_record,))
    with pytest.raises(ContractError):
        TCBManifest(records, compute_tcb_manifest_digest(records))


def test_extension_decision_rejects_request_and_manifest_subclasses():
    manifest = _manifest()
    request = _request()
    request_subclass = _AdmissionRequestSubclass(
        request.extension_id,
        request.module_name,
        request.source_kind,
        request.requested_mode,
        request.source_digest,
        request.reviewed_manifest_revision,
        request.isolation_attestation,
    )
    manifest_subclass = _TCBManifestSubclass(
        manifest.records,
        manifest.manifest_digest,
    )

    assert not decide_extension_admission(request_subclass, manifest).allowed
    assert not decide_extension_admission(request, manifest_subclass).allowed


@pytest.mark.parametrize(
    "overrides",
    [
        {"source_kind": "pip"},
        {"source_kind": None},
        {"requested_mode": "trusted_first_party"},
        {"requested_mode": None},
        {"source_digest": None},
    ],
)
def test_unknown_or_missing_source_mode_and_digest_deny_without_fallback(overrides):
    decision = decide_extension_admission(_request(**overrides), _manifest())
    assert not decision.allowed
    assert decision.mode is ExtensionTrustMode.DISABLED


def test_tcb_manifest_rejects_duplicate_or_mismatched_digest():
    record = TCBModuleRecord("agent.safe_extension", DIGEST, REVISION)
    with pytest.raises(ContractError):
        TCBManifest((record, record), compute_tcb_manifest_digest((record, record)))
    with pytest.raises(ContractError):
        TCBManifest((record,), "0" * 64)


def test_serialized_rpc_accepts_only_fingerprinted_json_text():
    payload = '{"operation":"read","resource":"one"}'
    envelope = SerializedRPCEnvelope(
        RPC_SCHEMA_VERSION,
        "extension-1",
        RequestId("request-1"),
        "resource.read",
        payload,
        sha256_bytes(payload.encode()),
    )

    assert canonical_json_bytes(envelope) == canonical_json_bytes(envelope)
    with pytest.raises(ContractError):
        SerializedRPCEnvelope(
            RPC_SCHEMA_VERSION,
            "extension-1",
            RequestId("request-1"),
            "resource.read",
            payload,
            "0" * 64,
        )
    with pytest.raises(ContractError):
        SerializedRPCEnvelope(
            RPC_SCHEMA_VERSION,
            "extension-1",
            RequestId("request-1"),
            "resource.read",
            '{"duplicate":1,"duplicate":2}',
            sha256_bytes(b'{"duplicate":1,"duplicate":2}'),
        )


def test_rpc_envelope_cannot_accept_live_objects_or_db_handles():
    with pytest.raises(ContractError):
        SerializedRPCEnvelope(
            RPC_SCHEMA_VERSION,
            "extension-1",
            RequestId("request-1"),
            "resource.read",
            lambda: None,
            DIGEST,
        )


@pytest.mark.parametrize(
    "payload",
    [
        "NaN",
        "Infinity",
        "-Infinity",
        '{"value":NaN}',
        '{"value":{"nested":Infinity}}',
        "[1,-Infinity]",
    ],
)
def test_rpc_envelope_rejects_non_finite_json_constants(payload):
    with pytest.raises(ContractError, match="non-finite JSON constant"):
        SerializedRPCEnvelope(
            RPC_SCHEMA_VERSION,
            "extension-1",
            RequestId("request-1"),
            "resource.read",
            payload,
            sha256_bytes(payload.encode()),
        )


@pytest.mark.parametrize(
    "payload",
    [
        "1.5",
        "1e999",
        "-1e999",
        '{"value":{"nested":1e999}}',
    ],
)
def test_rpc_envelope_rejects_floating_point_and_exponent_overflow(payload):
    with pytest.raises(ContractError):
        SerializedRPCEnvelope(
            RPC_SCHEMA_VERSION,
            "extension-1",
            RequestId("request-1"),
            "resource.read",
            payload,
            sha256_bytes(payload.encode()),
        )


@pytest.mark.parametrize("schema_version", [True, 1.0])
def test_rpc_schema_requires_exact_integer(schema_version):
    payload = "{}"
    with pytest.raises(ContractError):
        SerializedRPCEnvelope(
            schema_version,
            "extension-1",
            RequestId("request-1"),
            "resource.read",
            payload,
            sha256_bytes(payload.encode()),
        )


def test_rpc_huge_integer_is_normalized_to_contract_error():
    payload = "9" * 5000
    with pytest.raises(ContractError):
        SerializedRPCEnvelope(
            RPC_SCHEMA_VERSION,
            "extension-1",
            RequestId("request-1"),
            "resource.read",
            payload,
            sha256_bytes(payload.encode()),
        )


def test_rpc_json_enforces_safe_integer_size_depth_and_unicode_profile():
    safe_payload = str(9_007_199_254_740_991)
    SerializedRPCEnvelope(
        RPC_SCHEMA_VERSION,
        "extension-1",
        RequestId("request-1"),
        "resource.read",
        safe_payload,
        sha256_bytes(safe_payload.encode()),
    )

    for payload in (
        str(9_007_199_254_740_992),
        "[" * 66 + "0" + "]" * 66,
        '"\\ud800"',
        '"' + ("x" * 1_048_576) + '"',
    ):
        with pytest.raises(ContractError):
            SerializedRPCEnvelope(
                RPC_SCHEMA_VERSION,
                "extension-1",
                RequestId("request-1"),
                "resource.read",
                payload,
                sha256_bytes(payload.encode()),
            )
