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
