from __future__ import annotations

from dataclasses import replace

import pytest

from agent.core_contracts import (
    AgentGeneration,
    ExecutionAttemptId,
    ExecutionFence,
    ExecutionId,
    ExtensionSourceKind,
    ExtensionTrustMode,
    OSIsolationAttestation,
    OwnerGeneration,
    RPC_SCHEMA_VERSION,
    RequestId,
    RuntimeEpoch,
    SerializedRPCEnvelope,
    TCBManifest,
    TCBModuleRecord,
    compute_tcb_manifest_digest,
    sha256_bytes,
)
from agent.core_runtime.external import (
    EXTERNAL_WORKER_SCHEMA_VERSION,
    CancellationCapability,
    ExecutableAdmissionPolicy,
    ExternalAdmissionError,
    ExternalWorkerEnvelope,
    RegisteredExecutableDescriptor,
    WorkingDirectoryPolicy,
    admit_registered_executable,
    validate_external_worker_envelope,
)


SOURCE_DIGEST = "d" * 64
REVIEW_REVISION = "reviewed-runtime-v1"
ATTESTATION_REVISION = "isolation-proof-v3"


def _manifest() -> TCBManifest:
    records = (
        TCBModuleRecord("agent.first_party.worker", SOURCE_DIGEST, REVIEW_REVISION),
    )
    return TCBManifest(records, compute_tcb_manifest_digest(records))


def _attestation(**overrides) -> OSIsolationAttestation:
    values = {
        "os_identity": "isolated-worker-account",
        "canonical_db_access": False,
        "vault_acl_access": False,
        "authenticated_rpc": True,
        "serialized_only": True,
        "same_user_only": False,
    }
    values.update(overrides)
    return OSIsolationAttestation(**values)


def _descriptor(**overrides) -> RegisteredExecutableDescriptor:
    manifest = _manifest()
    values = {
        "executable_id": "first-party-worker",
        "module_name": "agent.first_party.worker",
        "source_kind": ExtensionSourceKind.FIRST_PARTY_TCB,
        "requested_mode": ExtensionTrustMode.TRUSTED_FIRST_PARTY,
        "source_digest": SOURCE_DIGEST,
        "reviewed_manifest_revision": REVIEW_REVISION,
        "reviewed_tcb_manifest_digest": manifest.manifest_digest,
        "argv_schema": ("worker", "--rpc-stdio"),
        "cwd_policy": WorkingDirectoryPolicy.INHERIT_HOST,
        "allowed_environment_names": ("HERMES_PROFILE", "PATH"),
        "rpc_schema_version": RPC_SCHEMA_VERSION,
        "cancellation_capability": CancellationCapability.AUTHENTICATED_RPC,
        "isolation_attestation": None,
        "isolation_attestation_revision": None,
    }
    values.update(overrides)
    return RegisteredExecutableDescriptor(**values)


def _isolated_descriptor(
    source_kind: ExtensionSourceKind = ExtensionSourceKind.PIP,
    **overrides,
) -> RegisteredExecutableDescriptor:
    values = {
        "executable_id": f"isolated-{source_kind.value}",
        "module_name": "third_party.worker",
        "source_kind": source_kind,
        "requested_mode": ExtensionTrustMode.OS_ISOLATED_RPC,
        "source_digest": "e" * 64,
        "reviewed_manifest_revision": None,
        "reviewed_tcb_manifest_digest": None,
        "argv_schema": ("worker", "--authenticated-rpc"),
        "cwd_policy": WorkingDirectoryPolicy.ISOLATED_TEMPORARY,
        "allowed_environment_names": ("LANG",),
        "rpc_schema_version": RPC_SCHEMA_VERSION,
        "cancellation_capability": CancellationCapability.AUTHENTICATED_RPC,
        "isolation_attestation": _attestation(),
        "isolation_attestation_revision": ATTESTATION_REVISION,
    }
    values.update(overrides)
    return RegisteredExecutableDescriptor(**values)


def _policy(**overrides) -> ExecutableAdmissionPolicy:
    values = {"current_isolation_attestation_revision": ATTESTATION_REVISION}
    values.update(overrides)
    return ExecutableAdmissionPolicy(**values)


def _fence(*, epoch: int = 1) -> ExecutionFence:
    return ExecutionFence(
        ExecutionAttemptId("attempt-external-1"),
        RuntimeEpoch(epoch),
        OwnerGeneration(2),
        AgentGeneration(3),
    )


def _rpc(descriptor: RegisteredExecutableDescriptor) -> SerializedRPCEnvelope:
    payload = '{"operation":"run","arguments":["fixture"]}'
    return SerializedRPCEnvelope(
        RPC_SCHEMA_VERSION,
        descriptor.executable_id,
        RequestId("request-external-1"),
        "worker.run",
        payload,
        sha256_bytes(payload.encode()),
    )


def test_exact_reviewed_first_party_descriptor_is_admitted_through_c1():
    descriptor = _descriptor()

    decision = admit_registered_executable(descriptor, _manifest(), _policy())

    assert decision.allowed
    assert decision.mode is ExtensionTrustMode.TRUSTED_FIRST_PARTY


@pytest.mark.parametrize(
    "overrides",
    [
        {"source_kind": ExtensionSourceKind.PROJECT},
        {"source_digest": "f" * 64},
        {"reviewed_manifest_revision": "unreviewed"},
        {"reviewed_tcb_manifest_digest": "0" * 64},
    ],
)
def test_trusted_first_party_requires_exact_reviewed_tcb_descriptor(overrides):
    decision = admit_registered_executable(
        _descriptor(**overrides), _manifest(), _policy()
    )

    assert not decision.allowed
    assert decision.mode is ExtensionTrustMode.DISABLED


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
def test_untrusted_sources_require_current_complete_os_isolation(source_kind):
    admitted = admit_registered_executable(
        _isolated_descriptor(source_kind), _manifest(), _policy()
    )
    absent = admit_registered_executable(
        _isolated_descriptor(
            source_kind,
            isolation_attestation=None,
            isolation_attestation_revision=None,
        ),
        _manifest(),
        _policy(),
    )
    stale = admit_registered_executable(
        _isolated_descriptor(
            source_kind, isolation_attestation_revision="isolation-proof-v2"
        ),
        _manifest(),
        _policy(),
    )

    assert admitted.allowed
    assert admitted.mode is ExtensionTrustMode.OS_ISOLATED_RPC
    assert not absent.allowed
    assert not stale.allowed


@pytest.mark.parametrize(
    "attestation",
    [
        _attestation(canonical_db_access=True),
        _attestation(vault_acl_access=True),
        _attestation(authenticated_rpc=False),
        _attestation(serialized_only=False),
        _attestation(same_user_only=True),
    ],
)
def test_os_isolated_admission_fails_closed_for_incomplete_attestation(attestation):
    decision = admit_registered_executable(
        _isolated_descriptor(isolation_attestation=attestation),
        _manifest(),
        _policy(),
    )

    assert not decision.allowed


@pytest.mark.parametrize(
    "fixture_name,source_kind",
    [
        ("acp-provider", ExtensionSourceKind.PLATFORM_ADAPTER),
        ("mcp-server", ExtensionSourceKind.ARBITRARY_TOOL),
        ("terminal-process", ExtensionSourceKind.ARBITRARY_TOOL),
        ("browser-helper", ExtensionSourceKind.PLATFORM_ADAPTER),
        ("plugin-provider", ExtensionSourceKind.DYNAMIC_PROVIDER),
    ],
)
def test_legacy_launcher_shapes_are_compatibility_data_only(fixture_name, source_kind):
    descriptor = _isolated_descriptor(
        source_kind,
        executable_id=f"fixture-{fixture_name}",
        module_name=f"compatibility.{fixture_name.replace('-', '_')}",
        argv_schema=(fixture_name, "--stdio"),
    )

    assert descriptor.source_kind is source_kind
    assert descriptor.argv_schema[0] == fixture_name
    assert admit_registered_executable(descriptor, _manifest(), _policy()).allowed


@pytest.mark.parametrize(
    "overrides",
    [
        {"argv_schema": ()},
        {"argv_schema": ("worker", lambda: None)},
        {"allowed_environment_names": ("PATH", "PATH")},
        {"allowed_environment_names": ("PATH=secret",)},
        {"allowed_environment_names": ("VAULT_OBJECT", object())},
        {"rpc_schema_version": True},
        {"rpc_schema_version": RPC_SCHEMA_VERSION + 1},
    ],
)
def test_descriptor_rejects_live_objects_and_noncanonical_launch_schema(overrides):
    with pytest.raises(ExternalAdmissionError):
        _descriptor(**overrides)


def test_serialized_worker_envelope_binds_descriptor_rpc_and_exact_fence():
    descriptor = _isolated_descriptor()
    fence = _fence()
    envelope = ExternalWorkerEnvelope(
        schema_version=EXTERNAL_WORKER_SCHEMA_VERSION,
        descriptor_fingerprint=descriptor.fingerprint(),
        execution_id=ExecutionId("execution-external-1"),
        fence=fence,
        rpc=_rpc(descriptor),
    )

    validated = validate_external_worker_envelope(envelope, descriptor, fence)

    assert validated is envelope
    with pytest.raises(ExternalAdmissionError, match="descriptor fingerprint"):
        validate_external_worker_envelope(
            replace(envelope, descriptor_fingerprint="0" * 64), descriptor, fence
        )
    with pytest.raises(ExternalAdmissionError, match="fence"):
        validate_external_worker_envelope(envelope, descriptor, _fence(epoch=2))
    with pytest.raises(ExternalAdmissionError, match="extension identity"):
        validate_external_worker_envelope(
            replace(envelope, rpc=_rpc(replace(descriptor, executable_id="other-worker"))),
            descriptor,
            fence,
        )


def test_worker_envelope_rejects_schema_mismatch_and_live_rpc_payload():
    descriptor = _isolated_descriptor()
    fence = _fence()
    with pytest.raises(ExternalAdmissionError, match="schema"):
        ExternalWorkerEnvelope(
            schema_version=EXTERNAL_WORKER_SCHEMA_VERSION + 1,
            descriptor_fingerprint=descriptor.fingerprint(),
            execution_id=ExecutionId("execution-external-1"),
            fence=fence,
            rpc=_rpc(descriptor),
        )
    with pytest.raises(Exception):
        SerializedRPCEnvelope(
            RPC_SCHEMA_VERSION,
            descriptor.executable_id,
            RequestId("request-live-object"),
            "worker.run",
            lambda: None,
            "0" * 64,
        )
