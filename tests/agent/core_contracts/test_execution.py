from dataclasses import FrozenInstanceError, replace

import pytest

from agent.core_contracts.errors import ContractError, UnknownContractValue
from agent.core_contracts.execution import (
    EXECUTION_ENVELOPE_SCHEMA_VERSION,
    ExecutionAdmissionEnvelope,
    ExecutionClass,
    parse_execution_class,
)
from agent.core_contracts.identity import (
    AgentGeneration,
    ChildInvocationId,
    CredentialGrantId,
    ExecutionAttemptId,
    ExecutionFence,
    ExecutionId,
    OwnerGeneration,
    RequestId,
    RuntimeDomainId,
    RuntimeEpoch,
    ThreadKey,
    canonical_json_bytes,
    sha256_bytes,
)
from agent.core_contracts.profile import (
    CapabilityManifestRevision,
    CredentialGrantRevision,
    ExecutionProfileRevision,
    ResourceBindingRevision,
)


DIGEST = "d" * 64
PAYLOAD = b'{"intent":"test"}'


def _envelope(execution_class=ExecutionClass.MANAGED_ROOT, **overrides):
    values = {
        "schema_version": EXECUTION_ENVELOPE_SCHEMA_VERSION,
        "execution_class": execution_class,
        "runtime_domain_id": RuntimeDomainId("domain-1"),
        "execution_id": ExecutionId("execution-1"),
        "request_id": RequestId("request-1"),
        "thread_key": ThreadKey("thread-1"),
        "parent_execution_id": None,
        "child_invocation_id": None,
        "execution_fence": ExecutionFence(
            ExecutionAttemptId("attempt-1"),
            RuntimeEpoch(1),
            OwnerGeneration(1),
            AgentGeneration(1),
        ),
        "execution_profile_revision": ExecutionProfileRevision(
            "profile-1", 1, DIGEST
        ),
        "resource_binding_revision": ResourceBindingRevision(
            "resources-1", 1, DIGEST
        ),
        "capability_manifest_revision": CapabilityManifestRevision(
            "capabilities-1", 1, DIGEST
        ),
        "credential_grant_revision": CredentialGrantRevision(
            CredentialGrantId("credential-grant-1"), 1, DIGEST
        ),
        "payload_fingerprint": sha256_bytes(PAYLOAD),
    }
    if execution_class is ExecutionClass.MANAGED_CHILD:
        values.update(
            thread_key=None,
            parent_execution_id=ExecutionId("parent-1"),
            child_invocation_id=ChildInvocationId("child-1"),
        )
    elif execution_class in {
        ExecutionClass.DETACHED_JOB,
        ExecutionClass.MAINTENANCE_JOB,
    }:
        values.update(thread_key=None)
    elif execution_class in {
        ExecutionClass.EPHEMERAL_READ_ONLY_PROPOSER,
        ExecutionClass.PREVIEW_SANDBOX,
        ExecutionClass.DIAGNOSTIC,
        ExecutionClass.STANDALONE_ISOLATED,
    }:
        values.update(runtime_domain_id=None, thread_key=None)
    values.update(overrides)
    return ExecutionAdmissionEnvelope(**values)


@pytest.mark.parametrize("execution_class", list(ExecutionClass))
def test_all_exact_execution_classes_construct(execution_class):
    envelope = _envelope(execution_class)
    envelope.verify_payload(PAYLOAD)


def test_unknown_or_missing_execution_class_rejects():
    with pytest.raises(UnknownContractValue):
        parse_execution_class("managed")
    with pytest.raises(UnknownContractValue):
        _envelope(execution_class="managed_root")
    with pytest.raises(TypeError):
        ExecutionAdmissionEnvelope(schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION)


def test_managed_child_requires_parent_and_stable_child_invocation():
    with pytest.raises(ContractError):
        _envelope(ExecutionClass.MANAGED_CHILD, parent_execution_id=None)
    with pytest.raises(ContractError):
        _envelope(ExecutionClass.MANAGED_CHILD, child_invocation_id=None)


def test_non_child_cannot_claim_child_invocation():
    with pytest.raises(ContractError):
        _envelope(
            ExecutionClass.MANAGED_ROOT,
            child_invocation_id=ChildInvocationId("child-1"),
        )


def test_managed_root_requires_thread_and_domain():
    with pytest.raises(ContractError):
        _envelope(ExecutionClass.MANAGED_ROOT, thread_key=None)
    with pytest.raises(ContractError):
        _envelope(ExecutionClass.MANAGED_ROOT, runtime_domain_id=None)


@pytest.mark.parametrize(
    "execution_class",
    [
        ExecutionClass.EPHEMERAL_READ_ONLY_PROPOSER,
        ExecutionClass.PREVIEW_SANDBOX,
        ExecutionClass.DIAGNOSTIC,
        ExecutionClass.STANDALONE_ISOLATED,
    ],
)
def test_isolated_classes_cannot_claim_managed_production_identity(execution_class):
    with pytest.raises(ContractError):
        _envelope(execution_class, runtime_domain_id=RuntimeDomainId("domain-1"))
    with pytest.raises(ContractError):
        _envelope(execution_class, thread_key=ThreadKey("thread-1"))


def test_payload_fingerprint_mismatch_rejects():
    envelope = _envelope()
    with pytest.raises(ContractError):
        envelope.verify_payload(b"different")


def test_snapshots_and_envelope_are_immutable():
    envelope = _envelope()
    with pytest.raises(FrozenInstanceError):
        envelope.execution_profile_revision = ExecutionProfileRevision(
            "profile-2", 1, DIGEST
        )
    replaced = replace(
        envelope,
        execution_profile_revision=ExecutionProfileRevision("profile-2", 1, DIGEST),
    )
    assert replaced != envelope


def test_serialization_is_deterministic_and_contains_no_live_object():
    envelope = _envelope()
    encoded = canonical_json_bytes(envelope)

    assert encoded == canonical_json_bytes(envelope)
    assert b"object at 0x" not in encoded
    assert b"credential-grant-1" in encoded
    assert b"secret" not in encoded


def test_schema_and_snapshot_types_fail_closed():
    with pytest.raises(ContractError):
        _envelope(schema_version=2)
    with pytest.raises(ContractError):
        _envelope(schema_version=True)
    with pytest.raises(ContractError):
        _envelope(schema_version=1.0)
    with pytest.raises(ContractError):
        _envelope(execution_profile_revision="profile-1")
