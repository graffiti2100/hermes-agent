from dataclasses import FrozenInstanceError

import pytest

from agent.core_contracts.errors import ContractError
from agent.core_contracts.identity import (
    CredentialGrantId,
    RequestId,
    canonical_json_bytes,
)
from agent.core_contracts.profile import (
    CapabilityManifestRevision,
    CredentialGrantRevision,
    ExecutionProfileRevision,
    GrantFence,
    ResourceBindingRevision,
)


DIGEST = "b" * 64


class _TupleSubclass(tuple):
    pass


@pytest.mark.parametrize(
    "factory",
    [
        lambda: ExecutionProfileRevision("", 1, DIGEST),
        lambda: ResourceBindingRevision("resource-1", 0, DIGEST),
        lambda: CapabilityManifestRevision("manifest-1", 1, ""),
        lambda: CredentialGrantRevision(CredentialGrantId("grant-1"), 1, "BAD"),
    ],
)
def test_revision_identity_revision_and_digest_are_required(factory):
    with pytest.raises(ContractError):
        factory()


def test_snapshots_are_immutable_and_deterministic():
    revision = ExecutionProfileRevision(
        "profile-1", 3, DIGEST, (("owner", "operator"),)
    )

    with pytest.raises(FrozenInstanceError):
        revision.revision = 4
    assert canonical_json_bytes(revision) == canonical_json_bytes(revision)


@pytest.mark.parametrize(
    "metadata",
    [
        (("raw_token", "secret"),),
        (("password", "secret"),),
        (("owner", "one"), ("owner", "two")),
        [("owner", "operator")],
        _TupleSubclass((("owner", "operator"),)),
    ],
)
def test_secret_duplicate_or_mutable_metadata_rejects(metadata):
    with pytest.raises(ContractError):
        ExecutionProfileRevision("profile-1", 1, DIGEST, metadata)


def test_raw_credential_fields_are_not_part_of_snapshot_schema():
    with pytest.raises(TypeError):
        CredentialGrantRevision(
            credential_grant_id=CredentialGrantId("grant-1"),
            revision=1,
            digest=DIGEST,
            raw_token="secret",
        )


def test_revoke_or_replace_is_a_new_revision_and_fence_not_silent_rebinding():
    grant_id = CredentialGrantId("grant-1")
    first_revision = CredentialGrantRevision(grant_id, 1, DIGEST)
    second_revision = CredentialGrantRevision(grant_id, 2, "c" * 64)
    first_fence = GrantFence(grant_id, 1, 1, DIGEST)
    second_fence = GrantFence(grant_id, 2, 2, "c" * 64)

    assert first_revision != second_revision
    assert first_fence != second_fence
    assert first_revision.credential_grant_id == second_revision.credential_grant_id


def test_grant_fence_rejects_non_monotonic_values():
    with pytest.raises(ContractError):
        GrantFence(CredentialGrantId("grant-1"), 1, 0, DIGEST)


@pytest.mark.parametrize(
    "factory",
    [
        lambda: CredentialGrantRevision("grant-1", 1, DIGEST),
        lambda: CredentialGrantRevision(RequestId("not-a-grant"), 1, DIGEST),
        lambda: GrantFence("grant-1", 1, 1, DIGEST),
        lambda: GrantFence(RequestId("not-a-grant"), 1, 1, DIGEST),
    ],
)
def test_credential_revisions_and_fences_require_exact_grant_identity(factory):
    with pytest.raises(ContractError):
        factory()
