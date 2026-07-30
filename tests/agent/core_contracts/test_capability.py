import pytest

from agent.core_contracts.capability import (
    CapabilityGrantSnapshot,
    CapabilityManifestSnapshot,
    CapabilityName,
    CapabilityScope,
    CapabilityScopeKind,
    parse_capability_name,
    parse_capability_scope_kind,
)
from agent.core_contracts.errors import ContractError, UnknownContractValue
from agent.core_contracts.identity import CredentialGrantId
from agent.core_contracts.profile import (
    CapabilityManifestRevision,
    CredentialGrantRevision,
    GrantFence,
)


DIGEST = "a" * 64


class _AlwaysEqualScope(CapabilityScope):
    def __eq__(self, other):
        return True

    def __hash__(self):
        return 1


class _GrantSubclass(CapabilityGrantSnapshot):
    pass


class _ManifestRevisionSubclass(CapabilityManifestRevision):
    pass


class _TupleSubclass(tuple):
    pass


def _grant(
    name=CapabilityName.RESOURCE_READ,
    scope=CapabilityScope(CapabilityScopeKind.RESOURCE, "resource-1"),
):
    return CapabilityGrantSnapshot(
        grant_id=f"grant-{name.value}-{scope.scope_id}",
        capability_name=name,
        scope=scope,
        grant_revision=1,
        grant_digest=DIGEST,
    )


def _manifest(*grants):
    return CapabilityManifestSnapshot(
        revision=CapabilityManifestRevision("manifest-1", 1, DIGEST),
        grants=tuple(grants),
    )


@pytest.mark.parametrize(
    "value",
    [
        "model.call",
        "tool.invoke",
        "worker.spawn",
        "worker.complete",
        "thread.read",
        "thread.command",
        "resource.read",
        "resource.write",
        "external.effect",
    ],
)
def test_required_capability_names_are_closed_and_parseable(value):
    assert parse_capability_name(value).value == value


def test_unknown_capability_and_scope_reject():
    with pytest.raises(UnknownContractValue):
        parse_capability_name("resource.admin")
    with pytest.raises(UnknownContractValue):
        parse_capability_scope_kind("global")
    with pytest.raises(UnknownContractValue):
        CapabilityGrantSnapshot(
            "grant-1",
            "resource.read",
            CapabilityScope(CapabilityScopeKind.RESOURCE, "resource-1"),
            1,
            DIGEST,
        )


def test_scope_is_exact_and_cannot_broaden_or_use_wildcard():
    exact_scope = CapabilityScope(CapabilityScopeKind.RESOURCE, "resource-1")
    manifest = _manifest(_grant(scope=exact_scope))

    assert manifest.require(CapabilityName.RESOURCE_READ, exact_scope).scope == exact_scope
    with pytest.raises(UnknownContractValue):
        manifest.require(
            CapabilityName.RESOURCE_READ,
            CapabilityScope(CapabilityScopeKind.RESOURCE, "resource"),
        )
    with pytest.raises(ContractError):
        CapabilityScope(CapabilityScopeKind.RESOURCE, "*")


def test_malicious_scope_equality_cannot_broaden_exact_grant():
    manifest = _manifest(_grant())
    malicious_scope = _AlwaysEqualScope(
        CapabilityScopeKind.RESOURCE,
        "resource-999",
    )

    with pytest.raises(UnknownContractValue):
        manifest.require(CapabilityName.RESOURCE_READ, malicious_scope)


def test_capability_manifest_rejects_subclassed_authority_objects_and_tuple():
    scope = CapabilityScope(CapabilityScopeKind.RESOURCE, "resource-1")
    grant = _GrantSubclass(
        "grant-1",
        CapabilityName.RESOURCE_READ,
        scope,
        1,
        DIGEST,
    )
    with pytest.raises(ContractError):
        CapabilityManifestSnapshot(
            CapabilityManifestRevision("manifest-1", 1, DIGEST),
            (grant,),
        )
    with pytest.raises(ContractError):
        CapabilityManifestSnapshot(
            _ManifestRevisionSubclass("manifest-1", 1, DIGEST),
            (),
        )
    with pytest.raises(ContractError):
        CapabilityManifestSnapshot(
            CapabilityManifestRevision("manifest-1", 1, DIGEST),
            _TupleSubclass(),
        )


def test_duplicate_entries_and_mutable_grant_sets_reject():
    grant = _grant()
    with pytest.raises(ContractError):
        _manifest(grant, grant)
    with pytest.raises(ContractError):
        CapabilityManifestSnapshot(
            CapabilityManifestRevision("manifest-1", 1, DIGEST),
            [grant],
        )


def test_missing_or_malformed_grant_revision_and_digest_reject():
    scope = CapabilityScope(CapabilityScopeKind.RESOURCE, "resource-1")
    with pytest.raises(ContractError):
        CapabilityGrantSnapshot("grant-1", CapabilityName.RESOURCE_READ, scope, 0, DIGEST)
    with pytest.raises(ContractError):
        CapabilityGrantSnapshot("grant-1", CapabilityName.RESOURCE_READ, scope, 1, "")


def test_malformed_nested_credential_values_raise_contract_error():
    scope = CapabilityScope(CapabilityScopeKind.RESOURCE, "resource-1")
    with pytest.raises(ContractError):
        CapabilityGrantSnapshot(
            "grant-1",
            CapabilityName.RESOURCE_READ,
            scope,
            1,
            DIGEST,
            credential_revision="bad",
            grant_fence="bad",
        )


def test_nested_credential_revision_and_fence_must_match():
    scope = CapabilityScope(CapabilityScopeKind.RESOURCE, "resource-1")
    grant_id = CredentialGrantId("credential-1")
    revision = CredentialGrantRevision(grant_id, 2, DIGEST)

    with pytest.raises(ContractError):
        CapabilityGrantSnapshot(
            "grant-1",
            CapabilityName.RESOURCE_READ,
            scope,
            1,
            DIGEST,
            credential_revision=revision,
            grant_fence=GrantFence(
                CredentialGrantId("credential-2"), 2, 1, DIGEST
            ),
        )
    with pytest.raises(ContractError):
        CapabilityGrantSnapshot(
            "grant-1",
            CapabilityName.RESOURCE_READ,
            scope,
            1,
            DIGEST,
            credential_revision=revision,
            grant_fence=GrantFence(grant_id, 3, 1, DIGEST),
        )
