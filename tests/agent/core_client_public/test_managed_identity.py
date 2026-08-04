from types import SimpleNamespace

import pytest


IDENTITY = {
    "execution_id": "exec-managed-1",
    "runtime_domain_id": "domain-cli",
    "profile_id": "managed-profile",
    "profile_revision": 3,
    "profile_digest": "1" * 64,
    "runtime_epoch": 7,
    "owner_generation": 11,
    "factory_digest": "2" * 64,
}


def test_managed_identity_requires_complete_exact_cache_tuple():
    from agent.core_client_public import ManagedRootIdentityV1

    identity = ManagedRootIdentityV1.from_dict(IDENTITY)
    assert identity.to_dict() == IDENTITY

    with pytest.raises(ValueError, match="exact fields"):
        ManagedRootIdentityV1.from_dict({**IDENTITY, "extra": "forbidden"})
    with pytest.raises(ValueError, match="runtime_epoch"):
        ManagedRootIdentityV1.from_dict({**IDENTITY, "runtime_epoch": 0})


def test_session_metadata_parser_is_absent_or_fail_closed():
    from agent.core_client_public import (
        ManagedIdentityRejected,
        managed_root_identity_from_session_meta,
    )

    assert managed_root_identity_from_session_meta({"model_config": "{}"}) is None
    parsed = managed_root_identity_from_session_meta(
        {"model_config": {"core_managed_identity_v1": IDENTITY}}
    )
    assert parsed is not None
    assert parsed.execution_id == "exec-managed-1"

    with pytest.raises(ManagedIdentityRejected, match="malformed"):
        managed_root_identity_from_session_meta(
            {"model_config": '{"core_managed_identity_v1":'}
        )


def test_typed_factory_adoption_rejects_identity_or_snapshot_substitution():
    from agent.core_client_public import (
        ManagedIdentityRejected,
        ManagedRootAdoptionV1,
        ManagedRootIdentityV1,
        adopt_managed_root,
    )

    identity = ManagedRootIdentityV1.from_dict(IDENTITY)
    snapshot = SimpleNamespace(
        execution_id=identity.execution_id,
        runtime_domain_id=identity.runtime_domain_id,
        execution_class=SimpleNamespace(value="managed_root"),
    )
    agent = object()

    class Factory:
        def adopt(self, requested):
            assert requested is identity
            return ManagedRootAdoptionV1(identity=requested, snapshot=snapshot, agent=agent)

    adoption = adopt_managed_root(Factory(), identity)
    assert adoption.agent is agent

    class SubstitutingFactory:
        def adopt(self, requested):
            changed = ManagedRootIdentityV1.from_dict(
                {**IDENTITY, "runtime_epoch": IDENTITY["runtime_epoch"] + 1}
            )
            return ManagedRootAdoptionV1(identity=changed, snapshot=snapshot, agent=agent)

    with pytest.raises(ManagedIdentityRejected, match="substituted"):
        adopt_managed_root(SubstitutingFactory(), identity)
