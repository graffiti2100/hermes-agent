"""Typed, immutable capability declarations and exact-scope admission."""

from dataclasses import dataclass
from enum import Enum

from .errors import ContractError, UnknownContractValue
from .identity import CanonicalContract, ContractId
from .profile import (
    CapabilityManifestRevision,
    CredentialGrantRevision,
    GrantFence,
)


class CapabilityName(str, Enum):
    MODEL_CALL = "model.call"
    TOOL_INVOKE = "tool.invoke"
    WORKER_SPAWN = "worker.spawn"
    WORKER_COMPLETE = "worker.complete"
    THREAD_READ = "thread.read"
    THREAD_COMMAND = "thread.command"
    RESOURCE_READ = "resource.read"
    RESOURCE_WRITE = "resource.write"
    EXTERNAL_EFFECT = "external.effect"


class CapabilityScopeKind(str, Enum):
    RUNTIME_DOMAIN = "runtime_domain"
    THREAD = "thread"
    EXECUTION = "execution"
    RESOURCE = "resource"
    EXTERNAL_TARGET = "external_target"


def parse_capability_name(value: str) -> CapabilityName:
    try:
        return CapabilityName(value)
    except (TypeError, ValueError) as exc:
        raise UnknownContractValue(f"unknown capability name: {value!r}") from exc


def parse_capability_scope_kind(value: str) -> CapabilityScopeKind:
    try:
        return CapabilityScopeKind(value)
    except (TypeError, ValueError) as exc:
        raise UnknownContractValue(f"unknown capability scope: {value!r}") from exc


@dataclass(frozen=True, slots=True)
class CapabilityScope(CanonicalContract):
    kind: CapabilityScopeKind
    scope_id: str

    def __post_init__(self) -> None:
        if not isinstance(self.kind, CapabilityScopeKind):
            raise UnknownContractValue(f"unknown capability scope: {self.kind!r}")
        ContractId(self.scope_id)
        if self.scope_id == "*":
            raise ContractError("wildcard capability scope is forbidden")


@dataclass(frozen=True, slots=True)
class CapabilityGrantSnapshot(CanonicalContract):
    grant_id: str
    capability_name: CapabilityName
    scope: CapabilityScope
    grant_revision: int
    grant_digest: str
    credential_revision: CredentialGrantRevision | None = None
    grant_fence: GrantFence | None = None

    def __post_init__(self) -> None:
        ContractId(self.grant_id)
        if not isinstance(self.capability_name, CapabilityName):
            raise UnknownContractValue(
                f"unknown capability name: {self.capability_name!r}"
            )
        if not isinstance(self.scope, CapabilityScope):
            raise ContractError("capability scope must be typed")
        if (
            isinstance(self.grant_revision, bool)
            or not isinstance(self.grant_revision, int)
            or self.grant_revision < 1
        ):
            raise ContractError("capability grant revision must be positive")
        if (
            not isinstance(self.grant_digest, str)
            or len(self.grant_digest) != 64
            or any(character not in "0123456789abcdef" for character in self.grant_digest)
        ):
            raise ContractError("capability grant digest must be lowercase SHA-256 hex")
        if (self.credential_revision is None) != (self.grant_fence is None):
            raise ContractError(
                "credential revision and grant fence must be present together"
            )
        if self.credential_revision is not None and self.grant_fence is not None:
            if type(self.credential_revision) is not CredentialGrantRevision:
                raise ContractError(
                    "credential revision must be exactly CredentialGrantRevision"
                )
            if type(self.grant_fence) is not GrantFence:
                raise ContractError("grant fence must be exactly GrantFence")
            if (
                self.credential_revision.credential_grant_id
                != self.grant_fence.credential_grant_id
                or self.credential_revision.revision
                != self.grant_fence.credential_revision
            ):
                raise ContractError("credential revision does not match grant fence")


@dataclass(frozen=True, slots=True)
class CapabilityManifestSnapshot(CanonicalContract):
    revision: CapabilityManifestRevision
    grants: tuple[CapabilityGrantSnapshot, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.revision, CapabilityManifestRevision):
            raise ContractError("capability manifest revision must be typed")
        if not isinstance(self.grants, tuple):
            raise ContractError("capability grants must be an immutable tuple")
        seen: set[tuple[CapabilityName, CapabilityScope]] = set()
        grant_ids: set[str] = set()
        for grant in self.grants:
            if not isinstance(grant, CapabilityGrantSnapshot):
                raise ContractError("capability manifest contains an invalid grant")
            key = (grant.capability_name, grant.scope)
            if key in seen:
                raise ContractError("duplicate capability name/scope grant")
            if grant.grant_id in grant_ids:
                raise ContractError("duplicate capability grant id")
            seen.add(key)
            grant_ids.add(grant.grant_id)

    def require(
        self, capability_name: CapabilityName, scope: CapabilityScope
    ) -> CapabilityGrantSnapshot:
        """Return only an exact grant; never broaden or inherit scope."""

        if not isinstance(capability_name, CapabilityName):
            raise UnknownContractValue(f"unknown capability name: {capability_name!r}")
        if not isinstance(scope, CapabilityScope):
            raise UnknownContractValue(f"unknown capability scope: {scope!r}")
        for grant in self.grants:
            if grant.capability_name is capability_name and grant.scope == scope:
                return grant
        raise UnknownContractValue(
            f"capability is not granted for exact scope: {capability_name.value}"
        )
