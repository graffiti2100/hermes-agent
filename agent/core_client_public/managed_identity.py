"""Typed in-process adoption boundary for cached managed-root identities.

This module deliberately adds no JSON/HTTP operation. Python surfaces receive
an injected reviewed factory whose ``adopt`` implementation must query Core's
durable execution envelope and revalidate the complete cache tuple before it
returns an agent-compatible transport projection.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import re
from typing import Any, Mapping, Protocol, runtime_checkable

from .types import ControlReceiptV1


_OPAQUE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$")
_DIGEST = re.compile(r"^[0-9a-f]{64}$")
_IDENTITY_FIELDS = frozenset(
    {
        "execution_id",
        "runtime_domain_id",
        "profile_id",
        "profile_revision",
        "profile_digest",
        "runtime_epoch",
        "owner_generation",
        "factory_digest",
    }
)


class ManagedIdentityRejected(RuntimeError):
    """A managed cache could not be proven current from durable Core truth."""


def _opaque(value: object, label: str) -> str:
    if type(value) is not str or _OPAQUE.fullmatch(value) is None:
        raise ValueError(f"{label} must be a bounded opaque identifier")
    return value


def _digest(value: object, label: str) -> str:
    if type(value) is not str or _DIGEST.fullmatch(value) is None:
        raise ValueError(f"{label} must be lowercase SHA-256 hex")
    return value


def _positive(value: object, label: str) -> int:
    if type(value) is not int or value < 1:
        raise ValueError(f"{label} must be a positive integer")
    return value


@dataclass(frozen=True, slots=True)
class ManagedRootIdentityV1:
    """Complete cached identity that must be revalidated as one tuple."""

    execution_id: str
    runtime_domain_id: str
    profile_id: str
    profile_revision: int
    profile_digest: str
    runtime_epoch: int
    owner_generation: int
    factory_digest: str

    def __post_init__(self) -> None:
        _opaque(self.execution_id, "execution_id")
        _opaque(self.runtime_domain_id, "runtime_domain_id")
        _opaque(self.profile_id, "profile_id")
        _positive(self.profile_revision, "profile_revision")
        _digest(self.profile_digest, "profile_digest")
        _positive(self.runtime_epoch, "runtime_epoch")
        _positive(self.owner_generation, "owner_generation")
        _digest(self.factory_digest, "factory_digest")

    @classmethod
    def from_dict(cls, value: Mapping[str, object]) -> ManagedRootIdentityV1:
        if not isinstance(value, Mapping) or frozenset(value) != _IDENTITY_FIELDS:
            raise ValueError("managed identity must contain the exact fields")
        return cls(**{field: value[field] for field in _IDENTITY_FIELDS})

    def to_dict(self) -> dict[str, object]:
        return {
            "execution_id": self.execution_id,
            "runtime_domain_id": self.runtime_domain_id,
            "profile_id": self.profile_id,
            "profile_revision": self.profile_revision,
            "profile_digest": self.profile_digest,
            "runtime_epoch": self.runtime_epoch,
            "owner_generation": self.owner_generation,
            "factory_digest": self.factory_digest,
        }


@dataclass(frozen=True, slots=True)
class ManagedRootAdoptionV1:
    """Result returned only after the injected factory revalidates Core truth."""

    identity: ManagedRootIdentityV1
    snapshot: object
    agent: object

    def __post_init__(self) -> None:
        if type(self.identity) is not ManagedRootIdentityV1:
            raise TypeError("identity must be an exact ManagedRootIdentityV1")
        if self.agent is None:
            raise ValueError("managed adoption requires an agent transport projection")
        if getattr(self.snapshot, "execution_id", None) != self.identity.execution_id:
            raise ValueError("snapshot execution_id does not match managed identity")
        if getattr(self.snapshot, "runtime_domain_id", None) != self.identity.runtime_domain_id:
            raise ValueError("snapshot runtime_domain_id does not match managed identity")
        execution_class = getattr(getattr(self.snapshot, "execution_class", None), "value", None)
        if execution_class != "managed_root":
            raise ValueError("snapshot must describe a managed_root execution")


@runtime_checkable
class CoreManagedRootFactoryV1(Protocol):
    """Reviewed injected factory; implementations query Core before returning."""

    def adopt(self, identity: ManagedRootIdentityV1) -> ManagedRootAdoptionV1: ...

    def cancel(self, identity: ManagedRootIdentityV1) -> ControlReceiptV1: ...


def managed_root_identity_from_session_meta(
    session_meta: Mapping[str, Any],
) -> ManagedRootIdentityV1 | None:
    """Extract a managed cache marker; malformed markers always fail closed."""

    raw_config = session_meta.get("model_config")
    if raw_config is None:
        return None
    if type(raw_config) is str:
        try:
            config = json.loads(raw_config)
        except (json.JSONDecodeError, TypeError) as exc:
            raise ManagedIdentityRejected("managed session metadata is malformed") from exc
    elif isinstance(raw_config, Mapping):
        config = raw_config
    else:
        raise ManagedIdentityRejected("managed session metadata is malformed")
    if not isinstance(config, Mapping):
        raise ManagedIdentityRejected("managed session metadata is malformed")
    raw_identity = config.get("core_managed_identity_v1")
    if raw_identity is None:
        return None
    try:
        return ManagedRootIdentityV1.from_dict(raw_identity)
    except (TypeError, ValueError) as exc:
        raise ManagedIdentityRejected("managed session identity cache is malformed") from exc


def adopt_managed_root(
    factory: CoreManagedRootFactoryV1 | None,
    identity: ManagedRootIdentityV1,
) -> ManagedRootAdoptionV1:
    """Revalidate and adopt without permitting local managed-agent creation."""

    if factory is None or not callable(getattr(factory, "adopt", None)):
        raise ManagedIdentityRejected("registered managed-root factory is unavailable")
    try:
        adoption = factory.adopt(identity)
    except ManagedIdentityRejected:
        raise
    except Exception as exc:
        raise ManagedIdentityRejected("managed identity revalidation failed") from exc
    if type(adoption) is not ManagedRootAdoptionV1:
        raise ManagedIdentityRejected("managed-root factory returned an invalid adoption")
    if adoption.identity != identity:
        raise ManagedIdentityRejected("managed-root factory substituted the cached identity")
    return adoption


def cancel_managed_root(
    factory: CoreManagedRootFactoryV1 | None,
    identity: ManagedRootIdentityV1,
) -> ControlReceiptV1:
    """Submit one typed Core cancel and require its durable command receipt."""

    if factory is None or not callable(getattr(factory, "cancel", None)):
        raise ManagedIdentityRejected("registered managed-root cancel client is unavailable")
    try:
        receipt = factory.cancel(identity)
    except ManagedIdentityRejected:
        raise
    except Exception as exc:
        raise ManagedIdentityRejected("managed cancel command failed") from exc
    if type(receipt) is not ControlReceiptV1:
        raise ManagedIdentityRejected("managed cancel did not return a V1 command receipt")
    if receipt.execution_id != identity.execution_id:
        raise ManagedIdentityRejected("managed cancel receipt changed execution identity")
    return receipt


__all__ = (
    "CoreManagedRootFactoryV1",
    "ManagedIdentityRejected",
    "ManagedRootAdoptionV1",
    "ManagedRootIdentityV1",
    "adopt_managed_root",
    "cancel_managed_root",
    "managed_root_identity_from_session_meta",
)
