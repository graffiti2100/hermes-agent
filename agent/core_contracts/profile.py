"""Immutable profile, resource, capability, and credential revision snapshots."""

from dataclasses import dataclass
import re

from .errors import ContractError
from .identity import CanonicalContract, ContractId, CredentialGrantId


_DIGEST = re.compile(r"[0-9a-f]{64}")
_METADATA_KEY = re.compile(r"[a-z][a-z0-9_.-]{0,63}")
_SECRET_METADATA_KEY = re.compile(
    r"(?:^|[_.-])(?:secret|token|password|api[_-]?key|private[_-]?key|"
    r"credential[_-]?value|raw[_-]?credential)(?:$|[_.-])",
    re.IGNORECASE,
)

BoundedMetadata = tuple[tuple[str, str], ...]


def _validate_revision(
    identity: object,
    expected_identity_type: type,
    revision: int,
    digest: str,
    metadata: BoundedMetadata,
    label: str,
) -> None:
    if type(identity) is not expected_identity_type:
        raise ContractError(
            f"{label} identity must be exactly {expected_identity_type.__name__}"
        )
    if expected_identity_type is str:
        assert isinstance(identity, str)
        ContractId(identity)
    if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
        raise ContractError(f"{label} revision must be a positive integer")
    if not isinstance(digest, str) or _DIGEST.fullmatch(digest) is None:
        raise ContractError(f"{label} digest must be lowercase SHA-256 hex")
    _validate_metadata(metadata)


def _validate_metadata(metadata: BoundedMetadata) -> None:
    if not isinstance(metadata, tuple):
        raise ContractError("metadata must be an immutable tuple")
    if len(metadata) > 16:
        raise ContractError("metadata exceeds 16 entries")
    seen: set[str] = set()
    for entry in metadata:
        if (
            not isinstance(entry, tuple)
            or len(entry) != 2
            or not all(isinstance(part, str) for part in entry)
        ):
            raise ContractError("metadata entries must be string pairs")
        key, value = entry
        if _METADATA_KEY.fullmatch(key) is None:
            raise ContractError(f"invalid metadata key: {key!r}")
        if _SECRET_METADATA_KEY.search(key):
            raise ContractError(f"secret-like metadata key is forbidden: {key}")
        if key in seen:
            raise ContractError(f"duplicate metadata key: {key}")
        if len(value) > 256 or value != value.strip():
            raise ContractError(f"metadata value for {key} is not bounded/normalized")
        seen.add(key)


@dataclass(frozen=True, slots=True)
class ExecutionProfileRevision(CanonicalContract):
    profile_id: str
    revision: int
    digest: str
    metadata: BoundedMetadata = ()

    def __post_init__(self) -> None:
        _validate_revision(
            self.profile_id,
            str,
            self.revision,
            self.digest,
            self.metadata,
            "profile",
        )


@dataclass(frozen=True, slots=True)
class ResourceBindingRevision(CanonicalContract):
    resource_binding_id: str
    revision: int
    digest: str
    metadata: BoundedMetadata = ()

    def __post_init__(self) -> None:
        _validate_revision(
            self.resource_binding_id,
            str,
            self.revision,
            self.digest,
            self.metadata,
            "resource binding",
        )


@dataclass(frozen=True, slots=True)
class CapabilityManifestRevision(CanonicalContract):
    capability_manifest_id: str
    revision: int
    digest: str
    metadata: BoundedMetadata = ()

    def __post_init__(self) -> None:
        _validate_revision(
            self.capability_manifest_id,
            str,
            self.revision,
            self.digest,
            self.metadata,
            "capability manifest",
        )


@dataclass(frozen=True, slots=True)
class CredentialGrantRevision(CanonicalContract):
    credential_grant_id: CredentialGrantId
    revision: int
    digest: str
    metadata: BoundedMetadata = ()

    def __post_init__(self) -> None:
        _validate_revision(
            self.credential_grant_id,
            CredentialGrantId,
            self.revision,
            self.digest,
            self.metadata,
            "credential grant",
        )


@dataclass(frozen=True, slots=True)
class GrantFence(CanonicalContract):
    """Monotonic grant acceptance fence; replacement creates a new value."""

    credential_grant_id: CredentialGrantId
    credential_revision: int
    grant_generation: int
    digest: str

    def __post_init__(self) -> None:
        _validate_revision(
            self.credential_grant_id,
            CredentialGrantId,
            self.credential_revision,
            self.digest,
            (),
            "grant fence",
        )
        if (
            isinstance(self.grant_generation, bool)
            or not isinstance(self.grant_generation, int)
            or self.grant_generation < 1
        ):
            raise ContractError("grant generation must be a positive integer")
