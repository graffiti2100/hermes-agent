"""Stable logical identities, acceptance fences, and canonical encoding."""

from dataclasses import dataclass
from enum import Enum
import hashlib
import json
import re
from typing import Any

from .errors import ContractConflict, ContractError


_CONTROL_CHARACTER = re.compile(r"[\x00-\x1f\x7f]")
_SECRET_FIELD = re.compile(
    r"(?:^|_)(?:access_token|refresh_token|bearer_token|auth_token|"
    r"client_secret|secret_key|credential_value|raw_credential|private_key|"
    r"api_key|raw_token|password|secret_value|secret|token)(?:$|_)",
    re.IGNORECASE,
)


class CanonicalContract:
    """Non-authoritative common base for reviewed contract dataclasses."""

    __slots__ = ()


@dataclass(frozen=True, slots=True)
class ContractId(CanonicalContract):
    """A bounded, already-normalized opaque identifier."""

    value: str

    def __post_init__(self) -> None:
        if type(self.value) is not str:
            raise ContractError(f"{type(self).__name__} must be a string")
        if not self.value or self.value != self.value.strip():
            raise ContractError(
                f"{type(self).__name__} must be non-empty and have no surrounding whitespace"
            )
        if len(self.value) > 256:
            raise ContractError(f"{type(self).__name__} exceeds 256 characters")
        if _CONTROL_CHARACTER.search(self.value):
            raise ContractError(f"{type(self).__name__} contains a control character")

    def __str__(self) -> str:
        return self.value


class RuntimeDomainId(ContractId):
    """Stable identity of a runtime authority domain."""


class ThreadKey(ContractId):
    """Stable conversation/thread identity."""


class RequestId(ContractId):
    """Idempotency identity for one logical command."""


class ExecutionId(ContractId):
    """Stable identity of one logical execution."""


class ExecutionAttemptId(ContractId):
    """Identity of an execution attempt; an acceptance fence, not a logical key."""


class ChildInvocationId(ContractId):
    """Stable child invocation identity across attempts and generations."""


class ApprovalId(ContractId):
    """Stable identity of one approval."""


class ToolCallId(ContractId):
    """Stable identity of one tool call."""


class CredentialGrantId(ContractId):
    """Stable identity of a credential grant, never the credential itself."""


@dataclass(frozen=True, slots=True)
class RuntimeEpoch(CanonicalContract):
    value: int

    def __post_init__(self) -> None:
        _require_positive_integer(self.value, type(self).__name__)


@dataclass(frozen=True, slots=True)
class OwnerGeneration(CanonicalContract):
    value: int

    def __post_init__(self) -> None:
        _require_positive_integer(self.value, type(self).__name__)


@dataclass(frozen=True, slots=True)
class AgentGeneration(CanonicalContract):
    value: int

    def __post_init__(self) -> None:
        _require_positive_integer(self.value, type(self).__name__)


def _require_positive_integer(value: int, label: str) -> None:
    if type(value) is not int or value < 1:
        raise ContractError(f"{label} must be a positive integer")


def _require_exact_type(value: object, expected: type, label: str) -> None:
    if type(value) is not expected:
        raise ContractError(f"{label} must be exactly {expected.__name__}")


@dataclass(frozen=True, slots=True)
class ExecutionFence(CanonicalContract):
    """Attempt/epoch/generation acceptance fences kept out of logical keys."""

    execution_attempt_id: ExecutionAttemptId
    runtime_epoch: RuntimeEpoch
    owner_generation: OwnerGeneration
    agent_generation: AgentGeneration

    def __post_init__(self) -> None:
        _require_exact_type(
            self.execution_attempt_id,
            ExecutionAttemptId,
            "execution_attempt_id",
        )
        _require_exact_type(self.runtime_epoch, RuntimeEpoch, "runtime_epoch")
        _require_exact_type(
            self.owner_generation, OwnerGeneration, "owner_generation"
        )
        _require_exact_type(
            self.agent_generation, AgentGeneration, "agent_generation"
        )


@dataclass(frozen=True, slots=True)
class CommandKey(CanonicalContract):
    runtime_domain_id: RuntimeDomainId
    request_id: RequestId

    def __post_init__(self) -> None:
        _require_exact_type(
            self.runtime_domain_id, RuntimeDomainId, "runtime_domain_id"
        )
        _require_exact_type(self.request_id, RequestId, "request_id")

    def components(self) -> tuple[ContractId, ContractId]:
        return (self.runtime_domain_id, self.request_id)


@dataclass(frozen=True, slots=True)
class ChildTerminalKey(CanonicalContract):
    parent_execution_id: ExecutionId
    child_invocation_id: ChildInvocationId

    def __post_init__(self) -> None:
        _require_exact_type(
            self.parent_execution_id, ExecutionId, "parent_execution_id"
        )
        _require_exact_type(
            self.child_invocation_id, ChildInvocationId, "child_invocation_id"
        )

    def components(self) -> tuple[ContractId, ContractId]:
        return (self.parent_execution_id, self.child_invocation_id)


class ContinuationKind(str, Enum):
    CHILD_TERMINAL = "child_terminal"


@dataclass(frozen=True, slots=True)
class ContinuationKey(CanonicalContract):
    parent_execution_id: ExecutionId
    child_invocation_id: ChildInvocationId
    continuation_kind: ContinuationKind

    def __post_init__(self) -> None:
        _require_exact_type(
            self.parent_execution_id, ExecutionId, "parent_execution_id"
        )
        _require_exact_type(
            self.child_invocation_id, ChildInvocationId, "child_invocation_id"
        )
        _require_exact_type(
            self.continuation_kind, ContinuationKind, "continuation_kind"
        )

    def components(self) -> tuple[ContractId, ContractId, ContinuationKind]:
        return (
            self.parent_execution_id,
            self.child_invocation_id,
            self.continuation_kind,
        )


class PayloadDisposition(str, Enum):
    EXACT_DUPLICATE = "exact_duplicate"


def assert_payload_compatible(
    logical_key: CommandKey | ChildTerminalKey | ContinuationKey,
    existing_fingerprint: str,
    candidate_fingerprint: str,
) -> PayloadDisposition:
    """Return duplicate disposition or reject conflicting data for one key."""

    if type(logical_key) not in (CommandKey, ChildTerminalKey, ContinuationKey):
        raise ContractError("logical_key must be an exact supported logical key")
    _require_sha256(existing_fingerprint, "existing_fingerprint")
    _require_sha256(candidate_fingerprint, "candidate_fingerprint")
    if existing_fingerprint != candidate_fingerprint:
        raise ContractConflict(
            f"{type(logical_key).__name__} already exists with a different payload"
        )
    return PayloadDisposition.EXACT_DUPLICATE


def canonical_json_bytes(value: Any) -> bytes:
    """Encode a supported immutable contract as deterministic UTF-8 JSON."""

    (
        dataclass_registry,
        enum_registry,
        scalar_contract_registry,
    ) = _canonical_type_registries()
    encoded = _to_json_value(
        value,
        dataclass_registry,
        enum_registry,
        scalar_contract_registry,
    )
    try:
        text = json.dumps(
            encoded,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise ContractError("contract cannot be encoded as canonical JSON") from exc
    return text.encode("utf-8")


def sha256_fingerprint(value: Any) -> str:
    """Hash the exact canonical JSON bytes of a supported contract."""

    return hashlib.sha256(canonical_json_bytes(value)).hexdigest()


def sha256_bytes(payload: bytes) -> str:
    """Hash caller-supplied immutable bytes without interpreting them."""

    if type(payload) is not bytes:
        raise ContractError("payload must be bytes")
    return hashlib.sha256(payload).hexdigest()


def _canonical_type_registries() -> tuple[
    tuple[tuple[type, tuple[str, ...]], ...],
    tuple[type, ...],
    tuple[type, ...],
]:
    """Return immutable exact-type registries owned by the C1 codec."""

    from .capability import (
        CapabilityGrantSnapshot,
        CapabilityManifestSnapshot,
        CapabilityName,
        CapabilityScope,
        CapabilityScopeKind,
    )
    from .execution import ExecutionAdmissionEnvelope, ExecutionClass
    from .extensions import (
        ExtensionAdmissionDecision,
        ExtensionAdmissionRequest,
        ExtensionSourceKind,
        ExtensionTrustMode,
        OSIsolationAttestation,
        SerializedRPCEnvelope,
        TCBManifest,
        TCBModuleRecord,
    )
    from .manifest import (
        ManifestAdmissionDecision,
        ManifestAdmissionRequest,
        ManifestRowKind,
        RequestedCapability,
        ReviewedManifest,
    )
    from .profile import (
        CapabilityManifestRevision,
        CredentialGrantRevision,
        ExecutionProfileRevision,
        GrantFence,
        ResourceBindingRevision,
    )

    dataclass_fields = (
        (RuntimeEpoch, ("value",)),
        (OwnerGeneration, ("value",)),
        (AgentGeneration, ("value",)),
        (
            ExecutionFence,
            (
                "execution_attempt_id",
                "runtime_epoch",
                "owner_generation",
                "agent_generation",
            ),
        ),
        (CommandKey, ("runtime_domain_id", "request_id")),
        (ChildTerminalKey, ("parent_execution_id", "child_invocation_id")),
        (
            ContinuationKey,
            (
                "parent_execution_id",
                "child_invocation_id",
                "continuation_kind",
            ),
        ),
        (
            ExecutionProfileRevision,
            ("profile_id", "revision", "digest", "metadata"),
        ),
        (
            ResourceBindingRevision,
            ("resource_binding_id", "revision", "digest", "metadata"),
        ),
        (
            CapabilityManifestRevision,
            ("capability_manifest_id", "revision", "digest", "metadata"),
        ),
        (
            CredentialGrantRevision,
            ("credential_grant_id", "revision", "digest", "metadata"),
        ),
        (
            GrantFence,
            (
                "credential_grant_id",
                "credential_revision",
                "grant_generation",
                "digest",
            ),
        ),
        (CapabilityScope, ("kind", "scope_id")),
        (
            CapabilityGrantSnapshot,
            (
                "grant_id",
                "capability_name",
                "scope",
                "grant_revision",
                "grant_digest",
                "credential_revision",
                "grant_fence",
            ),
        ),
        (CapabilityManifestSnapshot, ("revision", "grants")),
        (
            ExecutionAdmissionEnvelope,
            (
                "schema_version",
                "execution_class",
                "runtime_domain_id",
                "execution_id",
                "request_id",
                "thread_key",
                "parent_execution_id",
                "child_invocation_id",
                "execution_fence",
                "execution_profile_revision",
                "resource_binding_revision",
                "capability_manifest_revision",
                "credential_grant_revision",
                "payload_fingerprint",
            ),
        ),
        (
            TCBModuleRecord,
            ("module_name", "source_digest", "reviewed_manifest_revision"),
        ),
        (TCBManifest, ("records", "manifest_digest")),
        (
            OSIsolationAttestation,
            (
                "os_identity",
                "canonical_db_access",
                "vault_acl_access",
                "authenticated_rpc",
                "serialized_only",
                "same_user_only",
            ),
        ),
        (
            ExtensionAdmissionRequest,
            (
                "extension_id",
                "module_name",
                "source_kind",
                "requested_mode",
                "source_digest",
                "reviewed_manifest_revision",
                "isolation_attestation",
            ),
        ),
        (ExtensionAdmissionDecision, ("allowed", "mode", "reason")),
        (
            SerializedRPCEnvelope,
            (
                "schema_version",
                "extension_id",
                "request_id",
                "method",
                "payload_json",
                "payload_fingerprint",
            ),
        ),
        (ReviewedManifest, ("schema_version", "digest", "rows")),
        (RequestedCapability, ("name", "scope")),
        (
            ManifestAdmissionRequest,
            (
                "row_id",
                "row_kind",
                "classification",
                "implementation_stage",
                "requested_capabilities",
            ),
        ),
        (
            ManifestAdmissionDecision,
            (
                "allowed",
                "reason",
                "reviewed_manifest_digest",
                "row_id",
                "requested_capabilities_fingerprint",
            ),
        ),
    )
    enum_types = (
        ContinuationKind,
        PayloadDisposition,
        CapabilityName,
        CapabilityScopeKind,
        ExecutionClass,
        ExtensionTrustMode,
        ExtensionSourceKind,
        ManifestRowKind,
    )
    scalar_contract_types = (
        ContractId,
        RuntimeDomainId,
        ThreadKey,
        RequestId,
        ExecutionId,
        ExecutionAttemptId,
        ChildInvocationId,
        ApprovalId,
        ToolCallId,
        CredentialGrantId,
    )
    return dataclass_fields, enum_types, scalar_contract_types


def _to_json_value(
    value: Any,
    dataclass_registry: tuple[tuple[type, tuple[str, ...]], ...],
    enum_registry: tuple[type, ...],
    scalar_contract_registry: tuple[type, ...],
) -> Any:
    value_type = type(value)
    if value is None or value_type in (bool, int, str):
        return value
    if value_type is float:
        raise ContractError("floating-point values are not supported")
    if value_type is tuple:
        return [
            _to_json_value(
                item,
                dataclass_registry,
                enum_registry,
                scalar_contract_registry,
            )
            for item in value
        ]
    if any(value_type is enum_type for enum_type in enum_registry):
        enum_value = object.__getattribute__(value, "_value_")
        return _to_json_value(
            enum_value,
            dataclass_registry,
            enum_registry,
            scalar_contract_registry,
        )
    if any(
        value_type is contract_type
        for contract_type in scalar_contract_registry
    ):
        scalar_value = object.__getattribute__(value, "value")
        return _to_json_value(
            scalar_value,
            dataclass_registry,
            enum_registry,
            scalar_contract_registry,
        )
    for contract_type, field_names in dataclass_registry:
        if value_type is not contract_type:
            continue
        for field_name in field_names:
            if _SECRET_FIELD.search(field_name):
                raise ContractError(f"secret-like field is forbidden: {field_name}")
        result: dict[str, Any] = {}
        for field_name in field_names:
            field_value = object.__getattribute__(value, field_name)
            result[field_name] = _to_json_value(
                field_value,
                dataclass_registry,
                enum_registry,
                scalar_contract_registry,
            )
        return result
    if value_type in (dict, list, set, bytearray):
        raise ContractError("mutable containers are not supported")
    if callable(value):
        raise ContractError("live callables are not supported")
    raise ContractError(f"unsupported contract value: {type(value).__name__}")


def _require_sha256(value: str, label: str) -> None:
    if type(value) is not str or re.fullmatch(r"[0-9a-f]{64}", value) is None:
        raise ContractError(f"{label} must be a lowercase SHA-256 hex digest")
