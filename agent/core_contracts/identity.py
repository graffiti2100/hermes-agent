"""Stable logical identities, acceptance fences, and canonical encoding."""

from dataclasses import dataclass, fields, is_dataclass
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
    """Marker for reviewed dataclasses admitted to canonical serialization."""

    __slots__ = ()


@dataclass(frozen=True, slots=True)
class ContractId(CanonicalContract):
    """A bounded, already-normalized opaque identifier."""

    value: str

    def __post_init__(self) -> None:
        if not isinstance(self.value, str):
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
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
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

    encoded = _to_json_value(value)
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

    if not isinstance(payload, bytes):
        raise ContractError("payload must be bytes")
    return hashlib.sha256(payload).hexdigest()


def _to_json_value(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        raise ContractError("floating-point values are not supported")
    if isinstance(value, Enum):
        return _to_json_value(value.value)
    if isinstance(value, ContractId):
        return value.value
    if isinstance(value, tuple):
        return [_to_json_value(item) for item in value]
    if is_dataclass(value) and not isinstance(value, type):
        parameters = getattr(type(value), "__dataclass_params__", None)
        if parameters is None or not parameters.frozen:
            raise ContractError("only frozen dataclasses are serializable")
        for field in fields(value):
            if _SECRET_FIELD.search(field.name):
                raise ContractError(f"secret-like field is forbidden: {field.name}")
        if not isinstance(value, CanonicalContract):
            raise ContractError(
                "dataclass is not an approved canonical contract"
            )
        result: dict[str, Any] = {}
        for field in fields(value):
            result[field.name] = _to_json_value(getattr(value, field.name))
        return result
    if isinstance(value, (dict, list, set, bytearray)):
        raise ContractError("mutable containers are not supported")
    if callable(value):
        raise ContractError("live callables are not supported")
    raise ContractError(f"unsupported contract value: {type(value).__name__}")


def _require_sha256(value: str, label: str) -> None:
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
        raise ContractError(f"{label} must be a lowercase SHA-256 hex digest")
