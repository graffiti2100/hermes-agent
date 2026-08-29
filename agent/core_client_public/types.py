"""Immutable, transport-neutral Wave 3 V1 public data contracts."""

from __future__ import annotations

from dataclasses import dataclass, fields
from enum import Enum
import re
from types import MappingProxyType
from typing import Any, Mapping, TypeVar
import unicodedata

CONTRACT_VERSION = "1"
MAX_INT64 = 9_223_372_036_854_775_807
MIN_INT64 = -9_223_372_036_854_775_808
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_OPAQUE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_EXECUTOR_ID = re.compile(r"[a-z][a-z0-9_.-]{0,63}\Z")
_CURSOR = re.compile(r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\Z")
_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z\Z")
_MEDIA_TYPE = re.compile(r"[a-z0-9][a-z0-9!#$&^_.+\-/]{0,126}\Z")
_C0 = re.compile(r"[\x00-\x1f]")


class ExecutionClassV1(str, Enum):
    MANAGED_ROOT = "managed_root"
    MANAGED_CHILD = "managed_child"
    DETACHED_JOB = "detached_job"
    MAINTENANCE_JOB = "maintenance_job"
    EPHEMERAL_READ_ONLY_PROPOSER = "ephemeral_read_only_proposer"
    PREVIEW_SANDBOX = "preview_sandbox"
    DIAGNOSTIC = "diagnostic"
    STANDALONE_ISOLATED = "standalone_isolated"


class AdoptionModeV1(str, Enum):
    LEGACY_AUTHORITY = "LEGACY_AUTHORITY"
    CORE_SHADOW = "CORE_SHADOW"
    CORE_AUTHORITY = "CORE_AUTHORITY"


class FeatureV1(str, Enum):
    APPROVAL = "approval_v1"
    COMPRESSION = "compression_v1"
    CURSOR = "cursor_v1"
    LEGACY_DRAIN_PROJECTION = "legacy_drain_projection_v1"
    PROJECTION_EVENTS = "projection_events_v1"


class CancelReasonCodeV1(str, Enum):
    USER_REQUESTED = "user_requested"
    SUPERSEDED = "superseded"
    TIMEOUT = "timeout"
    SHUTDOWN = "shutdown"
    OPERATOR_REQUESTED = "operator_requested"


class ApprovalChoiceV1(str, Enum):
    ONCE = "once"
    SESSION = "session"
    ALWAYS = "always"
    DENY = "deny"


class ApprovalStateV1(str, Enum):
    PENDING = "pending"
    RESOLVED = "resolved"
    INVALIDATED = "invalidated"


class ApprovalFilterV1(str, Enum):
    PENDING = "pending"
    RESOLVED = "resolved"
    INVALIDATED = "invalidated"
    ALL = "all"


class ReceiptDispositionV1(str, Enum):
    APPLIED = "applied"
    EXACT_DUPLICATE = "exact_duplicate"


class CommandKindV1(str, Enum):
    ADMIT = "admit"
    CANCEL = "cancel"
    RESPOND_APPROVAL = "respond_approval"


class ExecutionPhaseV1(str, Enum):
    ADMITTED = "ADMITTED"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    WAITING_FOR_USER = "WAITING_FOR_USER"
    TERMINAL = "TERMINAL"


class CancelPhaseV1(str, Enum):
    NONE = "NONE"
    REQUESTED = "REQUESTED"
    OBSERVED = "OBSERVED"


class TerminalStateV1(str, Enum):
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    INTERRUPTED = "INTERRUPTED"


class AuthoritySourceV1(str, Enum):
    CORE = "core"
    LEGACY_DRAIN = "legacy_drain"


class ArtifactKindV1(str, Enum):
    FILE = "file"
    DIRECTORY = "directory"
    URL = "url"
    REPORT = "report"
    OTHER = "other"


class CompressionStateV1(str, Enum):
    ABSENT = "absent"
    REQUESTED = "requested"
    RUNNING = "running"
    CANCELLING = "cancelling"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    INTERRUPTED = "interrupted"


class CompressionOutcomeClassV1(str, Enum):
    INPUT = "input"
    POLICY = "policy"
    DEPENDENCY = "dependency"
    RESOURCE = "resource"
    CANCELLED = "cancelled"
    INTERRUPTED = "interrupted"
    INTERNAL = "internal"


class PublicEventKindV1(str, Enum):
    EXECUTION_ADMITTED = "execution.admitted"
    EXECUTION_QUEUED = "execution.queued"
    EXECUTION_RUNNING = "execution.running"
    EXECUTION_WAITING_FOR_USER = "execution.waiting_for_user"
    EXECUTION_CANCEL_REQUESTED = "execution.cancel_requested"
    EXECUTION_COMPLETED = "execution.completed"
    EXECUTION_FAILED = "execution.failed"
    EXECUTION_CANCELLED = "execution.cancelled"
    EXECUTION_INTERRUPTED = "execution.interrupted"
    APPROVAL_REQUESTED = "approval.requested"
    APPROVAL_RESOLVED = "approval.resolved"
    APPROVAL_INVALIDATED = "approval.invalidated"
    COMPRESSION_REQUESTED = "compression.requested"
    COMPRESSION_RUNNING = "compression.running"
    COMPRESSION_CANCELLING = "compression.cancelling"
    COMPRESSION_SUCCEEDED = "compression.succeeded"
    COMPRESSION_FAILED = "compression.failed"
    COMPRESSION_CANCELLED = "compression.cancelled"
    COMPRESSION_INTERRUPTED = "compression.interrupted"
    PROJECTION_TEXT_DELTA = "projection.text_delta"
    PROJECTION_TOOL_STARTED = "projection.tool_started"
    PROJECTION_TOOL_COMPLETED = "projection.tool_completed"
    PROJECTION_TOOL_FAILED = "projection.tool_failed"
    PROJECTION_TRUNCATED = "projection.truncated"


class CoreErrorCodeV1(str, Enum):
    INVALID_REQUEST = "invalid_request"
    UNAUTHENTICATED = "unauthenticated"
    FORBIDDEN = "forbidden"
    UNSUPPORTED_CONTRACT = "unsupported_contract"
    CONTRACT_DIGEST_MISMATCH = "contract_digest_mismatch"
    REGISTRY_DIGEST_MISMATCH = "registry_digest_mismatch"
    AUTHORITY_GENERATION_STALE = "authority_generation_stale"
    AUTHORITY_TRANSITION = "authority_transition"
    OWNER_CONFLICT = "owner_conflict"
    NOT_FOUND = "not_found"
    CONFLICT = "conflict"
    ALREADY_TERMINAL = "already_terminal"
    APPROVAL_NOT_PENDING = "approval_not_pending"
    APPROVAL_REVISION_STALE = "approval_revision_stale"
    NOT_ACCEPTING = "not_accepting"
    CAPACITY_EXHAUSTED = "capacity_exhausted"
    UNAVAILABLE = "unavailable"
    CURSOR_INVALID = "cursor_invalid"
    CURSOR_AHEAD = "cursor_ahead"


class SameCommandKeyV1(str, Enum):
    NEVER = "never"
    REQUIRED = "required"
    AFTER_REFRESH = "after_refresh"
    NOT_APPLICABLE = "not_applicable"


def _enum(value: Any, cls: type[Enum], label: str) -> Any:
    if type(value) is cls:
        return value
    if type(value) is str:
        try:
            return cls(value)
        except ValueError as exc:
            raise ValueError(f"{label} has an unsupported value") from exc
    raise ValueError(f"{label} must be {cls.__name__}")


def _text(value: Any, label: str, max_bytes: int, *, empty: bool = True) -> str:
    if type(value) is not str or unicodedata.normalize("NFC", value) != value:
        raise ValueError(f"{label} must be an NFC string")
    if not empty and not value:
        raise ValueError(f"{label} must not be empty")
    if len(value.encode("utf-8")) > max_bytes or "\x00" in value:
        raise ValueError(f"{label} exceeds its public bound")
    _validate_unicode(value, label)
    return value


def _opaque(value: Any, label: str) -> str:
    if type(value) is not str or _OPAQUE_ID.fullmatch(value) is None:
        raise ValueError(f"{label} must be an OpaqueId")
    return value


def _thread(value: Any, label: str = "thread_key") -> str:
    text = _text(value, label, 256, empty=False)
    if _C0.search(text):
        raise ValueError(f"{label} contains a C0 control")
    return text


def _digest(value: Any, label: str) -> str:
    if type(value) is not str or _DIGEST.fullmatch(value) is None:
        raise ValueError(f"{label} must be lowercase SHA-256")
    return value


def _uint(value: Any, label: str, *, positive: bool = False) -> int:
    minimum = 1 if positive else 0
    if type(value) is not int or not minimum <= value <= MAX_INT64:
        raise ValueError(f"{label} must be in [{minimum}, {MAX_INT64}]")
    return value


def _timestamp(value: Any, label: str) -> str:
    if type(value) is not str or _TIMESTAMP.fullmatch(value) is None:
        raise ValueError(f"{label} must be UTC RFC3339 with millisecond precision")
    return value


def _cursor(value: Any, label: str = "cursor") -> str:
    if type(value) is not str or len(value.encode()) > 2048 or _CURSOR.fullmatch(value) is None:
        raise ValueError(f"{label} must be a bounded V1 cursor token")
    return value


def _validate_unicode(value: str, label: str) -> None:
    for char in value:
        code = ord(char)
        if 0xD800 <= code <= 0xDFFF or 0xFDD0 <= code <= 0xFDEF or (code & 0xFFFF) in (0xFFFE, 0xFFFF):
            raise ValueError(f"{label} contains a forbidden Unicode scalar")


def freeze_json(value: Any) -> Any:
    """Validate and recursively freeze a V1 canonical JSON value."""
    if value is None or type(value) is bool:
        return value
    if type(value) is int:
        if not MIN_INT64 <= value <= MAX_INT64:
            raise ValueError("integer is outside signed 64-bit range")
        return value
    if type(value) is str:
        normalized = unicodedata.normalize("NFC", value)
        _validate_unicode(normalized, "string")
        return normalized
    if type(value) in (tuple, list):
        return tuple(freeze_json(item) for item in value)
    if type(value) is dict or type(value) is MappingProxyType:
        result: dict[str, Any] = {}
        for key, item in value.items():
            if type(key) is not str:
                raise ValueError("canonical object keys must be strings")
            normalized = unicodedata.normalize("NFC", key)
            _validate_unicode(normalized, "object key")
            if normalized in result:
                raise ValueError("object keys collide after NFC normalization")
            result[normalized] = freeze_json(item)
        return MappingProxyType(result)
    raise ValueError(f"unsupported canonical JSON value: {type(value).__name__}")


@dataclass(frozen=True, slots=True)
class CommandKeyV1:
    runtime_domain_id: str
    request_id: str

    def __post_init__(self) -> None:
        _opaque(self.runtime_domain_id, "runtime_domain_id")
        _opaque(self.request_id, "request_id")


@dataclass(frozen=True, slots=True)
class ControlHeaderV1:
    contract_version: str
    contract_digest: str
    runtime_domain_id: str
    expected_adoption_generation: int
    expected_registry_digest: str
    command_key: CommandKeyV1

    def __post_init__(self) -> None:
        if self.contract_version != CONTRACT_VERSION:
            raise ValueError("unsupported contract_version")
        _digest(self.contract_digest, "contract_digest")
        _opaque(self.runtime_domain_id, "runtime_domain_id")
        _uint(self.expected_adoption_generation, "expected_adoption_generation", positive=True)
        _digest(self.expected_registry_digest, "expected_registry_digest")
        if type(self.command_key) is not CommandKeyV1:
            raise ValueError("command_key must be CommandKeyV1")
        if self.command_key.runtime_domain_id != self.runtime_domain_id:
            raise ValueError("command_key.runtime_domain_id must equal runtime_domain_id")


@dataclass(frozen=True, slots=True)
class CompressionExecutorInputV1:
    contract_version: str
    operation_kind: str
    lineage_root_id: str
    expected_subject_tip_session_id: str

    def __post_init__(self) -> None:
        if self.contract_version != CONTRACT_VERSION:
            raise ValueError("unsupported contract_version")
        if self.operation_kind != "session_compress":
            raise ValueError("operation_kind must be session_compress")
        _opaque(self.lineage_root_id, "lineage_root_id")
        _opaque(self.expected_subject_tip_session_id, "expected_subject_tip_session_id")


@dataclass(frozen=True, slots=True)
class AdmitRequestV1:
    header: ControlHeaderV1
    execution_class: ExecutionClassV1
    thread_key: str | None
    parent_execution_id: str | None
    child_invocation_id: str | None
    registered_executor_id: str
    input: Any
    payload_fingerprint: str

    def __post_init__(self) -> None:
        if type(self.header) is not ControlHeaderV1:
            raise ValueError("header must be ControlHeaderV1")
        object.__setattr__(self, "execution_class", _enum(self.execution_class, ExecutionClassV1, "execution_class"))
        if type(self.registered_executor_id) is not str or _EXECUTOR_ID.fullmatch(self.registered_executor_id) is None:
            raise ValueError("registered_executor_id is invalid")
        if type(self.input) is CompressionExecutorInputV1:
            frozen = self.input
        else:
            frozen = freeze_json(self.input)
        object.__setattr__(self, "input", frozen)
        _digest(self.payload_fingerprint, "payload_fingerprint")
        self._validate_lineage()
        from .encoding import canonical_json_bytes, canonical_sha256
        if len(canonical_json_bytes(frozen)) > 65_536:
            raise ValueError("input exceeds 65536 canonical bytes")
        if canonical_sha256(frozen) != self.payload_fingerprint:
            raise ValueError("payload_fingerprint does not match canonical input")
        if self.registered_executor_id == "session_compress":
            if self.execution_class is not ExecutionClassV1.MAINTENANCE_JOB or type(self.input) is not CompressionExecutorInputV1:
                raise ValueError("session_compress requires maintenance_job typed input")

    def _validate_lineage(self) -> None:
        cls = self.execution_class
        if cls is ExecutionClassV1.MANAGED_ROOT:
            _thread(self.thread_key)
            if self.parent_execution_id is not None or self.child_invocation_id is not None:
                raise ValueError("managed_root forbids parent and child identities")
        elif cls is ExecutionClassV1.MANAGED_CHILD:
            if self.thread_key is not None:
                raise ValueError("managed_child requires thread_key null")
            _opaque(self.parent_execution_id, "parent_execution_id")
            _opaque(self.child_invocation_id, "child_invocation_id")
        else:
            if self.thread_key is not None:
                raise ValueError("thread_key must be null for this execution_class")
            if self.parent_execution_id is not None or self.child_invocation_id is not None:
                raise ValueError("parent/child identities must be null for this execution_class")


@dataclass(frozen=True, slots=True)
class CancelRequestV1:
    header: ControlHeaderV1
    execution_id: str
    reason_code: CancelReasonCodeV1
    reason_detail: str
    expected_execution_revision: int | None

    def __post_init__(self) -> None:
        if type(self.header) is not ControlHeaderV1:
            raise ValueError("header must be ControlHeaderV1")
        _opaque(self.execution_id, "execution_id")
        object.__setattr__(self, "reason_code", _enum(self.reason_code, CancelReasonCodeV1, "reason_code"))
        _text(self.reason_detail, "reason_detail", 512)
        if self.expected_execution_revision is not None:
            _uint(self.expected_execution_revision, "expected_execution_revision")


@dataclass(frozen=True, slots=True)
class RespondApprovalRequestV1:
    header: ControlHeaderV1
    execution_id: str
    approval_id: str
    approval_revision: int
    choice: ApprovalChoiceV1
    expected_execution_revision: int

    def __post_init__(self) -> None:
        if type(self.header) is not ControlHeaderV1:
            raise ValueError("header must be ControlHeaderV1")
        _opaque(self.execution_id, "execution_id")
        _opaque(self.approval_id, "approval_id")
        _uint(self.approval_revision, "approval_revision", positive=True)
        object.__setattr__(self, "choice", _enum(self.choice, ApprovalChoiceV1, "choice"))
        _uint(self.expected_execution_revision, "expected_execution_revision")


@dataclass(frozen=True, slots=True)
class ThreadExecutionQueryV1:
    thread_key: str
    cursor: str | None
    limit: int

    def __post_init__(self) -> None:
        _thread(self.thread_key)
        if self.cursor is not None:
            _cursor(self.cursor)
        _page_limit(self.limit)


@dataclass(frozen=True, slots=True)
class ExecutionEventQueryV1:
    execution_id: str
    cursor: str | None
    limit: int
    since_sequence: int | None = None

    def __post_init__(self) -> None:
        _opaque(self.execution_id, "execution_id")
        if self.cursor is not None:
            _cursor(self.cursor)
        if self.since_sequence is not None:
            _uint(self.since_sequence, "since_sequence")
        if self.cursor is not None and self.since_sequence is not None:
            raise ValueError("cursor and since_sequence are mutually exclusive")
        _page_limit(self.limit)


@dataclass(frozen=True, slots=True)
class ApprovalQueryV1:
    execution_id: str
    state: ApprovalFilterV1
    cursor: str | None
    limit: int

    def __post_init__(self) -> None:
        _opaque(self.execution_id, "execution_id")
        object.__setattr__(self, "state", _enum(self.state, ApprovalFilterV1, "state"))
        if self.cursor is not None:
            _cursor(self.cursor)
        _page_limit(self.limit)


@dataclass(frozen=True, slots=True)
class CompressionQueryV1:
    lineage_root_id: str

    def __post_init__(self) -> None:
        _opaque(self.lineage_root_id, "lineage_root_id")


def _page_limit(value: Any) -> int:
    if type(value) is not int or not 1 <= value <= 100:
        raise ValueError("limit must be in [1, 100]")
    return value


@dataclass(frozen=True, slots=True)
class CoreCapabilitiesV1:
    contract_version: str
    contract_digest: str
    server_instance_id: str
    runtime_domain_id: str
    adoption_mode: AdoptionModeV1
    adoption_generation: int
    registry_digest: str
    max_page_size: int
    features: tuple[FeatureV1, ...]

    def __post_init__(self) -> None:
        if self.contract_version != CONTRACT_VERSION:
            raise ValueError("unsupported contract_version")
        _digest(self.contract_digest, "contract_digest")
        _opaque(self.server_instance_id, "server_instance_id")
        _opaque(self.runtime_domain_id, "runtime_domain_id")
        object.__setattr__(self, "adoption_mode", _enum(self.adoption_mode, AdoptionModeV1, "adoption_mode"))
        _uint(self.adoption_generation, "adoption_generation", positive=True)
        _digest(self.registry_digest, "registry_digest")
        _page_limit(self.max_page_size)
        parsed = tuple(_enum(item, FeatureV1, "feature") for item in self.features)
        if tuple(sorted(item.value for item in parsed)) != tuple(item.value for item in parsed) or len(set(parsed)) != len(parsed):
            raise ValueError("features must be unique and ASCII sorted")
        object.__setattr__(self, "features", parsed)


@dataclass(frozen=True, slots=True)
class ControlReceiptV1:
    contract_version: str
    command_key: CommandKeyV1
    command_fingerprint: str
    disposition: ReceiptDispositionV1
    command_kind: CommandKindV1
    execution_id: str
    execution_revision: int
    adoption_generation: int
    accepted_at: str
    terminal_state: TerminalStateV1 | None

    def __post_init__(self) -> None:
        if self.contract_version != CONTRACT_VERSION or type(self.command_key) is not CommandKeyV1:
            raise ValueError("invalid receipt contract identity")
        _digest(self.command_fingerprint, "command_fingerprint")
        object.__setattr__(self, "disposition", _enum(self.disposition, ReceiptDispositionV1, "disposition"))
        object.__setattr__(self, "command_kind", _enum(self.command_kind, CommandKindV1, "command_kind"))
        _opaque(self.execution_id, "execution_id")
        _uint(self.execution_revision, "execution_revision")
        _uint(self.adoption_generation, "adoption_generation", positive=True)
        _timestamp(self.accepted_at, "accepted_at")
        if self.terminal_state is not None:
            object.__setattr__(self, "terminal_state", _enum(self.terminal_state, TerminalStateV1, "terminal_state"))


@dataclass(frozen=True, slots=True)
class ArtifactHandleV1:
    artifact_id: str
    kind: ArtifactKindV1
    label: str
    media_type: str | None
    size_bytes: int | None
    sha256: str | None

    def __post_init__(self) -> None:
        _opaque(self.artifact_id, "artifact_id")
        object.__setattr__(self, "kind", _enum(self.kind, ArtifactKindV1, "kind"))
        _text(self.label, "label", 4096)
        if self.media_type is not None and (type(self.media_type) is not str or _MEDIA_TYPE.fullmatch(self.media_type) is None):
            raise ValueError("media_type is invalid")
        if self.size_bytes is not None:
            _uint(self.size_bytes, "size_bytes")
        if self.sha256 is not None:
            _digest(self.sha256, "sha256")


@dataclass(frozen=True, slots=True)
class ExecutionSnapshotV1:
    execution_id: str
    execution_class: ExecutionClassV1
    runtime_domain_id: str
    thread_key: str | None
    parent_execution_id: str | None
    child_invocation_id: str | None
    execution_phase: ExecutionPhaseV1
    cancel_phase: CancelPhaseV1
    terminal_state: TerminalStateV1 | None
    terminal_revision: int | None
    execution_revision: int
    latest_important_event_sequence: int
    pending_approval_count: int
    created_at: str
    updated_at: str
    terminal_at: str | None
    summary: str | None
    verification: tuple[str, ...]
    blockers: tuple[str, ...]
    limitations: tuple[str, ...]
    decisions: tuple[str, ...]
    artifact_handles: tuple[ArtifactHandleV1, ...]
    authority_source: AuthoritySourceV1

    def __post_init__(self) -> None:
        _opaque(self.execution_id, "execution_id")
        object.__setattr__(self, "execution_class", _enum(self.execution_class, ExecutionClassV1, "execution_class"))
        _opaque(self.runtime_domain_id, "runtime_domain_id")
        if self.thread_key is not None:
            _thread(self.thread_key)
        for label in ("parent_execution_id", "child_invocation_id"):
            value = getattr(self, label)
            if value is not None:
                _opaque(value, label)
        object.__setattr__(self, "execution_phase", _enum(self.execution_phase, ExecutionPhaseV1, "execution_phase"))
        object.__setattr__(self, "cancel_phase", _enum(self.cancel_phase, CancelPhaseV1, "cancel_phase"))
        if self.terminal_state is not None:
            object.__setattr__(self, "terminal_state", _enum(self.terminal_state, TerminalStateV1, "terminal_state"))
        for label in ("execution_revision", "latest_important_event_sequence", "pending_approval_count"):
            _uint(getattr(self, label), label)
        for label in ("created_at", "updated_at"):
            _timestamp(getattr(self, label), label)
        terminal = self.execution_phase is ExecutionPhaseV1.TERMINAL
        if terminal != all(value is not None for value in (self.terminal_state, self.terminal_revision, self.terminal_at)):
            raise ValueError("terminal fields must be exactly present for TERMINAL executions")
        if self.terminal_revision is not None:
            _uint(self.terminal_revision, "terminal_revision")
        if self.terminal_at is not None:
            _timestamp(self.terminal_at, "terminal_at")
        if self.summary is not None:
            _text(self.summary, "summary", 4096)
        for label in ("verification", "blockers", "limitations", "decisions"):
            values = tuple(getattr(self, label))
            if len(values) > 32:
                raise ValueError(f"{label} exceeds 32 entries")
            for item in values:
                _text(item, label, 4096)
            object.__setattr__(self, label, values)
        artifacts = tuple(self.artifact_handles)
        if len(artifacts) > 64 or any(type(item) is not ArtifactHandleV1 for item in artifacts):
            raise ValueError("artifact_handles is invalid")
        object.__setattr__(self, "artifact_handles", artifacts)
        object.__setattr__(self, "authority_source", _enum(self.authority_source, AuthoritySourceV1, "authority_source"))


@dataclass(frozen=True, slots=True)
class ApprovalSnapshotV1:
    approval_id: str
    execution_id: str
    approval_revision: int
    state: ApprovalStateV1
    choices: tuple[ApprovalChoiceV1, ...]
    public_detail: str
    resolved_choice: ApprovalChoiceV1 | None
    created_at: str
    resolved_at: str | None

    def __post_init__(self) -> None:
        _opaque(self.approval_id, "approval_id")
        _opaque(self.execution_id, "execution_id")
        _uint(self.approval_revision, "approval_revision", positive=True)
        object.__setattr__(self, "state", _enum(self.state, ApprovalStateV1, "state"))
        choices = tuple(_enum(item, ApprovalChoiceV1, "choice") for item in self.choices)
        order = tuple(item for item in ApprovalChoiceV1 if item in choices)
        if not choices or choices != order or len(set(choices)) != len(choices):
            raise ValueError("choices must be nonempty, unique, and canonical ordered")
        object.__setattr__(self, "choices", choices)
        _text(self.public_detail, "public_detail", 4096)
        if self.resolved_choice is not None:
            object.__setattr__(self, "resolved_choice", _enum(self.resolved_choice, ApprovalChoiceV1, "resolved_choice"))
        _timestamp(self.created_at, "created_at")
        if self.resolved_at is not None:
            _timestamp(self.resolved_at, "resolved_at")
        if self.state is ApprovalStateV1.RESOLVED:
            if self.resolved_choice is None or self.resolved_at is None:
                raise ValueError("resolved approval requires resolved fields")
        elif self.resolved_choice is not None or self.resolved_at is not None:
            raise ValueError("non-resolved approval forbids resolved fields")


@dataclass(frozen=True, slots=True)
class CompressionSnapshotV1:
    lineage_root_id: str
    current_tip_session_id: str
    compression_operation_id: str | None
    compression_generation: int | None
    compression_event_sequence: int
    subject_tip_session_id: str | None
    result_tip_session_id: str | None
    state: CompressionStateV1
    terminal_revision: int
    read_watermark: int

    def __post_init__(self) -> None:
        _opaque(self.lineage_root_id, "lineage_root_id")
        _opaque(self.current_tip_session_id, "current_tip_session_id")
        object.__setattr__(self, "state", _enum(self.state, CompressionStateV1, "state"))
        for label in ("compression_operation_id", "subject_tip_session_id", "result_tip_session_id"):
            value = getattr(self, label)
            if value is not None:
                _opaque(value, label)
        if self.compression_generation is not None:
            _uint(self.compression_generation, "compression_generation", positive=True)
        for label in ("compression_event_sequence", "terminal_revision", "read_watermark"):
            _uint(getattr(self, label), label)
        absent = self.state is CompressionStateV1.ABSENT
        if absent and any(value is not None for value in (self.compression_operation_id, self.compression_generation, self.subject_tip_session_id, self.result_tip_session_id)):
            raise ValueError("absent compression forbids operation fields")
        if not absent and any(value is None for value in (self.compression_operation_id, self.compression_generation, self.subject_tip_session_id)):
            raise ValueError("compression operation identity and generation are required")
        if self.state is CompressionStateV1.SUCCEEDED and self.result_tip_session_id is None:
            raise ValueError("succeeded compression requires result_tip_session_id")
        if self.state is not CompressionStateV1.SUCCEEDED and self.result_tip_session_id is not None:
            raise ValueError("only succeeded compression has result_tip_session_id")


@dataclass(frozen=True, slots=True)
class CompressionEventDataV1:
    lineage_root_id: str
    compression_generation: int
    subject_tip_session_id: str
    result_tip_session_id: str | None
    predecessor_tip_session_id: str | None
    successor_tip_session_id: str | None
    outcome_class: CompressionOutcomeClassV1 | None

    def __post_init__(self) -> None:
        _opaque(self.lineage_root_id, "lineage_root_id")
        _uint(self.compression_generation, "compression_generation", positive=True)
        _opaque(self.subject_tip_session_id, "subject_tip_session_id")
        for label in ("result_tip_session_id", "predecessor_tip_session_id", "successor_tip_session_id"):
            value = getattr(self, label)
            if value is not None:
                _opaque(value, label)
        if (self.predecessor_tip_session_id is None) != (self.successor_tip_session_id is None):
            raise ValueError("predecessor and successor tip identities must be paired")
        if self.outcome_class is not None:
            object.__setattr__(self, "outcome_class", _enum(self.outcome_class, CompressionOutcomeClassV1, "outcome_class"))


@dataclass(frozen=True, slots=True)
class PublicExecutionEventV1:
    event_id: str
    execution_id: str
    sequence: int
    execution_revision: int
    kind: PublicEventKindV1
    created_at: str
    public_data: Any

    def __post_init__(self) -> None:
        _opaque(self.event_id, "event_id")
        _opaque(self.execution_id, "execution_id")
        _uint(self.sequence, "sequence", positive=True)
        _uint(self.execution_revision, "execution_revision")
        object.__setattr__(self, "kind", _enum(self.kind, PublicEventKindV1, "kind"))
        _timestamp(self.created_at, "created_at")
        frozen = freeze_json(self.public_data)
        if type(frozen) is not MappingProxyType:
            raise ValueError("public_data must be an object")
        _validate_event_data(self.kind, frozen)
        object.__setattr__(self, "public_data", frozen)


_COMPRESSION_KINDS = frozenset(item for item in PublicEventKindV1 if item.value.startswith("compression."))
_EVENT_FIELDS: dict[PublicEventKindV1, frozenset[str]] = {
    PublicEventKindV1.EXECUTION_ADMITTED: frozenset(("execution_class", "registered_executor_id")),
    PublicEventKindV1.EXECUTION_QUEUED: frozenset(),
    PublicEventKindV1.EXECUTION_RUNNING: frozenset(),
    PublicEventKindV1.EXECUTION_WAITING_FOR_USER: frozenset(("approval_id", "approval_revision")),
    PublicEventKindV1.EXECUTION_CANCEL_REQUESTED: frozenset(("reason_code",)),
    PublicEventKindV1.EXECUTION_COMPLETED: frozenset(("summary", "artifact_handles")),
    PublicEventKindV1.EXECUTION_FAILED: frozenset(("error_class", "message")),
    PublicEventKindV1.EXECUTION_CANCELLED: frozenset(("reason_code",)),
    PublicEventKindV1.EXECUTION_INTERRUPTED: frozenset(("reason_code",)),
    PublicEventKindV1.APPROVAL_REQUESTED: frozenset(("approval_id", "approval_revision", "choices", "public_detail")),
    PublicEventKindV1.APPROVAL_RESOLVED: frozenset(("approval_id", "approval_revision", "choice")),
    PublicEventKindV1.APPROVAL_INVALIDATED: frozenset(("approval_id", "approval_revision", "reason")),
    PublicEventKindV1.PROJECTION_TEXT_DELTA: frozenset(("text",)),
    PublicEventKindV1.PROJECTION_TOOL_STARTED: frozenset(("tool_call_id", "tool_name", "preview")),
    PublicEventKindV1.PROJECTION_TOOL_COMPLETED: frozenset(("tool_call_id", "tool_name", "preview")),
    PublicEventKindV1.PROJECTION_TOOL_FAILED: frozenset(("tool_call_id", "tool_name", "preview")),
    PublicEventKindV1.PROJECTION_TRUNCATED: frozenset(("reason",)),
}
_COMPRESSION_FIELDS = frozenset(("lineage_root_id", "compression_generation", "subject_tip_session_id", "result_tip_session_id", "predecessor_tip_session_id", "successor_tip_session_id", "outcome_class"))


def _validate_event_data(kind: PublicEventKindV1, data: Mapping[str, Any]) -> None:
    expected = _COMPRESSION_FIELDS if kind in _COMPRESSION_KINDS else _EVENT_FIELDS[kind]
    if frozenset(data) != expected:
        raise ValueError(f"public_data fields do not match {kind.value}")
    if kind in _COMPRESSION_KINDS:
        parsed = dto_from_dict(CompressionEventDataV1, dict(data))
        terminal_error = kind in {PublicEventKindV1.COMPRESSION_FAILED, PublicEventKindV1.COMPRESSION_CANCELLED, PublicEventKindV1.COMPRESSION_INTERRUPTED}
        if terminal_error != (parsed.outcome_class is not None):
            raise ValueError("compression outcome_class does not match event kind")
        succeeded = kind is PublicEventKindV1.COMPRESSION_SUCCEEDED
        if succeeded != (parsed.result_tip_session_id is not None):
            raise ValueError("compression result tip does not match event kind")
        if not succeeded and (parsed.predecessor_tip_session_id is not None or parsed.successor_tip_session_id is not None):
            raise ValueError("non-success compression events forbid tip transition fields")
        return
    if kind is PublicEventKindV1.EXECUTION_ADMITTED:
        _enum(data["execution_class"], ExecutionClassV1, "public_data.execution_class")
        if type(data["registered_executor_id"]) is not str or _EXECUTOR_ID.fullmatch(data["registered_executor_id"]) is None:
            raise ValueError("public_data.registered_executor_id is invalid")
    elif kind in {PublicEventKindV1.EXECUTION_QUEUED, PublicEventKindV1.EXECUTION_RUNNING}:
        return
    elif kind is PublicEventKindV1.EXECUTION_WAITING_FOR_USER:
        _opaque(data["approval_id"], "public_data.approval_id")
        _uint(data["approval_revision"], "public_data.approval_revision", positive=True)
    elif kind in {PublicEventKindV1.EXECUTION_CANCEL_REQUESTED, PublicEventKindV1.EXECUTION_CANCELLED}:
        _enum(data["reason_code"], CancelReasonCodeV1, "public_data.reason_code")
    elif kind is PublicEventKindV1.EXECUTION_COMPLETED:
        if data["summary"] is not None:
            _text(data["summary"], "public_data.summary", 4096)
        handles = data["artifact_handles"]
        if type(handles) is not tuple or len(handles) > 64:
            raise ValueError("public_data.artifact_handles is invalid")
        for handle in handles:
            if type(handle) is MappingProxyType:
                dto_from_dict(ArtifactHandleV1, dict(handle))
            elif type(handle) is not ArtifactHandleV1:
                raise ValueError("public_data artifact handle is invalid")
    elif kind is PublicEventKindV1.EXECUTION_FAILED:
        if data["error_class"] not in {"input", "policy", "executor", "dependency", "resource", "internal"}:
            raise ValueError("public_data.error_class is invalid")
        _text(data["message"], "public_data.message", 4096)
    elif kind is PublicEventKindV1.EXECUTION_INTERRUPTED:
        if data["reason_code"] not in {"owner_lost", "process_lost", "reconciliation", "operator", "unknown"}:
            raise ValueError("public_data.reason_code is invalid")
    elif kind is PublicEventKindV1.APPROVAL_REQUESTED:
        _opaque(data["approval_id"], "public_data.approval_id")
        _uint(data["approval_revision"], "public_data.approval_revision", positive=True)
        choices = tuple(_enum(item, ApprovalChoiceV1, "public_data.choice") for item in data["choices"])
        if not choices or choices != tuple(item for item in ApprovalChoiceV1 if item in choices) or len(set(choices)) != len(choices):
            raise ValueError("public_data.choices is not canonical")
        _text(data["public_detail"], "public_data.public_detail", 4096)
    elif kind is PublicEventKindV1.APPROVAL_RESOLVED:
        _opaque(data["approval_id"], "public_data.approval_id")
        _uint(data["approval_revision"], "public_data.approval_revision", positive=True)
        _enum(data["choice"], ApprovalChoiceV1, "public_data.choice")
    elif kind is PublicEventKindV1.APPROVAL_INVALIDATED:
        _opaque(data["approval_id"], "public_data.approval_id")
        _uint(data["approval_revision"], "public_data.approval_revision", positive=True)
        if data["reason"] not in {"terminal", "attempt_replaced", "owner_lost", "policy_changed"}:
            raise ValueError("public_data.reason is invalid")
    elif kind is PublicEventKindV1.PROJECTION_TEXT_DELTA:
        _text(data["text"], "public_data.text", 4096, empty=False)
    elif kind in {
        PublicEventKindV1.PROJECTION_TOOL_STARTED,
        PublicEventKindV1.PROJECTION_TOOL_COMPLETED,
        PublicEventKindV1.PROJECTION_TOOL_FAILED,
    }:
        _text(data["tool_call_id"], "public_data.tool_call_id", 128)
        _text(data["tool_name"], "public_data.tool_name", 128)
        _text(data["preview"], "public_data.preview", 1024)
    elif kind is PublicEventKindV1.PROJECTION_TRUNCATED:
        if data["reason"] != "execution_projection_limit":
            raise ValueError("public_data.reason is invalid")


@dataclass(frozen=True, slots=True)
class EventCursorV1:
    sequence: int

    def __post_init__(self) -> None:
        _uint(self.sequence, "sequence")


@dataclass(frozen=True, slots=True)
class ThreadCursorV1:
    created_at: str
    execution_id: str

    def __post_init__(self) -> None:
        _timestamp(self.created_at, "created_at")
        _opaque(self.execution_id, "execution_id")


@dataclass(frozen=True, slots=True)
class ApprovalCursorV1:
    set_revision: int
    max_created_at: str
    max_approval_id: str

    def __post_init__(self) -> None:
        _uint(self.set_revision, "set_revision")
        _timestamp(self.max_created_at, "max_created_at")
        _opaque(self.max_approval_id, "max_approval_id")


@dataclass(frozen=True, slots=True)
class ExecutionEventPageV1:
    snapshot: ExecutionSnapshotV1
    read_watermark: int
    events: tuple[PublicExecutionEventV1, ...]
    next_cursor: str | None
    has_more: bool

    def __post_init__(self) -> None:
        if type(self.snapshot) is not ExecutionSnapshotV1:
            raise ValueError("snapshot must be ExecutionSnapshotV1")
        _uint(self.read_watermark, "read_watermark")
        events = tuple(self.events)
        if len(events) > 100 or any(type(item) is not PublicExecutionEventV1 for item in events):
            raise ValueError("events page is invalid")
        if any(item.sequence > self.read_watermark for item in events):
            raise ValueError("event exceeds read_watermark")
        object.__setattr__(self, "events", events)
        _page_cursor(self.next_cursor, self.has_more)


@dataclass(frozen=True, slots=True)
class ThreadExecutionPageV1:
    thread_key: str
    read_watermark: ThreadCursorV1
    executions: tuple[ExecutionSnapshotV1, ...]
    next_cursor: str | None
    has_more: bool

    def __post_init__(self) -> None:
        _thread(self.thread_key)
        if type(self.read_watermark) is not ThreadCursorV1:
            raise ValueError("read_watermark must be ThreadCursorV1")
        executions = tuple(self.executions)
        if len(executions) > 100 or any(type(item) is not ExecutionSnapshotV1 for item in executions):
            raise ValueError("executions page is invalid")
        object.__setattr__(self, "executions", executions)
        _page_cursor(self.next_cursor, self.has_more)


@dataclass(frozen=True, slots=True)
class ApprovalPageV1:
    execution_id: str
    read_watermark: ApprovalCursorV1
    approvals: tuple[ApprovalSnapshotV1, ...]
    next_cursor: str | None
    has_more: bool

    def __post_init__(self) -> None:
        _opaque(self.execution_id, "execution_id")
        if type(self.read_watermark) is not ApprovalCursorV1:
            raise ValueError("read_watermark must be ApprovalCursorV1")
        approvals = tuple(self.approvals)
        if len(approvals) > 100 or any(type(item) is not ApprovalSnapshotV1 for item in approvals):
            raise ValueError("approvals page is invalid")
        object.__setattr__(self, "approvals", approvals)
        _page_cursor(self.next_cursor, self.has_more)


def _page_cursor(cursor: str | None, has_more: bool) -> None:
    if type(has_more) is not bool or (cursor is not None) != has_more:
        raise ValueError("next_cursor must be non-null exactly when has_more is true")
    if cursor is not None:
        _cursor(cursor, "next_cursor")


T = TypeVar("T")
_NESTED: dict[type[Any], dict[str, type[Any]]] = {
    ControlHeaderV1: {"command_key": CommandKeyV1},
    AdmitRequestV1: {"header": ControlHeaderV1},
    CancelRequestV1: {"header": ControlHeaderV1},
    RespondApprovalRequestV1: {"header": ControlHeaderV1},
    ControlReceiptV1: {"command_key": CommandKeyV1},
    ExecutionEventPageV1: {"snapshot": ExecutionSnapshotV1},
    ThreadExecutionPageV1: {"read_watermark": ThreadCursorV1},
    ApprovalPageV1: {"read_watermark": ApprovalCursorV1},
}
_LIST_NESTED: dict[type[Any], dict[str, type[Any]]] = {
    ExecutionSnapshotV1: {"artifact_handles": ArtifactHandleV1},
    ExecutionEventPageV1: {"events": PublicExecutionEventV1},
    ThreadExecutionPageV1: {"executions": ExecutionSnapshotV1},
    ApprovalPageV1: {"approvals": ApprovalSnapshotV1},
}


def dto_from_dict(cls: type[T], value: Mapping[str, Any]) -> T:
    """Strictly construct one public DTO from an exact wire object."""
    if type(value) is not dict:
        raise ValueError(f"{cls.__name__} requires an object")
    expected = tuple(field.name for field in fields(cls))
    if set(value) != set(expected):
        missing = sorted(set(expected) - set(value))
        unknown = sorted(set(value) - set(expected))
        raise ValueError(f"{cls.__name__} fields mismatch; missing={missing}, unknown={unknown}")
    data = dict(value)
    for name, nested_cls in _NESTED.get(cls, {}).items():
        data[name] = dto_from_dict(nested_cls, data[name])
    for name, nested_cls in _LIST_NESTED.get(cls, {}).items():
        if type(data[name]) not in (list, tuple):
            raise ValueError(f"{name} must be an array")
        data[name] = tuple(dto_from_dict(nested_cls, item) for item in data[name])
    if cls is AdmitRequestV1 and type(data["input"]) is dict and data.get("registered_executor_id") == "session_compress":
        data["input"] = dto_from_dict(CompressionExecutorInputV1, data["input"])
    return cls(**data)
