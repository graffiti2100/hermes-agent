"""Bounded, credential-free query projections for future Core clients."""

from __future__ import annotations

import base64
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import math
import re
from types import MappingProxyType
from typing import Callable, Mapping

from agent.core_contracts import (
    ChildInvocationId,
    ExecutionClass,
    ExecutionId,
    RequestId,
    RuntimeDomainId,
    ThreadKey,
    canonical_json_bytes,
    sha256_bytes,
)

from .models import CancelPhase, ExecutionPhase, TerminalState
from .repository import AtomicProjectionPage, CoreExecutionRepository


class ProjectionError(RuntimeError):
    """Base class for fail-closed public projection errors."""


class ProjectionNotFound(ProjectionError):
    """The requested durable execution does not exist."""


class ProjectionCursorInvalid(ProjectionError):
    """The event cursor is malformed or does not bind this execution."""

    code = "cursor_invalid"


class ProjectionCursorAhead(ProjectionError):
    """The event cursor refers to truth beyond the durable watermark."""

    code = "cursor_ahead"


_CURSOR_FIELDS = {
    "v",
    "kind",
    "kid",
    "runtime_domain_id",
    "principal_binding",
    "scope_hash",
    "watermark",
    "position",
    "issued_at",
    "expires_at",
}
_BASE64URL_SEGMENT = re.compile(r"[A-Za-z0-9_-]+\Z")
_OPAQUE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_EXECUTOR_ID = re.compile(r"[a-z][a-z0-9_.-]{0,63}\Z")
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z\Z")
_MAX_UINT63 = 9_223_372_036_854_775_807
_CURSOR_TTL = timedelta(hours=24)


def _canonical_json(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def _sha256_canonical(value: object) -> str:
    return hashlib.sha256(_canonical_json(value)).hexdigest()


def _base64url_no_pad(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _decode_base64url_segment(segment: str) -> bytes:
    if type(segment) is not str or _BASE64URL_SEGMENT.fullmatch(segment) is None:
        raise ValueError("cursor segment is malformed")
    raw = base64.b64decode(
        (segment + "=" * (-len(segment) % 4)).encode("ascii"),
        altchars=b"-_",
        validate=True,
    )
    if _base64url_no_pad(raw) != segment:
        raise ValueError("cursor segment is noncanonical")
    return raw


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    value: dict[str, object] = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("cursor payload contains a duplicate key")
        value[key] = item
    return value


def _parse_timestamp(value: object) -> datetime:
    if type(value) is not str or _TIMESTAMP.fullmatch(value) is None:
        raise ValueError("cursor timestamp is malformed")
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ").replace(
        tzinfo=timezone.utc
    )


def _format_timestamp(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


def _format_epoch_timestamp(value: float) -> str:
    return _format_timestamp(datetime.fromtimestamp(value, tz=timezone.utc))


@dataclass(frozen=True, slots=True)
class CursorSecurityContext:
    """Injected cursor identity, signing keys, and clock; never persisted."""

    runtime_domain_id: RuntimeDomainId
    principal_id: str
    active_kid: str
    keyring: Mapping[str, bytes] = field(repr=False)
    clock: Callable[[], datetime] = field(repr=False)

    def __post_init__(self) -> None:
        if type(self.runtime_domain_id) is not RuntimeDomainId:
            raise TypeError("runtime_domain_id must be an exact RuntimeDomainId")
        if type(self.principal_id) is not str or _OPAQUE_ID.fullmatch(self.principal_id) is None:
            raise ValueError("principal_id must be a bounded opaque identifier")
        if type(self.active_kid) is not str or _OPAQUE_ID.fullmatch(self.active_kid) is None:
            raise ValueError("active_kid must be a bounded opaque identifier")
        if not isinstance(self.keyring, Mapping) or not self.keyring:
            raise ValueError("keyring must contain at least one verification key")
        copied: dict[str, bytes] = {}
        for kid, key in self.keyring.items():
            if type(kid) is not str or _OPAQUE_ID.fullmatch(kid) is None:
                raise ValueError("keyring key IDs must be bounded opaque identifiers")
            if type(key) is not bytes or not key:
                raise ValueError("cursor keys must be non-empty bytes")
            copied[kid] = key
        if self.active_kid not in copied:
            raise ValueError("active_kid must identify a key in keyring")
        if not callable(self.clock):
            raise TypeError("clock must be callable")
        object.__setattr__(self, "keyring", MappingProxyType(copied))

    def now(self) -> datetime:
        value = self.clock()
        if type(value) is not datetime or value.tzinfo is None:
            raise TypeError("cursor clock must return an aware datetime")
        utc = value.astimezone(timezone.utc)
        return utc.replace(microsecond=(utc.microsecond // 1000) * 1000)


_PUBLIC_EVENT_KINDS = {
    "command:admit": "admitted",
    "command:request_cancel": "cancel_requested",
    "observation:starting": "starting",
    "observation:running": "running",
    "observation:waiting_for_user": "waiting_for_user",
    "observation:progress": "progress",
    "observation:cancel_started": "cancelling",
    "observation:cancel_acknowledged": "cancelled",
    "observation:cancel_failed": "cancel_failed",
    "observation:completed": "completed",
    "observation:failed": "failed",
    "observation:interrupted": "interrupted",
    "observation:rejected": "rejected",
    "projection.text_delta": "projection.text_delta",
    "projection.tool_started": "projection.tool_started",
    "projection.tool_completed": "projection.tool_completed",
    "projection.tool_failed": "projection.tool_failed",
    "projection.truncated": "projection.truncated",
}


def _optional_exact(value: object, expected: type, label: str) -> None:
    if value is not None and type(value) is not expected:
        raise TypeError(f"{label} must be an exact {expected.__name__} or None")


@dataclass(frozen=True, slots=True)
class BoundedExecutionProjection:
    """Public durable truth without admission secrets or process-local plumbing."""

    execution_id: ExecutionId
    execution_class: ExecutionClass
    runtime_domain_id: RuntimeDomainId | None
    request_id: RequestId
    thread_key: ThreadKey | None
    parent_execution_id: ExecutionId | None
    child_invocation_id: ChildInvocationId | None
    created_at: float
    updated_at: float
    terminal_at: float | None
    registered_executor_id: str
    execution_phase: ExecutionPhase
    cancel_phase: CancelPhase
    terminal_state: TerminalState | None
    terminal_revision: int
    execution_revision: int
    latest_important_event_sequence: int
    summary: str | None
    verification: tuple[str, ...]
    blockers: tuple[str, ...]
    limitations: tuple[str, ...]
    decisions: tuple[str, ...]
    artifact_handles: tuple[str, ...]

    def __post_init__(self) -> None:
        if type(self.execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        if type(self.execution_class) is not ExecutionClass:
            raise TypeError("execution_class must be an exact ExecutionClass")
        _optional_exact(self.runtime_domain_id, RuntimeDomainId, "runtime_domain_id")
        if type(self.request_id) is not RequestId:
            raise TypeError("request_id must be an exact RequestId")
        _optional_exact(self.thread_key, ThreadKey, "thread_key")
        _optional_exact(self.parent_execution_id, ExecutionId, "parent_execution_id")
        _optional_exact(self.child_invocation_id, ChildInvocationId, "child_invocation_id")
        for label in ("created_at", "updated_at"):
            value = getattr(self, label)
            if type(value) is not float or not math.isfinite(value) or value < 0:
                raise ValueError(f"{label} must be a finite non-negative float")
        if self.updated_at < self.created_at:
            raise ValueError("updated_at must not precede created_at")
        if self.terminal_at is not None and (
            type(self.terminal_at) is not float
            or not math.isfinite(self.terminal_at)
            or not self.created_at <= self.terminal_at <= self.updated_at
        ):
            raise ValueError("terminal_at must be bounded by execution timestamps")
        if (
            type(self.registered_executor_id) is not str
            or _EXECUTOR_ID.fullmatch(self.registered_executor_id) is None
        ):
            raise ValueError("registered_executor_id is invalid")
        if type(self.execution_phase) is not ExecutionPhase:
            raise TypeError("execution_phase must be an exact ExecutionPhase")
        if type(self.cancel_phase) is not CancelPhase:
            raise TypeError("cancel_phase must be an exact CancelPhase")
        _optional_exact(self.terminal_state, TerminalState, "terminal_state")
        if type(self.terminal_revision) is not int or self.terminal_revision < 0:
            raise ValueError("terminal_revision must be a non-negative integer")
        if type(self.execution_revision) is not int or self.execution_revision < 1:
            raise ValueError("execution_revision must be a positive integer")
        if (
            type(self.latest_important_event_sequence) is not int
            or self.latest_important_event_sequence < 0
        ):
            raise ValueError("latest_important_event_sequence must be non-negative")
        if self.summary is not None and type(self.summary) is not str:
            raise TypeError("summary must be a string or None")
        for label in (
            "verification",
            "blockers",
            "limitations",
            "decisions",
            "artifact_handles",
        ):
            value = getattr(self, label)
            if type(value) is not tuple or not all(type(item) is str for item in value):
                raise TypeError(f"{label} must be an immutable tuple of strings")
        if self.terminal_state is None:
            if self.terminal_at is not None:
                raise ValueError("non-terminal projection cannot expose terminal_at")
            if self.summary is not None or any(
                (
                    self.verification,
                    self.blockers,
                    self.limitations,
                    self.decisions,
                    self.artifact_handles,
                )
            ):
                raise ValueError("non-terminal projection cannot expose terminal outcome fields")
        else:
            if self.terminal_at is None:
                raise ValueError("terminal projection requires terminal_at")
            if self.summary is None:
                raise ValueError("terminal projection requires a protected summary")

    def canonical_value(self) -> tuple[tuple[str, object], ...]:
        return (
            ("execution_id", self.execution_id),
            ("execution_class", self.execution_class.value),
            ("runtime_domain_id", self.runtime_domain_id),
            ("request_id", self.request_id),
            ("thread_key", self.thread_key),
            ("parent_execution_id", self.parent_execution_id),
            ("child_invocation_id", self.child_invocation_id),
            ("created_at", _format_epoch_timestamp(self.created_at)),
            ("updated_at", _format_epoch_timestamp(self.updated_at)),
            (
                "terminal_at",
                None
                if self.terminal_at is None
                else _format_epoch_timestamp(self.terminal_at),
            ),
            ("registered_executor_id", self.registered_executor_id),
            ("execution_phase", self.execution_phase.value),
            ("cancel_phase", self.cancel_phase.value),
            ("terminal_state", None if self.terminal_state is None else self.terminal_state.value),
            ("terminal_revision", self.terminal_revision),
            ("execution_revision", self.execution_revision),
            ("latest_important_event_sequence", self.latest_important_event_sequence),
            ("summary", self.summary),
            ("verification", self.verification),
            ("blockers", self.blockers),
            ("limitations", self.limitations),
            ("decisions", self.decisions),
            ("artifact_handles", self.artifact_handles),
        )

    def canonical_bytes(self) -> bytes:
        return canonical_json_bytes(self.canonical_value())

    def fingerprint(self) -> str:
        return sha256_bytes(self.canonical_bytes())


@dataclass(frozen=True, slots=True)
class ProjectionEvent:
    event_id: str
    execution_id: ExecutionId
    sequence: int
    execution_revision: int
    kind: str
    created_at: float
    public_data: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if type(self.event_id) is not str or not self.event_id:
            raise ValueError("event_id must be non-empty")
        if type(self.execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        if type(self.sequence) is not int or self.sequence < 1:
            raise ValueError("sequence must be a positive integer")
        if type(self.execution_revision) is not int or self.execution_revision < 1:
            raise ValueError("execution_revision must be a positive integer")
        if type(self.kind) is not str or not self.kind:
            raise ValueError("kind must be non-empty")
        if type(self.created_at) not in {int, float}:
            raise TypeError("created_at must be numeric")
        if not isinstance(self.public_data, Mapping):
            raise TypeError("public_data must be a mapping")
        object.__setattr__(self, "public_data", MappingProxyType(dict(self.public_data)))


@dataclass(frozen=True, slots=True)
class ProjectionPage:
    projection: BoundedExecutionProjection
    events: tuple[ProjectionEvent, ...]
    read_watermark: int
    next_cursor: str | None
    next_sequence: int
    has_more: bool

    def __post_init__(self) -> None:
        if type(self.projection) is not BoundedExecutionProjection:
            raise TypeError("projection must be exact bounded public truth")
        if type(self.events) is not tuple or not all(
            type(item) is ProjectionEvent for item in self.events
        ):
            raise TypeError("events must be an immutable tuple of ProjectionEvent values")
        if type(self.read_watermark) is not int or self.read_watermark < 0:
            raise ValueError("read_watermark must be non-negative")
        if self.next_cursor is not None and type(self.next_cursor) is not str:
            raise TypeError("next_cursor must be a string or None")
        if self.has_more != (self.next_cursor is not None):
            raise ValueError("next_cursor must be present exactly when has_more is true")
        if type(self.next_sequence) is not int or self.next_sequence < 0:
            raise ValueError("next_sequence must be non-negative")
        if type(self.has_more) is not bool:
            raise TypeError("has_more must be boolean")


class CoreProjectionReader:
    """Read-only projection facade suitable for later reconnect/SSE clients."""

    _MAX_PAGE_SIZE = 100

    def __init__(
        self,
        repository: CoreExecutionRepository,
        *,
        cursor_security: CursorSecurityContext | None = None,
    ) -> None:
        if type(repository) is not CoreExecutionRepository:
            raise TypeError("repository must be an exact CoreExecutionRepository")
        if cursor_security is not None and type(cursor_security) is not CursorSecurityContext:
            raise TypeError("cursor_security must be an exact CursorSecurityContext or None")
        self._repository = repository
        self._cursor_security = cursor_security

    def _require_cursor_security(self) -> CursorSecurityContext:
        if self._cursor_security is None:
            raise RuntimeError("cursor security context is required for cursor pagination")
        return self._cursor_security

    def _encode_cursor(
        self,
        execution_id: ExecutionId,
        *,
        watermark: int,
        position: int,
    ) -> str:
        security = self._require_cursor_security()
        issued_at = security.now()
        runtime_domain_id = str(security.runtime_domain_id)
        payload = {
            "v": "1",
            "kind": "execution_events",
            "kid": security.active_kid,
            "runtime_domain_id": runtime_domain_id,
            "principal_binding": _sha256_canonical(
                {
                    "principal_id": security.principal_id,
                    "runtime_domain_id": runtime_domain_id,
                }
            ),
            "scope_hash": _sha256_canonical({"execution_id": str(execution_id)}),
            "watermark": {"sequence": watermark},
            "position": {"sequence": position},
            "issued_at": _format_timestamp(issued_at),
            "expires_at": _format_timestamp(issued_at + _CURSOR_TTL),
        }
        canonical_payload = _canonical_json(payload)
        signature = hmac.new(
            security.keyring[security.active_kid],
            canonical_payload,
            hashlib.sha256,
        ).digest()
        return f"{_base64url_no_pad(canonical_payload)}.{_base64url_no_pad(signature)}"

    def _decode_cursor(
        self, cursor: str, execution_id: ExecutionId
    ) -> tuple[int, int]:
        security = self._require_cursor_security()
        if (
            type(cursor) is not str
            or not cursor
            or len(cursor.encode("utf-8")) > 2048
            or cursor.count(".") != 1
        ):
            raise ProjectionCursorInvalid("cursor is malformed")
        try:
            payload_segment, signature_segment = cursor.split(".")
            canonical_payload = _decode_base64url_segment(payload_segment)
            signature = _decode_base64url_segment(signature_segment)
            value = json.loads(
                canonical_payload.decode("utf-8"),
                object_pairs_hook=_reject_duplicate_keys,
            )
        except (UnicodeError, ValueError, TypeError, json.JSONDecodeError) as exc:
            raise ProjectionCursorInvalid("cursor is malformed") from exc
        if (
            type(value) is not dict
            or set(value) != _CURSOR_FIELDS
            or _canonical_json(value) != canonical_payload
            or len(signature) != hashlib.sha256().digest_size
        ):
            raise ProjectionCursorInvalid("cursor is malformed")
        kid = value["kid"]
        if type(kid) is not str or _OPAQUE_ID.fullmatch(kid) is None:
            raise ProjectionCursorInvalid("cursor key ID is malformed")
        key = security.keyring.get(kid)
        if key is None:
            raise ProjectionCursorInvalid("cursor key ID is unknown")
        expected_signature = hmac.new(key, canonical_payload, hashlib.sha256).digest()
        if not hmac.compare_digest(signature, expected_signature):
            raise ProjectionCursorInvalid("cursor signature is invalid")
        if value["v"] != "1":
            raise ProjectionCursorInvalid("cursor version is unsupported")
        if value["kind"] != "execution_events":
            raise ProjectionCursorInvalid("cursor kind is invalid for this route")
        runtime_domain_id = str(security.runtime_domain_id)
        if value["runtime_domain_id"] != runtime_domain_id:
            raise ProjectionCursorInvalid("cursor belongs to another runtime domain")
        expected_principal = _sha256_canonical(
            {
                "principal_id": security.principal_id,
                "runtime_domain_id": runtime_domain_id,
            }
        )
        if (
            type(value["principal_binding"]) is not str
            or _DIGEST.fullmatch(value["principal_binding"]) is None
            or not hmac.compare_digest(value["principal_binding"], expected_principal)
        ):
            raise ProjectionCursorInvalid("cursor belongs to another principal")
        expected_scope = _sha256_canonical({"execution_id": str(execution_id)})
        if (
            type(value["scope_hash"]) is not str
            or _DIGEST.fullmatch(value["scope_hash"]) is None
            or not hmac.compare_digest(value["scope_hash"], expected_scope)
        ):
            raise ProjectionCursorInvalid("cursor belongs to another resource")
        watermark_value = value["watermark"]
        position_value = value["position"]
        if (
            type(watermark_value) is not dict
            or set(watermark_value) != {"sequence"}
            or type(position_value) is not dict
            or set(position_value) != {"sequence"}
        ):
            raise ProjectionCursorInvalid("cursor watermark or position is malformed")
        watermark = watermark_value["sequence"]
        position = position_value["sequence"]
        if (
            type(watermark) is not int
            or not 0 <= watermark <= _MAX_UINT63
            or type(position) is not int
            or not 0 <= position <= _MAX_UINT63
        ):
            raise ProjectionCursorInvalid("cursor watermark or position is malformed")
        try:
            issued_at = _parse_timestamp(value["issued_at"])
            expires_at = _parse_timestamp(value["expires_at"])
        except ValueError as exc:
            raise ProjectionCursorInvalid("cursor timestamp is malformed") from exc
        now = security.now()
        if expires_at - issued_at != _CURSOR_TTL or issued_at > now or now >= expires_at:
            raise ProjectionCursorInvalid("cursor is outside its validity interval")
        if position > watermark:
            raise ProjectionCursorAhead("cursor position exceeds its signed watermark")
        return watermark, position

    @staticmethod
    def _public_events(rows: tuple[dict[str, object], ...]) -> tuple[ProjectionEvent, ...]:
        return tuple(
            ProjectionEvent(
                event_id=str(row["event_id"]),
                execution_id=ExecutionId(str(row["execution_id"])),
                sequence=row["sequence"],
                execution_revision=int(row["state_revision"]),
                kind=_PUBLIC_EVENT_KINDS[row["event_kind"]],
                created_at=float(row["created_at"]),
                public_data=json.loads(str(row["payload_json"])),
            )
            for row in rows
        )

    @staticmethod
    def _bounded(captured: AtomicProjectionPage) -> BoundedExecutionProjection:
        durable = captured.projection
        envelope = durable.envelope
        outcome = durable.outcome
        return BoundedExecutionProjection(
            execution_id=envelope.execution_id,
            execution_class=envelope.execution_class,
            runtime_domain_id=envelope.runtime_domain_id,
            request_id=envelope.request_id,
            thread_key=envelope.thread_key,
            parent_execution_id=envelope.parent_execution_id,
            child_invocation_id=envelope.child_invocation_id,
            created_at=captured.created_at,
            updated_at=captured.updated_at,
            terminal_at=captured.terminal_at,
            registered_executor_id=captured.registered_executor_id,
            execution_phase=durable.execution_phase,
            cancel_phase=durable.cancel_phase,
            terminal_state=durable.terminal_state,
            terminal_revision=durable.terminal_revision,
            execution_revision=captured.execution_revision,
            latest_important_event_sequence=captured.latest_important_event_sequence,
            summary=None if outcome is None else outcome.summary,
            verification=() if outcome is None else outcome.verification,
            blockers=() if outcome is None else outcome.blockers,
            limitations=() if outcome is None else outcome.limitations,
            decisions=() if outcome is None else outcome.decisions,
            artifact_handles=() if outcome is None else outcome.artifact_handles,
        )

    def get(self, execution_id: ExecutionId) -> BoundedExecutionProjection | None:
        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        captured = self._repository.read_projection_page(
            execution_id,
            after_sequence=0,
            event_kinds=tuple(_PUBLIC_EVENT_KINDS),
            limit=1,
        )
        if captured is None:
            return None
        return self._bounded(captured)

    def query_since(
        self,
        execution_id: ExecutionId,
        *,
        since_sequence: int | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> ProjectionPage:
        """Read public events; callers must authorize the resource separately.

        A cursor authenticates pagination state only.  It is not an authorization
        capability and does not replace the caller's normal resource authorization.
        """

        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        if cursor is not None and since_sequence is not None:
            raise ProjectionCursorInvalid("cursor and since_sequence are mutually exclusive")
        signed_watermark: int | None = None
        if cursor is not None:
            signed_watermark, after_sequence = self._decode_cursor(cursor, execution_id)
            durable_watermark = self._repository.execution_watermark(execution_id)
            if durable_watermark is None:
                raise ProjectionNotFound(str(execution_id))
            if signed_watermark > durable_watermark:
                raise ProjectionCursorAhead(
                    f"signed watermark {signed_watermark} exceeds durable watermark "
                    f"{durable_watermark}"
                )
        else:
            after_sequence = 0 if since_sequence is None else since_sequence
            if type(after_sequence) is not int or after_sequence < 0:
                raise ValueError("since_sequence must be a non-negative integer")
        if type(limit) is not int or not 1 <= limit <= self._MAX_PAGE_SIZE:
            raise ValueError(f"limit must be between 1 and {self._MAX_PAGE_SIZE}")
        captured = self._repository.read_projection_page(
            execution_id,
            after_sequence=after_sequence,
            event_kinds=tuple(_PUBLIC_EVENT_KINDS),
            limit=limit,
        )
        if captured is None:
            raise ProjectionNotFound(str(execution_id))
        if after_sequence > captured.read_watermark:
            raise ProjectionCursorAhead(
                f"cursor {after_sequence} exceeds watermark {captured.read_watermark}"
            )
        page_events = self._public_events(captured.events)
        next_sequence = (
            page_events[-1].sequence if captured.has_more else captured.read_watermark
        )
        next_cursor = (
            self._encode_cursor(
                execution_id,
                watermark=captured.read_watermark,
                position=page_events[-1].sequence,
            )
            if captured.has_more
            else None
        )
        return ProjectionPage(
            projection=self._bounded(captured),
            events=page_events,
            read_watermark=captured.read_watermark,
            next_cursor=next_cursor,
            next_sequence=next_sequence,
            has_more=captured.has_more,
        )
