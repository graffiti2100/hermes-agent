"""Internal in-process bindings for the stable public Core V1 clients."""

from __future__ import annotations

from dataclasses import dataclass
import base64
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
from typing import Callable
import unicodedata

from agent.core_client_public import (
    CONTRACT_VERSION,
    AdmitRequestV1,
    AdoptionModeV1,
    ApprovalQueryV1,
    ApprovalChoiceV1,
    ApprovalCursorV1,
    ApprovalPageV1,
    ApprovalSnapshotV1,
    ApprovalStateV1,
    AuthoritySourceV1,
    CancelPhaseV1,
    CancelRequestV1,
    CommandKeyV1,
    CommandKindV1,
    CompressionQueryV1,
    ControlHeaderV1,
    ControlReceiptV1,
    CoreCapabilitiesV1,
    CoreClientErrorV1,
    CoreErrorCodeV1,
    ExecutionClassV1,
    ExecutionEventPageV1,
    ExecutionEventQueryV1,
    ExecutionPhaseV1,
    ExecutionSnapshotV1,
    FeatureV1,
    PublicEventKindV1,
    PublicExecutionEventV1,
    ReceiptDispositionV1,
    RespondApprovalRequestV1,
    SameCommandKeyV1,
    TerminalStateV1,
    ThreadExecutionQueryV1,
    ThreadCursorV1,
    ThreadExecutionPageV1,
    canonical_sha256,
)
from agent.core_projection_public import (
    PROJECTION_PROTOCOL_VERSION,
    ProjectionCapabilitiesV1,
    ProjectionEventKindV1,
    ProjectionEventPageV1,
    ProjectionEventQueryV1,
    ProjectionExecutionEventV1,
)
from agent.core_contracts import (
    AgentGeneration,
    CapabilityManifestRevision,
    CommandKey,
    CredentialGrantRevision,
    EXECUTION_ENVELOPE_SCHEMA_VERSION,
    ExecutionAdmissionEnvelope,
    ExecutionAttemptId,
    ExecutionFence,
    ExecutionId,
    OwnerGeneration,
    RequestId,
    ResourceBindingRevision,
    RuntimeDomainId,
    RuntimeEpoch,
)

from .client_binding import BoundAdmitRequestV1, bind_admit_request
from .executor_registry import (
    ExecutorDefinition,
    ExecutorFactoryContext,
    ExecutorRegistry,
    ExecutorRegistryConflict,
    UnknownRegisteredExecutor,
)
from .models import CancelPhase, CommandKind, ExecutionPhase, TerminalState
from .projection import (
    BoundedExecutionProjection,
    CoreProjectionReader,
    ProjectionCursorAhead,
    ProjectionCursorInvalid,
    ProjectionNotFound,
)
from .repository import CoreExecutionRepository, RepositoryConflict, RepositoryNotFound
from .service import (
    AdapterSpec,
    ControlQueueFull,
    CoreExecutionService,
    DurableControlResult,
    ServiceNotAccepting,
    ServiceNotStarted,
)


@dataclass(frozen=True, slots=True)
class CoreAuthorityState:
    """Injected current authority; Task 4 will replace this seam with durable CAS."""

    runtime_domain_id: str
    contract_digest: str
    adoption_generation: int
    runtime_epoch: int
    adoption_mode: AdoptionModeV1 = AdoptionModeV1.CORE_AUTHORITY
    server_instance_id: str = "core-runtime"

    def __post_init__(self) -> None:
        RuntimeDomainId(self.runtime_domain_id)
        if (
            type(self.contract_digest) is not str
            or len(self.contract_digest) != 64
            or any(character not in "0123456789abcdef" for character in self.contract_digest)
        ):
            raise ValueError("contract_digest must be lowercase SHA-256 hex")
        if type(self.adoption_generation) is not int or self.adoption_generation < 1:
            raise ValueError("adoption_generation must be positive")
        if type(self.runtime_epoch) is not int or self.runtime_epoch < 1:
            raise ValueError("runtime_epoch must be positive")
        if type(self.adoption_mode) is not AdoptionModeV1:
            raise TypeError("adoption_mode must be an exact AdoptionModeV1")

    def capabilities(self, registry_digest: str) -> CoreCapabilitiesV1:
        return CoreCapabilitiesV1(
            contract_version=CONTRACT_VERSION,
            contract_digest=self.contract_digest,
            server_instance_id=self.server_instance_id,
            runtime_domain_id=self.runtime_domain_id,
            adoption_mode=self.adoption_mode,
            adoption_generation=self.adoption_generation,
            registry_digest=registry_digest,
            max_page_size=100,
            features=(
                FeatureV1.APPROVAL,
                FeatureV1.COMPRESSION,
                FeatureV1.CURSOR,
                FeatureV1.LEGACY_DRAIN_PROJECTION,
            ),
        )


@dataclass(frozen=True, slots=True)
class CoreOwnedAllocation:
    """Core-generated IDs and revisions; never constructed from public input."""

    execution_id: ExecutionId
    execution_attempt_id: ExecutionAttemptId
    resource_binding_revision: ResourceBindingRevision
    capability_manifest_revision: CapabilityManifestRevision
    credential_grant_revision: CredentialGrantRevision

    def __post_init__(self) -> None:
        expected = (
            (self.execution_id, ExecutionId, "execution_id"),
            (self.execution_attempt_id, ExecutionAttemptId, "execution_attempt_id"),
            (
                self.resource_binding_revision,
                ResourceBindingRevision,
                "resource_binding_revision",
            ),
            (
                self.capability_manifest_revision,
                CapabilityManifestRevision,
                "capability_manifest_revision",
            ),
            (
                self.credential_grant_revision,
                CredentialGrantRevision,
                "credential_grant_revision",
            ),
        )
        for value, value_type, label in expected:
            if type(value) is not value_type:
                raise TypeError(f"{label} must be an exact {value_type.__name__}")


AuthorityProvider = Callable[[], CoreAuthorityState]
AllocationProvider = Callable[
    [BoundAdmitRequestV1, ExecutorDefinition], CoreOwnedAllocation
]


def _command_key(value: CommandKeyV1) -> CommandKey:
    return CommandKey(
        RuntimeDomainId(value.runtime_domain_id), RequestId(value.request_id)
    )


def _timestamp(value: float) -> str:
    return (
        datetime.fromtimestamp(value, tz=timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


_PUBLIC_OUTCOME_TEXT_BYTES = 4096
_PUBLIC_OUTCOME_TRUNCATION_MARKER = "…"


def _public_outcome_preview(value: str) -> str:
    """Return a transport-safe preview without changing the durable outcome."""

    normalized = unicodedata.normalize("NFC", value).replace("\x00", "�")
    encoded = normalized.encode("utf-8")
    if len(encoded) <= _PUBLIC_OUTCOME_TEXT_BYTES:
        return normalized
    marker = _PUBLIC_OUTCOME_TRUNCATION_MARKER.encode("utf-8")
    prefix = encoded[: _PUBLIC_OUTCOME_TEXT_BYTES - len(marker)].decode(
        "utf-8", errors="ignore"
    )
    return f"{prefix}{_PUBLIC_OUTCOME_TRUNCATION_MARKER}"


def _public_outcome_items(values: tuple[str, ...]) -> tuple[str, ...]:
    return tuple(_public_outcome_preview(value) for value in values[:32])


_QUERY_CURSOR_FIELDS = frozenset(
    ("v", "kind", "kid", "runtime_domain_id", "principal_binding", "scope_hash", "watermark", "position", "issued_at", "expires_at")
)


def _canonical_json(value: object) -> bytes:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _unb64(value: str) -> bytes:
    if type(value) is not str or not value or any(character not in "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-" for character in value):
        raise ValueError("cursor segment is malformed")
    raw = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
    if _b64(raw) != value:
        raise ValueError("cursor segment is noncanonical")
    return raw


def _query_cursor(reader: CoreProjectionReader, *, kind: str, scope: dict[str, object], watermark: dict[str, object], position: dict[str, object]) -> str:
    security = reader._cursor_security
    if security is None:
        raise ProjectionCursorInvalid("cursor security is unavailable")
    issued = security.now()
    domain = str(security.runtime_domain_id)
    payload = {
        "v": "1",
        "kind": kind,
        "kid": security.active_kid,
        "runtime_domain_id": domain,
        "principal_binding": hashlib.sha256(_canonical_json({"principal_id": security.principal_id, "runtime_domain_id": domain})).hexdigest(),
        "scope_hash": hashlib.sha256(_canonical_json(scope)).hexdigest(),
        "watermark": watermark,
        "position": position,
        "issued_at": issued.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "expires_at": (issued + timedelta(hours=24)).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }
    body = _canonical_json(payload)
    signature = hmac.new(security.keyring[security.active_kid], body, hashlib.sha256).digest()
    return f"{_b64(body)}.{_b64(signature)}"


def _read_query_cursor(reader: CoreProjectionReader, cursor: str, *, kind: str, scope: dict[str, object]) -> tuple[dict[str, object], dict[str, object]]:
    security = reader._cursor_security
    if security is None or type(cursor) is not str or len(cursor) > 2048 or cursor.count(".") != 1:
        raise ProjectionCursorInvalid("cursor is malformed")
    try:
        body_segment, signature_segment = cursor.split(".")
        body = _unb64(body_segment)
        signature = _unb64(signature_segment)
        payload = json.loads(body.decode("utf-8"))
        if type(payload) is not dict or set(payload) != _QUERY_CURSOR_FIELDS or _canonical_json(payload) != body:
            raise ValueError("cursor payload is noncanonical")
        key = security.keyring.get(payload["kid"])
        if key is None or not hmac.compare_digest(signature, hmac.new(key, body, hashlib.sha256).digest()):
            raise ValueError("cursor signature is invalid")
        domain = str(security.runtime_domain_id)
        principal = hashlib.sha256(_canonical_json({"principal_id": security.principal_id, "runtime_domain_id": domain})).hexdigest()
        scope_hash = hashlib.sha256(_canonical_json(scope)).hexdigest()
        if payload["v"] != "1" or payload["kind"] != kind or payload["runtime_domain_id"] != domain or payload["principal_binding"] != principal or payload["scope_hash"] != scope_hash:
            raise ValueError("cursor binding is invalid")
        expires = datetime.strptime(payload["expires_at"], "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)
        if expires <= security.now():
            raise ValueError("cursor expired")
        if type(payload["watermark"]) is not dict or type(payload["position"]) is not dict:
            raise ValueError("cursor positions are invalid")
        return payload["watermark"], payload["position"]
    except (KeyError, TypeError, ValueError, UnicodeError, json.JSONDecodeError) as exc:
        raise ProjectionCursorInvalid("cursor is malformed or unbound") from exc


def _error(
    code: CoreErrorCodeV1,
    message: str,
    *,
    command_key: CommandKeyV1 | None = None,
    execution_id: str | None = None,
    current_generation: int | None = None,
    details: dict[str, object],
) -> CoreClientErrorV1:
    policies = {
        CoreErrorCodeV1.INVALID_REQUEST: (False, SameCommandKeyV1.NEVER),
        CoreErrorCodeV1.CONTRACT_DIGEST_MISMATCH: (
            False,
            SameCommandKeyV1.AFTER_REFRESH,
        ),
        CoreErrorCodeV1.REGISTRY_DIGEST_MISMATCH: (
            False,
            SameCommandKeyV1.AFTER_REFRESH,
        ),
        CoreErrorCodeV1.AUTHORITY_GENERATION_STALE: (
            False,
            SameCommandKeyV1.AFTER_REFRESH,
        ),
        CoreErrorCodeV1.NOT_FOUND: (False, SameCommandKeyV1.NOT_APPLICABLE),
        CoreErrorCodeV1.CONFLICT: (False, SameCommandKeyV1.NEVER),
        CoreErrorCodeV1.NOT_ACCEPTING: (True, SameCommandKeyV1.REQUIRED),
        CoreErrorCodeV1.CAPACITY_EXHAUSTED: (True, SameCommandKeyV1.REQUIRED),
        CoreErrorCodeV1.UNAVAILABLE: (True, SameCommandKeyV1.REQUIRED),
        CoreErrorCodeV1.CURSOR_INVALID: (False, SameCommandKeyV1.NOT_APPLICABLE),
        CoreErrorCodeV1.CURSOR_AHEAD: (False, SameCommandKeyV1.NOT_APPLICABLE),
    }
    retryable, same_key = policies[code]
    return CoreClientErrorV1(
        contract_version=CONTRACT_VERSION,
        code=code,
        message=message,
        retryable=retryable,
        same_command_key=same_key,
        command_key=command_key,
        execution_id=execution_id,
        current_adoption_generation=current_generation,
        details=details,
    )


def _receipt(result: DurableControlResult) -> ControlReceiptV1:
    kind = {
        CommandKind.ADMIT: CommandKindV1.ADMIT,
        CommandKind.REQUEST_CANCEL: CommandKindV1.CANCEL,
        CommandKind.RESPOND_APPROVAL: CommandKindV1.RESPOND_APPROVAL,
    }[result.command_kind]
    terminal = (
        None
        if result.terminal_state is None
        else _terminal_state(result.terminal_state)
    )
    return ControlReceiptV1(
        contract_version=CONTRACT_VERSION,
        command_key=CommandKeyV1(
            str(result.command_key.runtime_domain_id),
            str(result.command_key.request_id),
        ),
        command_fingerprint=result.request_fingerprint,
        disposition=(
            ReceiptDispositionV1.EXACT_DUPLICATE
            if result.exact_duplicate
            else ReceiptDispositionV1.APPLIED
        ),
        command_kind=kind,
        execution_id=str(result.execution_id),
        execution_revision=result.execution_revision,
        adoption_generation=result.adoption_generation,
        accepted_at=_timestamp(result.accepted_at),
        terminal_state=terminal,
    )


def _terminal_state(value: TerminalState) -> TerminalStateV1:
    if value is TerminalState.REJECTED:
        return TerminalStateV1.FAILED
    return TerminalStateV1[value.name]


class CoreControlBindingV1:
    """Stable public control binding over one CoreExecutionService FIFO."""

    __slots__ = (
        "__service",
        "__registry",
        "__reviewed_registry_digest",
        "__authority_provider",
        "__allocation_provider",
    )

    def __init__(
        self,
        *,
        service: CoreExecutionService,
        registry: ExecutorRegistry,
        reviewed_registry_digest: str | None = None,
        authority_provider: AuthorityProvider,
        allocation_provider: AllocationProvider,
    ) -> None:
        if type(service) is not CoreExecutionService:
            raise TypeError("service must be an exact CoreExecutionService")
        if type(registry) is not ExecutorRegistry:
            raise TypeError("registry must be an exact ExecutorRegistry")
        if reviewed_registry_digest is None:
            reviewed_registry_digest = registry.digest
        if (
            type(reviewed_registry_digest) is not str
            or len(reviewed_registry_digest) != 64
            or any(character not in "0123456789abcdef" for character in reviewed_registry_digest)
        ):
            raise ValueError("reviewed_registry_digest must be lowercase SHA-256 hex")
        if not callable(authority_provider) or not callable(allocation_provider):
            raise TypeError("authority and allocation providers must be callable")
        self.__service = service
        self.__registry = registry
        self.__reviewed_registry_digest = reviewed_registry_digest
        self.__authority_provider = authority_provider
        self.__allocation_provider = allocation_provider

    def _current_authority(self, header: ControlHeaderV1) -> CoreAuthorityState:
        authority = self.__authority_provider()
        if type(authority) is not CoreAuthorityState:
            raise TypeError("authority_provider must return CoreAuthorityState")
        if authority.adoption_mode is not AdoptionModeV1.CORE_AUTHORITY:
            raise _error(
                CoreErrorCodeV1.NOT_ACCEPTING,
                "Core is not the active execution authority",
                command_key=header.command_key,
                current_generation=authority.adoption_generation,
                details={"reason": "owner_lease_missing", "retry_after_ms": 0},
            )
        if header.runtime_domain_id != authority.runtime_domain_id:
            raise _error(
                CoreErrorCodeV1.INVALID_REQUEST,
                "runtime domain does not match the bound authority",
                command_key=header.command_key,
                details={"field": "runtime_domain_id", "reason": "format"},
            )
        if header.contract_digest != authority.contract_digest:
            raise _error(
                CoreErrorCodeV1.CONTRACT_DIGEST_MISMATCH,
                "contract digest is stale",
                command_key=header.command_key,
                details={"current_contract_digest": authority.contract_digest},
            )
        if header.expected_adoption_generation != authority.adoption_generation:
            raise _error(
                CoreErrorCodeV1.AUTHORITY_GENERATION_STALE,
                "authority generation is stale",
                command_key=header.command_key,
                current_generation=authority.adoption_generation,
                details={"current_adoption_generation": authority.adoption_generation},
            )
        return authority

    def _validate_registry(self, header: ControlHeaderV1) -> None:
        try:
            self.__registry.digest
        except ExecutorRegistryConflict as exc:
            raise _error(
                CoreErrorCodeV1.UNAVAILABLE,
                "executor registry integrity check failed",
                command_key=header.command_key,
                details={"reason": "service", "retry_after_ms": 0},
            ) from exc
        if header.expected_registry_digest != self.__reviewed_registry_digest:
            raise _error(
                CoreErrorCodeV1.REGISTRY_DIGEST_MISMATCH,
                "reviewed creator registry digest is stale",
                command_key=header.command_key,
                details={"current_registry_digest": self.__reviewed_registry_digest},
            )

    def _authority(self, header: ControlHeaderV1) -> CoreAuthorityState:
        authority = self._current_authority(header)
        self._validate_registry(header)
        return authority

    def _replay(
        self, request: object, header: ControlHeaderV1, kind: CommandKind
    ) -> tuple[str, DurableControlResult | None]:
        fingerprint = canonical_sha256(request)
        try:
            result = self.__service.replay_public_command(
                _command_key(header.command_key), fingerprint, kind
            )
        except RepositoryConflict as exc:
            raise _error(
                CoreErrorCodeV1.CONFLICT,
                "command key was reused with changed request bytes",
                command_key=header.command_key,
                details={"reason": "command_fingerprint"},
            ) from exc
        except (ServiceNotAccepting, ServiceNotStarted) as exc:
            raise _error(
                CoreErrorCodeV1.NOT_ACCEPTING,
                "Core service is not accepting control requests",
                command_key=header.command_key,
                details={"reason": "service_stopping", "retry_after_ms": 0},
            ) from exc
        return fingerprint, result

    def admit(self, request: AdmitRequestV1) -> ControlReceiptV1:
        if type(request) is not AdmitRequestV1:
            raise TypeError("request must be exactly AdmitRequestV1")
        fingerprint, replay = self._replay(request, request.header, CommandKind.ADMIT)
        authority = self._current_authority(request.header)
        if replay is not None:
            return _receipt(replay)
        self._validate_registry(request.header)
        bound = bind_admit_request(request)

        def prepare() -> tuple[ExecutionAdmissionEnvelope, AdapterSpec]:
            try:
                definition = self.__registry.resolve(
                    bound.registered_executor_id, bound.execution_class
                )
            except UnknownRegisteredExecutor as exc:
                raise _error(
                    CoreErrorCodeV1.INVALID_REQUEST,
                    "registered executor is unknown",
                    command_key=request.header.command_key,
                    details={"field": "registered_executor_id", "reason": "unknown"},
                ) from exc
            except ExecutorRegistryConflict as exc:
                raise _error(
                    CoreErrorCodeV1.INVALID_REQUEST,
                    "registered executor does not match the requested class/profile",
                    command_key=request.header.command_key,
                    details={"field": "registered_executor_id", "reason": "format"},
                ) from exc
            allocation = self.__allocation_provider(bound, definition)
            if type(allocation) is not CoreOwnedAllocation:
                raise TypeError("allocation_provider must return CoreOwnedAllocation")
            fence = ExecutionFence(
                allocation.execution_attempt_id,
                RuntimeEpoch(authority.runtime_epoch),
                OwnerGeneration(authority.adoption_generation),
                AgentGeneration(definition.factory_generation),
            )
            context = ExecutorFactoryContext(
                execution_id=allocation.execution_id,
                fence=fence,
                lane=definition.lane,
                execution_profile_revision=definition.profile.execution_profile_revision,
                resource_binding_revision=allocation.resource_binding_revision,
                capability_manifest_revision=allocation.capability_manifest_revision,
                credential_grant_revision=allocation.credential_grant_revision,
            )
            adapter = definition.factory(bound, context)
            spec = AdapterSpec(
                definition.registered_executor_id, definition.lane, adapter
            )
            domain_scoped = bound.execution_class in {
                bound.execution_class.MANAGED_ROOT,
                bound.execution_class.MANAGED_CHILD,
                bound.execution_class.DETACHED_JOB,
                bound.execution_class.MAINTENANCE_JOB,
            }
            envelope = ExecutionAdmissionEnvelope(
                schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION,
                execution_class=bound.execution_class,
                runtime_domain_id=(bound.runtime_domain_id if domain_scoped else None),
                execution_id=allocation.execution_id,
                request_id=bound.request_id,
                thread_key=bound.thread_key,
                parent_execution_id=bound.parent_execution_id,
                child_invocation_id=bound.child_invocation_id,
                execution_fence=fence,
                execution_profile_revision=definition.profile.execution_profile_revision,
                resource_binding_revision=allocation.resource_binding_revision,
                capability_manifest_revision=allocation.capability_manifest_revision,
                credential_grant_revision=allocation.credential_grant_revision,
                payload_fingerprint=bound.payload_fingerprint,
            )
            return envelope, spec

        try:
            result = self.__service.admit_registered(
                _command_key(request.header.command_key),
                fingerprint,
                authority.adoption_generation,
                prepare,
            )
        except CoreClientErrorV1:
            raise
        except RepositoryConflict as exc:
            raise _error(
                CoreErrorCodeV1.CONFLICT,
                "admission conflicts with durable truth",
                command_key=request.header.command_key,
                details={"reason": "state"},
            ) from exc
        except ControlQueueFull as exc:
            raise _error(
                CoreErrorCodeV1.CAPACITY_EXHAUSTED,
                "Core control capacity is exhausted",
                command_key=request.header.command_key,
                details={"retry_after_ms": 0},
            ) from exc
        except (ServiceNotAccepting, ServiceNotStarted) as exc:
            raise _error(
                CoreErrorCodeV1.NOT_ACCEPTING,
                "Core service is not accepting admissions",
                command_key=request.header.command_key,
                details={"reason": "service_stopping", "retry_after_ms": 0},
            ) from exc
        return _receipt(result)

    def cancel(self, request: CancelRequestV1) -> ControlReceiptV1:
        if type(request) is not CancelRequestV1:
            raise TypeError("request must be exactly CancelRequestV1")
        fingerprint, replay = self._replay(
            request, request.header, CommandKind.REQUEST_CANCEL
        )
        authority = self._current_authority(request.header)
        if replay is not None:
            return _receipt(replay)
        self._validate_registry(request.header)
        reason = f"{request.reason_code.value}:{request.reason_detail}"
        try:
            result = self.__service.cancel_registered(
                ExecutionId(request.execution_id),
                _command_key(request.header.command_key),
                fingerprint,
                authority.adoption_generation,
                reason=reason,
                expected_execution_revision=request.expected_execution_revision,
            )
        except (RepositoryConflict, RepositoryNotFound) as exc:
            raise _error(
                CoreErrorCodeV1.CONFLICT,
                "cancel conflicts with durable truth",
                command_key=request.header.command_key,
                execution_id=request.execution_id,
                details={"reason": "state"},
            ) from exc
        except (ServiceNotAccepting, ServiceNotStarted) as exc:
            raise _error(
                CoreErrorCodeV1.NOT_ACCEPTING,
                "Core service is not accepting cancel requests",
                command_key=request.header.command_key,
                execution_id=request.execution_id,
                details={"reason": "service_stopping", "retry_after_ms": 0},
            ) from exc
        return _receipt(result)

    def respond_approval(self, request: RespondApprovalRequestV1) -> ControlReceiptV1:
        if type(request) is not RespondApprovalRequestV1:
            raise TypeError("request must be exactly RespondApprovalRequestV1")
        fingerprint, replay = self._replay(
            request, request.header, CommandKind.RESPOND_APPROVAL
        )
        authority = self._current_authority(request.header)
        if replay is not None:
            return _receipt(replay)
        self._validate_registry(request.header)
        try:
            result = self.__service.respond_approval_registered(
                execution_id=ExecutionId(request.execution_id),
                approval_id=request.approval_id,
                approval_revision=request.approval_revision,
                expected_execution_revision=request.expected_execution_revision,
                command_key=_command_key(request.header.command_key),
                choice=request.choice.value,
                request_fingerprint=fingerprint,
                adoption_generation=authority.adoption_generation,
            )
        except (RepositoryConflict, RepositoryNotFound) as exc:
            raise _error(
                CoreErrorCodeV1.CONFLICT,
                "approval response conflicts with durable truth",
                command_key=request.header.command_key,
                execution_id=request.execution_id,
                details={"reason": "state"},
            ) from exc
        except (ServiceNotAccepting, ServiceNotStarted) as exc:
            raise _error(
                CoreErrorCodeV1.NOT_ACCEPTING,
                "Core service is not accepting approval responses",
                command_key=request.header.command_key,
                execution_id=request.execution_id,
                details={"reason": "service_stopping", "retry_after_ms": 0},
            ) from exc
        return _receipt(result)


_PHASE = {
    ExecutionPhase.ADMITTED: ExecutionPhaseV1.ADMITTED,
    ExecutionPhase.QUEUED: ExecutionPhaseV1.QUEUED,
    ExecutionPhase.STARTING: ExecutionPhaseV1.RUNNING,
    ExecutionPhase.RUNNING: ExecutionPhaseV1.RUNNING,
    ExecutionPhase.WAITING_FOR_USER: ExecutionPhaseV1.WAITING_FOR_USER,
    ExecutionPhase.TERMINAL: ExecutionPhaseV1.TERMINAL,
}
_CANCEL = {
    CancelPhase.NONE: CancelPhaseV1.NONE,
    CancelPhase.CANCEL_REQUESTED: CancelPhaseV1.REQUESTED,
    CancelPhase.CANCELLING: CancelPhaseV1.REQUESTED,
    CancelPhase.ACKNOWLEDGED: CancelPhaseV1.OBSERVED,
    CancelPhase.CANCEL_FAILED: CancelPhaseV1.NONE,
}


class CoreQueryBindingV1:
    """Credential-free read-only V1 binding over repository/projection APIs."""

    __slots__ = ("__repository", "__reader", "__capabilities_provider")

    def __init__(
        self,
        *,
        repository: CoreExecutionRepository,
        reader: CoreProjectionReader,
        capabilities_provider: Callable[[], CoreCapabilitiesV1],
    ) -> None:
        if type(repository) is not CoreExecutionRepository:
            raise TypeError("repository must be an exact CoreExecutionRepository")
        if type(reader) is not CoreProjectionReader:
            raise TypeError("reader must be an exact CoreProjectionReader")
        if reader._repository is not repository:
            raise ValueError("reader must be bound to the supplied repository")
        if reader._cursor_security is None:
            raise ValueError("reader must have an injected cursor security context")
        if not callable(capabilities_provider):
            raise TypeError("capabilities_provider must be callable")
        self.__repository = repository
        self.__reader = reader
        self.__capabilities_provider = capabilities_provider

    def capabilities(self) -> CoreCapabilitiesV1:
        value = self.__capabilities_provider()
        if type(value) is not CoreCapabilitiesV1:
            raise TypeError("capabilities_provider must return CoreCapabilitiesV1")
        return value

    def _snapshot(self, projection: BoundedExecutionProjection) -> ExecutionSnapshotV1:
        terminal = (
            None
            if projection.terminal_state is None
            else _terminal_state(projection.terminal_state)
        )
        capabilities = self.capabilities()
        return ExecutionSnapshotV1(
            execution_id=str(projection.execution_id),
            execution_class=ExecutionClassV1(projection.execution_class.value),
            runtime_domain_id=(
                capabilities.runtime_domain_id
                if projection.runtime_domain_id is None
                else str(projection.runtime_domain_id)
            ),
            thread_key=(None if projection.thread_key is None else str(projection.thread_key)),
            parent_execution_id=(
                None
                if projection.parent_execution_id is None
                else str(projection.parent_execution_id)
            ),
            child_invocation_id=(
                None
                if projection.child_invocation_id is None
                else str(projection.child_invocation_id)
            ),
            execution_phase=_PHASE[projection.execution_phase],
            cancel_phase=_CANCEL[projection.cancel_phase],
            terminal_state=terminal,
            terminal_revision=(
                None if terminal is None else projection.terminal_revision
            ),
            execution_revision=projection.execution_revision,
            latest_important_event_sequence=projection.latest_important_event_sequence,
            pending_approval_count=sum(
                item.state == "pending"
                for item in self.__repository.list_approvals(projection.execution_id)
            ),
            created_at=_timestamp(projection.created_at),
            updated_at=_timestamp(projection.updated_at),
            terminal_at=(
                None
                if projection.terminal_at is None
                else _timestamp(projection.terminal_at)
            ),
            summary=(
                None
                if projection.summary is None
                else _public_outcome_preview(projection.summary)
            ),
            verification=_public_outcome_items(projection.verification),
            blockers=_public_outcome_items(projection.blockers),
            limitations=_public_outcome_items(projection.limitations),
            decisions=_public_outcome_items(projection.decisions),
            artifact_handles=(),
            authority_source=AuthoritySourceV1.CORE,
        )

    def get_execution(self, execution_id: str) -> ExecutionSnapshotV1:
        try:
            projection = self.__reader.get(ExecutionId(execution_id))
        except (TypeError, ValueError) as exc:
            raise _error(
                CoreErrorCodeV1.INVALID_REQUEST,
                "execution_id is invalid",
                details={"field": "execution_id", "reason": "format"},
            ) from exc
        if projection is None:
            raise _error(
                CoreErrorCodeV1.NOT_FOUND,
                "execution was not found",
                execution_id=execution_id,
                details={"resource": "execution"},
            )
        return self._snapshot(projection)

    def get_execution_result(self, execution_id: str) -> dict[str, object]:
        """Return the exact durable result referenced by a completed execution."""
        try:
            typed_execution_id = ExecutionId(execution_id)
        except (TypeError, ValueError) as exc:
            raise _error(
                CoreErrorCodeV1.INVALID_REQUEST,
                "execution_id is invalid",
                details={"field": "execution_id", "reason": "format"},
            ) from exc
        try:
            return self.__repository.execution_result(typed_execution_id)
        except RepositoryNotFound as exc:
            raise _error(
                CoreErrorCodeV1.NOT_FOUND,
                "canonical execution result was not found",
                execution_id=execution_id,
                details={"resource": "execution"},
            ) from exc
        except RepositoryConflict as exc:
            raise _error(
                CoreErrorCodeV1.CONFLICT,
                "canonical execution result failed its integrity check",
                execution_id=execution_id,
                details={"reason": "state"},
            ) from exc

    def read_events(self, query: ExecutionEventQueryV1) -> ExecutionEventPageV1:
        if type(query) is not ExecutionEventQueryV1:
            raise TypeError("query must be exactly ExecutionEventQueryV1")
        try:
            page = self.__reader.query_since(
                ExecutionId(query.execution_id),
                cursor=query.cursor,
                limit=query.limit,
            )
        except ProjectionNotFound as exc:
            raise _error(
                CoreErrorCodeV1.NOT_FOUND,
                "execution was not found",
                execution_id=query.execution_id,
                details={"resource": "execution"},
            ) from exc
        except ProjectionCursorInvalid as exc:
            raise _error(
                CoreErrorCodeV1.CURSOR_INVALID,
                "event cursor is invalid",
                execution_id=query.execution_id,
                details={"reason": "malformed"},
            ) from exc
        except ProjectionCursorAhead as exc:
            raise _error(
                CoreErrorCodeV1.CURSOR_AHEAD,
                "event cursor is ahead of durable truth",
                execution_id=query.execution_id,
                details={"current_watermark": None},
            ) from exc
        snapshot = self._snapshot(page.projection)
        public_events: list[PublicExecutionEventV1] = []
        simple_kinds = {
            "queued": (PublicEventKindV1.EXECUTION_QUEUED, {}),
            "starting": (PublicEventKindV1.EXECUTION_RUNNING, {}),
            "running": (PublicEventKindV1.EXECUTION_RUNNING, {}),
        }
        for event in page.events:
            mapped = simple_kinds.get(event.kind)
            if mapped is None:
                continue
            kind, default_data = mapped
            data = event.public_data if default_data is None else default_data
            public_events.append(
                PublicExecutionEventV1(
                    event_id=event.event_id,
                    execution_id=str(event.execution_id),
                    sequence=event.sequence,
                    execution_revision=event.execution_revision,
                    kind=kind,
                    created_at=_timestamp(event.created_at),
                    public_data=data,
                )
            )
        return ExecutionEventPageV1(
            snapshot=snapshot,
            read_watermark=page.read_watermark,
            events=tuple(public_events),
            next_cursor=page.next_cursor,
            has_more=page.has_more,
        )

    @staticmethod
    def projection_capabilities() -> ProjectionCapabilitiesV1:
        return ProjectionCapabilitiesV1(
            protocol_version=PROJECTION_PROTOCOL_VERSION,
            max_page_size=100,
            max_text_bytes=4096,
            max_events_per_execution=2048,
            max_bytes_per_execution=1_048_576,
        )

    def read_projection_events(
        self, query: ProjectionEventQueryV1
    ) -> ProjectionEventPageV1:
        if type(query) is not ProjectionEventQueryV1:
            raise TypeError("query must be exactly ProjectionEventQueryV1")
        try:
            page = self.__reader.query_since(
                ExecutionId(query.execution_id),
                since_sequence=query.since_sequence,
                limit=query.limit,
            )
        except ProjectionNotFound as exc:
            raise _error(
                CoreErrorCodeV1.NOT_FOUND,
                "execution was not found",
                execution_id=query.execution_id,
                details={"resource": "execution"},
            ) from exc
        events = []
        kinds = {
            kind.value: kind
            for kind in ProjectionEventKindV1
        }
        for event in page.events:
            kind = kinds.get(event.kind)
            if kind is None:
                continue
            events.append(
                ProjectionExecutionEventV1(
                    event_id=event.event_id,
                    execution_id=str(event.execution_id),
                    sequence=event.sequence,
                    execution_revision=event.execution_revision,
                    kind=kind,
                    created_at=_timestamp(event.created_at),
                    public_data=event.public_data,
                )
            )
        next_sequence = (
            page.events[-1].sequence if page.has_more else page.read_watermark
        )
        return ProjectionEventPageV1(
            execution_id=query.execution_id,
            read_watermark=page.read_watermark,
            next_sequence=next_sequence,
            events=tuple(events),
            has_more=page.has_more,
        )

    def _unsupported(self, message: str) -> None:
        raise _error(
            CoreErrorCodeV1.UNAVAILABLE,
            message,
            details={"reason": "dependency", "retry_after_ms": 0},
        )

    def list_thread(self, query: ThreadExecutionQueryV1) -> ThreadExecutionPageV1:
        if type(query) is not ThreadExecutionQueryV1:
            raise TypeError("query must be exactly ThreadExecutionQueryV1")
        capabilities = self.capabilities()
        scope = {"thread_key": query.thread_key}
        cursor_position = None
        try:
            with self.__repository._db._lock:
                conn = self.__repository._db._conn
                if query.cursor is None:
                    newest = conn.execute(
                        "SELECT created_at,execution_id FROM core_executions "
                        "WHERE runtime_domain_id=? AND thread_key=? "
                        "ORDER BY created_at DESC,execution_id DESC LIMIT 1",
                        (capabilities.runtime_domain_id, query.thread_key),
                    ).fetchone()
                    watermark = {
                        "created_at": 0.0 if newest is None else float(newest["created_at"]),
                        "execution_id": "none" if newest is None else newest["execution_id"],
                    }
                else:
                    watermark, cursor_position = _read_query_cursor(
                        self.__reader,
                        query.cursor,
                        kind="thread_executions",
                        scope=scope,
                    )
                values: list[object] = [
                    capabilities.runtime_domain_id,
                    query.thread_key,
                    float(watermark["created_at"]),
                    float(watermark["created_at"]),
                    str(watermark["execution_id"]),
                ]
                position_sql = ""
                if cursor_position is not None:
                    position_sql = " AND (created_at<? OR (created_at=? AND execution_id<?))"
                    values.extend(
                        (
                            float(cursor_position["created_at"]),
                            float(cursor_position["created_at"]),
                            str(cursor_position["execution_id"]),
                        )
                    )
                values.append(query.limit + 1)
                rows = conn.execute(
                    "SELECT execution_id,created_at FROM core_executions "
                    "WHERE runtime_domain_id=? AND thread_key=? "
                    "AND (created_at<? OR (created_at=? AND execution_id<=?))"
                    + position_sql
                    + " ORDER BY created_at DESC,execution_id DESC LIMIT ?",
                    tuple(values),
                ).fetchall()
        except ProjectionCursorInvalid as exc:
            raise _error(
                CoreErrorCodeV1.CURSOR_INVALID,
                "thread cursor is invalid",
                details={"reason": "malformed"},
            ) from exc
        has_more = len(rows) > query.limit
        rows = rows[: query.limit]
        executions = tuple(self.get_execution(row["execution_id"]) for row in rows)
        next_cursor = None
        if has_more:
            last = rows[-1]
            next_cursor = _query_cursor(
                self.__reader,
                kind="thread_executions",
                scope=scope,
                watermark=watermark,
                position={"created_at": float(last["created_at"]), "execution_id": last["execution_id"]},
            )
        return ThreadExecutionPageV1(
            thread_key=query.thread_key,
            read_watermark=ThreadCursorV1(
                _timestamp(float(watermark["created_at"])),
                str(watermark["execution_id"]),
            ),
            executions=executions,
            next_cursor=next_cursor,
            has_more=has_more,
        )

    def list_approvals(self, query: ApprovalQueryV1) -> ApprovalPageV1:
        if type(query) is not ApprovalQueryV1:
            raise TypeError("query must be exactly ApprovalQueryV1")
        capabilities = self.capabilities()
        scope = {"execution_id": query.execution_id, "state": query.state.value}
        cursor_position = None
        try:
            with self.__repository._db._lock:
                conn = self.__repository._db._conn
                execution = conn.execute(
                    "SELECT runtime_domain_id FROM core_executions WHERE execution_id=?",
                    (query.execution_id,),
                ).fetchone()
                if execution is None or execution["runtime_domain_id"] != capabilities.runtime_domain_id:
                    raise RepositoryNotFound(query.execution_id)
                revision_row = conn.execute(
                    "SELECT approval_set_revision FROM core_approval_set_revisions "
                    "WHERE runtime_domain_id=?",
                    (capabilities.runtime_domain_id,),
                ).fetchone()
                set_revision = 0 if revision_row is None else int(revision_row[0])
                state_sql = "" if query.state.value == "all" else " AND state=?"
                state_values: list[object] = [] if not state_sql else [query.state.value]
                if query.cursor is None:
                    newest = conn.execute(
                        "SELECT created_at,approval_id FROM core_approvals WHERE execution_id=?"
                        + state_sql
                        + " ORDER BY created_at DESC,approval_id DESC LIMIT 1",
                        (query.execution_id, *state_values),
                    ).fetchone()
                    watermark = {
                        "set_revision": set_revision,
                        "created_at": "1970-01-01T00:00:00.000Z" if newest is None else newest["created_at"],
                        "approval_id": "none" if newest is None else newest["approval_id"],
                    }
                else:
                    watermark, cursor_position = _read_query_cursor(
                        self.__reader,
                        query.cursor,
                        kind="execution_approvals",
                        scope=scope,
                    )
                    if int(watermark["set_revision"]) > set_revision:
                        raise ProjectionCursorAhead("approval cursor is ahead")
                position_sql = ""
                values: list[object] = [query.execution_id, *state_values]
                values.extend((watermark["created_at"], watermark["created_at"], watermark["approval_id"]))
                if cursor_position is not None:
                    position_sql = " AND (created_at<? OR (created_at=? AND approval_id<?))"
                    values.extend((cursor_position["created_at"], cursor_position["created_at"], cursor_position["approval_id"]))
                values.append(query.limit + 1)
                rows = conn.execute(
                    "SELECT * FROM core_approvals WHERE execution_id=?"
                    + state_sql
                    + " AND (created_at<? OR (created_at=? AND approval_id<=?))"
                    + position_sql
                    + " ORDER BY created_at DESC,approval_id DESC LIMIT ?",
                    tuple(values),
                ).fetchall()
        except RepositoryNotFound as exc:
            raise _error(
                CoreErrorCodeV1.NOT_FOUND,
                "execution was not found",
                execution_id=query.execution_id,
                details={"resource": "execution"},
            ) from exc
        except ProjectionCursorInvalid as exc:
            raise _error(
                CoreErrorCodeV1.CURSOR_INVALID,
                "approval cursor is invalid",
                execution_id=query.execution_id,
                details={"reason": "malformed"},
            ) from exc
        except ProjectionCursorAhead as exc:
            raise _error(
                CoreErrorCodeV1.CURSOR_AHEAD,
                "approval cursor is ahead of durable truth",
                execution_id=query.execution_id,
                details={"current_watermark": set_revision},
            ) from exc
        has_more = len(rows) > query.limit
        rows = rows[: query.limit]
        approvals = tuple(
            ApprovalSnapshotV1(
                approval_id=row["approval_id"],
                execution_id=row["execution_id"],
                approval_revision=int(row["approval_revision"]),
                state=ApprovalStateV1(row["state"]),
                choices=tuple(ApprovalChoiceV1(value) for value in json.loads(row["choices_json"])),
                public_detail=row["public_detail"],
                resolved_choice=None if row["resolved_choice"] is None else ApprovalChoiceV1(row["resolved_choice"]),
                created_at=row["created_at"],
                resolved_at=row["resolved_at"],
            )
            for row in rows
        )
        next_cursor = None
        if has_more:
            last = rows[-1]
            next_cursor = _query_cursor(
                self.__reader,
                kind="execution_approvals",
                scope=scope,
                watermark=watermark,
                position={"created_at": last["created_at"], "approval_id": last["approval_id"]},
            )
        return ApprovalPageV1(
            execution_id=query.execution_id,
            read_watermark=ApprovalCursorV1(
                int(watermark["set_revision"]),
                str(watermark["created_at"]),
                str(watermark["approval_id"]),
            ),
            approvals=approvals,
            next_cursor=next_cursor,
            has_more=has_more,
        )

    def get_current_compression(self, query: CompressionQueryV1):
        if type(query) is not CompressionQueryV1:
            raise TypeError("query must be exactly CompressionQueryV1")
        from .compression import CoreCompressionCoordinator

        return CoreCompressionCoordinator(self.__repository._db).query(
            query.lineage_root_id
        )

    def get_command_receipt(self, command_key: CommandKeyV1) -> ControlReceiptV1:
        if type(command_key) is not CommandKeyV1:
            raise TypeError("command_key must be exactly CommandKeyV1")
        capabilities = self.capabilities()
        if command_key.runtime_domain_id != capabilities.runtime_domain_id:
            raise _error(
                CoreErrorCodeV1.NOT_FOUND,
                "command was not found",
                command_key=command_key,
                details={"resource": "command"},
            )
        with self.__repository._db._lock:
            row = self.__repository._db._conn.execute(
                "SELECT * FROM core_execution_commands WHERE runtime_domain_id=? AND request_id=?",
                (command_key.runtime_domain_id, command_key.request_id),
            ).fetchone()
        if row is None or row["result_json"] == "{}":
            raise _error(
                CoreErrorCodeV1.NOT_FOUND,
                "command was not found",
                command_key=command_key,
                details={"resource": "command"},
            )
        try:
            value = json.loads(row["result_json"])
            command_kind = {
                "admit": CommandKindV1.ADMIT,
                "request_cancel": CommandKindV1.CANCEL,
                "respond_approval": CommandKindV1.RESPOND_APPROVAL,
            }[value["command_kind"]]
            terminal = None if value["terminal_state"] is None else _terminal_state(TerminalState(value["terminal_state"]))
            return ControlReceiptV1(
                contract_version=CONTRACT_VERSION,
                command_key=command_key,
                command_fingerprint=row["request_fingerprint"],
                disposition=ReceiptDispositionV1.EXACT_DUPLICATE,
                command_kind=command_kind,
                execution_id=value["execution_id"],
                execution_revision=int(value["execution_revision"]),
                adoption_generation=int(value["adoption_generation"]),
                accepted_at=_timestamp(float(row["created_at"])),
                terminal_state=terminal,
            )
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise _error(
                CoreErrorCodeV1.UNAVAILABLE,
                "durable command receipt is invalid",
                command_key=command_key,
                details={"reason": "dependency", "retry_after_ms": 0},
            ) from exc
