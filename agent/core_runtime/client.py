"""Internal in-process bindings for the stable public Core V1 clients."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

from agent.core_client_public import (
    CONTRACT_VERSION,
    AdmitRequestV1,
    AdoptionModeV1,
    ApprovalQueryV1,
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
    canonical_sha256,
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
            features=(FeatureV1.CURSOR,),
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

    __slots__ = ("__service", "__registry", "__authority_provider", "__allocation_provider")

    def __init__(
        self,
        *,
        service: CoreExecutionService,
        registry: ExecutorRegistry,
        authority_provider: AuthorityProvider,
        allocation_provider: AllocationProvider,
    ) -> None:
        if type(service) is not CoreExecutionService:
            raise TypeError("service must be an exact CoreExecutionService")
        if type(registry) is not ExecutorRegistry:
            raise TypeError("registry must be an exact ExecutorRegistry")
        if not callable(authority_provider) or not callable(allocation_provider):
            raise TypeError("authority and allocation providers must be callable")
        self.__service = service
        self.__registry = registry
        self.__authority_provider = authority_provider
        self.__allocation_provider = allocation_provider

    def _current_authority(self, header: ControlHeaderV1) -> CoreAuthorityState:
        authority = self.__authority_provider()
        if type(authority) is not CoreAuthorityState:
            raise TypeError("authority_provider must return CoreAuthorityState")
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
            registry_digest = self.__registry.digest
        except ExecutorRegistryConflict as exc:
            raise _error(
                CoreErrorCodeV1.UNAVAILABLE,
                "executor registry integrity check failed",
                command_key=header.command_key,
                details={"reason": "service", "retry_after_ms": 0},
            ) from exc
        if header.expected_registry_digest != registry_digest:
            raise _error(
                CoreErrorCodeV1.REGISTRY_DIGEST_MISMATCH,
                "executor registry digest is stale",
                command_key=header.command_key,
                details={"current_registry_digest": registry_digest},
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
        self._authority(request.header)
        raise _error(
            CoreErrorCodeV1.UNAVAILABLE,
            "approval persistence is unavailable until Task 4",
            command_key=request.header.command_key,
            execution_id=request.execution_id,
            details={"reason": "dependency", "retry_after_ms": 0},
        )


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
            pending_approval_count=0,
            created_at=_timestamp(projection.created_at),
            updated_at=_timestamp(projection.updated_at),
            terminal_at=(
                None
                if projection.terminal_at is None
                else _timestamp(projection.terminal_at)
            ),
            summary=projection.summary,
            verification=projection.verification,
            blockers=projection.blockers,
            limitations=projection.limitations,
            decisions=projection.decisions,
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
            kind, data = mapped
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

    def _unsupported(self, message: str) -> None:
        raise _error(
            CoreErrorCodeV1.UNAVAILABLE,
            message,
            details={"reason": "dependency", "retry_after_ms": 0},
        )

    def list_thread(self, query: ThreadExecutionQueryV1):
        if type(query) is not ThreadExecutionQueryV1:
            raise TypeError("query must be exactly ThreadExecutionQueryV1")
        self._unsupported("thread paging is unavailable until Task 4")

    def list_approvals(self, query: ApprovalQueryV1):
        if type(query) is not ApprovalQueryV1:
            raise TypeError("query must be exactly ApprovalQueryV1")
        self._unsupported("approval persistence is unavailable until Task 4")

    def get_current_compression(self, query: CompressionQueryV1):
        if type(query) is not CompressionQueryV1:
            raise TypeError("query must be exactly CompressionQueryV1")
        from .compression import CoreCompressionCoordinator

        return CoreCompressionCoordinator(self.__repository._db).query(
            query.lineage_root_id
        )

    def get_command_receipt(self, command_key: CommandKeyV1):
        if type(command_key) is not CommandKeyV1:
            raise TypeError("command_key must be exactly CommandKeyV1")
        self._unsupported("read-only command receipt lookup is unavailable until Task 4")
