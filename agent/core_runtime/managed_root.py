"""Generation-fenced managed-root adapter for Gateway-owned conversations."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
from typing import Any, Callable, Mapping
import uuid

from agent.core_contracts import (
    AgentGeneration,
    CapabilityManifestRevision,
    CommandKey,
    CredentialGrantId,
    CredentialGrantRevision,
    EXECUTION_ENVELOPE_SCHEMA_VERSION,
    ExecutionAdmissionEnvelope,
    ExecutionAttemptId,
    ExecutionClass,
    ExecutionFence,
    ExecutionId,
    ExecutionProfileRevision,
    OwnerGeneration,
    RequestId,
    ResourceBindingRevision,
    RuntimeDomainId,
    RuntimeEpoch,
    ThreadKey,
    canonical_json_bytes,
    sha256_bytes,
)
from agent.core_contracts.contract_binding import CONTRACT_DIGEST
from hermes_cli.shared_completion import CompletionClaim, SharedCompletionManager
from hermes_constants import get_hermes_home
from hermes_state import SessionDB

from .adoption import (
    AcquisitionReason,
    AdoptionConflict,
    AdoptionCoordinator,
    AdoptionMode,
    TransitionPhase,
)
from .completion import CoreCompletionBridge
from .models import (
    CommandKind,
    CoreCommand,
    ExecutionPhase,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)
from .repository import CoreExecutionRepository, TerminalImmutable
from .shadow import ShadowObservation, ShadowState


REGISTRY_DIGEST = "067a18fa55f517da31a32a84d44d77e02bd478061aad2a19a14454a5f8303931"

# Reviewed production ingresses share one Gateway-owned worker/service but keep
# distinct executor identities so route closure remains auditable.
PRODUCTION_SURFACE_EXECUTORS = (
    "acp_managed_root",
    "api_chat_completions_managed_root",
    "api_responses_managed_root",
    "api_session_managed_root",
    "cli_managed_root",
    "tui_foreground_managed_root",
)
RUNTIME_DOMAIN = RuntimeDomainId("gateway-managed-root-v1")
_LEDGER_UNSET = object()
_CREATORS = frozenset(("creator.gateway_messaging", "creator.feishu_comment"))
_PROCESS_INSTANCE_ID = f"gateway-{uuid.uuid4().hex}"


class ManagedRootError(RuntimeError):
    """Base class for managed-root adapter failures."""


class ManagedRootPolicyError(ManagedRootError):
    """A creator, mode, owner, or thread identity is outside reviewed policy."""


class ActiveManagedRoot(ManagedRootError):
    """The thread already has one nonterminal managed root."""


@dataclass(frozen=True, slots=True)
class ManagedRootRun:
    creator_alias: str
    thread_key: str
    logical_request_id: str
    execution_id: ExecutionId
    fence: ExecutionFence
    duplicate_terminal: bool = False


def _digest_id(prefix: str, *parts: str) -> str:
    digest = hashlib.sha256("\0".join(parts).encode("utf-8")).hexdigest()[:24]
    return f"{prefix}-{digest}"


def _command(
    execution_id: ExecutionId, request_id: str, kind: CommandKind, payload: bytes
) -> CoreCommand:
    return CoreCommand(
        command_key=CommandKey(RUNTIME_DOMAIN, RequestId(request_id)),
        execution_id=execution_id,
        kind=kind,
        request_fingerprint=sha256_bytes(payload),
    )


def _terminal(result: Mapping[str, object]) -> tuple[TerminalState, str]:
    status = str(result.get("status") or "").lower()
    if bool(result.get("interrupted")) or status in {"cancelled", "interrupted"}:
        state = TerminalState.INTERRUPTED
    elif bool(result.get("failed")) or status in {"error", "failed", "timeout"}:
        state = TerminalState.FAILED
    else:
        state = TerminalState.COMPLETED
    summary = str(
        result.get("final_response") or result.get("error") or f"managed root {state.value}"
    ).strip()
    return state, summary[:16_000]


class ManagedRootCoordinator:
    """Core-owned lifecycle for one active Gateway root per durable thread."""

    def __init__(
        self,
        repository: CoreExecutionRepository,
        manager: SharedCompletionManager,
        *,
        process_epoch: int,
        owner_generation: int,
    ) -> None:
        if type(repository) is not CoreExecutionRepository:
            raise TypeError("repository must be an exact CoreExecutionRepository")
        if type(manager) is not SharedCompletionManager:
            raise TypeError("manager must be an exact SharedCompletionManager")
        self._repository = repository
        self._manager = manager
        self._process_epoch = RuntimeEpoch(process_epoch)
        self._owner_generation = OwnerGeneration(owner_generation)

    def admit(
        self,
        creator_alias: str,
        thread_key: str,
        logical_request_id: str,
        payload: bytes,
    ) -> ManagedRootRun:
        if creator_alias not in _CREATORS:
            raise ManagedRootPolicyError(f"unknown managed-root creator: {creator_alias}")
        if type(thread_key) is not str or not thread_key.strip() or thread_key != thread_key.strip():
            raise ManagedRootPolicyError("thread_key must be normalized and non-empty")
        if type(logical_request_id) is not str or not logical_request_id.strip():
            raise ManagedRootPolicyError("logical_request_id must be non-empty")
        if type(payload) is not bytes:
            raise TypeError("payload must be exact bytes")
        execution_id = ExecutionId(
            _digest_id("root", creator_alias, thread_key, logical_request_id)
        )
        existing = self._repository.query(execution_id)
        if existing is not None:
            if existing.execution_phase is ExecutionPhase.TERMINAL:
                return ManagedRootRun(
                    creator_alias,
                    thread_key,
                    logical_request_id,
                    execution_id,
                    existing.envelope.execution_fence,
                    True,
                )
            raise ActiveManagedRoot("logical request is already nonterminal")
        for projection in self._repository.list_nonterminal_by_class(
            ExecutionClass.MANAGED_ROOT, limit=1000
        ):
            if str(projection.envelope.thread_key) == thread_key:
                raise ActiveManagedRoot("thread already has a nonterminal managed root")

        attempt_id = ExecutionAttemptId(
            _digest_id(
                "attempt",
                creator_alias,
                thread_key,
                logical_request_id,
                str(self._process_epoch.value),
            )
        )
        fence = ExecutionFence(
            attempt_id,
            self._process_epoch,
            self._owner_generation,
            AgentGeneration(1),
        )
        envelope = ExecutionAdmissionEnvelope(
            schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION,
            execution_class=ExecutionClass.MANAGED_ROOT,
            runtime_domain_id=RUNTIME_DOMAIN,
            execution_id=execution_id,
            request_id=RequestId(_digest_id("request", logical_request_id)),
            thread_key=ThreadKey(thread_key),
            parent_execution_id=None,
            child_invocation_id=None,
            execution_fence=fence,
            execution_profile_revision=ExecutionProfileRevision(
                f"profile-{creator_alias.replace('.', '-')}", 1, REGISTRY_DIGEST
            ),
            resource_binding_revision=ResourceBindingRevision(
                "gateway-managed-root-resources", 1, CONTRACT_DIGEST
            ),
            capability_manifest_revision=CapabilityManifestRevision(
                "gateway-managed-root-capabilities", 1, CONTRACT_DIGEST
            ),
            credential_grant_revision=CredentialGrantRevision(
                CredentialGrantId("gateway-managed-root-credential-grant"),
                1,
                CONTRACT_DIGEST,
            ),
            payload_fingerprint=sha256_bytes(payload),
        )
        self._repository.admit_queued_attempt(
            envelope,
            _command(
                execution_id,
                _digest_id("admit", logical_request_id),
                CommandKind.ADMIT,
                b"admit\0" + payload,
            ),
            _command(
                execution_id,
                _digest_id("queue", logical_request_id),
                CommandKind.QUEUE,
                b"queue\0" + payload,
            ),
            responsibility_profile="managed_root",
            seam=creator_alias,
            lane="agent_io",
            worker_id=f"gateway-{self._process_epoch.value}",
        )
        self._repository.apply_observation(
            WorkerObservation(
                RequestId(f"starting-{execution_id}"),
                execution_id,
                fence,
                WorkerObservationKind.STARTING,
            )
        )
        self._repository.apply_observation(
            WorkerObservation(
                RequestId(f"running-{execution_id}"),
                execution_id,
                fence,
                WorkerObservationKind.RUNNING,
            )
        )
        return ManagedRootRun(
            creator_alias, thread_key, logical_request_id, execution_id, fence
        )

    def complete(self, run: ManagedRootRun, result: Mapping[str, object]):
        if type(run) is not ManagedRootRun:
            raise TypeError("run must be an exact ManagedRootRun")
        state, summary = _terminal(result)
        kind = {
            TerminalState.COMPLETED: WorkerObservationKind.COMPLETED,
            TerminalState.INTERRUPTED: WorkerObservationKind.INTERRUPTED,
        }.get(state, WorkerObservationKind.FAILED)
        projection = self._repository.apply_observation(
            WorkerObservation(
                RequestId(f"terminal-{run.execution_id}"),
                run.execution_id,
                run.fence,
                kind,
                outcome=TerminalOutcome(state, summary),
            )
        )
        completion = CoreCompletionBridge(self._repository, self._manager).publish(
            run.execution_id
        )
        if completion is None:
            raise ManagedRootError("terminal completion was not published")
        return projection, completion

    def claim_terminal_delivery(
        self, run: ManagedRootRun, *, claimant_id: str
    ) -> tuple[CompletionClaim | None, str]:
        """Claim an existing terminal outbox row without re-executing work."""

        projection = self._repository.query(run.execution_id)
        if projection is None or projection.execution_phase is not ExecutionPhase.TERMINAL:
            raise ManagedRootError("duplicate terminal projection is unavailable")
        completion = CoreCompletionBridge(self._repository, self._manager).publish(
            run.execution_id
        )
        if completion is None:
            raise ManagedRootError("duplicate terminal completion is unavailable")
        event = self._manager.get(completion.completion_event_id)
        if event is not None and event.delivery_state == "acknowledged":
            return None, projection.outcome.summary
        claim = self._manager.claim_exact(
            completion_event_id=completion.completion_event_id,
            origin_session_id=completion.origin_session_id,
            origin_session_generation=completion.origin_session_generation,
            claimant_id=claimant_id,
            lease_seconds=3600.0,
        )
        return claim, projection.outcome.summary

    def reconcile_process_loss(self, lost_process_epoch: int) -> list[ExecutionId]:
        lost = RuntimeEpoch(lost_process_epoch)
        if lost == self._process_epoch:
            raise ManagedRootPolicyError("cannot reconcile the current process as lost")
        recovered: list[ExecutionId] = []
        for projection in self._repository.list_nonterminal_by_class(
            ExecutionClass.MANAGED_ROOT, limit=1000
        ):
            fence = projection.envelope.execution_fence
            if fence.runtime_epoch != lost:
                continue
            try:
                terminal = self._repository.apply_observation(
                    WorkerObservation(
                        RequestId(f"process-lost-{projection.envelope.execution_id}"),
                        projection.envelope.execution_id,
                        fence,
                        WorkerObservationKind.INTERRUPTED,
                        outcome=TerminalOutcome(
                            TerminalState.INTERRUPTED,
                            "managed root process lost before terminal commit",
                        ),
                    )
                )
            except TerminalImmutable:
                continue
            CoreCompletionBridge(self._repository, self._manager).publish(
                terminal.envelope.execution_id
            )
            recovered.append(terminal.envelope.execution_id)
        CoreCompletionBridge(self._repository, self._manager).reconcile_startup()
        return recovered


class _ManagedRootAgent:
    core_managed_root = True

    def __init__(
        self,
        agent: object,
        coordinator: ManagedRootCoordinator,
        manager: SharedCompletionManager,
        creator_alias: str,
        thread_key: str,
        *,
        owned_db: SessionDB | None,
    ) -> None:
        object.__setattr__(self, "_agent", agent)
        object.__setattr__(self, "_coordinator", coordinator)
        object.__setattr__(self, "_manager", manager)
        object.__setattr__(self, "_creator_alias", creator_alias)
        object.__setattr__(self, "_thread_key", thread_key)
        object.__setattr__(self, "_owned_db", owned_db)
        object.__setattr__(self, "_completion_claim", None)
        object.__setattr__(self, "_delivery_seen", False)
        object.__setattr__(self, "core_execution_id", None)
        object.__setattr__(self, "core_completion_event_id", None)
        object.__setattr__(self, "_core_adoption_mode", AdoptionMode.CORE_AUTHORITY.value)

    def __getattr__(self, name: str) -> Any:
        return getattr(object.__getattribute__(self, "_agent"), name)

    def __setattr__(self, name: str, value: object) -> None:
        if name.startswith("core_") or name.startswith("_core_"):
            object.__setattr__(self, name, value)
        else:
            setattr(object.__getattribute__(self, "_agent"), name, value)

    def run_conversation(self, *args: object, **kwargs: object) -> object:
        logical_request_id = kwargs.pop("core_request_id", None)
        if type(logical_request_id) is not str or not logical_request_id:
            raise ManagedRootPolicyError("CORE_AUTHORITY requires core_request_id")
        payload = canonical_json_bytes(
            (
                ("creator_alias", object.__getattribute__(self, "_creator_alias")),
                ("thread_key", object.__getattribute__(self, "_thread_key")),
                ("logical_request_id", logical_request_id),
                ("user_message", str(kwargs.get("user_message") or (args[0] if args else ""))),
            )
        )
        coordinator = object.__getattribute__(self, "_coordinator")
        run = coordinator.admit(
            object.__getattribute__(self, "_creator_alias"),
            object.__getattribute__(self, "_thread_key"),
            logical_request_id,
            payload,
        )
        object.__setattr__(self, "core_execution_id", run.execution_id)
        if run.duplicate_terminal:
            claim, summary = coordinator.claim_terminal_delivery(
                run,
                claimant_id=(
                    f"gateway-direct:{object.__getattribute__(self, '_thread_key')}"
                ),
            )
            if claim is None:
                return {"core_duplicate_terminal": True, "final_response": ""}
            object.__setattr__(self, "_completion_claim", claim)
            object.__setattr__(
                self,
                "core_completion_event_id",
                claim.event.envelope.completion_event_id,
            )
            return {"core_duplicate_terminal": True, "final_response": summary}
        try:
            result = object.__getattribute__(self, "_agent").run_conversation(
                *args, **kwargs
            )
        except asyncio.CancelledError:
            # Local task cancellation and transport teardown are not durable
            # execution truth.  Startup recovery owns any later interruption.
            raise
        except BaseException as exc:
            coordinator.complete(
                run, {"failed": True, "error": f"{type(exc).__name__}: {exc}"}
            )
            raise
        mapped = result if isinstance(result, Mapping) else {"final_response": str(result)}
        _projection, completion = coordinator.complete(run, mapped)
        object.__setattr__(self, "core_completion_event_id", completion.completion_event_id)
        manager = object.__getattribute__(self, "_manager")
        claim = manager.claim_exact(
            completion_event_id=completion.completion_event_id,
            origin_session_id=completion.origin_session_id,
            origin_session_generation=completion.origin_session_generation,
            claimant_id=f"gateway-direct:{object.__getattribute__(self, '_thread_key')}",
            lease_seconds=3600.0,
        )
        if type(claim) is not CompletionClaim:
            raise ManagedRootError("direct delivery claim was not acquired")
        object.__setattr__(self, "_completion_claim", claim)
        if object.__getattribute__(self, "_delivery_seen"):
            self.ack_core_delivery()
        return result

    def ack_core_delivery(self) -> None:
        object.__setattr__(self, "_delivery_seen", True)
        claim = object.__getattribute__(self, "_completion_claim")
        if claim is None:
            return
        manager = object.__getattribute__(self, "_manager")
        event_id = claim.event.envelope.completion_event_id
        event = manager.get(event_id)
        if event is not None and event.delivery_state == "acknowledged":
            return
        message_id = f"gateway-direct:{event_id}"
        if not manager.record_disposition(
            event_id, claim.claim_id, disposition="visible", message_id=message_id
        ):
            raise ManagedRootError("direct delivery disposition was not recorded")
        if not manager.ack(event_id, claim.claim_id):
            raise ManagedRootError("direct delivery acknowledgement was not recorded")

    def close(self) -> None:
        close = getattr(object.__getattribute__(self, "_agent"), "close", None)
        if callable(close):
            close()
        owned = object.__getattribute__(self, "_owned_db")
        if owned is not None:
            owned.close()
            object.__setattr__(self, "_owned_db", None)


class _ShadowManagedRootAgent:
    core_managed_root_shadow = True

    def __init__(
        self,
        agent: object,
        repository: CoreExecutionRepository,
        creator_alias: str,
        thread_key: str,
        adoption_generation: int,
        *,
        owned_db: SessionDB | None,
    ) -> None:
        object.__setattr__(self, "_agent", agent)
        object.__setattr__(self, "_repository", repository)
        object.__setattr__(self, "_creator_alias", creator_alias)
        object.__setattr__(self, "_thread_key", thread_key)
        object.__setattr__(self, "_adoption_generation", adoption_generation)
        object.__setattr__(self, "_owned_db", owned_db)
        object.__setattr__(self, "_core_adoption_mode", AdoptionMode.CORE_SHADOW.value)
        object.__setattr__(self, "_core_adoption_generation", adoption_generation)
        object.__setattr__(self, "_core_registry_digest", REGISTRY_DIGEST)

    def __getattr__(self, name: str) -> Any:
        return getattr(object.__getattribute__(self, "_agent"), name)

    def __setattr__(self, name: str, value: object) -> None:
        setattr(object.__getattribute__(self, "_agent"), name, value)

    def run_conversation(self, *args: object, **kwargs: object) -> object:
        logical_request_id = kwargs.pop("core_request_id", None)
        if type(logical_request_id) is not str or not logical_request_id:
            raise ManagedRootPolicyError("CORE_SHADOW requires core_request_id")
        creator = object.__getattribute__(self, "_creator_alias")
        thread = object.__getattribute__(self, "_thread_key")
        payload = canonical_json_bytes(
            (
                ("creator_alias", creator),
                ("thread_key", thread),
                ("logical_request_id", logical_request_id),
                ("user_message", str(kwargs.get("user_message") or (args[0] if args else ""))),
            )
        )
        correlation = _digest_id("shadow", creator, thread, logical_request_id)
        common = {
            "correlation_id": correlation,
            "legacy_run_id": logical_request_id[:128],
            "runtime_domain_id": str(RUNTIME_DOMAIN),
            "observed_adoption_generation": object.__getattribute__(
                self, "_adoption_generation"
            ),
            "contract_digest": CONTRACT_DIGEST,
            "registry_digest": REGISTRY_DIGEST,
            "payload_fingerprint": sha256_bytes(payload),
            "proposed_execution_id": _digest_id(
                "root", creator, thread, logical_request_id
            ),
        }
        repository = object.__getattribute__(self, "_repository")
        repository.record_shadow_start(
            ShadowObservation(
                **common,
                state=ShadowState.RUNNING,
                legacy_phase="running",
                legacy_cancel_phase="none",
                legacy_terminal_state=None,
                observation_id="running",
            )
        )
        try:
            result = object.__getattribute__(self, "_agent").run_conversation(
                *args, **kwargs
            )
        except BaseException:
            repository.record_shadow_terminal(
                ShadowObservation(
                    **common,
                    state=ShadowState.TERMINAL,
                    legacy_phase="terminal",
                    legacy_cancel_phase="none",
                    legacy_terminal_state="failed",
                    observation_id="terminal",
                )
            )
            raise
        mapped = result if isinstance(result, Mapping) else {"final_response": str(result)}
        state, _summary = _terminal(mapped)
        repository.record_shadow_terminal(
            ShadowObservation(
                **common,
                state=ShadowState.TERMINAL,
                legacy_phase="terminal",
                legacy_cancel_phase="none",
                legacy_terminal_state=state.value,
                observation_id="terminal",
            )
        )
        return result

    def close(self) -> None:
        close = getattr(object.__getattribute__(self, "_agent"), "close", None)
        if callable(close):
            close()
        owned = object.__getattribute__(self, "_owned_db")
        if owned is not None:
            owned.close()
            object.__setattr__(self, "_owned_db", None)


def create_managed_root_agent(
    creator_alias: str,
    *,
    thread_key: str,
    ledger_db: SessionDB | None | object = _LEDGER_UNSET,
    agent_factory: Callable[..., object],
    **kwargs: object,
) -> object:
    """Return a legacy, shadow, or Core-authority agent from durable mode."""
    if creator_alias not in _CREATORS:
        raise ManagedRootPolicyError(f"unknown managed-root creator: {creator_alias}")
    if type(thread_key) is not str or not thread_key.strip():
        raise ManagedRootPolicyError("thread_key must be non-empty")
    supplied_db = kwargs.get("session_db") if ledger_db is _LEDGER_UNSET else ledger_db
    sync_db = getattr(supplied_db, "_db", supplied_db)
    owned_db = None
    if sync_db is None:
        owned_db = SessionDB(get_hermes_home() / "state.db")
        sync_db = owned_db
    if type(sync_db) is not SessionDB:
        raise TypeError("ledger_db must resolve to an exact SessionDB")
    repository = CoreExecutionRepository(sync_db)
    try:
        state = AdoptionCoordinator(repository).get_domain(str(RUNTIME_DOMAIN))
    except AdoptionConflict:
        if owned_db is not None:
            owned_db.close()
        agent = agent_factory(**kwargs)
        setattr(agent, "_core_adoption_mode", "UNMANAGED")
        return agent
    if state.contract_digest != CONTRACT_DIGEST or state.registry_digest != REGISTRY_DIGEST:
        if owned_db is not None:
            owned_db.close()
        raise ManagedRootPolicyError("managed-root contract or registry digest drifted")
    if state.transition_phase is not TransitionPhase.STABLE:
        if owned_db is not None:
            owned_db.close()
        raise ManagedRootPolicyError("managed-root adoption transition is not stable")
    agent = agent_factory(**kwargs)
    if state.mode is AdoptionMode.LEGACY_AUTHORITY:
        if owned_db is not None:
            owned_db.close()
        setattr(agent, "_core_adoption_mode", state.mode.value)
        setattr(agent, "_core_adoption_generation", state.adoption_generation)
        setattr(agent, "_core_registry_digest", state.registry_digest)
        return agent
    if state.mode is AdoptionMode.CORE_SHADOW:
        return _ShadowManagedRootAgent(
            agent,
            repository,
            creator_alias,
            thread_key,
            state.adoption_generation,
            owned_db=owned_db,
        )
    if (
        state.mode is not AdoptionMode.CORE_AUTHORITY
        or state.owner_instance_id is None
        or state.runtime_epoch < 1
        or state.owner_revision < 1
    ):
        if owned_db is not None:
            owned_db.close()
        raise ManagedRootPolicyError("CORE_AUTHORITY has no current owner binding")
    manager = SharedCompletionManager(sync_db)
    coordinator = ManagedRootCoordinator(
        repository,
        manager,
        process_epoch=state.runtime_epoch,
        owner_generation=state.adoption_generation,
    )
    wrapped = _ManagedRootAgent(
        agent,
        coordinator,
        manager,
        creator_alias,
        thread_key,
        owned_db=owned_db,
    )
    object.__setattr__(wrapped, "_core_adoption_generation", state.adoption_generation)
    object.__setattr__(wrapped, "_core_registry_digest", state.registry_digest)
    object.__setattr__(wrapped, "_core_runtime_epoch", state.runtime_epoch)
    object.__setattr__(wrapped, "_core_owner_generation", state.adoption_generation)
    return wrapped


@dataclass(frozen=True, slots=True)
class ManagedRootAPIBindings:
    """Query, control, shadow-write, and lifecycle bindings for API ingress."""

    query_client: object
    control_client: object | None
    shadow_recorder: Callable[[dict[str, object]], object]
    close: Callable[[], None]


class _ManagedRootAPIControlClient:
    """Resolve the durable Core receipt before releasing a blocked API worker."""

    def __init__(self, delegate: object) -> None:
        self._delegate = delegate

    def admit(self, request: object) -> object:
        return self._delegate.admit(request)

    def cancel(self, request: object) -> object:
        return self._delegate.cancel(request)

    def respond_approval(self, request: object) -> object:
        from agent.core_client_public import ReceiptDispositionV1
        from tools.approval import resolve_gateway_approval

        receipt = self._delegate.respond_approval(request)
        if receipt.disposition is ReceiptDispositionV1.APPLIED:
            resolve_gateway_approval(
                str(request.execution_id),
                str(request.choice.value),
            )
        return receipt


def create_managed_root_api_bindings(
    ledger_db: SessionDB,
    *,
    cursor_secret: bytes,
    executor_factory_builder: Callable[[object], Callable[[object, object], object]]
    | None = None,
) -> ManagedRootAPIBindings | None:
    """Bind API visibility to the durable managed-root adoption domain.

    An absent adoption domain preserves the inert legacy deployment.  Once a
    domain exists, the API server must read its live mode and write shadow
    evidence to the same canonical database; otherwise authority retirement
    could be bypassed by an adapter that never observes the promotion.
    """
    sync_db = getattr(ledger_db, "_db", ledger_db)
    if type(sync_db) is not SessionDB:
        raise TypeError("ledger_db must resolve to an exact SessionDB")
    if type(cursor_secret) is not bytes or not cursor_secret:
        raise ValueError("cursor_secret must be non-empty bytes")

    from agent.core_client_public import (
        CONTRACT_VERSION,
        AdoptionModeV1,
        CoreCapabilitiesV1,
        FeatureV1,
    )
    from .client import CoreQueryBindingV1
    from .projection import CoreProjectionReader, CursorSecurityContext
    from .shadow import ShadowObservation, ShadowState

    repository = CoreExecutionRepository(sync_db)
    adoption = AdoptionCoordinator(repository)
    try:
        adoption.get_domain(str(RUNTIME_DOMAIN))
    except AdoptionConflict:
        return None

    cursor_key = hashlib.sha256(
        b"hermes-core-api-cursor-v1\0" + cursor_secret
    ).digest()
    reader = CoreProjectionReader(
        repository,
        cursor_security=CursorSecurityContext(
            runtime_domain_id=RUNTIME_DOMAIN,
            principal_id="api-server",
            active_kid="api-server-key-v1",
            keyring={"api-server-key-v1": cursor_key},
            clock=lambda: datetime.now(timezone.utc),
        ),
    )

    def capabilities() -> CoreCapabilitiesV1:
        state = adoption.get_domain(str(RUNTIME_DOMAIN))
        if (
            state.contract_digest != CONTRACT_DIGEST
            or state.registry_digest != REGISTRY_DIGEST
        ):
            raise ManagedRootPolicyError(
                "managed-root API contract or registry digest drifted"
            )
        return CoreCapabilitiesV1(
            contract_version=CONTRACT_VERSION,
            contract_digest=state.contract_digest,
            server_instance_id=_PROCESS_INSTANCE_ID,
            runtime_domain_id=state.runtime_domain_id,
            adoption_mode=AdoptionModeV1(state.mode.value),
            adoption_generation=state.adoption_generation,
            registry_digest=state.registry_digest,
            max_page_size=100,
            features=(
                FeatureV1.APPROVAL,
                FeatureV1.COMPRESSION,
                FeatureV1.CURSOR,
                FeatureV1.LEGACY_DRAIN_PROJECTION,
            ),
        )

    query_client = CoreQueryBindingV1(
        repository=repository,
        reader=reader,
        capabilities_provider=capabilities,
    )

    def record_shadow(evidence: dict[str, object]) -> object:
        if type(evidence) is not dict:
            raise TypeError("shadow evidence must be an exact dict")
        state = ShadowState(str(evidence["state"]))
        terminal = evidence.get("legacy_terminal_state")
        observation = ShadowObservation(
            correlation_id=str(evidence["correlation_id"]),
            legacy_run_id=str(evidence["legacy_run_id"]),
            runtime_domain_id=str(evidence["runtime_domain_id"]),
            observed_adoption_generation=int(
                evidence["observed_adoption_generation"]
            ),
            contract_digest=str(evidence["contract_digest"]),
            registry_digest=str(evidence["registry_digest"]),
            payload_fingerprint=str(evidence["payload_fingerprint"]),
            state=state,
            legacy_phase=str(evidence["legacy_phase"]),
            legacy_cancel_phase=str(evidence["legacy_cancel_phase"]),
            legacy_terminal_state=(None if terminal is None else str(terminal)),
            observation_id=f"api-{state.value}",
        )
        if state is ShadowState.OBSERVED:
            return repository.record_shadow_start(observation)
        if state is ShadowState.TERMINAL:
            return repository.record_shadow_terminal(observation)
        return repository.record_shadow_observation(observation)

    control_client = None
    close = lambda: None
    if executor_factory_builder is not None:
        from agent.core_client_public import AdoptionModeV1
        from agent.core_contracts import (
            CapabilityManifestRevision,
            CredentialGrantId,
            CredentialGrantRevision,
            ExecutionAttemptId,
            ExecutionClass,
            ExecutionId,
            ExecutionProfileRevision,
            ResourceBindingRevision,
        )
        from .client import CoreAuthorityState, CoreControlBindingV1, CoreOwnedAllocation
        from .executor_registry import (
            ExecutorDefinition,
            ExecutorRegistry,
            RegisteredExecutorProfile,
        )
        from .service import CoreExecutionService

        service = CoreExecutionService(repository)
        executor_factory = executor_factory_builder(service)
        if not callable(executor_factory):
            raise TypeError("executor_factory_builder must return a callable factory")
        definitions = tuple(
            ExecutorDefinition(
                registered_executor_id=executor_id,
                execution_classes=(ExecutionClass.MANAGED_ROOT,),
                lane="agent_io",
                profile=RegisteredExecutorProfile(
                    ExecutionProfileRevision(
                        f"profile-{executor_id.replace('_', '-')}",
                        1,
                        REGISTRY_DIGEST,
                    ),
                    "managed_root",
                ),
                factory_generation=1,
                factory=executor_factory,
            )
            for executor_id in PRODUCTION_SURFACE_EXECUTORS
        )
        registry = ExecutorRegistry(definitions)
        service.start()

        def authority() -> CoreAuthorityState:
            state = adoption.get_domain(str(RUNTIME_DOMAIN))
            return CoreAuthorityState(
                runtime_domain_id=state.runtime_domain_id,
                contract_digest=state.contract_digest,
                adoption_generation=state.adoption_generation,
                runtime_epoch=max(1, state.runtime_epoch),
                adoption_mode=AdoptionModeV1(state.mode.value),
                server_instance_id=_PROCESS_INSTANCE_ID,
            )

        def allocate(bound: object, _definition: object) -> CoreOwnedAllocation:
            state = adoption.get_domain(str(RUNTIME_DOMAIN))
            request_id = str(getattr(bound, "request_id"))
            identity = _digest_id(
                "api",
                str(RUNTIME_DOMAIN),
                request_id,
                str(state.adoption_generation),
            )
            revision = _digest_id("attempt", identity, str(state.runtime_epoch))
            return CoreOwnedAllocation(
                execution_id=ExecutionId(f"root-{identity}"),
                execution_attempt_id=ExecutionAttemptId(revision),
                resource_binding_revision=ResourceBindingRevision(
                    "api-server-managed-root-resources",
                    1,
                    CONTRACT_DIGEST,
                ),
                capability_manifest_revision=CapabilityManifestRevision(
                    "api-server-managed-root-capabilities",
                    1,
                    CONTRACT_DIGEST,
                ),
                credential_grant_revision=CredentialGrantRevision(
                    CredentialGrantId("api-server-managed-root-credential-grant"),
                    1,
                    CONTRACT_DIGEST,
                ),
            )

        control_client = _ManagedRootAPIControlClient(CoreControlBindingV1(
            service=service,
            registry=registry,
            reviewed_registry_digest=REGISTRY_DIGEST,
            authority_provider=authority,
            allocation_provider=allocate,
        ))
        closed = False

        def close_control() -> None:
            nonlocal closed
            if closed:
                return
            closed = True
            service.stop(drain=False, timeout=5)

        close = close_control

    return ManagedRootAPIBindings(
        query_client=query_client,
        control_client=control_client,
        shadow_recorder=record_shadow,
        close=close,
    )


def validate_managed_root_agent(
    agent: object,
    *,
    ledger_db: SessionDB,
) -> bool:
    """Read-only cache revalidation against the complete durable owner tuple."""
    sync_db = getattr(ledger_db, "_db", ledger_db)
    if type(sync_db) is not SessionDB:
        return False
    repository = CoreExecutionRepository(sync_db)
    try:
        state = AdoptionCoordinator(repository).get_domain(str(RUNTIME_DOMAIN))
    except AdoptionConflict:
        return getattr(agent, "_core_adoption_mode", None) == "UNMANAGED"
    if (
        getattr(agent, "_core_adoption_mode", None) != state.mode.value
        or getattr(agent, "_core_adoption_generation", None)
        != state.adoption_generation
        or getattr(agent, "_core_registry_digest", None) != state.registry_digest
    ):
        return False
    if state.mode is not AdoptionMode.CORE_AUTHORITY:
        return state.transition_phase is TransitionPhase.STABLE
    return (
        state.transition_phase is TransitionPhase.STABLE
        and getattr(agent, "_core_runtime_epoch", None) == state.runtime_epoch
        and getattr(agent, "_core_owner_generation", None) == state.adoption_generation
        and state.owner_instance_id is not None
    )


def prepare_managed_root_startup(
    ledger_db: SessionDB,
    *,
    candidate_owner_instance_id: str = _PROCESS_INSTANCE_ID,
) -> list[ExecutionId]:
    """Acquire the durable owner fence and interrupt only older process epochs."""
    sync_db = getattr(ledger_db, "_db", ledger_db)
    if type(sync_db) is not SessionDB:
        raise TypeError("ledger_db must resolve to an exact SessionDB")
    repository = CoreExecutionRepository(sync_db)
    adoption = AdoptionCoordinator(repository)
    try:
        state = adoption.get_domain(str(RUNTIME_DOMAIN))
    except AdoptionConflict:
        return []
    if state.mode is not AdoptionMode.CORE_AUTHORITY:
        return []
    if state.transition_phase is not TransitionPhase.STABLE:
        raise ManagedRootPolicyError("CORE_AUTHORITY startup requires stable adoption")
    if state.owner_instance_id == candidate_owner_instance_id:
        sync_db.bind_core_authority(state)
        binding = state
    else:
        reason = (
            AcquisitionReason.BOOTSTRAP
            if state.owner_instance_id is None
            else AcquisitionReason.EXPIRED_TAKEOVER
        )
        binding = adoption.acquire_owner(
            str(RUNTIME_DOMAIN),
            candidate_owner_instance_id=candidate_owner_instance_id,
            reason=reason,
            expected=state,
        )
    manager = SharedCompletionManager(sync_db)
    coordinator = ManagedRootCoordinator(
        repository,
        manager,
        process_epoch=binding.runtime_epoch,
        owner_generation=binding.adoption_generation,
    )
    old_epochs = sorted(
        {
            projection.envelope.execution_fence.runtime_epoch.value
            for projection in repository.list_nonterminal_by_class(
                ExecutionClass.MANAGED_ROOT, limit=1000
            )
            if projection.envelope.execution_fence.runtime_epoch.value
            != binding.runtime_epoch
        }
    )
    recovered: list[ExecutionId] = []
    for epoch in old_epochs:
        recovered.extend(coordinator.reconcile_process_loss(epoch))
    CoreCompletionBridge(repository, manager).reconcile_startup()
    return recovered


def renew_managed_root_owner(
    ledger_db: SessionDB,
    *,
    candidate_owner_instance_id: str = _PROCESS_INSTANCE_ID,
) -> bool:
    """Renew this Gateway process's authority lease, or no-op outside authority."""
    sync_db = getattr(ledger_db, "_db", ledger_db)
    if type(sync_db) is not SessionDB:
        raise TypeError("ledger_db must resolve to an exact SessionDB")
    adoption = AdoptionCoordinator(CoreExecutionRepository(sync_db))
    state = adoption.get_domain(str(RUNTIME_DOMAIN))
    if state.mode is not AdoptionMode.CORE_AUTHORITY:
        return False
    if (
        state.transition_phase is not TransitionPhase.STABLE
        or state.owner_instance_id != candidate_owner_instance_id
    ):
        raise ManagedRootPolicyError("managed-root authority lease is not owned by this Gateway")
    adoption.renew_owner(state)
    return True


def release_managed_root_owner(
    ledger_db: SessionDB,
    *,
    candidate_owner_instance_id: str = _PROCESS_INSTANCE_ID,
) -> bool:
    """Release this Gateway process's authority lease after ingress is closed."""
    sync_db = getattr(ledger_db, "_db", ledger_db)
    if type(sync_db) is not SessionDB:
        raise TypeError("ledger_db must resolve to an exact SessionDB")
    adoption = AdoptionCoordinator(CoreExecutionRepository(sync_db))
    try:
        state = adoption.get_domain(str(RUNTIME_DOMAIN))
    except AdoptionConflict:
        return False
    if state.mode is not AdoptionMode.CORE_AUTHORITY:
        return False
    if state.owner_instance_id != candidate_owner_instance_id:
        raise ManagedRootPolicyError("managed-root authority release owner mismatch")
    adoption.release_owner(state)
    return True


def ack_managed_root_creator_shutdown(
    ledger_db: SessionDB,
    *,
    creator_instance_id: str = _PROCESS_INSTANCE_ID,
) -> bool:
    """ACK a frozen gateway creator only after all shadow runs are terminal.

    The Gateway calls this at its shutdown boundary after active turns drain and
    adapters disconnect.  The empty drain set is therefore an assertion made by
    the creator process itself, not by an offline promotion script.
    """
    sync_db = getattr(ledger_db, "_db", ledger_db)
    if type(sync_db) is not SessionDB:
        raise TypeError("ledger_db must resolve to an exact SessionDB")
    adoption = AdoptionCoordinator(CoreExecutionRepository(sync_db))
    try:
        state = adoption.get_domain(str(RUNTIME_DOMAIN))
    except AdoptionConflict:
        return False
    if (
        state.mode is not AdoptionMode.CORE_SHADOW
        or state.transition_phase is not TransitionPhase.FREEZING
    ):
        return False
    creator_id = "creator.gateway_messaging"
    with sync_db._lock:
        creator = sync_db._conn.execute(
            "SELECT required_ack FROM core_adoption_creators "
            "WHERE runtime_domain_id=? AND adoption_generation=? AND creator_id=?",
            (str(RUNTIME_DOMAIN), state.adoption_generation, creator_id),
        ).fetchone()
        if creator is None or not bool(creator["required_ack"]):
            return False
        existing = sync_db._conn.execute(
            "SELECT 1 FROM core_adoption_fence_acks WHERE runtime_domain_id=? "
            "AND target_adoption_generation=? AND creator_id=?",
            (str(RUNTIME_DOMAIN), state.adoption_generation, creator_id),
        ).fetchone()
        if existing is not None:
            return True
        nonterminal = int(
            sync_db._conn.execute(
                "SELECT COUNT(*) FROM core_shadow_executions "
                "WHERE runtime_domain_id=? AND shadow_state!='terminal'",
                (str(RUNTIME_DOMAIN),),
            ).fetchone()[0]
        )
        admission_serial = int(
            sync_db._conn.execute(
                "SELECT COUNT(*) FROM core_shadow_executions WHERE runtime_domain_id=?",
                (str(RUNTIME_DOMAIN),),
            ).fetchone()[0]
        )
    if nonterminal:
        raise ManagedRootPolicyError("cannot ACK creator with nonterminal shadow runs")
    adoption.ack_creator(
        state,
        creator_id=creator_id,
        creator_instance_id=creator_instance_id,
        creator_fence=(
            f"{creator_instance_id}:generation-{state.adoption_generation}:shutdown"
        ),
        last_legacy_admission_serial=admission_serial,
        drains=(),
    )
    return True


def registered_managed_root_creators() -> tuple[str, ...]:
    return tuple(sorted(_CREATORS))


__all__ = (
    "ActiveManagedRoot",
    "ManagedRootCoordinator",
    "ManagedRootError",
    "ManagedRootPolicyError",
    "ManagedRootRun",
    "PRODUCTION_SURFACE_EXECUTORS",
    "RUNTIME_DOMAIN",
    "ack_managed_root_creator_shutdown",
    "create_managed_root_agent",
    "release_managed_root_owner",
    "registered_managed_root_creators",
    "prepare_managed_root_startup",
    "renew_managed_root_owner",
    "validate_managed_root_agent",
)
