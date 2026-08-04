"""Generation-fenced managed-root adapter for Gateway-owned conversations."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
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


CONTRACT_DIGEST = "a7601130ef348b09c29fa42f78edbf8ea99bf28b843cf2d52a1d748c590482b7"
REGISTRY_DIGEST = "35adb8f1d04f69dc135d7909ae7b338d7804fe4c9ea7901310dc8e2841bf1a3c"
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


def registered_managed_root_creators() -> tuple[str, ...]:
    return tuple(sorted(_CREATORS))


__all__ = (
    "ActiveManagedRoot",
    "ManagedRootCoordinator",
    "ManagedRootError",
    "ManagedRootPolicyError",
    "ManagedRootRun",
    "RUNTIME_DOMAIN",
    "create_managed_root_agent",
    "registered_managed_root_creators",
    "prepare_managed_root_startup",
    "validate_managed_root_agent",
)
