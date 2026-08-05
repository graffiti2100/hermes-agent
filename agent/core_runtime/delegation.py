"""Durable Core identity and fencing for delegated child agents."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
from typing import Any, Callable, Mapping
import uuid

from agent.core_contracts import (
    AgentGeneration,
    CapabilityManifestRevision,
    ChildInvocationId,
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
    canonical_json_bytes,
    sha256_bytes,
)
from agent.core_contracts.contract_binding import CONTRACT_DIGEST
from hermes_constants import get_hermes_home
from hermes_state import SessionDB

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


REGISTRY_DIGEST = "067a18fa55f517da31a32a84d44d77e02bd478061aad2a19a14454a5f8303931"
RUNTIME_DOMAIN = RuntimeDomainId("local-delegation-v1")
_PROCESS_EPOCH = (uuid.uuid4().int % 2_000_000_000) + 1


class ManagedChildError(RuntimeError):
    """Base class for managed-child adapter failures."""


class ManagedChildPolicyError(ManagedChildError):
    """The requested parent or owner identity is outside policy."""


@dataclass(frozen=True, slots=True)
class ManagedChildRun:
    execution_id: ExecutionId
    parent_execution_id: ExecutionId
    child_invocation_id: ChildInvocationId
    fence: ExecutionFence


def _digest_id(prefix: str, *parts: str) -> str:
    digest = hashlib.sha256("\0".join(parts).encode("utf-8")).hexdigest()[:24]
    return f"{prefix}-{digest}"


def _generation_number(value: str) -> int:
    return (int(hashlib.sha256(value.encode("utf-8")).hexdigest()[:8], 16) % 2_000_000_000) + 1


def _command(
    execution_id: ExecutionId, request_id: str, kind: CommandKind, payload: bytes
) -> CoreCommand:
    return CoreCommand(
        command_key=CommandKey(RUNTIME_DOMAIN, RequestId(request_id)),
        execution_id=execution_id,
        kind=kind,
        request_fingerprint=sha256_bytes(payload),
    )


def _terminal_outcome(result: Mapping[str, object]) -> tuple[TerminalState, str]:
    status = str(result.get("status") or "").lower()
    if bool(result.get("interrupted")) or status in {"cancelled", "interrupted"}:
        state = TerminalState.INTERRUPTED
    elif bool(result.get("failed")) or status in {"error", "failed", "timeout", "timed_out"}:
        state = TerminalState.FAILED
    else:
        state = TerminalState.COMPLETED
    summary = str(result.get("final_response") or result.get("summary") or result.get("error") or "").strip()
    if not summary:
        summary = f"managed child {state.value}"
    return state, summary[:16_000]


class ManagedChildCoordinator:
    """Persist one fenced Core execution for every delegated child invocation."""

    def __init__(self, repository: CoreExecutionRepository, *, process_epoch: int) -> None:
        if type(repository) is not CoreExecutionRepository:
            raise TypeError("repository must be an exact CoreExecutionRepository")
        self._repository = repository
        self._process_epoch = RuntimeEpoch(process_epoch)

    def _validate_parent_lineage(self, parent_execution_id: str) -> None:
        current = self._repository.query(ExecutionId(parent_execution_id))
        if current is None:
            raise ManagedChildPolicyError(
                "managed child parent execution is unavailable"
            )
        visited: set[str] = set()
        while current.envelope.execution_class is ExecutionClass.MANAGED_CHILD:
            execution_id = str(current.envelope.execution_id)
            if execution_id in visited or len(visited) >= 64:
                raise ManagedChildPolicyError(
                    "managed child parent lineage is cyclic or too deep"
                )
            visited.add(execution_id)
            ancestor_id = current.envelope.parent_execution_id
            if ancestor_id is None:
                raise ManagedChildPolicyError(
                    "managed child parent lineage is incomplete"
                )
            current = self._repository.query(ancestor_id)
            if current is None:
                raise ManagedChildPolicyError(
                    "managed child parent execution is unavailable"
                )
        if current.envelope.execution_class is not ExecutionClass.MANAGED_ROOT:
            raise ManagedChildPolicyError(
                "managed child parent lineage must terminate at a managed root"
            )

    def admit(
        self,
        parent_execution_id: str,
        child_invocation_id: str,
        payload: bytes,
        *,
        owner_generation: int,
    ) -> ManagedChildRun:
        parent = ExecutionId(parent_execution_id)
        child = ChildInvocationId(child_invocation_id)
        if type(payload) is not bytes:
            raise TypeError("payload must be exact bytes")
        self._validate_parent_lineage(str(parent))
        execution_id = ExecutionId(_digest_id("child", str(parent), str(child)))
        attempt_id = ExecutionAttemptId(
            _digest_id("attempt", str(parent), str(child), str(self._process_epoch.value))
        )
        fence = ExecutionFence(
            attempt_id,
            self._process_epoch,
            OwnerGeneration(owner_generation),
            AgentGeneration(1),
        )
        envelope = ExecutionAdmissionEnvelope(
            schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION,
            execution_class=ExecutionClass.MANAGED_CHILD,
            runtime_domain_id=RUNTIME_DOMAIN,
            execution_id=execution_id,
            request_id=RequestId(_digest_id("request", str(parent), str(child))),
            thread_key=None,
            parent_execution_id=parent,
            child_invocation_id=child,
            execution_fence=fence,
            execution_profile_revision=ExecutionProfileRevision(
                "profile-creator-delegated-child", 1, REGISTRY_DIGEST
            ),
            resource_binding_revision=ResourceBindingRevision(
                "local-delegation-resources", 1, CONTRACT_DIGEST
            ),
            capability_manifest_revision=CapabilityManifestRevision(
                "local-delegation-capabilities", 1, CONTRACT_DIGEST
            ),
            credential_grant_revision=CredentialGrantRevision(
                CredentialGrantId("local-delegation-credential-grant"),
                1,
                CONTRACT_DIGEST,
            ),
            payload_fingerprint=sha256_bytes(payload),
        )
        self._repository.admit_queued_attempt(
            envelope,
            _command(
                execution_id,
                _digest_id("admit", str(parent), str(child)),
                CommandKind.ADMIT,
                b"admit\0" + payload,
            ),
            _command(
                execution_id,
                _digest_id("queue", str(parent), str(child)),
                CommandKind.QUEUE,
                b"queue\0" + payload,
            ),
            responsibility_profile="managed_child",
            seam="creator.delegated_child",
            lane="agent_io",
            worker_id=f"process-{self._process_epoch.value}",
        )
        return ManagedChildRun(execution_id, parent, child, fence)

    def complete(
        self, run: ManagedChildRun, result: Mapping[str, object]
    ):
        if type(run) is not ManagedChildRun:
            raise TypeError("run must be an exact ManagedChildRun")
        if not isinstance(result, Mapping):
            raise TypeError("result must be a mapping")
        state, summary = _terminal_outcome(result)
        current = self._repository.query(run.execution_id)
        if current is not None and current.execution_phase is ExecutionPhase.TERMINAL:
            if current.terminal_state is state and current.outcome.summary == summary:
                return current
            raise TerminalImmutable("managed child terminal outcome is immutable")
        kind = {
            TerminalState.COMPLETED: WorkerObservationKind.COMPLETED,
            TerminalState.INTERRUPTED: WorkerObservationKind.INTERRUPTED,
        }.get(state, WorkerObservationKind.FAILED)
        return self._repository.apply_observation(
            WorkerObservation(
                observation_id=RequestId(f"terminal-{run.execution_id}"),
                execution_id=run.execution_id,
                fence=run.fence,
                kind=kind,
                outcome=TerminalOutcome(state, summary),
            )
        )

    def reconcile_process_loss(self, lost_process_epoch: int) -> list[ExecutionId]:
        lost_epoch = RuntimeEpoch(lost_process_epoch)
        if lost_epoch == self._process_epoch:
            raise ManagedChildPolicyError("cannot reconcile the current process as lost")
        recovered: list[ExecutionId] = []
        for projection in self._repository.list_nonterminal_by_class(
            ExecutionClass.MANAGED_CHILD, limit=1000
        ):
            fence = projection.envelope.execution_fence
            if fence.runtime_epoch != lost_epoch:
                continue
            run = ManagedChildRun(
                projection.envelope.execution_id,
                projection.envelope.parent_execution_id,
                projection.envelope.child_invocation_id,
                fence,
            )
            self.complete(
                run,
                {"failed": True, "error": "managed child process lost before terminal commit"},
            )
            recovered.append(run.execution_id)
        return recovered


class _ManagedChildAgent:
    def __init__(
        self,
        agent: object,
        coordinator: ManagedChildCoordinator,
        parent_agent: object,
        parent_execution_id: str,
        owner_session_id: str,
        owner_session_generation: str,
        child_invocation_id: str,
        owner_generation: int,
        *,
        owned_db: SessionDB | None,
    ) -> None:
        object.__setattr__(self, "_agent", agent)
        object.__setattr__(self, "_coordinator", coordinator)
        object.__setattr__(self, "_parent_agent", parent_agent)
        object.__setattr__(self, "_parent_execution_id", parent_execution_id)
        object.__setattr__(self, "_owner_session_id", owner_session_id)
        object.__setattr__(self, "_owner_session_generation", owner_session_generation)
        object.__setattr__(self, "_child_invocation_id", child_invocation_id)
        object.__setattr__(self, "_owner_generation", owner_generation)
        object.__setattr__(self, "_owned_db", owned_db)
        object.__setattr__(self, "_core_run", None)
        object.__setattr__(self, "core_execution_id", None)
        object.__setattr__(self, "core_terminal_reference", None)

    def __getattr__(self, name: str) -> Any:
        return getattr(object.__getattribute__(self, "_agent"), name)

    def __setattr__(self, name: str, value: object) -> None:
        if name.startswith("core_") or name.startswith("_core_"):
            object.__setattr__(self, name, value)
        else:
            setattr(object.__getattribute__(self, "_agent"), name, value)

    def _ensure_run(self, args: tuple[object, ...], kwargs: dict[str, object]) -> ManagedChildRun:
        run = object.__getattribute__(self, "_core_run")
        if run is not None:
            return run
        payload = canonical_json_bytes(
            (
                ("parent_execution_id", object.__getattribute__(self, "_parent_execution_id")),
                ("child_invocation_id", object.__getattribute__(self, "_child_invocation_id")),
                ("user_message", str(kwargs.get("user_message") or (args[0] if args else ""))),
            )
        )
        run = object.__getattribute__(self, "_coordinator").admit(
            object.__getattribute__(self, "_parent_execution_id"),
            object.__getattribute__(self, "_child_invocation_id"),
            payload,
            owner_generation=object.__getattribute__(self, "_owner_generation"),
        )
        object.__setattr__(self, "_core_run", run)
        object.__setattr__(self, "core_execution_id", run.execution_id)
        return run

    def terminalize_managed_child(self, result: Mapping[str, object]):
        parent = object.__getattribute__(self, "_parent_agent")
        expected_session = object.__getattribute__(self, "_owner_session_id")
        if str(getattr(parent, "session_id", "") or "") != expected_session:
            raise ManagedChildPolicyError(
                "parent session identity drifted before child terminalization"
            )
        expected_generation = object.__getattribute__(
            self, "_owner_session_generation"
        )
        actual_generation = getattr(parent, "_core_owner_generation", None)
        if actual_generation is not None and str(actual_generation) != expected_generation:
            raise ManagedChildPolicyError(
                "parent owner generation drifted before child terminalization"
            )
        run = object.__getattribute__(self, "_core_run")
        if run is None:
            raise ManagedChildError("managed child has not been admitted")
        projection = object.__getattribute__(self, "_coordinator").complete(run, result)
        reference = {
            "execution_id": str(run.execution_id),
            "parent_execution_id": str(run.parent_execution_id),
            "child_invocation_id": str(run.child_invocation_id),
            "terminal_revision": projection.terminal_revision,
        }
        object.__setattr__(self, "core_terminal_reference", reference)
        return projection

    def run_conversation(self, *args: object, **kwargs: object) -> object:
        self._ensure_run(args, kwargs)
        try:
            result = object.__getattribute__(self, "_agent").run_conversation(
                *args, **kwargs
            )
        except BaseException as exc:
            self.terminalize_managed_child(
                {"failed": True, "error": f"{type(exc).__name__}: {exc}"}
            )
            raise
        mapped = result if isinstance(result, Mapping) else {"final_response": str(result)}
        try:
            self.terminalize_managed_child(mapped)
        except TerminalImmutable:
            if object.__getattribute__(self, "core_terminal_reference") is None:
                raise
        return result

    def close(self) -> None:
        close = getattr(object.__getattribute__(self, "_agent"), "close", None)
        if callable(close):
            close()
        owned = object.__getattribute__(self, "_owned_db")
        if owned is not None:
            owned.close()
            object.__setattr__(self, "_owned_db", None)


def _default_agent_factory(**kwargs: object) -> object:
    from run_agent import AIAgent

    return AIAgent(**kwargs)


def create_managed_child_agent(
    *,
    parent_agent: object,
    owner_session_id: str,
    owner_session_generation: str,
    child_invocation_id: str,
    parent_execution_id: str | None = None,
    ledger_db: SessionDB | None = None,
    agent_factory: Callable[..., object] | None = None,
    **kwargs: object,
) -> object:
    actual_session = str(getattr(parent_agent, "session_id", "") or "")
    if not actual_session or actual_session != owner_session_id:
        raise ManagedChildPolicyError("parent session identity drifted before child creation")
    actual_generation = getattr(parent_agent, "_core_owner_generation", None)
    if actual_generation is not None and str(actual_generation) != owner_session_generation:
        raise ManagedChildPolicyError("parent owner generation drifted before child creation")
    inherited_parent = getattr(parent_agent, "_core_execution_id", None)
    if inherited_parent is not None:
        if parent_execution_id is not None and str(inherited_parent) != parent_execution_id:
            raise ManagedChildPolicyError("parent execution identity conflicts")
        parent_execution_id = str(inherited_parent)
    if parent_execution_id is None:
        raise ManagedChildPolicyError(
            "managed child requires a durable parent execution identity"
        )

    sync_db = getattr(ledger_db, "_db", ledger_db)
    owned_db = None
    if sync_db is None:
        owned_db = SessionDB(get_hermes_home() / "state.db")
        sync_db = owned_db
    if type(sync_db) is not SessionDB:
        raise TypeError("ledger_db must resolve to an exact SessionDB")
    coordinator = ManagedChildCoordinator(
        CoreExecutionRepository(sync_db), process_epoch=_PROCESS_EPOCH
    )
    agent = (agent_factory or _default_agent_factory)(**kwargs)
    return _ManagedChildAgent(
        agent,
        coordinator,
        parent_agent,
        parent_execution_id,
        owner_session_id,
        owner_session_generation,
        child_invocation_id,
        _generation_number(owner_session_generation),
        owned_db=owned_db,
    )


def registered_managed_child_creators() -> tuple[str, ...]:
    return ("creator.delegated_child",)


__all__ = (
    "ManagedChildCoordinator",
    "ManagedChildError",
    "ManagedChildPolicyError",
    "ManagedChildRun",
    "create_managed_child_agent",
    "registered_managed_child_creators",
)
