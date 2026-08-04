"""Durable Core adapter for detached jobs and preview sandboxes."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
from types import MappingProxyType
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
    canonical_json_bytes,
    sha256_bytes,
)
from hermes_cli.shared_completion import CompletionEnvelope, SharedCompletionManager
from hermes_constants import get_hermes_home
from hermes_state import SessionDB

from .completion import CoreCompletionBridge
from .models import (
    CommandKind,
    CoreCommand,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)
from .repository import CoreExecutionRepository


CONTRACT_DIGEST = "a7601130ef348b09c29fa42f78edbf8ea99bf28b843cf2d52a1d748c590482b7"
REGISTRY_DIGEST = "4c8a34cb98d66c9e6e1ec8d5d3fd09a4bd9a74819b6bf878c5f8d1aedf74bb34"
RUNTIME_DOMAIN = RuntimeDomainId("local-detached-v1")
_PROCESS_EPOCH = (uuid.uuid4().int % 2_000_000_000) + 1
_LEDGER_UNSET = object()


class DetachedJobError(RuntimeError):
    """Base class for detached job adapter failures."""


class DetachedJobPolicyError(DetachedJobError):
    """A creator or parent-authority request is outside the reviewed policy."""


class DuplicateDetachedJob(DetachedJobError):
    """A logical detached job identity was already admitted."""


_CREATORS: Mapping[str, ExecutionClass] = MappingProxyType(
    {
        "creator.cli_background": ExecutionClass.DETACHED_JOB,
        "creator.cron": ExecutionClass.DETACHED_JOB,
        "creator.gateway_background": ExecutionClass.DETACHED_JOB,
        "creator.preview_restart": ExecutionClass.PREVIEW_SANDBOX,
        "creator.tui_background": ExecutionClass.DETACHED_JOB,
    }
)


@dataclass(frozen=True, slots=True)
class DetachedJobRun:
    creator_alias: str
    job_id: str
    execution_id: ExecutionId
    fence: ExecutionFence


def _digest_id(prefix: str, alias: str, job_id: str) -> str:
    digest = hashlib.sha256(f"{alias}\0{job_id}".encode("utf-8")).hexdigest()[:24]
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


class DetachedJobCoordinator:
    """Core-owned durable lifecycle for registered detached creators."""

    def __init__(
        self,
        repository: CoreExecutionRepository,
        manager: SharedCompletionManager,
        *,
        process_epoch: int,
    ) -> None:
        if type(repository) is not CoreExecutionRepository:
            raise TypeError("repository must be an exact CoreExecutionRepository")
        if type(manager) is not SharedCompletionManager:
            raise TypeError("manager must be an exact SharedCompletionManager")
        self._repository = repository
        self._manager = manager
        self._process_epoch = RuntimeEpoch(process_epoch)

    def admit(
        self,
        creator_alias: str,
        job_id: str,
        payload: bytes,
        *,
        parent_thread_key: str | None = None,
        parent_execution_id: str | None = None,
    ) -> DetachedJobRun:
        execution_class = _CREATORS.get(creator_alias)
        if execution_class is None:
            raise DetachedJobPolicyError(f"unknown detached creator: {creator_alias}")
        if parent_thread_key or parent_execution_id:
            raise DetachedJobPolicyError(
                "detached jobs cannot adopt or write a parent transcript identity"
            )
        if type(job_id) is not str or not job_id.strip() or job_id != job_id.strip():
            raise DetachedJobPolicyError("job_id must be a normalized non-empty string")
        if type(payload) is not bytes:
            raise TypeError("payload must be exact bytes")

        execution_id = ExecutionId(_digest_id("detached", creator_alias, job_id))
        if self._repository.query(execution_id) is not None:
            raise DuplicateDetachedJob(str(execution_id))
        attempt_id = ExecutionAttemptId(_digest_id("attempt", creator_alias, job_id))
        fence = ExecutionFence(
            attempt_id,
            self._process_epoch,
            OwnerGeneration(1),
            AgentGeneration(1),
        )
        domain = None if execution_class is ExecutionClass.PREVIEW_SANDBOX else RUNTIME_DOMAIN
        envelope = ExecutionAdmissionEnvelope(
            schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION,
            execution_class=execution_class,
            runtime_domain_id=domain,
            execution_id=execution_id,
            request_id=RequestId(_digest_id("request", creator_alias, job_id)),
            thread_key=None,
            parent_execution_id=None,
            child_invocation_id=None,
            execution_fence=fence,
            execution_profile_revision=ExecutionProfileRevision(
                f"profile-{creator_alias.replace('.', '-')}", 1, REGISTRY_DIGEST
            ),
            resource_binding_revision=ResourceBindingRevision(
                "local-detached-resources", 1, CONTRACT_DIGEST
            ),
            capability_manifest_revision=CapabilityManifestRevision(
                "local-detached-capabilities", 1, CONTRACT_DIGEST
            ),
            credential_grant_revision=CredentialGrantRevision(
                CredentialGrantId("local-detached-credential-grant"),
                1,
                CONTRACT_DIGEST,
            ),
            payload_fingerprint=sha256_bytes(payload),
        )
        admit = _command(
            execution_id,
            _digest_id("admit", creator_alias, job_id),
            CommandKind.ADMIT,
            b"admit\0" + payload,
        )
        queue = _command(
            execution_id,
            _digest_id("queue", creator_alias, job_id),
            CommandKind.QUEUE,
            b"queue\0" + payload,
        )
        self._repository.admit_queued_attempt(
            envelope,
            admit,
            queue,
            responsibility_profile="detached_job",
            seam=creator_alias,
            lane="agent_io",
            worker_id=f"process-{self._process_epoch.value}",
        )
        return DetachedJobRun(creator_alias, job_id, execution_id, fence)

    def complete(
        self, run: DetachedJobRun, result: Mapping[str, object]
    ) -> CompletionEnvelope:
        if type(run) is not DetachedJobRun:
            raise TypeError("run must be an exact DetachedJobRun")
        if not isinstance(result, Mapping):
            raise TypeError("result must be a mapping")
        failed = bool(result.get("failed") or result.get("partial"))
        state = TerminalState.FAILED if failed else TerminalState.COMPLETED
        kind = WorkerObservationKind.FAILED if failed else WorkerObservationKind.COMPLETED
        summary = str(result.get("final_response") or result.get("error") or "").strip()
        if not summary:
            summary = "detached job failed" if failed else "detached job completed"
        outcome = TerminalOutcome(state, summary[:16_000])
        self._repository.apply_observation(
            WorkerObservation(
                observation_id=RequestId(f"terminal-{run.execution_id}"),
                execution_id=run.execution_id,
                fence=run.fence,
                kind=kind,
                outcome=outcome,
            )
        )
        completion = CoreCompletionBridge(self._repository, self._manager).publish(
            run.execution_id
        )
        if completion is None:
            raise DetachedJobError("durable terminal completion was not published")
        return completion

    def fail(self, run: DetachedJobRun, error: BaseException) -> CompletionEnvelope:
        return self.complete(
            run,
            {"failed": True, "error": f"{type(error).__name__}: {error}"},
        )

    def reconcile_process_loss(self, lost_process_epoch: int) -> list[ExecutionId]:
        lost_epoch = RuntimeEpoch(lost_process_epoch)
        if lost_epoch == self._process_epoch:
            raise DetachedJobPolicyError("cannot reconcile the current process as lost")
        recovered: list[ExecutionId] = []
        for projection in self._repository.list_nonterminal_by_class(
            ExecutionClass.DETACHED_JOB, limit=1000
        ):
            if projection.envelope.execution_fence.runtime_epoch != lost_epoch:
                continue
            run = DetachedJobRun(
                "recovered",
                str(projection.envelope.request_id),
                projection.envelope.execution_id,
                projection.envelope.execution_fence,
            )
            self.complete(
                run,
                {
                    "failed": True,
                    "error": "detached job process lost before terminal commit",
                },
            )
            recovered.append(projection.envelope.execution_id)
        CoreCompletionBridge(self._repository, self._manager).reconcile_startup()
        return recovered


class _DetachedAgent:
    def __init__(
        self,
        agent: object,
        coordinator: DetachedJobCoordinator,
        creator_alias: str,
        job_id: str,
        *,
        owned_db: SessionDB | None,
    ) -> None:
        object.__setattr__(self, "_agent", agent)
        object.__setattr__(self, "_coordinator", coordinator)
        object.__setattr__(self, "_creator_alias", creator_alias)
        object.__setattr__(self, "_job_id", job_id)
        object.__setattr__(self, "_owned_db", owned_db)

    def __getattr__(self, name: str) -> Any:
        return getattr(object.__getattribute__(self, "_agent"), name)

    def __setattr__(self, name: str, value: object) -> None:
        setattr(object.__getattribute__(self, "_agent"), name, value)

    def run_conversation(self, *args: object, **kwargs: object) -> object:
        payload = canonical_json_bytes(
            (
                ("creator_alias", object.__getattribute__(self, "_creator_alias")),
                ("job_id", object.__getattribute__(self, "_job_id")),
                (
                    "user_message",
                    str(kwargs.get("user_message") or (args[0] if args else "")),
                ),
            )
        )
        coordinator = object.__getattribute__(self, "_coordinator")
        run = coordinator.admit(
            object.__getattribute__(self, "_creator_alias"),
            object.__getattribute__(self, "_job_id"),
            payload,
        )
        try:
            result = object.__getattribute__(self, "_agent").run_conversation(
                *args, **kwargs
            )
        except BaseException as exc:
            coordinator.fail(run, exc)
            raise
        result_mapping = result if isinstance(result, Mapping) else {"final_response": str(result)}
        completion = coordinator.complete(run, result_mapping)
        object.__setattr__(self, "completion_event_id", completion.completion_event_id)
        return result

    def close(self) -> None:
        agent = object.__getattribute__(self, "_agent")
        close = getattr(agent, "close", None)
        if callable(close):
            close()
        owned = object.__getattribute__(self, "_owned_db")
        if owned is not None:
            owned.close()
            object.__setattr__(self, "_owned_db", None)


def _default_agent_factory(**kwargs: object) -> object:
    from run_agent import AIAgent

    return AIAgent(**kwargs)


def create_detached_job_agent(
    creator_alias: str,
    *,
    job_id: str,
    ledger_db: SessionDB | None | object = _LEDGER_UNSET,
    agent_factory: Callable[..., object] | None = None,
    **kwargs: object,
) -> object:
    if creator_alias not in _CREATORS:
        raise DetachedJobPolicyError(f"unknown detached creator: {creator_alias}")
    session_id = kwargs.get("session_id")
    if session_id is not None and str(session_id) != job_id:
        raise DetachedJobPolicyError("detached session_id must equal its job_id")
    if kwargs.get("parent_session_id"):
        raise DetachedJobPolicyError("detached creator cannot adopt parent_session_id")

    supplied_db = kwargs.get("session_db") if ledger_db is _LEDGER_UNSET else ledger_db
    sync_db = getattr(supplied_db, "_db", supplied_db)
    owned_db = None
    if sync_db is None:
        owned_db = SessionDB(get_hermes_home() / "state.db")
        sync_db = owned_db
    if type(sync_db) is not SessionDB:
        raise TypeError("ledger_db must resolve to an exact SessionDB")
    repository = CoreExecutionRepository(sync_db)
    manager = SharedCompletionManager(sync_db)
    coordinator = DetachedJobCoordinator(
        repository, manager, process_epoch=_PROCESS_EPOCH
    )
    # Process-loss reconciliation is intentionally explicit.  A creator may run
    # in more than one healthy process, so construction alone is not evidence
    # that work admitted by another process has been lost.
    agent = (agent_factory or _default_agent_factory)(**kwargs)
    return _DetachedAgent(
        agent,
        coordinator,
        creator_alias,
        job_id,
        owned_db=owned_db,
    )


def registered_detached_creators() -> Mapping[str, ExecutionClass]:
    return _CREATORS


__all__ = (
    "DetachedJobCoordinator",
    "DetachedJobError",
    "DetachedJobPolicyError",
    "DetachedJobRun",
    "DuplicateDetachedJob",
    "create_detached_job_agent",
    "registered_detached_creators",
)
