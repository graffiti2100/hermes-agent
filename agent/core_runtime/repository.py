"""Typed, fail-closed facade over the durable Core execution ledger."""

from __future__ import annotations

from dataclasses import dataclass
import json
import math
from pathlib import Path
import sqlite3
import time
from typing import Any

from agent.core_contracts import (
    AgentGeneration,
    CapabilityManifestRevision,
    ChildInvocationId,
    CommandKey,
    ContractConflict,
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
from hermes_state import SessionDB

from .models import (
    CancelPhase,
    CommandKind,
    CommandReceipt,
    CoreCommand,
    ExecutionPhase,
    ExecutionProjection,
    ExecutionState,
    ObservationReceipt,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
)
from .reducer import (
    IllegalTransition,
    StaleObservation,
    admit_execution,
    apply_command,
    apply_observation,
    project_execution,
)


class RepositoryError(RuntimeError):
    """Base class for fail-closed Core repository failures."""


class RepositoryConflict(RepositoryError):
    """A stable identity was reused with conflicting immutable content."""


class RepositoryNotFound(RepositoryError):
    """The requested execution does not exist."""


class StaleAttemptFence(RepositoryError):
    """A worker observation does not match the active durable attempt fence."""


class TerminalImmutable(RepositoryError):
    """A terminal execution cannot be mutated."""


class RepositoryInjectedFailure(RepositoryError):
    """A test-only failure was injected inside the transaction."""


@dataclass(frozen=True, slots=True)
class ReadOnlyOpenResult:
    status: str
    repository: CoreExecutionRepository | None = None
    detail: str | None = None


@dataclass(frozen=True, slots=True)
class DurableAttempt:
    execution_attempt_id: ExecutionAttemptId
    execution_id: ExecutionId
    attempt_ordinal: int
    fence: ExecutionFence
    lane: str
    worker_id: str
    phase: str
    active: bool


class ApprovalConflict(RepositoryConflict):
    """Approval identity, revision, state, or response bytes conflict."""


@dataclass(frozen=True, slots=True)
class DurableApproval:
    approval_id: str
    execution_id: ExecutionId
    execution_attempt_id: ExecutionAttemptId
    owner_generation: int
    agent_generation: int
    approval_revision: int
    execution_revision: int
    state: str
    choices: tuple[str, ...]
    public_detail: str
    resolved_choice: str | None = None
    response_command_key: CommandKey | None = None


@dataclass(frozen=True, slots=True)
class DurableApprovalCommand:
    approval: DurableApproval
    request_fingerprint: str
    adoption_generation: int
    accepted_at: float
    exact_duplicate: bool


@dataclass(frozen=True, slots=True)
class ApprovalVersion:
    runtime_domain_id: RuntimeDomainId
    approval_set_revision: int
    approval_id: str
    approval_revision: int
    execution_id: ExecutionId
    state: str
    choices: tuple[str, ...]
    public_detail: str
    resolved_choice: str | None
    reason: str | None


@dataclass(frozen=True, slots=True)
class AtomicProjectionPage:
    """One execution projection and event slice from one SQLite read snapshot."""

    projection: ExecutionProjection
    created_at: float
    updated_at: float
    terminal_at: float | None
    registered_executor_id: str
    execution_revision: int
    read_watermark: int
    latest_important_event_sequence: int
    events: tuple[dict[str, Any], ...]
    has_more: bool

    def __post_init__(self) -> None:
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
        identifier = self.registered_executor_id
        if (
            type(identifier) is not str
            or not identifier
            or len(identifier) > 64
            or not identifier[0].islower()
            or any(
                character not in "abcdefghijklmnopqrstuvwxyz0123456789_.-"
                for character in identifier
            )
        ):
            raise ValueError("registered_executor_id is invalid")
        if (self.projection.terminal_state is None) != (self.terminal_at is None):
            raise ValueError("terminal_at must match terminal projection state")


def _json_text(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _metadata(value: Any) -> tuple[tuple[str, str], ...]:
    return tuple((str(item[0]), str(item[1])) for item in value or ())


def _wrapped_value(value: Any) -> Any:
    """Unwrap canonical scalar dataclasses such as RuntimeEpoch."""
    if isinstance(value, dict) and set(value) == {"value"}:
        return value["value"]
    return value


def _decode_envelope(text: str) -> ExecutionAdmissionEnvelope:
    value = json.loads(text)
    fence = value["execution_fence"]
    profile = value["execution_profile_revision"]
    resources = value["resource_binding_revision"]
    capabilities = value["capability_manifest_revision"]
    credentials = value["credential_grant_revision"]
    runtime_domain = value.get("runtime_domain_id")
    thread_key = value.get("thread_key")
    parent = value.get("parent_execution_id")
    child = value.get("child_invocation_id")
    return ExecutionAdmissionEnvelope(
        schema_version=value.get("schema_version", EXECUTION_ENVELOPE_SCHEMA_VERSION),
        execution_class=ExecutionClass(value["execution_class"]),
        runtime_domain_id=None if runtime_domain is None else RuntimeDomainId(runtime_domain),
        execution_id=ExecutionId(value["execution_id"]),
        request_id=RequestId(value["request_id"]),
        thread_key=None if thread_key is None else ThreadKey(thread_key),
        parent_execution_id=None if parent is None else ExecutionId(parent),
        child_invocation_id=None if child is None else ChildInvocationId(child),
        execution_fence=ExecutionFence(
            ExecutionAttemptId(_wrapped_value(fence["execution_attempt_id"])),
            RuntimeEpoch(_wrapped_value(fence["runtime_epoch"])),
            OwnerGeneration(_wrapped_value(fence["owner_generation"])),
            AgentGeneration(_wrapped_value(fence["agent_generation"])),
        ),
        execution_profile_revision=ExecutionProfileRevision(
            profile["profile_id"],
            profile["revision"],
            profile["digest"],
            _metadata(profile.get("metadata")),
        ),
        resource_binding_revision=ResourceBindingRevision(
            resources["resource_binding_id"],
            resources["revision"],
            resources["digest"],
            _metadata(resources.get("metadata")),
        ),
        capability_manifest_revision=CapabilityManifestRevision(
            capabilities["capability_manifest_id"],
            capabilities["revision"],
            capabilities["digest"],
            _metadata(capabilities.get("metadata")),
        ),
        credential_grant_revision=CredentialGrantRevision(
            CredentialGrantId(credentials["credential_grant_id"]),
            credentials["revision"],
            credentials["digest"],
            _metadata(credentials.get("metadata")),
        ),
        payload_fingerprint=value["payload_fingerprint"],
    )


def _outcome_to_value(outcome: TerminalOutcome | None) -> dict[str, Any] | None:
    if outcome is None:
        return None
    return {
        "terminal_state": outcome.terminal_state.value,
        "summary": outcome.summary,
        "verification": list(outcome.verification),
        "blockers": list(outcome.blockers),
        "limitations": list(outcome.limitations),
        "decisions": list(outcome.decisions),
        "artifact_handles": list(outcome.artifact_handles),
        "result_message_id": outcome.result_message_id,
        "result_sha256": outcome.result_sha256,
        "result_utf8_bytes": outcome.result_utf8_bytes,
    }


def _decode_outcome(text: str | None) -> TerminalOutcome | None:
    if text is None:
        return None
    value = json.loads(text)
    return TerminalOutcome(
        terminal_state=TerminalState(value["terminal_state"]),
        summary=value["summary"],
        verification=tuple(value.get("verification", ())),
        blockers=tuple(value.get("blockers", ())),
        limitations=tuple(value.get("limitations", ())),
        decisions=tuple(value.get("decisions", ())),
        artifact_handles=tuple(value.get("artifact_handles", ())),
        result_message_id=value.get("result_message_id"),
        result_sha256=value.get("result_sha256"),
        result_utf8_bytes=value.get("result_utf8_bytes"),
    )


def _command_key_text(command: CoreCommand) -> str:
    return canonical_json_bytes(command.command_key).decode("utf-8")


class CoreExecutionRepository:
    """Typed repository API; callers never issue Core ledger SQL directly."""

    _MAX_CAS_RETRIES = 8

    def __init__(self, db: SessionDB):
        if type(db) is not SessionDB:
            raise TypeError("db must be an exact SessionDB")
        self._db = db

    @classmethod
    def open_read_only(cls, db_path: Path | str) -> ReadOnlyOpenResult:
        path = Path(db_path)
        if not path.exists():
            return ReadOnlyOpenResult("unavailable", detail="database does not exist")
        try:
            db = SessionDB(db_path=path, read_only=True)
            table = db._conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='core_executions'"
            ).fetchone()
            if table is None:
                db.close()
                return ReadOnlyOpenResult("schema_missing")
            return ReadOnlyOpenResult("ok", cls(db))
        except sqlite3.OperationalError as exc:
            message = str(exc).lower()
            status = "locked" if "locked" in message or "busy" in message else "unavailable"
            return ReadOnlyOpenResult(status, detail=str(exc))
        except sqlite3.DatabaseError as exc:
            return ReadOnlyOpenResult("corrupt", detail=str(exc))
        except OSError as exc:
            return ReadOnlyOpenResult("unavailable", detail=str(exc))

    def close(self) -> None:
        self._db.close()

    @staticmethod
    def _command_row(command: CoreCommand, now: float) -> dict[str, Any]:
        return {
            "command_key": _command_key_text(command),
            "runtime_domain_id": str(command.command_key.runtime_domain_id),
            "request_id": str(command.command_key.request_id),
            "execution_id": str(command.execution_id),
            "command_kind": command.kind.value,
            "request_fingerprint": command.request_fingerprint,
            "disposition": "applied",
            "result_json": "{}",
            "created_at": now,
            "applied_at": now,
        }

    @staticmethod
    def _event_row(
        execution_id: ExecutionId,
        *,
        event_id: str,
        event_kind: str,
        payload: dict[str, Any],
        payload_fingerprint: str,
        attempt_id: str | None,
        now: float,
    ) -> dict[str, Any]:
        return {
            "execution_id": str(execution_id),
            "event_id": event_id,
            "event_kind": event_kind,
            "execution_attempt_id": attempt_id,
            "payload_json": _json_text(payload),
            "payload_fingerprint": payload_fingerprint,
            "important": 1,
            "created_at": now,
        }

    def admit(
        self,
        envelope: ExecutionAdmissionEnvelope,
        command: CoreCommand,
        *,
        responsibility_profile: str = "default",
        seam: str = "unspecified",
    ) -> ExecutionProjection:
        state = admit_execution(envelope, command)
        now = time.time()
        envelope_json = canonical_json_bytes(envelope).decode("utf-8")
        envelope_fingerprint = sha256_bytes(envelope_json.encode("utf-8"))
        execution = {
            "execution_id": str(envelope.execution_id),
            "execution_class": envelope.execution_class.value,
            "runtime_domain_id": None
            if envelope.runtime_domain_id is None
            else str(envelope.runtime_domain_id),
            "thread_key": None if envelope.thread_key is None else str(envelope.thread_key),
            "parent_execution_id": None
            if envelope.parent_execution_id is None
            else str(envelope.parent_execution_id),
            "child_invocation_id": None
            if envelope.child_invocation_id is None
            else str(envelope.child_invocation_id),
            "admission_envelope_json": envelope_json,
            "admission_fingerprint": envelope_fingerprint,
            "responsibility_profile": responsibility_profile,
            "seam": seam,
            "execution_phase": state.execution_phase.value,
            "cancel_phase": state.cancel_phase.value,
            "terminal_state": None,
            "terminal_revision": 0,
            "outcome_reference_json": None,
            "outcome_fingerprint": None,
            "created_at": now,
            "updated_at": now,
            "terminal_at": None,
        }
        event = self._event_row(
            envelope.execution_id,
            event_id=f"command:{command.fingerprint()}",
            event_kind="command:admit",
            payload={"command_key": _command_key_text(command)},
            payload_fingerprint=command.fingerprint(),
            attempt_id=None,
            now=now,
        )
        result = self._db.core_admit_execution(
            execution, self._command_row(command, now), event
        )
        if result["status"] == "conflict":
            raise RepositoryConflict("execution admission conflicts with durable truth")
        return self._projection_from_row(result["row"])

    def admit_queued_attempt(
        self,
        envelope: ExecutionAdmissionEnvelope,
        admit_command: CoreCommand,
        queue_command: CoreCommand,
        *,
        responsibility_profile: str = "default",
        seam: str = "unspecified",
        lane: str,
        worker_id: str,
        inject_failure_at: str | None = None,
    ) -> tuple[ExecutionProjection, DurableAttempt]:
        """Atomically persist admission, queueing, and the initial attempt."""

        if admit_command.kind is not CommandKind.ADMIT:
            raise ValueError("admit_command must be an admit command")
        if queue_command.kind is not CommandKind.QUEUE:
            raise ValueError("queue_command must be a queue command")
        if (
            admit_command.execution_id != envelope.execution_id
            or queue_command.execution_id != envelope.execution_id
        ):
            raise ValueError("atomic admission commands must target the envelope execution")
        allowed_failures = {
            None,
            "after_execution",
            "after_admit_command",
            "after_queue_command",
            "after_attempt",
        }
        if inject_failure_at not in allowed_failures:
            raise ValueError("unknown atomic admission failure boundary")

        admitted_state = admit_execution(envelope, admit_command)
        queued_state = apply_command(admitted_state, queue_command)
        now = time.time()
        envelope_json = canonical_json_bytes(envelope).decode("utf-8")
        envelope_fingerprint = sha256_bytes(envelope_json.encode("utf-8"))
        attempt_id = str(envelope.execution_fence.execution_attempt_id)
        outcome_value = _outcome_to_value(queued_state.outcome)
        outcome_json = None if outcome_value is None else _json_text(outcome_value)
        execution = {
            "execution_id": str(envelope.execution_id),
            "execution_class": envelope.execution_class.value,
            "runtime_domain_id": None
            if envelope.runtime_domain_id is None
            else str(envelope.runtime_domain_id),
            "thread_key": None if envelope.thread_key is None else str(envelope.thread_key),
            "parent_execution_id": None
            if envelope.parent_execution_id is None
            else str(envelope.parent_execution_id),
            "child_invocation_id": None
            if envelope.child_invocation_id is None
            else str(envelope.child_invocation_id),
            "admission_envelope_json": envelope_json,
            "admission_fingerprint": envelope_fingerprint,
            "responsibility_profile": responsibility_profile,
            "seam": seam,
            "execution_phase": queued_state.execution_phase.value,
            "cancel_phase": queued_state.cancel_phase.value,
            "terminal_state": None,
            "current_attempt_id": attempt_id,
            "next_attempt_ordinal": 2,
            "next_event_sequence": 4,
            "state_revision": 3,
            "terminal_revision": queued_state.terminal_revision,
            "outcome_reference_json": outcome_json,
            "outcome_fingerprint": None
            if outcome_json is None
            else sha256_bytes(outcome_json.encode("utf-8")),
            "created_at": now,
            "updated_at": now,
            "terminal_at": None,
        }
        admit_event = self._event_row(
            envelope.execution_id,
            event_id=f"command:{admit_command.fingerprint()}",
            event_kind="command:admit",
            payload={"command_key": _command_key_text(admit_command)},
            payload_fingerprint=admit_command.fingerprint(),
            attempt_id=None,
            now=now,
        )
        queue_event = self._event_row(
            envelope.execution_id,
            event_id=f"command:{queue_command.fingerprint()}",
            event_kind="command:queue",
            payload={"command_key": _command_key_text(queue_command)},
            payload_fingerprint=queue_command.fingerprint(),
            attempt_id=None,
            now=now,
        )
        fence = envelope.execution_fence
        fence_fingerprint = sha256_bytes(canonical_json_bytes(fence))
        attempt = {
            "execution_attempt_id": attempt_id,
            "execution_id": str(envelope.execution_id),
            "runtime_epoch": fence.runtime_epoch.value,
            "owner_generation": fence.owner_generation.value,
            "agent_generation": fence.agent_generation.value,
            "lane": lane,
            "worker_id": worker_id,
            "phase": "allocated",
            "created_at": now,
        }
        attempt_event = self._event_row(
            envelope.execution_id,
            event_id=f"attempt:{envelope.execution_id}:{fence.execution_attempt_id}",
            event_kind="attempt:allocated",
            payload={"execution_attempt_id": attempt_id},
            payload_fingerprint=fence_fingerprint,
            attempt_id=attempt_id,
            now=now,
        )
        try:
            result = self._db.core_admit_queued_attempt(
                execution,
                self._command_row(admit_command, now),
                admit_event,
                self._command_row(queue_command, now),
                queue_event,
                attempt,
                attempt_event,
                inject_failure_at=inject_failure_at,
            )
        except RuntimeError as exc:
            if str(exc) == "injected Core atomic admission failure":
                raise RepositoryInjectedFailure(str(exc)) from exc
            raise
        if result["status"] == "conflict":
            raise RepositoryConflict("atomic admission conflicts with durable truth")
        row = result["attempt"]
        if row is None:
            raise RepositoryConflict("atomic admission has no durable attempt")
        durable_fence = ExecutionFence(
            ExecutionAttemptId(row["execution_attempt_id"]),
            RuntimeEpoch(row["runtime_epoch"]),
            OwnerGeneration(row["owner_generation"]),
            AgentGeneration(row["agent_generation"]),
        )
        durable_attempt = DurableAttempt(
            execution_attempt_id=durable_fence.execution_attempt_id,
            execution_id=ExecutionId(row["execution_id"]),
            attempt_ordinal=row["attempt_ordinal"],
            fence=durable_fence,
            lane=row["lane"],
            worker_id=row["worker_id"],
            phase=row["phase"],
            active=bool(row["active"]),
        )
        return self._projection_from_row(result["row"]), durable_attempt

    def _state_from_row(
        self,
        row: dict[str, Any],
        *,
        commands: list[dict[str, Any]] | None = None,
        events: list[dict[str, Any]] | None = None,
    ) -> ExecutionState:
        if commands is None:
            commands = self._db.core_list_commands(row["execution_id"])
        command_receipts = tuple(
            CommandReceipt(
                command_key=CommandKey(
                    RuntimeDomainId(item["runtime_domain_id"]),
                    RequestId(item["request_id"]),
                ),
                kind=CommandKind(item["command_kind"]),
                request_fingerprint=item["request_fingerprint"],
            )
            for item in commands
        )
        observations: list[ObservationReceipt] = []
        if events is None:
            events = self._db.core_list_events(row["execution_id"])
        for event in events:
            if not event["event_kind"].startswith("observation:"):
                continue
            payload = json.loads(event["payload_json"])
            observations.append(
                ObservationReceipt(
                    observation_id=RequestId(payload["observation_id"]),
                    observation_fingerprint=event["payload_fingerprint"],
                )
            )
        terminal_state = (
            None if row["terminal_state"] is None else TerminalState(row["terminal_state"])
        )
        return ExecutionState(
            envelope=_decode_envelope(row["admission_envelope_json"]),
            execution_phase=ExecutionPhase(row["execution_phase"]),
            cancel_phase=CancelPhase(row["cancel_phase"]),
            terminal_state=terminal_state,
            terminal_revision=row["terminal_revision"],
            outcome=_decode_outcome(row["outcome_reference_json"]),
            command_receipts=command_receipts,
            observation_receipts=tuple(observations),
        )

    def _projection_from_row(self, row: dict[str, Any]) -> ExecutionProjection:
        state = self._state_from_row(row)
        return project_execution(
            state, latest_event_sequence=max(0, row["next_event_sequence"] - 1)
        )

    def query(self, execution_id: ExecutionId) -> ExecutionProjection | None:
        row = self._db.core_get_execution(str(execution_id))
        return None if row is None else self._projection_from_row(row)

    def execution_result(self, execution_id: ExecutionId) -> dict[str, object]:
        """Resolve a completed execution to its exact durable assistant row."""
        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        row = self._db.core_get_execution(str(execution_id))
        if row is None:
            raise RepositoryNotFound(str(execution_id))
        projection = self._projection_from_row(row)
        outcome = projection.outcome
        session_id = row.get("thread_key")
        if (
            projection.terminal_state is not TerminalState.COMPLETED
            or outcome is None
            or session_id is None
            or outcome.result_message_id is None
            or outcome.result_sha256 is None
            or outcome.result_utf8_bytes is None
        ):
            raise RepositoryNotFound("execution has no canonical result reference")
        message = self._db.get_message_by_id(
            str(session_id),
            outcome.result_message_id,
            include_inactive=True,
        )
        if message is None or message.get("role") != "assistant":
            raise RepositoryConflict("canonical result message is unavailable")
        content = message.get("content")
        if not isinstance(content, str):
            raise RepositoryConflict("canonical result content is not text")
        encoded = content.encode("utf-8")
        if (
            len(encoded) != outcome.result_utf8_bytes
            or sha256_bytes(encoded) != outcome.result_sha256
        ):
            raise RepositoryConflict("canonical result integrity check failed")
        return {
            "execution_id": str(execution_id),
            "session_id": str(session_id),
            "message_id": outcome.result_message_id,
            "sha256": outcome.result_sha256,
            "utf8_bytes": outcome.result_utf8_bytes,
            "content": content,
        }

    def execution_seam(self, execution_id: ExecutionId) -> str:
        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        row = self._db.core_get_execution(str(execution_id))
        if row is None:
            raise RepositoryNotFound(str(execution_id))
        return str(row.get("seam") or "unspecified")

    def events(
        self, execution_id: ExecutionId, *, since_sequence: int = 0, limit: int = 1000
    ) -> list[dict[str, Any]]:
        return self._db.core_list_events(
            str(execution_id), since_sequence=since_sequence, limit=limit
        )

    def execution_watermark(self, execution_id: ExecutionId) -> int | None:
        """Return the current durable event watermark without reading page data."""

        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        row = self._db.core_get_execution(str(execution_id))
        if row is None:
            return None
        return max(0, int(row["next_event_sequence"]) - 1)

    def execution_state_revision(self, execution_id: ExecutionId) -> int | None:
        """Return lifecycle CAS revision, excluding non-important projection events."""

        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        row = self._db.core_get_execution(str(execution_id))
        return None if row is None else int(row["state_revision"])

    def append_projection_event(
        self,
        execution_id: ExecutionId,
        fence: ExecutionFence,
        *,
        event_id: str,
        event_kind: str,
        public_data: dict[str, Any],
        max_events: int = 2048,
        max_bytes: int = 1_048_576,
    ) -> str:
        """Append a bounded, attempt-fenced UI event without changing lifecycle state."""

        allowed = {
            "projection.text_delta",
            "projection.tool_started",
            "projection.tool_completed",
            "projection.tool_failed",
        }
        if type(execution_id) is not ExecutionId or type(fence) is not ExecutionFence:
            raise TypeError("execution_id and fence must be exact Core identities")
        if event_kind not in allowed:
            raise ValueError("unsupported projection event kind")
        payload_json = _json_text(public_data)
        if len(payload_json.encode("utf-8")) > 8192:
            raise ValueError("projection payload exceeds per-event bound")
        now = time.time()
        result = self._db.core_append_projection_event(
            str(execution_id),
            execution_attempt_id=str(fence.execution_attempt_id),
            event={
                "event_id": event_id,
                "event_kind": event_kind,
                "payload_json": payload_json,
                "payload_fingerprint": sha256_bytes(payload_json.encode("utf-8")),
                "created_at": now,
            },
            max_events=max_events,
            max_bytes=max_bytes,
        )
        status = str(result["status"])
        if status == "not_found":
            raise RepositoryNotFound(str(execution_id))
        if status == "stale_attempt":
            raise StaleAttemptFence("projection event attempt is stale")
        if status == "conflict":
            raise RepositoryConflict("projection event identity conflicts with durable truth")
        return status

    def read_projection_page(
        self,
        execution_id: ExecutionId,
        *,
        after_sequence: int,
        event_kinds: tuple[str, ...],
        limit: int,
    ) -> AtomicProjectionPage | None:
        """Return snapshot and filtered events from one durable read watermark."""

        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        if type(after_sequence) is not int or after_sequence < 0:
            raise ValueError("after_sequence must be a non-negative integer")
        if (
            type(event_kinds) is not tuple
            or not event_kinds
            or not all(type(item) is str and item for item in event_kinds)
            or len(set(event_kinds)) != len(event_kinds)
        ):
            raise ValueError("event_kinds must be a non-empty unique tuple of strings")
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        captured = self._db.core_read_execution_page(
            str(execution_id),
            after_sequence=after_sequence,
            event_kinds=event_kinds,
            limit=limit,
        )
        if captured is None:
            return None
        row = captured["execution"]
        projection = project_execution(
            self._state_from_row(
                row,
                commands=captured["commands"],
                events=captured["observation_events"],
            ),
            latest_event_sequence=captured["read_watermark"],
        )
        event_rows = captured["events"]
        return AtomicProjectionPage(
            projection=projection,
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
            terminal_at=(
                None if row["terminal_at"] is None else float(row["terminal_at"])
            ),
            registered_executor_id=str(row["seam"]),
            execution_revision=int(row["state_revision"]),
            read_watermark=captured["read_watermark"],
            latest_important_event_sequence=captured[
                "latest_important_event_sequence"
            ],
            events=tuple(event_rows[:limit]),
            has_more=len(event_rows) > limit,
        )

    @staticmethod
    def _approval_from_row(row, *, command_key: CommandKey | None = None) -> DurableApproval:
        return DurableApproval(
            approval_id=row["approval_id"],
            execution_id=ExecutionId(row["execution_id"]),
            execution_attempt_id=ExecutionAttemptId(row["execution_attempt_id"]),
            owner_generation=int(row["owner_generation"]),
            agent_generation=int(row["agent_generation"]),
            approval_revision=int(row["approval_revision"]),
            execution_revision=int(row["execution_revision"]),
            state=row["state"],
            choices=tuple(json.loads(row["choices_json"])),
            public_detail=row["public_detail"],
            resolved_choice=row["resolved_choice"],
            response_command_key=command_key,
        )

    @staticmethod
    def _append_approval_version(conn, *, runtime_domain_id: str, approval, reason: str | None):
        conn.execute(
            "INSERT INTO core_approval_set_revisions(runtime_domain_id,approval_set_revision) "
            "VALUES (?,0) ON CONFLICT(runtime_domain_id) DO NOTHING",
            (runtime_domain_id,),
        )
        conn.execute(
            "UPDATE core_approval_set_revisions SET approval_set_revision=approval_set_revision+1 "
            "WHERE runtime_domain_id=?",
            (runtime_domain_id,),
        )
        revision = int(conn.execute(
            "SELECT approval_set_revision FROM core_approval_set_revisions "
            "WHERE runtime_domain_id=?",
            (runtime_domain_id,),
        ).fetchone()[0])
        conn.execute(
            "UPDATE core_adoption_domains SET approval_set_revision=? "
            "WHERE runtime_domain_id=?",
            (revision, runtime_domain_id),
        )
        conn.execute(
            "INSERT INTO core_approval_versions "
            "(runtime_domain_id,approval_set_revision,approval_id,approval_revision,"
            "execution_id,state,choices_json,public_detail,resolved_choice,reason,recorded_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,strftime('%Y-%m-%dT%H:%M:%fZ','now'))",
            (
                runtime_domain_id,
                revision,
                approval["approval_id"],
                approval["approval_revision"],
                approval["execution_id"],
                approval["state"],
                approval["choices_json"],
                approval["public_detail"],
                approval["resolved_choice"],
                reason,
            ),
        )
        return revision

    def create_approval(
        self,
        *,
        execution_id: ExecutionId,
        approval_id: str,
        fence: ExecutionFence,
        choices: tuple[str, ...],
        public_detail: str,
    ) -> DurableApproval:
        if type(execution_id) is not ExecutionId or type(fence) is not ExecutionFence:
            raise TypeError("execution_id and fence must be exact C1 values")
        if type(approval_id) is not str or not approval_id:
            raise ValueError("approval_id must be non-empty")
        if type(choices) is not tuple or not choices or not all(
            type(item) is str and item for item in choices
        ):
            raise ValueError("choices must be a non-empty tuple")
        choices_json = json.dumps(choices, ensure_ascii=False, separators=(",", ":"))
        choices_fingerprint = sha256_bytes(choices_json.encode("utf-8"))

        def write(conn):
            execution = conn.execute(
                "SELECT * FROM core_executions WHERE execution_id=?",
                (str(execution_id),),
            ).fetchone()
            if execution is None:
                raise RepositoryNotFound(str(execution_id))
            if execution["terminal_state"] is not None:
                raise ApprovalConflict("terminal execution cannot create approval")
            attempt = conn.execute(
                "SELECT * FROM core_execution_attempts WHERE execution_id=? AND active=1",
                (str(execution_id),),
            ).fetchone()
            if attempt is None:
                raise StaleAttemptFence("execution has no active attempt")
            if (
                attempt["execution_attempt_id"] != str(fence.execution_attempt_id)
                or attempt["runtime_epoch"] != fence.runtime_epoch.value
                or attempt["owner_generation"] != fence.owner_generation.value
                or attempt["agent_generation"] != fence.agent_generation.value
            ):
                raise StaleAttemptFence("approval fence is stale")
            existing = conn.execute(
                "SELECT * FROM core_approvals WHERE approval_id=?",
                (approval_id,),
            ).fetchone()
            if existing is not None:
                if (
                    existing["execution_id"] != str(execution_id)
                    or existing["execution_attempt_id"] != str(fence.execution_attempt_id)
                    or existing["choices_fingerprint"] != choices_fingerprint
                    or existing["public_detail"] != public_detail
                ):
                    raise ApprovalConflict("approval identity conflicts")
                return self._approval_from_row(existing)
            now = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')"
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO core_approvals "
                "(approval_id,execution_id,execution_attempt_id,owner_generation,agent_generation,"
                "approval_revision,execution_revision,state,choices_json,choices_fingerprint,"
                "public_detail,created_at) VALUES (?,?,?,?,?,1,?,'pending',?,?,?,?)",
                (
                    approval_id,
                    str(execution_id),
                    str(fence.execution_attempt_id),
                    fence.owner_generation.value,
                    fence.agent_generation.value,
                    int(execution["state_revision"]),
                    choices_json,
                    choices_fingerprint,
                    public_detail,
                    now,
                ),
            )
            inserted = conn.execute(
                "SELECT * FROM core_approvals WHERE approval_id=?", (approval_id,)
            ).fetchone()
            self._append_approval_version(
                conn,
                runtime_domain_id=execution["runtime_domain_id"],
                approval=inserted,
                reason="created",
            )
            return self._approval_from_row(inserted)

        return self._db._execute_write(write)

    def respond_approval(
        self,
        *,
        execution_id: ExecutionId,
        approval_id: str,
        approval_revision: int,
        expected_execution_revision: int,
        command_key: CommandKey,
        choice: str,
    ) -> DurableApproval:
        if type(command_key) is not CommandKey:
            raise TypeError("command_key must be an exact CommandKey")
        fingerprint = sha256_bytes(
            canonical_json_bytes(
                (
                    execution_id,
                    approval_id,
                    approval_revision,
                    expected_execution_revision,
                    command_key,
                    choice,
                )
            )
        )
        command_text = canonical_json_bytes(command_key).decode("utf-8")

        def write(conn):
            approval = conn.execute(
                "SELECT * FROM core_approvals WHERE approval_id=? AND execution_id=?",
                (approval_id, str(execution_id)),
            ).fetchone()
            if approval is None:
                raise RepositoryNotFound(approval_id)
            if approval["state"] == "resolved":
                if (
                    approval["response_command_key"] == command_text
                    and approval["response_fingerprint"] == fingerprint
                    and approval["resolved_choice"] == choice
                ):
                    return self._approval_from_row(approval, command_key=command_key)
                raise ApprovalConflict("approval response conflicts")
            execution = conn.execute(
                "SELECT * FROM core_executions WHERE execution_id=?",
                (str(execution_id),),
            ).fetchone()
            if execution is None or execution["terminal_state"] is not None:
                raise ApprovalConflict("terminal or missing execution cannot resolve approval")
            if approval["state"] != "pending":
                raise ApprovalConflict("approval is not pending")
            if approval["approval_revision"] != approval_revision:
                raise ApprovalConflict("approval revision is stale")
            if execution["state_revision"] != expected_execution_revision:
                raise ApprovalConflict("execution revision is stale")
            if choice not in json.loads(approval["choices_json"]):
                raise ApprovalConflict("choice is not allowed")
            now = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')"
            ).fetchone()[0]
            changed = conn.execute(
                "UPDATE core_approvals SET state='resolved', resolved_choice=?, "
                "response_command_key=?, response_fingerprint=?, resolved_at=?, "
                "approval_revision=approval_revision+1 "
                "WHERE approval_id=? AND state='pending' AND approval_revision=?",
                (choice, command_text, fingerprint, now, approval_id, approval_revision),
            ).rowcount
            if changed != 1:
                raise ApprovalConflict("approval response CAS lost")
            resolved = conn.execute(
                "SELECT * FROM core_approvals WHERE approval_id=?", (approval_id,)
            ).fetchone()
            self._append_approval_version(
                conn,
                runtime_domain_id=execution["runtime_domain_id"],
                approval=resolved,
                reason="responded",
            )
            return self._approval_from_row(
                resolved,
                command_key=command_key,
            )

        return self._db._execute_write(write)

    def respond_approval_command(
        self,
        *,
        execution_id: ExecutionId,
        approval_id: str,
        approval_revision: int,
        expected_execution_revision: int,
        command_key: CommandKey,
        choice: str,
        request_fingerprint: str,
        adoption_generation: int,
    ) -> DurableApprovalCommand:
        """Resolve an approval and persist its public receipt in one transaction."""

        if type(command_key) is not CommandKey:
            raise TypeError("command_key must be an exact CommandKey")
        command_text = canonical_json_bytes(command_key).decode("utf-8")

        def write(conn):
            command = conn.execute(
                "SELECT * FROM core_execution_commands WHERE command_key=?",
                (command_text,),
            ).fetchone()
            if command is not None:
                if (
                    command["request_fingerprint"] != request_fingerprint
                    or command["command_kind"] != CommandKind.RESPOND_APPROVAL.value
                ):
                    raise ApprovalConflict("approval command identity conflicts")
                approval = conn.execute(
                    "SELECT * FROM core_approvals WHERE approval_id=? AND execution_id=?",
                    (approval_id, str(execution_id)),
                ).fetchone()
                if approval is None or approval["response_command_key"] != command_text:
                    raise ApprovalConflict("approval command receipt is detached")
                value = json.loads(command["result_json"])
                return DurableApprovalCommand(
                    approval=self._approval_from_row(approval, command_key=command_key),
                    request_fingerprint=request_fingerprint,
                    adoption_generation=int(value["adoption_generation"]),
                    accepted_at=float(command["created_at"]),
                    exact_duplicate=True,
                )

            approval = conn.execute(
                "SELECT * FROM core_approvals WHERE approval_id=? AND execution_id=?",
                (approval_id, str(execution_id)),
            ).fetchone()
            execution = conn.execute(
                "SELECT * FROM core_executions WHERE execution_id=?",
                (str(execution_id),),
            ).fetchone()
            if approval is None or execution is None:
                raise RepositoryNotFound(approval_id)
            if execution["terminal_state"] is not None or approval["state"] != "pending":
                raise ApprovalConflict("terminal or non-pending approval cannot resolve")
            if int(approval["approval_revision"]) != approval_revision:
                raise ApprovalConflict("approval revision is stale")
            if int(execution["state_revision"]) != expected_execution_revision:
                raise ApprovalConflict("execution revision is stale")
            if choice not in json.loads(approval["choices_json"]):
                raise ApprovalConflict("choice is not allowed")
            now_text = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')"
            ).fetchone()[0]
            accepted_at = time.time()
            changed = conn.execute(
                "UPDATE core_approvals SET state='resolved',resolved_choice=?,"
                "response_command_key=?,response_fingerprint=?,resolved_at=?,"
                "approval_revision=approval_revision+1 WHERE approval_id=? "
                "AND state='pending' AND approval_revision=?",
                (choice, command_text, request_fingerprint, now_text, approval_id, approval_revision),
            ).rowcount
            if changed != 1:
                raise ApprovalConflict("approval response CAS lost")
            resolved = conn.execute(
                "SELECT * FROM core_approvals WHERE approval_id=?", (approval_id,)
            ).fetchone()
            self._append_approval_version(
                conn,
                runtime_domain_id=execution["runtime_domain_id"],
                approval=resolved,
                reason="responded",
            )
            result_json = json.dumps(
                {
                    "adoption_generation": adoption_generation,
                    "command_kind": CommandKind.RESPOND_APPROVAL.value,
                    "execution_id": str(execution_id),
                    "execution_revision": int(execution["state_revision"]),
                    "terminal_state": None,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            conn.execute(
                "INSERT INTO core_execution_commands "
                "(command_key,runtime_domain_id,request_id,execution_id,command_kind,"
                "request_fingerprint,disposition,result_json,created_at,applied_at) "
                "VALUES (?,?,?,?,?,?,?, ?,?,?)",
                (
                    command_text,
                    str(command_key.runtime_domain_id),
                    str(command_key.request_id),
                    str(execution_id),
                    CommandKind.RESPOND_APPROVAL.value,
                    request_fingerprint,
                    "applied",
                    result_json,
                    accepted_at,
                    accepted_at,
                ),
            )
            return DurableApprovalCommand(
                approval=self._approval_from_row(resolved, command_key=command_key),
                request_fingerprint=request_fingerprint,
                adoption_generation=adoption_generation,
                accepted_at=accepted_at,
                exact_duplicate=False,
            )

        return self._db._execute_write(write)

    def approval_set_revision(self, runtime_domain_id: RuntimeDomainId) -> int:
        if type(runtime_domain_id) is not RuntimeDomainId:
            raise TypeError("runtime_domain_id must be an exact RuntimeDomainId")
        with self._db._lock:
            row = self._db._conn.execute(
                "SELECT approval_set_revision FROM core_approval_set_revisions "
                "WHERE runtime_domain_id=?",
                (str(runtime_domain_id),),
            ).fetchone()
        return 0 if row is None else int(row[0])

    def list_approvals(self, execution_id: ExecutionId) -> tuple[DurableApproval, ...]:
        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        with self._db._lock:
            rows = self._db._conn.execute(
                "SELECT * FROM core_approvals WHERE execution_id=? ORDER BY approval_id",
                (str(execution_id),),
            ).fetchall()
        return tuple(self._approval_from_row(row) for row in rows)

    def list_approval_versions(
        self, runtime_domain_id: RuntimeDomainId
    ) -> tuple[ApprovalVersion, ...]:
        if type(runtime_domain_id) is not RuntimeDomainId:
            raise TypeError("runtime_domain_id must be an exact RuntimeDomainId")
        with self._db._lock:
            rows = self._db._conn.execute(
                "SELECT * FROM core_approval_versions WHERE runtime_domain_id=? "
                "ORDER BY approval_set_revision",
                (str(runtime_domain_id),),
            ).fetchall()
        return tuple(
            ApprovalVersion(
                runtime_domain_id=RuntimeDomainId(row["runtime_domain_id"]),
                approval_set_revision=int(row["approval_set_revision"]),
                approval_id=row["approval_id"],
                approval_revision=int(row["approval_revision"]),
                execution_id=ExecutionId(row["execution_id"]),
                state=row["state"],
                choices=tuple(json.loads(row["choices_json"])),
                public_detail=row["public_detail"],
                resolved_choice=row["resolved_choice"],
                reason=row["reason"],
            )
            for row in rows
        )

    def record_shadow(self, observation):
        """Backward-compatible first shadow evidence write."""

        self.record_shadow_start(observation)
        return observation

    def record_shadow_start(self, observation):
        return self._record_shadow(observation, event_kind="start", require_existing=False)

    def record_shadow_observation(self, observation):
        return self._record_shadow(observation, event_kind="observation", require_existing=True)

    def record_shadow_terminal(self, observation):
        return self._record_shadow(observation, event_kind="terminal", require_existing=True)

    def _record_shadow(self, observation, *, event_kind: str, require_existing: bool):
        """Persist one ordered evidence item in shadow-only tables."""

        from .shadow import ShadowObservation, ShadowReceipt, ShadowState

        if type(observation) is not ShadowObservation:
            raise TypeError("observation must be an exact ShadowObservation")
        if event_kind == "terminal" and observation.state is not ShadowState.TERMINAL:
            raise ValueError("terminal evidence must have terminal state")
        if event_kind == "start" and observation.state is ShadowState.TERMINAL:
            raise ValueError("start evidence cannot be terminal")
        observation_id = observation.observation_id or "root"
        fingerprint = observation.fingerprint()
        root_fingerprint = observation.root_fingerprint()

        def write(conn):
            root = conn.execute(
                "SELECT * FROM core_shadow_executions WHERE correlation_id=?",
                (observation.correlation_id,),
            ).fetchone()
            if root is None and require_existing:
                raise RepositoryConflict("shadow root does not exist")
            if root is not None and root["immutable_fingerprint"] != root_fingerprint:
                raise RepositoryConflict("shadow correlation conflicts with durable evidence")
            existing_event = conn.execute(
                "SELECT * FROM core_shadow_events WHERE correlation_id=? AND observation_id=?",
                (observation.correlation_id, observation_id),
            ).fetchone()
            if existing_event is not None:
                if (
                    existing_event["event_kind"] != event_kind
                    or existing_event["evidence_fingerprint"] != fingerprint
                ):
                    raise RepositoryConflict("shadow observation identity conflicts")
                return ShadowReceipt(
                    observation.correlation_id,
                    observation_id,
                    int(existing_event["sequence"]),
                    fingerprint,
                    True,
                )
            if root is not None and root["shadow_state"] == ShadowState.TERMINAL.value:
                raise RepositoryConflict("terminal shadow evidence is immutable")
            now = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')"
            ).fetchone()[0]
            if root is None:
                conn.execute(
                    "INSERT INTO core_shadow_executions "
                    "(correlation_id,legacy_run_id,runtime_domain_id,observed_adoption_generation,"
                    "contract_digest,registry_digest,payload_fingerprint,proposed_execution_id,"
                    "shadow_state,legacy_phase,legacy_cancel_phase,legacy_terminal_state,"
                    "legacy_started_at,legacy_terminal_at,retention_expires_at,"
                    "immutable_fingerprint,created_at,updated_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        observation.correlation_id,
                        observation.legacy_run_id,
                        observation.runtime_domain_id,
                        observation.observed_adoption_generation,
                        observation.contract_digest,
                        observation.registry_digest,
                        observation.payload_fingerprint,
                        observation.proposed_execution_id,
                        observation.state.value,
                        observation.legacy_phase,
                        observation.legacy_cancel_phase,
                        observation.legacy_terminal_state,
                        observation.legacy_observed_at,
                        observation.legacy_observed_at if event_kind == "terminal" else None,
                        None,
                        root_fingerprint,
                        now,
                        now,
                    ),
                )
                sequence = 1
            else:
                sequence = int(conn.execute(
                    "SELECT COALESCE(MAX(sequence),0)+1 FROM core_shadow_events "
                    "WHERE correlation_id=?",
                    (observation.correlation_id,),
                ).fetchone()[0])
                conn.execute(
                    "UPDATE core_shadow_executions SET shadow_state=?,legacy_phase=?,"
                    "legacy_cancel_phase=?,legacy_terminal_state=?,legacy_terminal_at=?,"
                    "updated_at=? WHERE correlation_id=?",
                    (
                        observation.state.value,
                        observation.legacy_phase,
                        observation.legacy_cancel_phase,
                        observation.legacy_terminal_state,
                        observation.legacy_observed_at if event_kind == "terminal" else None,
                        now,
                        observation.correlation_id,
                    ),
                )
            conn.execute(
                "INSERT INTO core_shadow_events "
                "(correlation_id,sequence,observation_id,event_kind,evidence_json,"
                "evidence_fingerprint,legacy_observed_at,created_at) VALUES (?,?,?,?,?,?,?,?)",
                (
                    observation.correlation_id,
                    sequence,
                    observation_id,
                    event_kind,
                    _json_text(observation.canonical_value()),
                    fingerprint,
                    observation.legacy_observed_at,
                    now,
                ),
            )
            if observation.state is ShadowState.MISMATCH:
                mismatch_id = f"{observation.correlation_id}:{observation_id}"
                conn.execute(
                    "INSERT INTO core_shadow_mismatches "
                    "(mismatch_id,correlation_id,category,expected_fingerprint,"
                    "observed_fingerprint,public_detail,mismatch_state,first_observed_at,"
                    "last_observed_at,retention_expires_at) VALUES (?,?,?,?,?,?,'open',?,?,"
                    "strftime('%Y-%m-%dT%H:%M:%fZ','now','+90 days'))",
                    (
                        mismatch_id,
                        observation.correlation_id,
                        observation.mismatch_category,
                        observation.expected_fingerprint,
                        observation.observed_fingerprint,
                        observation.mismatch_public_detail,
                        now,
                        now,
                    ),
                )
            return ShadowReceipt(
                observation.correlation_id,
                observation_id,
                sequence,
                fingerprint,
            )

        return self._db._execute_write(write)

    def count_open_shadow_mismatches(self, runtime_domain_id: str) -> int:
        with self._db._lock:
            return int(self._db._conn.execute(
                "SELECT COUNT(*) FROM core_shadow_mismatches m "
                "JOIN core_shadow_executions s ON s.correlation_id=m.correlation_id "
                "WHERE s.runtime_domain_id=? AND m.mismatch_state='open'",
                (str(runtime_domain_id),),
            ).fetchone()[0])

    def list_shadow_observations(self, runtime_domain_id: str):
        """Return shadow evidence only; no authoritative query includes these rows."""

        from .shadow import ShadowObservation, ShadowState

        with self._db._lock:
            rows = self._db._conn.execute(
                "SELECT * FROM core_shadow_executions WHERE runtime_domain_id=? "
                "ORDER BY correlation_id",
                (runtime_domain_id,),
            ).fetchall()
        return tuple(
            ShadowObservation(
                correlation_id=row["correlation_id"],
                legacy_run_id=row["legacy_run_id"],
                runtime_domain_id=row["runtime_domain_id"],
                observed_adoption_generation=row["observed_adoption_generation"],
                contract_digest=row["contract_digest"],
                registry_digest=row["registry_digest"],
                payload_fingerprint=row["payload_fingerprint"],
                state=ShadowState(row["shadow_state"]),
                legacy_phase=row["legacy_phase"],
                legacy_cancel_phase=row["legacy_cancel_phase"],
                legacy_terminal_state=row["legacy_terminal_state"],
                proposed_execution_id=row["proposed_execution_id"],
            )
            for row in rows
        )

    def terminal_created_at(self, execution_id: ExecutionId) -> float:
        """Return the persisted terminal transition time without scanning event pages."""

        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        row = self._db.core_get_execution(str(execution_id))
        if row is None:
            raise RepositoryNotFound(str(execution_id))
        if row["terminal_state"] is None or row["terminal_at"] is None:
            raise RepositoryConflict("execution has no durable terminal timestamp")
        return float(row["terminal_at"])

    def latest_important_event_sequence(self, execution_id: ExecutionId) -> int:
        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        if self._db.core_get_execution(str(execution_id)) is None:
            raise RepositoryNotFound(str(execution_id))
        return self._db.core_latest_important_event_sequence(str(execution_id))

    def list_active_attempts_before_epoch(
        self,
        current_runtime_epoch: RuntimeEpoch,
        *,
        limit: int = 100,
    ) -> list[DurableAttempt]:
        """Return active attempts proven to belong to an earlier process epoch."""

        if type(current_runtime_epoch) is not RuntimeEpoch:
            raise TypeError("current_runtime_epoch must be an exact RuntimeEpoch")
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        attempts: list[DurableAttempt] = []
        for row in self._db.core_list_active_attempts_before_epoch(
            current_runtime_epoch.value,
            limit=limit,
        ):
            fence = ExecutionFence(
                ExecutionAttemptId(row["execution_attempt_id"]),
                RuntimeEpoch(row["runtime_epoch"]),
                OwnerGeneration(row["owner_generation"]),
                AgentGeneration(row["agent_generation"]),
            )
            attempts.append(
                DurableAttempt(
                    execution_attempt_id=fence.execution_attempt_id,
                    execution_id=ExecutionId(row["execution_id"]),
                    attempt_ordinal=row["attempt_ordinal"],
                    fence=fence,
                    lane=row["lane"],
                    worker_id=row["worker_id"],
                    phase=row["phase"],
                    active=bool(row["active"]),
                )
            )
        return attempts

    def apply_command(
        self, command: CoreCommand, *, inject_failure: bool = False
    ) -> ExecutionProjection:
        for _ in range(self._MAX_CAS_RETRIES):
            row = self._db.core_get_execution(str(command.execution_id))
            if row is None:
                raise RepositoryNotFound(str(command.execution_id))
            state = self._state_from_row(row)
            try:
                updated = apply_command(state, command)
            except (IllegalTransition, ContractConflict) as exc:
                if state.execution_phase is ExecutionPhase.TERMINAL:
                    raise TerminalImmutable("terminal execution is immutable") from exc
                raise RepositoryConflict(str(exc)) from exc
            now = time.time()
            try:
                result = self._db.core_apply_execution_state(
                    str(command.execution_id),
                    expected_state_revision=row["state_revision"],
                    state=self._state_values(updated, now),
                    command=self._command_row(command, now),
                    event=self._event_row(
                        command.execution_id,
                        event_id=f"command:{command.fingerprint()}",
                        event_kind=f"command:{command.kind.value}",
                        payload={"command_key": _command_key_text(command)},
                        payload_fingerprint=command.fingerprint(),
                        attempt_id=row["current_attempt_id"],
                        now=now,
                    ),
                    inject_failure=inject_failure,
                )
            except RuntimeError as exc:
                if inject_failure and str(exc) == "injected Core ledger failure":
                    raise RepositoryInjectedFailure(str(exc)) from exc
                raise
            status = result["status"]
            if status == "stale_revision":
                continue
            if status == "conflict":
                raise RepositoryConflict("command identity conflicts with durable truth")
            if status == "not_found":
                raise RepositoryNotFound(str(command.execution_id))
            latest = self.query(command.execution_id)
            if latest is None:
                raise RepositoryNotFound(str(command.execution_id))
            return latest
        raise RepositoryConflict("execution changed too frequently to apply command")

    def allocate_attempt(
        self,
        execution_id: ExecutionId,
        fence: ExecutionFence,
        *,
        lane: str,
        worker_id: str,
    ) -> DurableAttempt:
        projection = self.query(execution_id)
        if projection is None:
            raise RepositoryNotFound(str(execution_id))
        if projection.execution_phase is ExecutionPhase.TERMINAL:
            raise TerminalImmutable("terminal execution cannot allocate an attempt")
        if fence != projection.envelope.execution_fence:
            raise StaleAttemptFence("attempt fence does not match admitted execution")
        now = time.time()
        fence_fingerprint = sha256_bytes(canonical_json_bytes(fence))
        result = self._db.core_allocate_attempt(
            str(execution_id),
            {
                "execution_attempt_id": str(fence.execution_attempt_id),
                "execution_id": str(execution_id),
                "runtime_epoch": fence.runtime_epoch.value,
                "owner_generation": fence.owner_generation.value,
                "agent_generation": fence.agent_generation.value,
                "lane": lane,
                "worker_id": worker_id,
                "phase": "allocated",
                "created_at": now,
            },
            self._event_row(
                execution_id,
                event_id=f"attempt:{execution_id}:{fence.execution_attempt_id}",
                event_kind="attempt:allocated",
                payload={"execution_attempt_id": str(fence.execution_attempt_id)},
                payload_fingerprint=fence_fingerprint,
                attempt_id=str(fence.execution_attempt_id),
                now=now,
            ),
        )
        if result["status"] == "not_found":
            raise RepositoryNotFound(str(execution_id))
        if result["status"] in {"conflict", "active_exists"}:
            raise RepositoryConflict("execution already has a different active attempt")
        row = result["row"]
        durable_fence = ExecutionFence(
            ExecutionAttemptId(row["execution_attempt_id"]),
            RuntimeEpoch(row["runtime_epoch"]),
            OwnerGeneration(row["owner_generation"]),
            AgentGeneration(row["agent_generation"]),
        )
        return DurableAttempt(
            execution_attempt_id=durable_fence.execution_attempt_id,
            execution_id=ExecutionId(row["execution_id"]),
            attempt_ordinal=row["attempt_ordinal"],
            fence=durable_fence,
            lane=row["lane"],
            worker_id=row["worker_id"],
            phase=row["phase"],
            active=bool(row["active"]),
        )

    def apply_observation(self, observation: WorkerObservation) -> ExecutionProjection:
        for _ in range(self._MAX_CAS_RETRIES):
            row = self._db.core_get_execution(str(observation.execution_id))
            if row is None:
                raise RepositoryNotFound(str(observation.execution_id))
            event_id = (
                f"observation:{observation.execution_id}:"
                f"{observation.observation_id}"
            )
            existing_event = self._db.core_get_event(event_id)
            if existing_event is not None:
                if (
                    existing_event["execution_id"] != str(observation.execution_id)
                    or existing_event["payload_fingerprint"] != observation.fingerprint()
                ):
                    raise RepositoryConflict(
                        "observation identity conflicts with durable truth"
                    )
                latest = self.query(observation.execution_id)
                if latest is None:
                    raise RepositoryNotFound(str(observation.execution_id))
                return latest
            if row["current_attempt_id"] != str(observation.fence.execution_attempt_id):
                raise StaleAttemptFence("worker observation attempt is stale")
            state = self._state_from_row(row)
            try:
                updated = apply_observation(state, observation)
            except StaleObservation as exc:
                raise StaleAttemptFence(str(exc)) from exc
            except IllegalTransition as exc:
                if state.execution_phase is ExecutionPhase.TERMINAL:
                    raise TerminalImmutable("terminal execution is immutable") from exc
                raise RepositoryConflict(str(exc)) from exc
            now = time.time()
            result = self._db.core_apply_execution_state(
                str(observation.execution_id),
                expected_state_revision=row["state_revision"],
                state=self._state_values(updated, now),
                event=self._event_row(
                    observation.execution_id,
                    event_id=event_id,
                    event_kind=f"observation:{observation.kind.value}",
                    payload={"observation_id": str(observation.observation_id)},
                    payload_fingerprint=observation.fingerprint(),
                    attempt_id=str(observation.fence.execution_attempt_id),
                    now=now,
                ),
            )
            status = result["status"]
            if status == "stale_revision":
                continue
            if status == "conflict":
                raise RepositoryConflict("observation identity conflicts with durable truth")
            latest = self.query(observation.execution_id)
            if latest is None:
                raise RepositoryNotFound(str(observation.execution_id))
            return latest
        raise RepositoryConflict("execution changed too frequently to apply observation")

    @staticmethod
    def _state_values(state: ExecutionState, now: float) -> dict[str, Any]:
        outcome_value = _outcome_to_value(state.outcome)
        outcome_json = None if outcome_value is None else _json_text(outcome_value)
        return {
            "execution_phase": state.execution_phase.value,
            "cancel_phase": state.cancel_phase.value,
            "terminal_state": None
            if state.terminal_state is None
            else state.terminal_state.value,
            "terminal_revision": state.terminal_revision,
            "outcome_reference_json": outcome_json,
            "outcome_fingerprint": None
            if state.outcome is None
            else state.outcome.fingerprint(),
            "terminal_at": now
            if state.execution_phase is ExecutionPhase.TERMINAL
            else None,
            "updated_at": now,
        }

    def mark_completion_enqueued(
        self,
        execution_id: ExecutionId,
        *,
        terminal_revision: int,
        completion_event_id: str,
    ) -> bool:
        result = self._db.core_mark_completion_enqueued(
            str(execution_id),
            terminal_revision=terminal_revision,
            completion_event_id=completion_event_id,
            enqueued_at=time.time(),
        )
        if result == "conflict":
            raise RepositoryConflict("completion marker conflicts with durable terminal truth")
        if result == "not_found":
            raise RepositoryNotFound(str(execution_id))
        return result in {"applied", "duplicate"}

    def list_terminal_without_completion(self, limit: int = 100) -> list[ExecutionProjection]:
        return [
            self._projection_from_row(row)
            for row in self._db.core_list_terminal_without_completion(limit)
        ]

    def list_nonterminal_by_class(
        self, execution_class: ExecutionClass, *, limit: int = 100
    ) -> list[ExecutionProjection]:
        if type(execution_class) is not ExecutionClass:
            raise TypeError("execution_class must be an exact ExecutionClass")
        return [
            self._projection_from_row(row)
            for row in self._db.core_list_nonterminal_executions(
                execution_class.value, limit=limit
            )
        ]
