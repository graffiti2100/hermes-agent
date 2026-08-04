"""Authoritative C1 maintenance-job compression lineage coordinator."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import time

from agent.core_client_public import (
    CompressionExecutorInputV1,
    CompressionSnapshotV1,
    CompressionStateV1,
    canonical_sha256,
)
from agent.core_contracts import (
    AgentGeneration,
    CapabilityManifestRevision,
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
from hermes_state import SessionDB
from hermes_cli.shared_completion import SharedCompletionManager

from .adoption import AdoptionConflict, AdoptionCoordinator, AdoptionMode, TransitionPhase
from .models import TerminalOutcome, TerminalState
from .completion import CoreCompletionBridge
from .repository import CoreExecutionRepository


CONTRACT_DIGEST = "a7601130ef348b09c29fa42f78edbf8ea99bf28b843cf2d52a1d748c590482b7"
REGISTRY_DIGEST = "067a18fa55f517da31a32a84d44d77e02bd478061aad2a19a14454a5f8303931"
RUNTIME_DOMAIN = RuntimeDomainId("gateway-managed-root-v1")


class CompressionError(RuntimeError):
    """Base class for authoritative compression failures."""


class CompressionConflict(CompressionError):
    """A command, lineage, tip, generation, or fence conflicts with truth."""


class CompressionUnavailable(CompressionError):
    """Core compression authority is absent, unstable, or not owned."""


@dataclass(frozen=True, slots=True)
class CompressionOutcome:
    outcome_class: str
    summary: str

    def __post_init__(self) -> None:
        if self.outcome_class not in {
            "input",
            "policy",
            "dependency",
            "resource",
            "cancelled",
            "interrupted",
            "internal",
        }:
            raise ValueError("unknown compression outcome class")
        if type(self.summary) is not str or not self.summary.strip():
            raise ValueError("compression outcome summary must be non-empty")


@dataclass(frozen=True, slots=True)
class CompressionReceipt:
    execution_id: ExecutionId
    compression_operation_id: ExecutionId
    compression_generation: int
    lineage_root_id: str
    subject_tip_session_id: str
    request_fingerprint: str
    command_key: str
    fence: ExecutionFence
    thread_key: None = None


def _digest_id(prefix: str, *parts: str) -> str:
    value = hashlib.sha256("\0".join(parts).encode("utf-8")).hexdigest()[:24]
    return f"{prefix}-{value}"


def _json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _tip(conn, lineage_root_id: str) -> str:
    if conn.execute("SELECT 1 FROM sessions WHERE id=?", (lineage_root_id,)).fetchone() is None:
        raise CompressionConflict("compression lineage root is unavailable")
    current = lineage_root_id
    seen = {current}
    for _ in range(100):
        row = conn.execute(
            """
            SELECT child.id
            FROM sessions parent
            JOIN sessions child ON child.parent_session_id=parent.id
            WHERE parent.id=? AND parent.end_reason='compression'
              AND json_extract(COALESCE(child.model_config,'{}'),'$._branched_from') IS NULL
              AND json_extract(COALESCE(child.model_config,'{}'),'$._delegate_from') IS NULL
              AND COALESCE(child.source,'')!='tool'
            ORDER BY CASE WHEN child.end_reason='compression' THEN 0
                          WHEN child.ended_at IS NULL THEN 1 ELSE 2 END,
                     child.started_at DESC, child.id DESC
            LIMIT 1
            """,
            (current,),
        ).fetchone()
        if row is None or not row[0] or row[0] in seen:
            return current
        current = str(row[0])
        seen.add(current)
    return current


class CoreCompressionCoordinator:
    """Single-writer compression command, lineage, transition, and query API."""

    def __init__(self, db: SessionDB) -> None:
        if type(db) is not SessionDB:
            raise TypeError("db must be an exact SessionDB")
        self._db = db
        self._repository = CoreExecutionRepository(db)

    def _authority(self):
        try:
            state = AdoptionCoordinator(self._repository).get_domain(str(RUNTIME_DOMAIN))
        except AdoptionConflict as exc:
            raise CompressionUnavailable("compression domain is not initialized") from exc
        if (
            state.mode is not AdoptionMode.CORE_AUTHORITY
            or state.transition_phase is not TransitionPhase.STABLE
            or state.owner_instance_id is None
            or state.runtime_epoch < 1
            or state.contract_digest != CONTRACT_DIGEST
            or state.registry_digest != REGISTRY_DIGEST
        ):
            raise CompressionUnavailable("stable Core compression authority is unavailable")
        self._db.bind_core_authority(state)
        return state

    @staticmethod
    def _receipt(row) -> CompressionReceipt:
        fence = ExecutionFence(
            ExecutionAttemptId(row["execution_attempt_id"]),
            RuntimeEpoch(int(row["runtime_epoch"])),
            OwnerGeneration(int(row["owner_generation"])),
            AgentGeneration(int(row["agent_generation"])),
        )
        execution_id = ExecutionId(row["execution_id"])
        return CompressionReceipt(
            execution_id,
            execution_id,
            int(row["compression_generation"]),
            row["lineage_root_id"],
            row["subject_tip_session_id"],
            row["request_fingerprint"],
            row["admit_command_key"],
            fence,
        )

    def admit(
        self,
        input_value: CompressionExecutorInputV1,
        *,
        request_id: str,
        inject_failure_at: str | None = None,
    ) -> CompressionReceipt:
        if type(input_value) is not CompressionExecutorInputV1:
            raise TypeError("input_value must be exactly CompressionExecutorInputV1")
        if type(request_id) is not str or not request_id.strip():
            raise ValueError("request_id must be non-empty")
        failure_boundaries = {
            None,
            "after_lineage_reservation",
            "after_execution",
            "after_command",
            "after_attempt",
            "after_events",
            "after_operation",
            "after_active_pointer",
        }
        if inject_failure_at not in failure_boundaries:
            raise ValueError("unknown compression admission failure boundary")
        state = self._authority()
        request_fingerprint = canonical_sha256(input_value)
        command_key = canonical_json_bytes(
            (str(RUNTIME_DOMAIN), RequestId(request_id))
        ).decode("utf-8")
        execution_id = ExecutionId(_digest_id("compress", str(RUNTIME_DOMAIN), command_key))
        attempt_id = ExecutionAttemptId(_digest_id("attempt", str(execution_id), "1"))
        fence = ExecutionFence(
            attempt_id,
            RuntimeEpoch(state.runtime_epoch),
            OwnerGeneration(state.adoption_generation),
            AgentGeneration(1),
        )
        envelope = ExecutionAdmissionEnvelope(
            EXECUTION_ENVELOPE_SCHEMA_VERSION,
            ExecutionClass.MAINTENANCE_JOB,
            RUNTIME_DOMAIN,
            execution_id,
            RequestId(request_id),
            None,
            None,
            None,
            fence,
            ExecutionProfileRevision("session-compress", 1, REGISTRY_DIGEST),
            ResourceBindingRevision("session-compress-resources", 1, CONTRACT_DIGEST),
            CapabilityManifestRevision("session-compress-capabilities", 1, CONTRACT_DIGEST),
            CredentialGrantRevision(
                CredentialGrantId("session-compress-credential-grant"),
                1,
                CONTRACT_DIGEST,
            ),
            request_fingerprint,
        )
        now = time.time()
        envelope_json = canonical_json_bytes(envelope).decode("utf-8")
        command_fingerprint = sha256_bytes(
            canonical_json_bytes((command_key, request_fingerprint, execution_id))
        )

        def write(conn):
            existing_command = conn.execute(
                "SELECT * FROM core_execution_commands WHERE command_key=?",
                (command_key,),
            ).fetchone()
            if existing_command is not None:
                if existing_command["request_fingerprint"] != request_fingerprint:
                    raise CompressionConflict("command key was reused with changed bytes")
                row = conn.execute(
                    "SELECT o.*,a.execution_attempt_id,a.runtime_epoch,a.owner_generation,"
                    "a.agent_generation FROM core_compression_operations o "
                    "JOIN core_execution_attempts a ON a.execution_id=o.execution_id "
                    "WHERE o.execution_id=? ORDER BY a.attempt_ordinal LIMIT 1",
                    (existing_command["execution_id"],),
                ).fetchone()
                if row is None:
                    raise CompressionConflict("stored compression receipt is incomplete")
                return row

            canonical_tip = _tip(conn, input_value.lineage_root_id)
            lineage = conn.execute(
                "SELECT * FROM core_compression_lineages "
                "WHERE runtime_domain_id=? AND lineage_root_id=?",
                (str(RUNTIME_DOMAIN), input_value.lineage_root_id),
            ).fetchone()
            if lineage is None:
                if canonical_tip != input_value.expected_subject_tip_session_id:
                    raise CompressionConflict("expected compression tip is stale")
                conn.execute(
                    "INSERT INTO core_compression_lineages "
                    "(runtime_domain_id,lineage_root_id,current_tip_session_id,created_at,updated_at) "
                    "VALUES (?,?,?,?,?)",
                    (
                        str(RUNTIME_DOMAIN),
                        input_value.lineage_root_id,
                        canonical_tip,
                        now,
                        now,
                    ),
                )
                lineage = conn.execute(
                    "SELECT * FROM core_compression_lineages "
                    "WHERE runtime_domain_id=? AND lineage_root_id=?",
                    (str(RUNTIME_DOMAIN), input_value.lineage_root_id),
                ).fetchone()
            if (
                lineage["current_tip_session_id"]
                != input_value.expected_subject_tip_session_id
                or canonical_tip != input_value.expected_subject_tip_session_id
            ):
                raise CompressionConflict("expected compression tip is stale")
            if lineage["active_execution_id"] is not None:
                raise CompressionConflict("compression is already active for lineage")
            generation = int(lineage["next_generation"])
            conn.execute(
                "UPDATE core_compression_lineages SET latest_generation=?,next_generation=?,"
                "read_watermark=read_watermark+1,revision=revision+1,updated_at=? "
                "WHERE runtime_domain_id=? AND lineage_root_id=? AND active_execution_id IS NULL",
                (
                    generation,
                    generation + 1,
                    now,
                    str(RUNTIME_DOMAIN),
                    input_value.lineage_root_id,
                ),
            )
            if inject_failure_at == "after_lineage_reservation":
                raise RuntimeError("injected compression admission failure")
            conn.execute(
                """INSERT INTO core_executions (
                    execution_id,execution_class,runtime_domain_id,thread_key,
                    parent_execution_id,child_invocation_id,admission_envelope_json,
                    admission_fingerprint,responsibility_profile,seam,execution_phase,
                    cancel_phase,terminal_state,current_attempt_id,next_attempt_ordinal,
                    next_event_sequence,state_revision,terminal_revision,
                    outcome_reference_json,outcome_fingerprint,created_at,updated_at,terminal_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?, 'queued','none',NULL,?,2,4,3,0,NULL,NULL,?,?,NULL)""",
                (
                    str(execution_id),
                    ExecutionClass.MAINTENANCE_JOB.value,
                    str(RUNTIME_DOMAIN),
                    None,
                    None,
                    None,
                    envelope_json,
                    sha256_bytes(envelope_json.encode("utf-8")),
                    "maintenance_job",
                    "session_compress",
                    str(attempt_id),
                    now,
                    now,
                ),
            )
            if inject_failure_at == "after_execution":
                raise RuntimeError("injected compression admission failure")
            conn.execute(
                "INSERT INTO core_execution_commands "
                "(command_key,runtime_domain_id,request_id,execution_id,command_kind,"
                "request_fingerprint,disposition,result_json,created_at,applied_at) "
                "VALUES (?,?,?,?,? ,?,'applied',?, ?,?)",
                (
                    command_key,
                    str(RUNTIME_DOMAIN),
                    request_id,
                    str(execution_id),
                    "admit",
                    request_fingerprint,
                    _json(
                        {
                            "compression_operation_id": str(execution_id),
                            "compression_generation": generation,
                        }
                    ),
                    now,
                    now,
                ),
            )
            if inject_failure_at == "after_command":
                raise RuntimeError("injected compression admission failure")
            conn.execute(
                "INSERT INTO core_execution_attempts "
                "(execution_attempt_id,execution_id,attempt_ordinal,runtime_epoch,"
                "owner_generation,agent_generation,lane,worker_id,phase,active,created_at) "
                "VALUES (?,?,1,?,?,?,'maintenance',?,'allocated',1,?)",
                (
                    str(attempt_id),
                    str(execution_id),
                    fence.runtime_epoch.value,
                    fence.owner_generation.value,
                    fence.agent_generation.value,
                    f"compression-{state.runtime_epoch}",
                    now,
                ),
            )
            if inject_failure_at == "after_attempt":
                raise RuntimeError("injected compression admission failure")
            events = (
                (1, f"command:{command_fingerprint}", "command:admit", None, {"command_key": command_key}, command_fingerprint),
                (2, f"attempt:{attempt_id}", "attempt:allocated", str(attempt_id), {"execution_attempt_id": str(attempt_id)}, sha256_bytes(canonical_json_bytes(fence))),
                (3, f"compression:{execution_id}:requested", "compression.requested", str(attempt_id), self._event_data(input_value.lineage_root_id, generation, input_value.expected_subject_tip_session_id, None, None), request_fingerprint),
            )
            for sequence, event_id, kind, event_attempt, payload, fingerprint in events:
                conn.execute(
                    "INSERT INTO core_execution_events "
                    "(execution_id,sequence,event_id,event_kind,execution_attempt_id,"
                    "payload_json,payload_fingerprint,important,created_at) "
                    "VALUES (?,?,?,?,?,?,?,1,?)",
                    (
                        str(execution_id),
                        sequence,
                        event_id,
                        kind,
                        event_attempt,
                        _json(payload),
                        fingerprint,
                        now,
                    ),
                )
            if inject_failure_at == "after_events":
                raise RuntimeError("injected compression admission failure")
            conn.execute(
                "INSERT INTO core_compression_operations "
                "(execution_id,runtime_domain_id,lineage_root_id,compression_generation,"
                "admit_command_key,request_fingerprint,subject_tip_session_id,state,"
                "compression_event_sequence,execution_state_revision,admitted_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,'requested',3,3,?,?)",
                (
                    str(execution_id),
                    str(RUNTIME_DOMAIN),
                    input_value.lineage_root_id,
                    generation,
                    command_key,
                    request_fingerprint,
                    input_value.expected_subject_tip_session_id,
                    now,
                    now,
                ),
            )
            if inject_failure_at == "after_operation":
                raise RuntimeError("injected compression admission failure")
            changed = conn.execute(
                "UPDATE core_compression_lineages SET active_execution_id=? "
                "WHERE runtime_domain_id=? AND lineage_root_id=? AND active_execution_id IS NULL",
                (str(execution_id), str(RUNTIME_DOMAIN), input_value.lineage_root_id),
            ).rowcount
            if changed != 1:
                raise CompressionConflict("compression active pointer CAS lost")
            if inject_failure_at == "after_active_pointer":
                raise RuntimeError("injected compression admission failure")
            return conn.execute(
                "SELECT o.*,a.execution_attempt_id,a.runtime_epoch,a.owner_generation,"
                "a.agent_generation FROM core_compression_operations o "
                "JOIN core_execution_attempts a ON a.execution_id=o.execution_id "
                "WHERE o.execution_id=?",
                (str(execution_id),),
            ).fetchone()

        return self._receipt(self._db._execute_write(write))

    @staticmethod
    def _event_data(
        lineage_root_id: str,
        generation: int,
        subject_tip: str,
        result_tip: str | None,
        outcome_class: str | None,
    ) -> dict[str, object]:
        return {
            "lineage_root_id": lineage_root_id,
            "compression_generation": generation,
            "subject_tip_session_id": subject_tip,
            "result_tip_session_id": result_tip,
            "predecessor_tip_session_id": subject_tip if result_tip is not None else None,
            "successor_tip_session_id": result_tip,
            "outcome_class": outcome_class,
        }

    def _transition(
        self,
        receipt: CompressionReceipt,
        *,
        target: CompressionStateV1,
        result_tip_session_id: str | None,
        outcome: CompressionOutcome | None,
        inject_failure_at: str | None = None,
    ) -> None:
        authority = self._authority()
        if type(receipt) is not CompressionReceipt:
            raise TypeError("receipt must be an exact CompressionReceipt")
        if type(target) is not CompressionStateV1 or target is CompressionStateV1.ABSENT:
            raise TypeError("target must be a concrete CompressionStateV1")
        if (
            receipt.fence.runtime_epoch.value != authority.runtime_epoch
            or receipt.fence.owner_generation.value != authority.adoption_generation
        ):
            raise CompressionConflict("compression worker authority fence is stale")
        failure_boundaries = {
            None,
            "after_execution",
            "after_event",
            "after_operation",
            "after_attempt",
            "after_transition",
            "after_lineage",
        }
        if inject_failure_at not in failure_boundaries:
            raise ValueError("unknown compression transition failure boundary")
        now = time.time()

        def write(conn):
            operation = conn.execute(
                "SELECT * FROM core_compression_operations WHERE execution_id=?",
                (str(receipt.execution_id),),
            ).fetchone()
            execution = conn.execute(
                "SELECT * FROM core_executions WHERE execution_id=?",
                (str(receipt.execution_id),),
            ).fetchone()
            attempt = conn.execute(
                "SELECT * FROM core_execution_attempts WHERE execution_attempt_id=?",
                (str(receipt.fence.execution_attempt_id),),
            ).fetchone()
            lineage = conn.execute(
                "SELECT * FROM core_compression_lineages WHERE runtime_domain_id=? "
                "AND lineage_root_id=?",
                (str(RUNTIME_DOMAIN), receipt.lineage_root_id),
            ).fetchone()
            if None in (operation, execution, attempt, lineage):
                raise CompressionConflict("compression durable state is incomplete")
            if (
                operation["compression_generation"] != receipt.compression_generation
                or operation["request_fingerprint"] != receipt.request_fingerprint
                or lineage["active_execution_id"] != str(receipt.execution_id)
                or attempt["runtime_epoch"] != receipt.fence.runtime_epoch.value
                or attempt["owner_generation"] != receipt.fence.owner_generation.value
                or attempt["agent_generation"] != receipt.fence.agent_generation.value
                or not attempt["active"]
            ):
                raise CompressionConflict("compression fence or generation is stale")
            current_state = CompressionStateV1(operation["state"])
            if target is CompressionStateV1.RUNNING:
                if current_state is not CompressionStateV1.REQUESTED:
                    if current_state is CompressionStateV1.RUNNING:
                        return
                    raise CompressionConflict("compression cannot enter running")
                terminal_state = None
                outcome_json = None
                outcome_fingerprint = None
                execution_phase = "running"
            else:
                if current_state not in {
                    CompressionStateV1.REQUESTED,
                    CompressionStateV1.RUNNING,
                    CompressionStateV1.CANCELLING,
                }:
                    raise CompressionConflict("compression is already terminal")
                state_map = {
                    CompressionStateV1.SUCCEEDED: TerminalState.COMPLETED,
                    CompressionStateV1.FAILED: TerminalState.FAILED,
                    CompressionStateV1.CANCELLED: TerminalState.CANCELLED,
                    CompressionStateV1.INTERRUPTED: TerminalState.INTERRUPTED,
                }
                if target not in state_map:
                    raise CompressionConflict("unsupported compression terminal state")
                terminal = state_map[target]
                summary = outcome.summary if outcome is not None else "compression succeeded"
                terminal_outcome = TerminalOutcome(terminal, summary)
                outcome_value = {
                    "terminal_state": terminal.value,
                    "summary": summary,
                    "verification": [],
                    "blockers": [],
                    "limitations": [],
                    "decisions": [],
                    "artifact_handles": [],
                }
                outcome_json = _json(outcome_value)
                outcome_fingerprint = terminal_outcome.fingerprint()
                terminal_state = terminal.value
                execution_phase = "terminal"
                if target is CompressionStateV1.SUCCEEDED:
                    if type(result_tip_session_id) is not str or not result_tip_session_id:
                        raise CompressionConflict("successful compression requires result tip")
                    canonical_tip = _tip(conn, receipt.lineage_root_id)
                    if result_tip_session_id != receipt.subject_tip_session_id and canonical_tip != result_tip_session_id:
                        raise CompressionConflict("compression successor is not durable lineage tip")
                elif result_tip_session_id is not None:
                    raise CompressionConflict("unsuccessful compression forbids result tip")
            sequence = int(execution["next_event_sequence"])
            next_revision = int(execution["state_revision"]) + 1
            terminal_revision = 1 if terminal_state is not None else 0
            event_data = self._event_data(
                receipt.lineage_root_id,
                receipt.compression_generation,
                receipt.subject_tip_session_id,
                result_tip_session_id,
                None if outcome is None else outcome.outcome_class,
            )
            event_fingerprint = sha256_bytes(canonical_json_bytes(tuple(sorted(event_data.items()))))
            changed = conn.execute(
                "UPDATE core_executions SET execution_phase=?,terminal_state=?,"
                "terminal_revision=?,outcome_reference_json=?,outcome_fingerprint=?,"
                "next_event_sequence=?,state_revision=?,updated_at=?,terminal_at=? "
                "WHERE execution_id=? AND state_revision=?",
                (
                    execution_phase,
                    terminal_state,
                    terminal_revision,
                    outcome_json,
                    outcome_fingerprint,
                    sequence + 1,
                    next_revision,
                    now,
                    now if terminal_state is not None else None,
                    str(receipt.execution_id),
                    execution["state_revision"],
                ),
            ).rowcount
            if changed != 1:
                raise CompressionConflict("compression execution revision CAS lost")
            if inject_failure_at == "after_execution":
                raise RuntimeError("injected compression transition failure")
            conn.execute(
                "INSERT INTO core_execution_events "
                "(execution_id,sequence,event_id,event_kind,execution_attempt_id,"
                "payload_json,payload_fingerprint,important,created_at) VALUES (?,?,?,?,?,?,?,1,?)",
                (
                    str(receipt.execution_id),
                    sequence,
                    f"compression:{receipt.execution_id}:{target.value}",
                    f"compression.{target.value}",
                    str(receipt.fence.execution_attempt_id),
                    _json(event_data),
                    event_fingerprint,
                    now,
                ),
            )
            if inject_failure_at == "after_event":
                raise RuntimeError("injected compression transition failure")
            predecessor = receipt.subject_tip_session_id if target is CompressionStateV1.SUCCEEDED else None
            successor = result_tip_session_id if target is CompressionStateV1.SUCCEEDED else None
            conn.execute(
                "UPDATE core_compression_operations SET state=?,result_tip_session_id=?,"
                "predecessor_tip_session_id=?,successor_tip_session_id=?,"
                "compression_event_sequence=?,execution_state_revision=?,terminal_revision=?,"
                "terminal_outcome_fingerprint=?,updated_at=?,terminal_at=? WHERE execution_id=?",
                (
                    target.value,
                    result_tip_session_id if target is CompressionStateV1.SUCCEEDED else None,
                    predecessor,
                    successor,
                    sequence,
                    next_revision,
                    terminal_revision,
                    outcome_fingerprint,
                    now,
                    now if terminal_state is not None else None,
                    str(receipt.execution_id),
                ),
            )
            if inject_failure_at == "after_operation":
                raise RuntimeError("injected compression transition failure")
            if target is CompressionStateV1.RUNNING:
                conn.execute(
                    "UPDATE core_execution_attempts SET phase='running',started_at=? "
                    "WHERE execution_attempt_id=? AND active=1",
                    (now, str(receipt.fence.execution_attempt_id)),
                )
                conn.execute(
                    "UPDATE core_compression_lineages SET read_watermark=read_watermark+1,"
                    "revision=revision+1,updated_at=? WHERE runtime_domain_id=? AND lineage_root_id=?",
                    (now, str(RUNTIME_DOMAIN), receipt.lineage_root_id),
                )
                if inject_failure_at == "after_lineage":
                    raise RuntimeError("injected compression transition failure")
                return
            conn.execute(
                "UPDATE core_execution_attempts SET phase='terminal',active=0,terminal_state=?,"
                "terminal_at=? WHERE execution_attempt_id=? AND active=1",
                (terminal_state, now, str(receipt.fence.execution_attempt_id)),
            )
            if inject_failure_at == "after_attempt":
                raise RuntimeError("injected compression transition failure")
            new_tip = lineage["current_tip_session_id"]
            if target is CompressionStateV1.SUCCEEDED:
                new_tip = result_tip_session_id
                conn.execute(
                    "INSERT INTO core_compression_tip_transitions "
                    "(runtime_domain_id,lineage_root_id,compression_generation,execution_id,"
                    "transition_kind,predecessor_tip_session_id,successor_tip_session_id,"
                    "terminal_revision,transition_event_sequence,committed_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (
                        str(RUNTIME_DOMAIN),
                        receipt.lineage_root_id,
                        receipt.compression_generation,
                        str(receipt.execution_id),
                        "in_place" if result_tip_session_id == receipt.subject_tip_session_id else "rotation",
                        receipt.subject_tip_session_id,
                        result_tip_session_id,
                        terminal_revision,
                        sequence,
                        now,
                    ),
                )
                if inject_failure_at == "after_transition":
                    raise RuntimeError("injected compression transition failure")
            conn.execute(
                "UPDATE core_compression_lineages SET current_tip_session_id=?,"
                "active_execution_id=NULL,read_watermark=read_watermark+1,"
                "revision=revision+1,updated_at=? WHERE runtime_domain_id=? AND lineage_root_id=? "
                "AND active_execution_id=?",
                (
                    new_tip,
                    now,
                    str(RUNTIME_DOMAIN),
                    receipt.lineage_root_id,
                    str(receipt.execution_id),
                ),
            )
            if inject_failure_at == "after_lineage":
                raise RuntimeError("injected compression transition failure")

        self._db._execute_write(write)
        if target in {
            CompressionStateV1.SUCCEEDED,
            CompressionStateV1.FAILED,
            CompressionStateV1.CANCELLED,
            CompressionStateV1.INTERRUPTED,
        }:
            CoreCompletionBridge(
                self._repository, SharedCompletionManager(self._db)
            ).publish(receipt.execution_id)

    def mark_running(self, receipt: CompressionReceipt) -> None:
        self._transition(
            receipt,
            target=CompressionStateV1.RUNNING,
            result_tip_session_id=None,
            outcome=None,
        )

    def request_cancel(
        self,
        receipt: CompressionReceipt,
        *,
        request_id: str,
        reason: str = "user",
    ) -> bool:
        """Persist one idempotent cancelling receipt without claiming terminal truth."""

        authority = self._authority()
        if type(receipt) is not CompressionReceipt:
            raise TypeError("receipt must be an exact CompressionReceipt")
        if type(request_id) is not str or not request_id.strip():
            raise ValueError("request_id must be non-empty")
        if type(reason) is not str or not reason.strip():
            raise ValueError("reason must be non-empty")
        if (
            receipt.fence.runtime_epoch.value != authority.runtime_epoch
            or receipt.fence.owner_generation.value != authority.adoption_generation
        ):
            raise CompressionConflict("compression cancel authority fence is stale")
        command_key = canonical_json_bytes(
            (str(RUNTIME_DOMAIN), RequestId(request_id))
        ).decode("utf-8")
        fingerprint = sha256_bytes(
            canonical_json_bytes((receipt.execution_id, receipt.fence, reason))
        )
        now = time.time()

        def write(conn):
            existing = conn.execute(
                "SELECT * FROM core_execution_commands WHERE command_key=?",
                (command_key,),
            ).fetchone()
            if existing is not None:
                if (
                    existing["execution_id"] == str(receipt.execution_id)
                    and existing["command_kind"] == "request_cancel"
                    and existing["request_fingerprint"] == fingerprint
                ):
                    return False
                raise CompressionConflict("cancel command key conflicts")
            execution = conn.execute(
                "SELECT * FROM core_executions WHERE execution_id=?",
                (str(receipt.execution_id),),
            ).fetchone()
            operation = conn.execute(
                "SELECT * FROM core_compression_operations WHERE execution_id=?",
                (str(receipt.execution_id),),
            ).fetchone()
            lineage = conn.execute(
                "SELECT * FROM core_compression_lineages WHERE runtime_domain_id=? "
                "AND lineage_root_id=?",
                (str(RUNTIME_DOMAIN), receipt.lineage_root_id),
            ).fetchone()
            if None in (execution, operation, lineage):
                raise CompressionConflict("compression durable state is incomplete")
            if (
                operation["compression_generation"] != receipt.compression_generation
                or operation["request_fingerprint"] != receipt.request_fingerprint
                or lineage["active_execution_id"] != str(receipt.execution_id)
                or operation["state"] not in {"requested", "running"}
                or execution["terminal_state"] is not None
            ):
                raise CompressionConflict("compression is not cancellable")
            sequence = int(execution["next_event_sequence"])
            next_revision = int(execution["state_revision"]) + 1
            event_data = self._event_data(
                receipt.lineage_root_id,
                receipt.compression_generation,
                receipt.subject_tip_session_id,
                None,
                None,
            )
            conn.execute(
                "INSERT INTO core_execution_commands "
                "(command_key,runtime_domain_id,request_id,execution_id,command_kind,"
                "request_fingerprint,disposition,result_json,created_at,applied_at) "
                "VALUES (?,?,?,?,? ,?,'applied','{}',?,?)",
                (
                    command_key,
                    str(RUNTIME_DOMAIN),
                    request_id,
                    str(receipt.execution_id),
                    "request_cancel",
                    fingerprint,
                    now,
                    now,
                ),
            )
            conn.execute(
                "UPDATE core_executions SET cancel_phase='cancel_requested',"
                "next_event_sequence=?,state_revision=?,updated_at=? "
                "WHERE execution_id=? AND state_revision=?",
                (
                    sequence + 1,
                    next_revision,
                    now,
                    str(receipt.execution_id),
                    execution["state_revision"],
                ),
            )
            event_fingerprint = sha256_bytes(
                canonical_json_bytes(tuple(sorted(event_data.items())))
            )
            conn.execute(
                "INSERT INTO core_execution_events "
                "(execution_id,sequence,event_id,event_kind,execution_attempt_id,"
                "payload_json,payload_fingerprint,important,created_at) VALUES (?,?,?,?,?,?,?,1,?)",
                (
                    str(receipt.execution_id),
                    sequence,
                    f"compression:{receipt.execution_id}:cancelling",
                    "compression.cancelling",
                    str(receipt.fence.execution_attempt_id),
                    _json(event_data),
                    event_fingerprint,
                    now,
                ),
            )
            conn.execute(
                "UPDATE core_compression_operations SET state='cancelling',"
                "compression_event_sequence=?,execution_state_revision=?,updated_at=? "
                "WHERE execution_id=?",
                (sequence, next_revision, now, str(receipt.execution_id)),
            )
            conn.execute(
                "UPDATE core_compression_lineages SET read_watermark=read_watermark+1,"
                "revision=revision+1,updated_at=? WHERE runtime_domain_id=? AND lineage_root_id=?",
                (now, str(RUNTIME_DOMAIN), receipt.lineage_root_id),
            )
            return True

        return bool(self._db._execute_write(write))

    def succeed(
        self,
        receipt: CompressionReceipt,
        *,
        result_tip_session_id: str,
        inject_failure_at: str | None = None,
    ) -> None:
        self._transition(
            receipt,
            target=CompressionStateV1.SUCCEEDED,
            result_tip_session_id=result_tip_session_id,
            outcome=None,
            inject_failure_at=inject_failure_at,
        )

    def persist_and_succeed(
        self,
        receipt: CompressionReceipt,
        *,
        result_tip_session_id: str,
        compressed_messages: list[dict[str, object]],
        session_store: object,
        session_entry: object,
        in_place: bool,
    ) -> bool:
        """Persist executor output, then atomically publish Core tip truth.

        A rotated successor transcript is made durable before it is referenced
        by Core.  The routing cache is advanced only after the authoritative
        Core transaction commits and is therefore recoverable projection state.
        """

        if type(compressed_messages) is not list:
            raise TypeError("compressed_messages must be an exact list")
        rotated = result_tip_session_id != receipt.subject_tip_session_id
        if not rotated and not in_place:
            raise CompressionConflict("compressor produced no durable transcript change")
        if rotated:
            rewrite = getattr(session_store, "rewrite_transcript", None)
            if not callable(rewrite) or not rewrite(
                result_tip_session_id, compressed_messages
            ):
                raise CompressionError(
                    f"failed to persist compressed transcript for {result_tip_session_id}"
                )
        self.succeed(receipt, result_tip_session_id=result_tip_session_id)
        if rotated:
            setattr(session_entry, "session_id", result_tip_session_id)
            save = getattr(session_store, "_save", None)
            if not callable(save):
                raise CompressionError("session routing projection has no save capability")
            save()
        return rotated

    def terminal(
        self,
        receipt: CompressionReceipt,
        *,
        state: CompressionStateV1,
        outcome: CompressionOutcome,
    ) -> None:
        self._transition(
            receipt,
            target=state,
            result_tip_session_id=None,
            outcome=outcome,
        )

    def query(self, lineage_root_id: str) -> CompressionSnapshotV1:
        if type(lineage_root_id) is not str or not lineage_root_id:
            raise ValueError("lineage_root_id must be non-empty")
        with self._db._lock:
            lineage = self._db._conn.execute(
                "SELECT * FROM core_compression_lineages WHERE runtime_domain_id=? "
                "AND lineage_root_id=?",
                (str(RUNTIME_DOMAIN), lineage_root_id),
            ).fetchone()
            if lineage is None:
                tip = _tip(self._db._conn, lineage_root_id)
                return CompressionSnapshotV1(
                    lineage_root_id,
                    tip,
                    None,
                    None,
                    0,
                    None,
                    None,
                    CompressionStateV1.ABSENT,
                    0,
                    0,
                )
            operation = self._db._conn.execute(
                "SELECT * FROM core_compression_operations WHERE runtime_domain_id=? "
                "AND lineage_root_id=? ORDER BY compression_generation DESC LIMIT 1",
                (str(RUNTIME_DOMAIN), lineage_root_id),
            ).fetchone()
            if operation is None:
                raise CompressionConflict("compression lineage has no latest operation")
            return CompressionSnapshotV1(
                lineage_root_id,
                lineage["current_tip_session_id"],
                operation["execution_id"],
                int(operation["compression_generation"]),
                int(operation["compression_event_sequence"]),
                operation["subject_tip_session_id"],
                operation["result_tip_session_id"],
                CompressionStateV1(operation["state"]),
                int(operation["terminal_revision"]),
                int(lineage["read_watermark"]),
            )


def admit_gateway_compression_if_authoritative(
    ledger_db: SessionDB | object | None,
    *,
    subject_tip_session_id: str,
    request_id: str,
) -> tuple[CoreCompressionCoordinator, CompressionReceipt] | None:
    """Admit only when this candidate owns stable Core authority.

    LEGACY_AUTHORITY and absent domains remain on their finite legacy writer
    until the coordinated retirement CAS.  Shadow never dispatches Core work.
    """

    db = getattr(ledger_db, "_db", ledger_db)
    if type(db) is not SessionDB:
        return None
    repository = CoreExecutionRepository(db)
    try:
        state = AdoptionCoordinator(repository).get_domain(str(RUNTIME_DOMAIN))
    except AdoptionConflict:
        return None
    if state.mode is not AdoptionMode.CORE_AUTHORITY:
        return None
    chain = db._session_lineage_root_to_tip(subject_tip_session_id)
    lineage_root_id = chain[0] if chain else subject_tip_session_id
    coordinator = CoreCompressionCoordinator(db)
    receipt = coordinator.admit(
        CompressionExecutorInputV1(
            "1",
            "session_compress",
            lineage_root_id,
            subject_tip_session_id,
        ),
        request_id=request_id,
    )
    return coordinator, receipt


__all__ = (
    "CompressionConflict",
    "CompressionError",
    "CompressionOutcome",
    "CompressionReceipt",
    "CompressionUnavailable",
    "CoreCompressionCoordinator",
    "admit_gateway_compression_if_authoritative",
)
