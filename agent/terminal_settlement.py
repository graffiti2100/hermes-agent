"""Durable settlement authority for one foreground terminal tool call.

This module is terminal-specific.  It deliberately does not adopt the Core
execution domain: SessionDB supplies the transaction/connection while this
mixin owns canonical identity, generation fencing, settlement receipts,
manual-resume barriers, and the notification outbox.
"""

from __future__ import annotations

import ctypes
import hashlib
import json
import os
import random
import struct
import threading
import uuid
from pathlib import Path
from typing import Any


TERMINAL_EXECUTION_SCHEMA_TAG = "terminal-execution-v2"
MAX_TERMINAL_REVISION = (1 << 63) - 1
TERMINAL_LEASE_SECONDS = 30.0
TERMINAL_LEASE_RENEW_SECONDS = 10.0
TERMINAL_SETTLEMENT_ALLOWANCE_SECONDS = 2.0


class TerminalSettlementError(RuntimeError):
    """Base class for durable terminal-settlement failures."""


class TerminalExecutionBlocked(TerminalSettlementError):
    """A durable open root or manual barrier blocks the requested operation."""


class TerminalSettlementConflict(TerminalSettlementError):
    """Identity, generation, revision, or writer authority did not match."""


def _process_create_time_text(process_id: int) -> str | None:
    """Return exact platform process-start identity for diagnostics only."""
    if os.name == "nt":
        class FILETIME(ctypes.Structure):
            _fields_ = [("low", ctypes.c_uint32), ("high", ctypes.c_uint32)]

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
        kernel32.OpenProcess.restype = ctypes.c_void_p
        kernel32.GetProcessTimes.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(FILETIME),
            ctypes.POINTER(FILETIME),
            ctypes.POINTER(FILETIME),
            ctypes.POINTER(FILETIME),
        ]
        kernel32.GetProcessTimes.restype = ctypes.c_int
        kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
        kernel32.CloseHandle.restype = ctypes.c_int
        handle = kernel32.OpenProcess(0x1000, False, int(process_id))
        if not handle:
            return None
        try:
            created = FILETIME()
            exited = FILETIME()
            kernel = FILETIME()
            user = FILETIME()
            if not kernel32.GetProcessTimes(
                handle,
                ctypes.byref(created),
                ctypes.byref(exited),
                ctypes.byref(kernel),
                ctypes.byref(user),
            ):
                return None
            ticks = (int(created.high) << 32) | int(created.low)
            return f"windows_filetime:{ticks}"
        finally:
            kernel32.CloseHandle(handle)
    try:
        fields = Path(f"/proc/{int(process_id)}/stat").read_text(
            encoding="ascii"
        ).split()
        return f"proc_start_ticks:{fields[21]}"
    except (OSError, IndexError, ValueError):
        return None


def _utf8(value: str, field: str) -> bytes:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field} must be a non-empty string")
    encoded = value.encode("utf-8", errors="strict")
    if len(encoded) > 0xFFFFFFFF:
        raise ValueError(f"{field} exceeds canonical uint32 length")
    return encoded


def _length_prefix(value: bytes) -> bytes:
    if len(value) > 0xFFFFFFFF:
        raise ValueError("canonical field exceeds uint32 length")
    return struct.pack(">I", len(value)) + value


def canonical_request_fingerprint(tool_name: str, arguments: dict[str, Any]) -> str:
    """Hash canonical UTF-8 JSON for an immutable terminal request."""

    if not isinstance(arguments, dict):
        raise ValueError("terminal arguments must be an object")
    payload = json.dumps(
        {"arguments": arguments, "tool_name": tool_name},
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8", errors="strict")
    return hashlib.sha256(payload).hexdigest()


def canonical_execution_id(
    *,
    session_id: str,
    assistant_message_id: int,
    tool_call_id: str,
    tool_call_ordinal: int,
    request_fingerprint: str,
) -> str:
    """Return the v2 identity hash using fixed-width big-endian framing.

    Text fields are strict UTF-8 and prefixed by an unsigned 32-bit big-endian
    byte length.  Numeric fields are unsigned 64-bit big-endian values, also
    prefixed by a uint32 length.  SQLite safety numerics are limited to signed
    63-bit positive integers.
    """

    for value, field in (
        (assistant_message_id, "assistant_message_id"),
        (tool_call_ordinal, "tool_call_ordinal"),
    ):
        if type(value) is not int or value < 0 or value > MAX_TERMINAL_REVISION:
            raise ValueError(f"{field} must be an unsigned 63-bit integer")
    if (
        not isinstance(request_fingerprint, str)
        or len(request_fingerprint) != 64
        or any(ch not in "0123456789abcdef" for ch in request_fingerprint)
    ):
        raise ValueError("request_fingerprint must be lowercase SHA-256 hex")
    parts = (
        _utf8(TERMINAL_EXECUTION_SCHEMA_TAG, "schema_tag"),
        _utf8(session_id, "session_id"),
        struct.pack(">Q", assistant_message_id),
        _utf8(tool_call_id, "tool_call_id"),
        struct.pack(">Q", tool_call_ordinal),
        request_fingerprint.encode("ascii"),
    )
    return hashlib.sha256(b"".join(_length_prefix(part) for part in parts)).hexdigest()


def _db_now(conn) -> float:
    row = conn.execute(
        "SELECT (julianday('now') - 2440587.5) * 86400.0"
    ).fetchone()
    return float(row[0])


def _decode_tool_calls(raw: Any) -> list[dict[str, Any]]:
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise TerminalSettlementConflict("assistant tool_calls are invalid JSON") from exc
    if not isinstance(raw, list):
        raise TerminalSettlementConflict("assistant row has no tool-call list")
    return raw


def _call_parts(call: dict[str, Any]) -> tuple[str, str, dict[str, Any]]:
    if not isinstance(call, dict):
        raise TerminalSettlementConflict("tool call is not an object")
    function = call.get("function")
    if not isinstance(function, dict):
        raise TerminalSettlementConflict("tool call has no function object")
    name = function.get("name")
    call_id = call.get("id")
    arguments = function.get("arguments", "{}")
    if isinstance(arguments, str):
        try:
            arguments = json.loads(arguments or "{}")
        except json.JSONDecodeError as exc:
            raise TerminalSettlementConflict("terminal arguments are invalid JSON") from exc
    if not isinstance(arguments, dict):
        raise TerminalSettlementConflict("terminal arguments must be an object")
    return str(call_id or ""), str(name or ""), arguments


class TerminalSettlementMixin:
    """SessionDB methods for the terminal-specific durable settlement ledger."""

    def _terminal_settlement_matches(
        self,
        execution_id,
        attempt_id,
        generation,
        expected_state_revision,
        result_fingerprint,
    ) -> int:
        binding = getattr(self, "_terminal_settlement_binding", None)
        if binding is None:
            return 0
        return int(
            binding.get("execution_id") == execution_id
            and binding.get("attempt_id") == attempt_id
            and binding.get("generation") == generation
            and binding.get("expected_state_revision") == expected_state_revision
            and binding.get("result_fingerprint") == result_fingerprint
        )

    def _terminal_settlement_bound(self, execution_id) -> int:
        binding = getattr(self, "_terminal_settlement_binding", None)
        return int(binding is not None and binding.get("execution_id") == execution_id)

    def _terminal_guard_message_insert(
        self, conn, *, session_id: str, role: str, tool_call_id: str | None
    ) -> None:
        if role != "tool" or not tool_call_id:
            return
        protected_execution_id = None
        assistant_rows = conn.execute(
            "SELECT id, tool_calls FROM messages WHERE session_id=? "
            "AND role='assistant' AND active=1 AND tool_calls IS NOT NULL "
            "ORDER BY id DESC",
            (session_id,),
        ).fetchall()
        for assistant in assistant_rows:
            calls = _decode_tool_calls(assistant["tool_calls"])
            if not any(_call_parts(call)[0] == tool_call_id for call in calls):
                continue
            root = conn.execute(
                "SELECT execution_id FROM terminal_executions "
                "WHERE assistant_message_id=? AND tool_call_id=?",
                (assistant["id"], tool_call_id),
            ).fetchone()
            if root is not None:
                protected_execution_id = root["execution_id"]
            break
        if protected_execution_id and not self._terminal_settlement_bound(
            protected_execution_id
        ):
            raise TerminalSettlementConflict(
                "matching terminal result requires typed settlement authority"
            )

    def _terminal_guard_session_mutation(
        self, conn, *, session_id: str, operation: str
    ) -> None:
        row = conn.execute(
            "SELECT execution_id, state, resume_barrier_state "
            "FROM terminal_executions WHERE session_id=? "
            "AND (state='open' OR resume_barrier_state IN "
            "('manual_required','acknowledged')) LIMIT 1",
            (session_id,),
        ).fetchone()
        if row is not None:
            raise TerminalExecutionBlocked(
                f"{operation} blocked by terminal execution {row['execution_id']}"
            )

    def _terminal_fault(self, point: str) -> None:
        hook = getattr(self, "_terminal_fault_hook", None)
        if hook is not None:
            hook(point)

    @staticmethod
    def _terminal_row(row) -> dict[str, Any] | None:
        return dict(row) if row is not None else None

    def terminal_get_execution(self, execution_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM terminal_executions WHERE execution_id=?",
                (execution_id,),
            ).fetchone()
        return self._terminal_row(row)

    def terminal_get_execution_by_message(
        self, assistant_message_id: int, tool_call_id: str
    ) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM terminal_executions "
                "WHERE assistant_message_id=? AND tool_call_id=?",
                (assistant_message_id, tool_call_id),
            ).fetchone()
        return self._terminal_row(row)

    def terminal_get_latest_execution_by_tool_call(
        self, session_id: str, tool_call_id: str
    ) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM terminal_executions "
                "WHERE session_id=? AND tool_call_id=? "
                "ORDER BY assistant_message_id DESC LIMIT 1",
                (session_id, tool_call_id),
            ).fetchone()
        return self._terminal_row(row)

    def has_open_terminal_execution(self, session_id: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM terminal_executions "
                "WHERE session_id=? AND state='open' LIMIT 1",
                (session_id,),
            ).fetchone()
        return row is not None

    def get_manual_terminal_resume_barrier(
        self, session_id: str
    ) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT execution_id, session_id, barrier_revision, "
                "explicit_user_turn_id, barrier_acknowledged_at "
                "FROM terminal_executions WHERE session_id=? "
                "AND resume_barrier_state='manual_required' "
                "ORDER BY settled_at DESC, execution_id DESC LIMIT 1",
                (session_id,),
            ).fetchone()
        return self._terminal_row(row)

    def assert_no_open_terminal_execution(
        self,
        session_id: str,
        operation: str,
        *,
        explicit_user_turn_id: str | None = None,
    ) -> None:
        with self._lock:
            row = self._conn.execute(
                "SELECT execution_id, state, resume_barrier_state, "
                "explicit_user_turn_id FROM terminal_executions "
                "WHERE session_id=? AND (state='open' OR "
                "resume_barrier_state IN ('manual_required','acknowledged')) "
                "ORDER BY created_at DESC LIMIT 1",
                (session_id,),
            ).fetchone()
        if row is None:
            return
        if (
            row["state"] == "settled"
            and row["resume_barrier_state"] == "acknowledged"
            and explicit_user_turn_id
            and explicit_user_turn_id == row["explicit_user_turn_id"]
        ):
            return
        raise TerminalExecutionBlocked(
            f"{operation} blocked by terminal execution {row['execution_id']} "
            f"({row['state']}/{row['resume_barrier_state']})"
        )

    def terminal_admit_execution(
        self,
        *,
        session_id: str,
        assistant_message_id: int | None,
        assistant_message: dict[str, Any] | None = None,
        tool_call_id: str,
        tool_call_ordinal: int,
        owner_uuid: str,
        timeout_seconds: float,
        turn_id: str | None = None,
        api_request_id: str | None = None,
    ) -> dict[str, Any]:
        if not session_id or not tool_call_id or not owner_uuid:
            raise ValueError("session_id, tool_call_id, and owner_uuid are required")
        if type(tool_call_ordinal) is not int or tool_call_ordinal < 0:
            raise ValueError("tool_call_ordinal must be a non-negative integer")
        try:
            timeout = float(timeout_seconds)
        except (TypeError, ValueError) as exc:
            raise ValueError("timeout_seconds must be numeric") from exc
        if timeout <= 0:
            raise ValueError("timeout_seconds must be positive")

        def _do(conn):
            now = _db_now(conn)
            session = conn.execute(
                "SELECT id FROM sessions WHERE id=?", (session_id,)
            ).fetchone()
            if session is None:
                raise TerminalSettlementConflict("session does not exist")
            resolved_assistant_message_id = assistant_message_id
            if resolved_assistant_message_id is None:
                if not isinstance(assistant_message, dict):
                    raise TerminalSettlementConflict(
                        "assistant_message is required when no receipt exists"
                    )
                if assistant_message.get("role") != "assistant":
                    raise TerminalSettlementConflict(
                        "terminal admission requires an assistant message"
                    )
                raw_calls = assistant_message.get("tool_calls")
                if not isinstance(raw_calls, list):
                    raise TerminalSettlementConflict(
                        "terminal admission requires structured tool calls"
                    )
                message_kind = assistant_message.get("message_kind")
                if message_kind is None:
                    message_kind = self._derive_display_message_kind(assistant_message)
                cursor = conn.execute(
                    """INSERT INTO messages (
                           session_id, role, content, tool_call_id, tool_calls,
                           tool_name, timestamp, token_count, finish_reason,
                           reasoning, reasoning_content, reasoning_details,
                           codex_reasoning_items, codex_message_items,
                           platform_message_id, observed, message_kind,
                           source_message_id
                       ) VALUES (?, 'assistant', ?, NULL, ?, NULL, ?, ?, ?, ?, ?,
                                 ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        session_id,
                        self._encode_content(assistant_message.get("content")),
                        json.dumps(raw_calls),
                        float(assistant_message.get("timestamp", now)),
                        assistant_message.get("token_count"),
                        assistant_message.get("finish_reason"),
                        assistant_message.get("reasoning"),
                        assistant_message.get("reasoning_content"),
                        json.dumps(assistant_message.get("reasoning_details"))
                        if assistant_message.get("reasoning_details") else None,
                        json.dumps(assistant_message.get("codex_reasoning_items"))
                        if assistant_message.get("codex_reasoning_items") else None,
                        json.dumps(assistant_message.get("codex_message_items"))
                        if assistant_message.get("codex_message_items") else None,
                        assistant_message.get("platform_message_id"),
                        1 if assistant_message.get("observed") else 0,
                        message_kind,
                        assistant_message.get("source_message_id"),
                    ),
                )
                resolved_assistant_message_id = int(cursor.lastrowid)
                conn.execute(
                    """UPDATE sessions SET message_count = message_count + 1,
                       tool_call_count = tool_call_count + ? WHERE id = ?""",
                    (len(raw_calls), session_id),
                )
            blocked = conn.execute(
                "SELECT execution_id FROM terminal_executions WHERE session_id=? "
                "AND (state='open' OR resume_barrier_state IN "
                "('manual_required','acknowledged')) LIMIT 1",
                (session_id,),
            ).fetchone()
            if blocked is not None:
                existing = conn.execute(
                    "SELECT e.*, a.attempt_id, a.lease_revision, a.owner_uuid "
                    "FROM terminal_executions e JOIN terminal_execution_attempts a "
                    "ON a.execution_id=e.execution_id AND a.generation=e.current_generation "
                    "WHERE e.assistant_message_id=? AND e.tool_call_id=?",
                    (resolved_assistant_message_id, tool_call_id),
                ).fetchone()
                if existing is not None and existing["owner_uuid"] == owner_uuid:
                    return dict(existing)
                raise TerminalExecutionBlocked(
                    f"terminal admission blocked by {blocked['execution_id']}"
                )

            assistant = conn.execute(
                "SELECT id, session_id, role, tool_calls FROM messages "
                "WHERE id=? AND session_id=? AND role='assistant' AND active=1",
                (resolved_assistant_message_id, session_id),
            ).fetchone()
            if assistant is None:
                raise TerminalSettlementConflict("exact active assistant row not found")
            calls = _decode_tool_calls(assistant["tool_calls"])
            if len(calls) != 1:
                raise TerminalSettlementConflict(
                    "P1 requires exactly one tool call in the assistant row"
                )
            matching = [idx for idx, call in enumerate(calls) if _call_parts(call)[0] == tool_call_id]
            if matching != [tool_call_ordinal]:
                raise TerminalSettlementConflict(
                    "tool_call_id must occur exactly once at the supplied ordinal"
                )
            call_id, tool_name, arguments = _call_parts(calls[tool_call_ordinal])
            if call_id != tool_call_id or tool_name != "terminal":
                raise TerminalSettlementConflict("P1 admission is terminal-only")
            if bool(arguments.get("background", False)):
                raise TerminalSettlementConflict("P1 excludes background terminal calls")
            request_fingerprint = canonical_request_fingerprint(tool_name, arguments)
            execution_id = canonical_execution_id(
                session_id=session_id,
                assistant_message_id=resolved_assistant_message_id,
                tool_call_id=tool_call_id,
                tool_call_ordinal=tool_call_ordinal,
                request_fingerprint=request_fingerprint,
            )
            canonical_arguments = json.dumps(
                arguments,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
                sort_keys=True,
            )
            duplicate = conn.execute(
                "SELECT * FROM terminal_executions WHERE execution_id=?",
                (execution_id,),
            ).fetchone()
            if duplicate is not None:
                if duplicate["request_fingerprint"] != request_fingerprint:
                    raise TerminalSettlementConflict("terminal identity conflict")
                attempt = conn.execute(
                    "SELECT * FROM terminal_execution_attempts "
                    "WHERE execution_id=? AND generation=?",
                    (execution_id, duplicate["current_generation"]),
                ).fetchone()
                return {**dict(duplicate), **dict(attempt)}

            attempt_id = str(uuid.uuid4())
            settlement_deadline = now + timeout + TERMINAL_SETTLEMENT_ALLOWANCE_SECONDS
            lease_expires_at = now + TERMINAL_LEASE_SECONDS
            conn.execute(
                """INSERT INTO terminal_executions (
                       execution_id, session_id, assistant_message_id,
                       tool_call_id, tool_call_ordinal, tool_name,
                       canonical_arguments, request_fingerprint, turn_id,
                       api_request_id, state, current_generation,
                       state_revision, terminal_revision, timeout_seconds,
                       settlement_deadline, resume_barrier_state,
                       barrier_revision, created_at, updated_at
                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', 1, 1, 0,
                             ?, ?, 'none', 0, ?, ?)""",
                (
                    execution_id,
                    session_id,
                    resolved_assistant_message_id,
                    tool_call_id,
                    tool_call_ordinal,
                    tool_name,
                    canonical_arguments,
                    request_fingerprint,
                    turn_id,
                    api_request_id,
                    timeout,
                    settlement_deadline,
                    now,
                    now,
                ),
            )
            self._terminal_fault("after_root_insert")
            conn.execute(
                """INSERT INTO terminal_execution_attempts (
                       attempt_id, execution_id, generation, owner_uuid,
                       process_id, process_create_time, state, lease_revision,
                       lease_expires_at, created_at, updated_at
                   ) VALUES (?, ?, 1, ?, ?, ?, 'active', 1, ?, ?, ?)""",
                (
                    attempt_id,
                    execution_id,
                    owner_uuid,
                    os.getpid(),
                    _process_create_time_text(os.getpid()),
                    lease_expires_at,
                    now,
                    now,
                ),
            )
            self._terminal_fault("after_attempt_insert")
            return {
                "execution_id": execution_id,
                "session_id": session_id,
                "assistant_message_id": resolved_assistant_message_id,
                "tool_call_id": tool_call_id,
                "attempt_id": attempt_id,
                "generation": 1,
                "state_revision": 1,
                "lease_revision": 1,
                "lease_expires_at": lease_expires_at,
                "settlement_deadline": settlement_deadline,
                "request_fingerprint": request_fingerprint,
            }

        return self._execute_write(_do)

    @staticmethod
    def _terminal_receipt(root) -> dict[str, Any]:
        return {
            "execution_id": root["execution_id"],
            "session_id": root["session_id"],
            "result_message_id": root["result_message_id"],
            "result_fingerprint": root["result_fingerprint"],
            "outcome": root["outcome"],
            "terminal_revision": root["terminal_revision"],
            "state_revision": root["state_revision"],
        }

    def _terminal_settle_in_conn(
        self,
        conn,
        *,
        root,
        attempt_id: str,
        generation: int,
        owner_uuid: str,
        expected_state_revision: int,
        content: str,
        outcome: str,
        settled_by: str,
        now: float,
    ) -> dict[str, Any]:
        if outcome not in {"succeeded", "failed", "cancelled", "outcome_unknown"}:
            raise ValueError("invalid terminal outcome")
        if settled_by not in {"executor", "supervisor"}:
            raise ValueError("invalid terminal settlement owner")
        if root["state_revision"] >= MAX_TERMINAL_REVISION:
            raise TerminalSettlementConflict("terminal state revision overflow")
        result_fingerprint = hashlib.sha256(content.encode("utf-8", errors="strict")).hexdigest()
        attempt = conn.execute(
            "SELECT * FROM terminal_execution_attempts WHERE attempt_id=?",
            (attempt_id,),
        ).fetchone()
        if (
            root["state"] != "open"
            or root["current_generation"] != generation
            or root["state_revision"] != expected_state_revision
            or attempt is None
            or attempt["execution_id"] != root["execution_id"]
            or attempt["generation"] != generation
            or attempt["owner_uuid"] != owner_uuid
            or attempt["state"] not in {"active", "settled"}
        ):
            raise TerminalSettlementConflict("stale terminal settlement authority")
        self._terminal_settlement_binding = {
            "execution_id": root["execution_id"],
            "attempt_id": attempt_id,
            "generation": generation,
            "expected_state_revision": expected_state_revision,
            "result_fingerprint": result_fingerprint,
        }
        settlement_write_token = uuid.uuid4().hex
        authority = conn.execute(
            "UPDATE terminal_executions SET settlement_write_token=? "
            "WHERE execution_id=? AND state='open' AND state_revision=? "
            "AND current_generation=? AND settlement_write_token IS NULL",
            (
                settlement_write_token,
                root["execution_id"],
                expected_state_revision,
                generation,
            ),
        )
        if authority.rowcount != 1:
            raise TerminalSettlementConflict("terminal settlement writer token lost CAS")
        cursor = conn.execute(
            """INSERT INTO messages (
                   session_id, role, content, tool_call_id, tool_name,
                   timestamp, active, compacted, message_kind, source_message_id
                ) VALUES (?, 'tool', ?, ?, 'terminal', ?, 1, 0, ?, ?)""",
            (
                root["session_id"],
                content,
                root["tool_call_id"],
                now,
                f"terminal_settlement:{settlement_write_token}",
                root["assistant_message_id"],
            ),
        )
        result_message_id = int(cursor.lastrowid)
        self._terminal_fault("after_result_insert")
        conn.execute(
            "UPDATE messages SET message_kind=NULL WHERE id=?",
            (result_message_id,),
        )
        conn.execute(
            "UPDATE sessions SET message_count=message_count+1 WHERE id=?",
            (root["session_id"],),
        )
        conn.execute(
            "UPDATE terminal_execution_attempts SET state='settled', "
            "updated_at=?, settled_at=? WHERE attempt_id=?",
            (now, now, attempt_id),
        )
        barrier_state = "manual_required" if outcome == "outcome_unknown" else "none"
        barrier_revision = 1 if outcome == "outcome_unknown" else 0
        terminal_revision = int(root["terminal_revision"]) + 1
        state_revision = int(root["state_revision"]) + 1
        conn.execute(
            """UPDATE terminal_executions SET
                   state='settled', state_revision=?, terminal_revision=?,
                   result_message_id=?, result_fingerprint=?, outcome=?,
                   settled_by=?, settled_at=?, updated_at=?,
                   resume_barrier_state=?, barrier_revision=?,
                   settlement_write_token=NULL
               WHERE execution_id=? AND state='open' AND state_revision=?
                   AND current_generation=?""",
            (
                state_revision,
                terminal_revision,
                result_message_id,
                result_fingerprint,
                outcome,
                settled_by,
                now,
                now,
                barrier_state,
                barrier_revision,
                root["execution_id"],
                expected_state_revision,
                generation,
            ),
        )
        if outcome == "outcome_unknown":
            conn.execute(
                "UPDATE continuation_leases SET state='cancelled', cancelled_at=?, "
                "updated_at=?, terminal_reason='terminal outcome unknown' "
                "WHERE session_id=? AND state IN "
                "('armed','triggered','claimed','running')",
                (now, now, root["session_id"]),
            )
            conn.execute(
                "UPDATE sessions SET ended_at=COALESCE(ended_at, ?), "
                "end_reason=CASE WHEN ended_at IS NULL THEN 'orphaned_tool_call' "
                "ELSE end_reason END WHERE id=?",
                (now, root["session_id"]),
            )
            conn.execute(
                """UPDATE completion_events SET
                       delivery_state='disposed', claim_id=NULL, claimant_id=NULL,
                       claim_expires_at=NULL, disposed_at=?, updated_at=?,
                       user_visible_disposition='suppressed',
                       last_error_category='terminal_outcome_unknown'
                   WHERE origin_session_id=?
                     AND delivery_mode='session_inbox'
                     AND delivery_state IN ('pending','claimed')""",
                (now, now, root["session_id"]),
            )
        payload = json.dumps(
            {
                "execution_id": root["execution_id"],
                "outcome": outcome,
                "result_fingerprint": result_fingerprint,
                "result_message_id": result_message_id,
                "terminal_revision": terminal_revision,
            },
            separators=(",", ":"),
            sort_keys=True,
        )
        payload_fingerprint = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        conn.execute(
            """INSERT INTO terminal_settlement_outbox (
                   execution_id, terminal_revision, payload_json,
                   payload_fingerprint, state, claim_revision,
                   delivery_attempts, created_at, updated_at
               ) VALUES (?, ?, ?, ?, 'pending', 0, 0, ?, ?)""",
            (root["execution_id"], terminal_revision, payload, payload_fingerprint, now, now),
        )
        self._terminal_fault("after_outbox_insert")
        settled = conn.execute(
            "SELECT * FROM terminal_executions WHERE execution_id=?",
            (root["execution_id"],),
        ).fetchone()
        return self._terminal_receipt(settled)

    def terminal_settle_execution(
        self,
        *,
        execution_id: str,
        attempt_id: str,
        generation: int,
        owner_uuid: str,
        expected_state_revision: int,
        content: Any,
        outcome: str,
        settled_by: str,
    ) -> dict[str, Any]:
        if not isinstance(content, str):
            content = json.dumps(content, ensure_ascii=False, separators=(",", ":"))
        result_fingerprint = hashlib.sha256(content.encode("utf-8", errors="strict")).hexdigest()

        def _do(conn):
            now = _db_now(conn)
            root = conn.execute(
                "SELECT * FROM terminal_executions WHERE execution_id=?",
                (execution_id,),
            ).fetchone()
            if root is None:
                raise TerminalSettlementConflict("terminal execution not found")
            if root["state"] == "settled":
                if (
                    root["result_fingerprint"] == result_fingerprint
                    and root["outcome"] == outcome
                    and root["settled_by"] == settled_by
                ):
                    return self._terminal_receipt(root)
                raise TerminalSettlementConflict("terminal result fingerprint conflict")
            return self._terminal_settle_in_conn(
                conn,
                root=root,
                attempt_id=attempt_id,
                generation=generation,
                owner_uuid=owner_uuid,
                expected_state_revision=expected_state_revision,
                content=content,
                outcome=outcome,
                settled_by=settled_by,
                now=now,
            )

        try:
            return self._execute_write(_do)
        finally:
            self._terminal_settlement_binding = None

    def terminal_renew_attempt(
        self,
        *,
        execution_id: str,
        attempt_id: str,
        generation: int,
        owner_uuid: str,
        expected_lease_revision: int,
    ) -> dict[str, Any]:
        def _do(conn):
            now = _db_now(conn)
            if expected_lease_revision >= MAX_TERMINAL_REVISION:
                raise TerminalSettlementConflict("terminal lease revision overflow")
            cursor = conn.execute(
                """UPDATE terminal_execution_attempts
                   SET lease_revision=lease_revision+1, lease_expires_at=?, updated_at=?
                   WHERE attempt_id=? AND execution_id=? AND generation=?
                     AND owner_uuid=? AND state='active' AND lease_revision=?
                     AND lease_expires_at>? AND EXISTS (
                         SELECT 1 FROM terminal_executions e
                         WHERE e.execution_id=? AND e.state='open'
                           AND e.current_generation=?
                     )""",
                (
                    now + TERMINAL_LEASE_SECONDS,
                    now,
                    attempt_id,
                    execution_id,
                    generation,
                    owner_uuid,
                    expected_lease_revision,
                    now,
                    execution_id,
                    generation,
                ),
            )
            if cursor.rowcount != 1:
                raise TerminalSettlementConflict("terminal lease renewal lost authority")
            row = conn.execute(
                "SELECT * FROM terminal_execution_attempts WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            return dict(row)

        return self._execute_write(_do)

    def acknowledge_manual_terminal_resume_and_append_user_turn(
        self,
        *,
        execution_id: str,
        expected_barrier_revision: int,
        explicit_user_turn_id: str,
        content: Any,
        timestamp: float | None = None,
    ) -> dict[str, Any]:
        """Acknowledge, reopen, and durably admit one explicit user turn.

        These writes intentionally share one BEGIN IMMEDIATE transaction.  A
        crash can therefore leave either the manual barrier intact or the exact
        new user turn durable, never an acknowledgement without its turn.
        """
        if not explicit_user_turn_id:
            raise ValueError("explicit_user_turn_id is required")
        stored_content = self._encode_content(content)

        def _do(conn):
            now = _db_now(conn)
            message_timestamp = float(timestamp) if timestamp is not None else now
            if expected_barrier_revision >= MAX_TERMINAL_REVISION:
                raise TerminalSettlementConflict("terminal barrier revision overflow")
            cursor = conn.execute(
                """UPDATE terminal_executions SET
                       resume_barrier_state='none',
                       barrier_revision=barrier_revision+1,
                       explicit_user_turn_id=?, barrier_acknowledged_at=?, updated_at=?
                   WHERE execution_id=? AND state='settled'
                     AND resume_barrier_state='manual_required'
                     AND barrier_revision=?""",
                (
                    explicit_user_turn_id,
                    now,
                    now,
                    execution_id,
                    expected_barrier_revision,
                ),
            )
            if cursor.rowcount != 1:
                raise TerminalSettlementConflict("manual barrier user-turn CAS lost")
            root = conn.execute(
                "SELECT * FROM terminal_executions WHERE execution_id=?",
                (execution_id,),
            ).fetchone()
            message = conn.execute(
                """INSERT INTO messages (
                       session_id, role, content, timestamp, active, compacted,
                       message_kind
                   ) VALUES (?, 'user', ?, ?, 1, 0, 'user')""",
                (root["session_id"], stored_content, message_timestamp),
            )
            message_id = int(message.lastrowid)
            conn.execute(
                """UPDATE sessions SET ended_at=NULL, end_reason=NULL,
                       message_count=message_count+1 WHERE id=?""",
                (root["session_id"],),
            )
            return {
                "execution_id": execution_id,
                "session_id": root["session_id"],
                "barrier_revision": root["barrier_revision"],
                "explicit_user_turn_id": root["explicit_user_turn_id"],
                "user_message_id": message_id,
            }

        return self._execute_write(_do)

    def terminal_reconcile_expired(self, *, limit: int = 100) -> list[dict[str, Any]]:
        if type(limit) is not int or limit < 1 or limit > 1000:
            raise ValueError("limit must be between 1 and 1000")
        with self._lock:
            rows = self._conn.execute(
                """SELECT e.execution_id FROM terminal_executions e
                   JOIN terminal_execution_attempts a
                     ON a.execution_id=e.execution_id
                    AND a.generation=e.current_generation
                    AND a.state='active'
                   WHERE e.state='open'
                     AND e.settlement_deadline <= (julianday('now') - 2440587.5) * 86400.0
                     AND a.lease_expires_at <= (julianday('now') - 2440587.5) * 86400.0
                   ORDER BY e.settlement_deadline, e.execution_id LIMIT ?""",
                (limit,),
            ).fetchall()
        receipts: list[dict[str, Any]] = []
        for candidate in rows:
            execution_id = candidate["execution_id"]
            supervisor_owner = f"supervisor:{uuid.uuid4()}"

            def _do(conn):
                now = _db_now(conn)
                root = conn.execute(
                    "SELECT * FROM terminal_executions WHERE execution_id=?",
                    (execution_id,),
                ).fetchone()
                if root is None or root["state"] != "open":
                    return None
                attempt = conn.execute(
                    "SELECT * FROM terminal_execution_attempts WHERE execution_id=? "
                    "AND generation=? AND state='active'",
                    (execution_id, root["current_generation"]),
                ).fetchone()
                if (
                    attempt is None
                    or root["settlement_deadline"] > now
                    or attempt["lease_expires_at"] > now
                ):
                    return None
                if (
                    root["current_generation"] >= MAX_TERMINAL_REVISION
                    or root["state_revision"] > MAX_TERMINAL_REVISION - 2
                ):
                    raise TerminalSettlementConflict("terminal generation/revision overflow")
                old_generation = int(root["current_generation"])
                new_generation = old_generation + 1
                takeover_revision = int(root["state_revision"]) + 1
                conn.execute(
                    "UPDATE terminal_execution_attempts SET state='fenced', "
                    "updated_at=?, fenced_at=? WHERE attempt_id=? AND state='active'",
                    (now, now, attempt["attempt_id"]),
                )
                supervisor_attempt_id = str(uuid.uuid4())
                conn.execute(
                    """INSERT INTO terminal_execution_attempts (
                           attempt_id, execution_id, generation, owner_uuid,
                           process_id, process_create_time, state, lease_revision,
                           lease_expires_at, created_at, updated_at
                       ) VALUES (?, ?, ?, ?, ?, ?, 'active', 1, ?, ?, ?)""",
                    (
                        supervisor_attempt_id,
                        execution_id,
                        new_generation,
                        supervisor_owner,
                        os.getpid(),
                        _process_create_time_text(os.getpid()),
                        now,
                        now,
                        now,
                    ),
                )
                cursor = conn.execute(
                    "UPDATE terminal_executions SET current_generation=?, "
                    "state_revision=?, updated_at=? WHERE execution_id=? "
                    "AND state='open' AND current_generation=? AND state_revision=?",
                    (
                        new_generation,
                        takeover_revision,
                        now,
                        execution_id,
                        old_generation,
                        root["state_revision"],
                    ),
                )
                if cursor.rowcount != 1:
                    return None
                root = conn.execute(
                    "SELECT * FROM terminal_executions WHERE execution_id=?",
                    (execution_id,),
                ).fetchone()
                content = json.dumps(
                    {
                        "cleanup_confirmed": False,
                        "error": "Terminal execution outcome is unknown after restart reconciliation.",
                        "exit_code": None,
                        "retry_safe": False,
                        "settled_by": "terminal_supervisor",
                        "status": "outcome_unknown",
                        "turn_terminal": True,
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                    sort_keys=True,
                )
                return self._terminal_settle_in_conn(
                    conn,
                    root=root,
                    attempt_id=supervisor_attempt_id,
                    generation=new_generation,
                    owner_uuid=supervisor_owner,
                    expected_state_revision=takeover_revision,
                    content=content,
                    outcome="outcome_unknown",
                    settled_by="supervisor",
                    now=now,
                )

            try:
                receipt = self._execute_write(_do)
                if receipt is not None:
                    receipts.append(receipt)
            finally:
                self._terminal_settlement_binding = None
        return receipts

    def terminal_list_outbox(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM terminal_settlement_outbox "
                "ORDER BY created_at, execution_id, terminal_revision"
            ).fetchall()
        return [dict(row) for row in rows]

    def terminal_claim_outbox(
        self, *, claimant_id: str, limit: int = 100, lease_seconds: float = 30.0
    ) -> list[dict[str, Any]]:
        if not claimant_id:
            raise ValueError("claimant_id is required")

        def _do(conn):
            now = _db_now(conn)
            rows = conn.execute(
                """SELECT execution_id, terminal_revision, claim_revision
                   FROM terminal_settlement_outbox
                   WHERE state='pending' OR
                         (state='claimed' AND claim_expires_at<=?)
                   ORDER BY created_at, execution_id, terminal_revision LIMIT ?""",
                (now, limit),
            ).fetchall()
            claimed = []
            for row in rows:
                if row["claim_revision"] >= MAX_TERMINAL_REVISION:
                    raise TerminalSettlementConflict("terminal outbox claim revision overflow")
                claim_id = str(uuid.uuid4())
                revision = int(row["claim_revision"]) + 1
                cursor = conn.execute(
                    """UPDATE terminal_settlement_outbox SET
                           state='claimed', claim_id=?, claimant_id=?,
                           claim_revision=?, claim_expires_at=?,
                           delivery_attempts=delivery_attempts+1, updated_at=?
                       WHERE execution_id=? AND terminal_revision=?
                         AND claim_revision=? AND
                         (state='pending' OR (state='claimed' AND claim_expires_at<=?))""",
                    (
                        claim_id,
                        claimant_id,
                        revision,
                        now + float(lease_seconds),
                        now,
                        row["execution_id"],
                        row["terminal_revision"],
                        row["claim_revision"],
                        now,
                    ),
                )
                if cursor.rowcount == 1:
                    claimed.append(
                        dict(
                            conn.execute(
                                "SELECT * FROM terminal_settlement_outbox "
                                "WHERE execution_id=? AND terminal_revision=?",
                                (row["execution_id"], row["terminal_revision"]),
                            ).fetchone()
                        )
                    )
            return claimed

        return self._execute_write(_do)

    def terminal_mark_outbox_delivered(
        self,
        *,
        execution_id: str,
        terminal_revision: int,
        claim_id: str,
        expected_claim_revision: int,
    ) -> bool:
        def _do(conn):
            now = _db_now(conn)
            return conn.execute(
                """UPDATE terminal_settlement_outbox SET
                       state='delivered', delivered_at=?, updated_at=?
                   WHERE execution_id=? AND terminal_revision=?
                     AND state='claimed' AND claim_id=? AND claim_revision=?""",
                (
                    now,
                    now,
                    execution_id,
                    terminal_revision,
                    claim_id,
                    expected_claim_revision,
                ),
            ).rowcount == 1

        return bool(self._execute_write(_do))

    def terminal_release_outbox_claim(
        self,
        *,
        execution_id: str,
        terminal_revision: int,
        claim_id: str,
        expected_claim_revision: int,
        error: str,
    ) -> bool:
        """Release one failed delivery for at-least-once retry with poison evidence."""
        error_text = str(error).strip()
        if not error_text:
            raise ValueError("outbox delivery error is required")

        def _do(conn):
            now = _db_now(conn)
            return conn.execute(
                """UPDATE terminal_settlement_outbox SET
                       state='pending', claim_id=NULL, claimant_id=NULL,
                       claim_expires_at=NULL, last_error=?, updated_at=?
                   WHERE execution_id=? AND terminal_revision=?
                     AND state='claimed' AND claim_id=? AND claim_revision=?""",
                (
                    error_text[:2000],
                    now,
                    execution_id,
                    terminal_revision,
                    claim_id,
                    expected_claim_revision,
                ),
            ).rowcount == 1

        return bool(self._execute_write(_do))


class TerminalExecutionSupervisor:
    """Bounded periodic reconciler for one canonical SessionDB path."""

    def __init__(
        self,
        db,
        *,
        interval_seconds: float = 5.0,
        batch_size: int = 100,
        jitter_ratio: float = 0.1,
        outbox_handler=None,
    ):
        self.db = db
        self.interval_seconds = float(interval_seconds)
        self.batch_size = int(batch_size)
        self.jitter_ratio = max(0.0, min(float(jitter_ratio), 0.5))
        self.outbox_handler = outbox_handler
        self._outbox_claimant_id = f"terminal-supervisor:{uuid.uuid4()}"
        self.ready = threading.Event()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.last_error: BaseException | None = None

    def reconcile_startup(self) -> list[dict[str, Any]]:
        try:
            receipts = self.db.terminal_reconcile_expired(limit=self.batch_size)
            self._deliver_outbox()
        except BaseException as exc:
            self.last_error = exc
            self.ready.clear()
            raise
        self.last_error = None
        self.ready.set()
        return receipts

    def _deliver_outbox(self) -> None:
        if self.outbox_handler is None:
            return
        claims = self.db.terminal_claim_outbox(
            claimant_id=self._outbox_claimant_id,
            limit=self.batch_size,
            lease_seconds=max(self.interval_seconds * 3.0, 15.0),
        )
        for claim in claims:
            try:
                delivered = bool(self.outbox_handler(dict(claim)))
                if not delivered:
                    raise RuntimeError("terminal settlement has no active delivery target")
                marked = self.db.terminal_mark_outbox_delivered(
                    execution_id=claim["execution_id"],
                    terminal_revision=claim["terminal_revision"],
                    claim_id=claim["claim_id"],
                    expected_claim_revision=claim["claim_revision"],
                )
                if not marked:
                    raise TerminalSettlementConflict(
                        "terminal outbox delivery acknowledgement lost claim"
                    )
            except Exception as exc:
                self.db.terminal_release_outbox_claim(
                    execution_id=claim["execution_id"],
                    terminal_revision=claim["terminal_revision"],
                    claim_id=claim["claim_id"],
                    expected_claim_revision=claim["claim_revision"],
                    error=str(exc),
                )

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self.reconcile_startup()
        self._stop.clear()

        def _run() -> None:
            while True:
                spread = self.interval_seconds * self.jitter_ratio
                wait_seconds = max(
                    0.01,
                    self.interval_seconds + random.uniform(-spread, spread),
                )
                if self._stop.wait(wait_seconds):
                    break
                try:
                    self.db.terminal_reconcile_expired(limit=self.batch_size)
                    self._deliver_outbox()
                    self.last_error = None
                    self.ready.set()
                except BaseException as exc:
                    self.last_error = exc
                    self.ready.clear()

        self._thread = threading.Thread(
            target=_run,
            name=f"terminal-supervisor-{hash(str(self.db.db_path)) & 0xffff:x}",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=max(0.0, float(timeout)))
            if thread.is_alive():
                raise TimeoutError("terminal supervisor did not stop before DB close")
        self._thread = None


__all__ = [
    "MAX_TERMINAL_REVISION",
    "TERMINAL_LEASE_RENEW_SECONDS",
    "TERMINAL_LEASE_SECONDS",
    "TerminalExecutionBlocked",
    "TerminalExecutionSupervisor",
    "TerminalSettlementConflict",
    "TerminalSettlementMixin",
    "canonical_execution_id",
    "canonical_request_fingerprint",
]
