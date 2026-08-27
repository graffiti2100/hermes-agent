"""Durable foreground-terminal settlement contracts (P1 v2)."""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from agent.terminal_settlement import (
    MAX_TERMINAL_REVISION,
    TerminalExecutionBlocked,
    TerminalExecutionSupervisor,
    TerminalSettlementConflict,
    canonical_execution_id,
    canonical_request_fingerprint,
)
from hermes_state import SessionDB


_TERMINAL_GUARD_TRIGGERS = (
    "terminal_guard_tool_result_insert",
    "terminal_guard_assistant_update",
    "terminal_guard_assistant_delete",
    "terminal_guard_result_update",
    "terminal_guard_result_delete",
    "terminal_guard_session_reopen",
    "terminal_guard_session_delete",
)

_LEGACY_UDF_TRIGGER = """
CREATE TRIGGER terminal_guard_tool_result_insert
BEFORE INSERT ON messages
WHEN NEW.role = 'tool'
 AND NEW.tool_call_id IS NOT NULL
 AND EXISTS (
     SELECT 1 FROM terminal_executions e
     WHERE e.session_id = NEW.session_id
       AND e.tool_call_id = NEW.tool_call_id
 )
 AND NOT EXISTS (
     SELECT 1 FROM terminal_executions e
     WHERE e.session_id = NEW.session_id
       AND e.tool_call_id = NEW.tool_call_id
       AND terminal_settlement_bound(e.execution_id) = 1
 )
BEGIN
    SELECT RAISE(ABORT, 'terminal result requires typed settlement authority');
END;
"""


def _call(call_id: str = "call-7", *, background: bool = False) -> dict:
    return {
        "id": call_id,
        "type": "function",
        "function": {
            "name": "terminal",
            "arguments": json.dumps(
                {"command": "printf ok", "background": background},
                separators=(",", ":"),
                sort_keys=True,
            ),
        },
    }


def _db(tmp_path: Path) -> SessionDB:
    db = SessionDB(tmp_path / "state.db")
    db.create_session("s1", "cli")
    return db


def _assistant(db: SessionDB, *calls: dict) -> int:
    return db.append_message(
        "s1",
        role="assistant",
        content="",
        tool_calls=list(calls),
        finish_reason="tool_calls",
    )


def _admit(db: SessionDB, assistant_id: int, *, call_id: str = "call-7") -> dict:
    return db.terminal_admit_execution(
        session_id="s1",
        assistant_message_id=assistant_id,
        tool_call_id=call_id,
        tool_call_ordinal=0,
        owner_uuid="owner-a",
        timeout_seconds=30.0,
        turn_id="turn-1",
        api_request_id="request-1",
    )


def _replace_terminal_guards_with_drift(db_path: Path) -> None:
    conn = sqlite3.connect(db_path)
    try:
        for trigger_name in _TERMINAL_GUARD_TRIGGERS:
            conn.execute(f'DROP TRIGGER IF EXISTS "{trigger_name}"')
            conn.execute(
                f'''CREATE TRIGGER "{trigger_name}" BEFORE INSERT ON messages
                    WHEN 0 BEGIN
                    SELECT RAISE(ABORT, 'legacy-terminal-guard-drift');
                    END'''
            )
        conn.commit()
    finally:
        conn.close()


def test_intermediate_p1_legacy_udf_trigger_is_reconciled_on_open(tmp_path: Path):
    db_path = tmp_path / "state.db"
    db = SessionDB(db_path)
    db.create_session("s1", "cli")
    db.close()
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("DROP TRIGGER terminal_guard_tool_result_insert")
        conn.executescript(_LEGACY_UDF_TRIGGER)
        conn.commit()
    finally:
        conn.close()

    reopened = SessionDB(db_path)
    try:
        sql = reopened._conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
            ("terminal_guard_tool_result_insert",),
        ).fetchone()[0]
        assert "terminal_settlement_bound" not in sql
        assert "settlement_write_token" in sql
        assert "source_message_id" in sql

        admission = _admit(reopened, _assistant(reopened, _call()))
        settled = reopened.terminal_settle_execution(
            execution_id=admission["execution_id"],
            attempt_id=admission["attempt_id"],
            generation=admission["generation"],
            owner_uuid="owner-a",
            expected_state_revision=admission["state_revision"],
            content='{"status":"ok"}',
            outcome="succeeded",
            settled_by="executor",
        )
        execution = reopened.terminal_get_execution(admission["execution_id"])
        assert execution["state"] == "settled"
        assert settled["result_message_id"] == execution["result_message_id"]
        assert len(
            [m for m in reopened.get_messages("s1") if m["role"] == "tool"]
        ) == 1
    finally:
        reopened.close()


def test_all_terminal_guard_triggers_are_declaratively_reconciled(tmp_path: Path):
    db_path = tmp_path / "state.db"
    db = SessionDB(db_path)
    db.close()
    _replace_terminal_guards_with_drift(db_path)

    reopened = SessionDB(db_path)
    try:
        rows = reopened._conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='trigger' "
            f"AND name IN ({','.join('?' for _ in _TERMINAL_GUARD_TRIGGERS)})",
            _TERMINAL_GUARD_TRIGGERS,
        ).fetchall()
        assert {row["name"] for row in rows} == set(_TERMINAL_GUARD_TRIGGERS)
        assert all("legacy-terminal-guard-drift" not in row["sql"] for row in rows)
    finally:
        reopened.close()


def test_pre_p1_database_adds_source_column_before_terminal_guard_use(tmp_path: Path):
    db_path = tmp_path / "state.db"
    db = SessionDB(db_path)
    db.close()
    conn = sqlite3.connect(db_path)
    try:
        for trigger_name in _TERMINAL_GUARD_TRIGGERS:
            conn.execute(f'DROP TRIGGER IF EXISTS "{trigger_name}"')
        conn.execute("DROP TABLE terminal_settlement_outbox")
        conn.execute("DROP TABLE terminal_execution_attempts")
        conn.execute("DROP TABLE terminal_executions")
        conn.execute("ALTER TABLE messages DROP COLUMN source_message_id")
        conn.commit()
    finally:
        conn.close()

    upgraded = SessionDB(db_path)
    try:
        columns = {
            row["name"] for row in upgraded._conn.execute("PRAGMA table_info(messages)")
        }
        triggers = {
            row["name"]
            for row in upgraded._conn.execute(
                "SELECT name FROM sqlite_master WHERE type='trigger' "
                f"AND name IN ({','.join('?' for _ in _TERMINAL_GUARD_TRIGGERS)})",
                _TERMINAL_GUARD_TRIGGERS,
            )
        }
        assert "source_message_id" in columns
        assert triggers == set(_TERMINAL_GUARD_TRIGGERS)
    finally:
        upgraded.close()


def test_concurrent_opens_serialize_terminal_guard_reconciliation(tmp_path: Path):
    db_path = tmp_path / "state.db"
    db = SessionDB(db_path)
    db.close()
    _replace_terminal_guards_with_drift(db_path)
    barrier = threading.Barrier(2)
    errors: list[BaseException] = []

    def open_peer() -> None:
        try:
            barrier.wait(timeout=5)
            peer = SessionDB(db_path)
            peer.close()
        except BaseException as exc:
            errors.append(exc)

    peers = [threading.Thread(target=open_peer) for _ in range(2)]
    for peer in peers:
        peer.start()
    for peer in peers:
        peer.join(timeout=10)

    assert all(not peer.is_alive() for peer in peers)
    assert errors == []
    conn = sqlite3.connect(db_path)
    try:
        rows = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' "
            f"AND name IN ({','.join('?' for _ in _TERMINAL_GUARD_TRIGGERS)})",
            _TERMINAL_GUARD_TRIGGERS,
        ).fetchall()
        assert len(rows) == len(_TERMINAL_GUARD_TRIGGERS)
        assert all("legacy-terminal-guard-drift" not in row[0] for row in rows)
    finally:
        conn.close()


def test_current_terminal_guards_do_not_churn_schema_on_reopen(tmp_path: Path):
    db_path = tmp_path / "state.db"
    db = SessionDB(db_path)
    before = db._conn.execute("PRAGMA schema_version").fetchone()[0]
    db.close()

    reopened = SessionDB(db_path)
    try:
        after = reopened._conn.execute("PRAGMA schema_version").fetchone()[0]
        assert after == before
    finally:
        reopened.close()


def test_crash_during_terminal_guard_reconciliation_rolls_back_all_ddl(
    tmp_path: Path,
):
    db_path = tmp_path / "state.db"
    db = SessionDB(db_path)
    db.close()
    _replace_terminal_guards_with_drift(db_path)
    script = tmp_path / "crash_schema_reconcile.py"
    script.write_text(
        "import os, sys\n"
        "from pathlib import Path\n"
        "from hermes_state import SessionDB\n"
        "original = SessionDB._repair_declared_trigger\n"
        "def crash_after_second_terminal_guard(cursor, trigger_name):\n"
        "    original(cursor, trigger_name)\n"
        "    if trigger_name == 'terminal_guard_assistant_update':\n"
        "        os._exit(91)\n"
        "SessionDB._repair_declared_trigger = staticmethod("
        "crash_after_second_terminal_guard)\n"
        "SessionDB(Path(sys.argv[1]))\n",
        encoding="utf-8",
    )
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2])
    crashed = subprocess.run(
        [sys.executable, str(script), str(db_path)],
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
        env=env,
    )
    assert crashed.returncode == 91

    conn = sqlite3.connect(db_path)
    try:
        rows = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' "
            f"AND name IN ({','.join('?' for _ in _TERMINAL_GUARD_TRIGGERS)})",
            _TERMINAL_GUARD_TRIGGERS,
        ).fetchall()
        assert len(rows) == len(_TERMINAL_GUARD_TRIGGERS)
        assert all("legacy-terminal-guard-drift" in row[0] for row in rows)
    finally:
        conn.close()

    repaired = SessionDB(db_path)
    try:
        rows = repaired._conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' "
            f"AND name IN ({','.join('?' for _ in _TERMINAL_GUARD_TRIGGERS)})",
            _TERMINAL_GUARD_TRIGGERS,
        ).fetchall()
        assert all("legacy-terminal-guard-drift" not in row["sql"] for row in rows)
    finally:
        repaired.close()


def test_canonical_identity_has_cross_process_golden_vector(tmp_path: Path):
    fingerprint = "0123456789abcdef" * 4
    expected = "75011b771ec7e400757b391acc1f191236edec07021348286e7d3b62cfcd2ffe"
    actual = canonical_execution_id(
        session_id="session-測試",
        assistant_message_id=42,
        tool_call_id="call-7",
        tool_call_ordinal=0,
        request_fingerprint=fingerprint,
    )
    assert actual == expected

    script = tmp_path / "identity_probe.py"
    script.write_text(
        "from agent.terminal_settlement import canonical_execution_id\n"
        f"print(canonical_execution_id(session_id='session-測試', "
        f"assistant_message_id=42, tool_call_id='call-7', "
        f"tool_call_ordinal=0, request_fingerprint='{fingerprint}'))\n",
        encoding="utf-8",
    )
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2])
    probe = subprocess.run(
        [sys.executable, str(script)],
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
        env=env,
    )
    assert probe.stdout.strip() == expected


def test_request_fingerprint_is_canonical_and_rejects_non_objects():
    assert canonical_request_fingerprint("terminal", {"b": 2, "a": "測試"}) == (
        canonical_request_fingerprint("terminal", {"a": "測試", "b": 2})
    )
    with pytest.raises(ValueError):
        canonical_request_fingerprint("terminal", ["not", "an", "object"])


def test_admission_allows_reused_fallback_id_across_assistant_rows(tmp_path: Path):
    db = _db(tmp_path)
    first = _admit(db, _assistant(db, _call()))
    db.terminal_settle_execution(
        execution_id=first["execution_id"],
        attempt_id=first["attempt_id"],
        generation=first["generation"],
        owner_uuid="owner-a",
        expected_state_revision=first["state_revision"],
        content='{"status":"ok"}',
        outcome="succeeded",
        settled_by="executor",
    )
    second = _admit(db, _assistant(db, _call()))
    assert first["execution_id"] != second["execution_id"]


def test_settled_root_does_not_block_later_background_fallback_id(tmp_path: Path):
    db = _db(tmp_path)
    first = _admit(db, _assistant(db, _call()))
    settled = db.terminal_settle_execution(
        execution_id=first["execution_id"],
        attempt_id=first["attempt_id"],
        generation=first["generation"],
        owner_uuid="owner-a",
        expected_state_revision=first["state_revision"],
        content='{"status":"ok"}',
        outcome="succeeded",
        settled_by="executor",
    )

    _assistant(db, _call(background=True))
    result_id = db.append_message(
        "s1",
        role="tool",
        content='{"status":"background"}',
        tool_name="terminal",
        tool_call_id="call-7",
    )
    assert result_id > settled["result_message_id"]


@pytest.mark.parametrize(
    ("calls", "ordinal", "call_id"),
    [
        ([_call(), _call("other")], 0, "call-7"),
        ([_call(), _call()], 0, "call-7"),
        ([_call(background=True)], 0, "call-7"),
        ([_call()], 1, "call-7"),
    ],
)
def test_admission_rejects_ineligible_or_ambiguous_rows(
    tmp_path: Path, calls: list[dict], ordinal: int, call_id: str
):
    db = _db(tmp_path)
    assistant_id = _assistant(db, *calls)
    with pytest.raises(TerminalSettlementConflict):
        db.terminal_admit_execution(
            session_id="s1",
            assistant_message_id=assistant_id,
            tool_call_id=call_id,
            tool_call_ordinal=ordinal,
            owner_uuid="owner-a",
            timeout_seconds=30,
        )
    assert not db.has_open_terminal_execution("s1")


def test_admission_fault_rolls_back_everything(tmp_path: Path):
    db = _db(tmp_path)
    assistant_id = _assistant(db, _call())
    db._terminal_fault_hook = lambda point: (_ for _ in ()).throw(RuntimeError(point))
    with pytest.raises(RuntimeError, match="after_root_insert"):
        _admit(db, assistant_id)
    assert db.terminal_get_execution_by_message(assistant_id, "call-7") is None
    assert not db.has_open_terminal_execution("s1")


def test_atomic_admission_rolls_back_new_assistant_row_and_counters(tmp_path: Path):
    db = _db(tmp_path)
    before = db.get_session("s1")
    db._terminal_fault_hook = lambda point: (_ for _ in ()).throw(RuntimeError(point))

    with pytest.raises(RuntimeError, match="after_root_insert"):
        db.terminal_admit_execution(
            session_id="s1",
            assistant_message_id=None,
            assistant_message={
                "role": "assistant",
                "content": "",
                "tool_calls": [_call()],
                "finish_reason": "tool_calls",
            },
            tool_call_id="call-7",
            tool_call_ordinal=0,
            owner_uuid="owner-a",
            timeout_seconds=30,
        )

    after = db.get_session("s1")
    assert db.get_messages("s1") == []
    assert after["message_count"] == before["message_count"]
    assert after["tool_call_count"] == before["tool_call_count"]
    assert not db.has_open_terminal_execution("s1")


@pytest.mark.parametrize("fault_point", ["after_root_insert", "after_attempt_insert"])
def test_atomic_admission_rolls_back_at_each_sql_boundary(
    tmp_path: Path, fault_point: str
):
    db = _db(tmp_path)
    db._terminal_fault_hook = lambda point: (
        (_ for _ in ()).throw(RuntimeError(point)) if point == fault_point else None
    )
    with pytest.raises(RuntimeError, match=fault_point):
        db.terminal_admit_execution(
            session_id="s1",
            assistant_message_id=None,
            assistant_message={
                "role": "assistant",
                "content": "",
                "tool_calls": [_call()],
                "finish_reason": "tool_calls",
            },
            tool_call_id="call-7",
            tool_call_ordinal=0,
            owner_uuid="owner-a",
            timeout_seconds=30,
        )
    assert db.get_messages("s1") == []
    assert not db.has_open_terminal_execution("s1")


def test_matching_raw_tool_append_is_rejected_and_typed_settlement_is_single_writer(
    tmp_path: Path,
):
    db = _db(tmp_path)
    admission = _admit(db, _assistant(db, _call()))

    with pytest.raises(TerminalSettlementConflict):
        db.append_message(
            "s1",
            role="tool",
            content="detached",
            tool_name="terminal",
            tool_call_id="call-7",
        )

    receipt = db.terminal_settle_execution(
        execution_id=admission["execution_id"],
        attempt_id=admission["attempt_id"],
        generation=admission["generation"],
        owner_uuid="owner-a",
        expected_state_revision=admission["state_revision"],
        content='{"status":"ok"}',
        outcome="succeeded",
        settled_by="executor",
    )
    duplicate = db.terminal_settle_execution(
        execution_id=admission["execution_id"],
        attempt_id=admission["attempt_id"],
        generation=admission["generation"],
        owner_uuid="owner-a",
        expected_state_revision=admission["state_revision"],
        content='{"status":"ok"}',
        outcome="succeeded",
        settled_by="executor",
    )
    assert duplicate == receipt
    with pytest.raises(TerminalSettlementConflict):
        db.terminal_settle_execution(
            execution_id=admission["execution_id"],
            attempt_id=admission["attempt_id"],
            generation=admission["generation"],
            owner_uuid="owner-a",
            expected_state_revision=admission["state_revision"],
            content='{"status":"ok"}',
            outcome="failed",
            settled_by="executor",
        )
    rows = [m for m in db.get_messages("s1") if m.get("tool_call_id") == "call-7"]
    assert len(rows) == 1
    assert rows[0]["id"] == receipt["result_message_id"]
    assert rows[0]["_terminal_execution_id"] == receipt["execution_id"]
    assert rows[0]["_terminal_revision"] == receipt["terminal_revision"]
    assert rows[0]["_terminal_outcome"] == "succeeded"
    assert db.get_session("s1")["message_count"] == 2
    assert len(db.terminal_list_outbox()) == 1


@pytest.mark.parametrize("fault_point", ["after_result_insert", "after_outbox_insert"])
def test_settlement_rolls_back_result_counter_root_attempt_and_outbox(
    tmp_path: Path, fault_point: str
):
    db = _db(tmp_path)
    assistant_id = _assistant(db, _call())
    admission = _admit(db, assistant_id)
    db._terminal_fault_hook = lambda point: (
        (_ for _ in ()).throw(RuntimeError(point)) if point == fault_point else None
    )
    with pytest.raises(RuntimeError, match=fault_point):
        db.terminal_settle_execution(
            execution_id=admission["execution_id"],
            attempt_id=admission["attempt_id"],
            generation=admission["generation"],
            owner_uuid="owner-a",
            expected_state_revision=admission["state_revision"],
            content='{"status":"ok"}',
            outcome="succeeded",
            settled_by="executor",
        )
    root = db.terminal_get_execution(admission["execution_id"])
    assert root["state"] == "open"
    assert db.get_session("s1")["message_count"] == 1
    assert db.terminal_list_outbox() == []
    assert [m for m in db.get_messages("s1") if m["role"] == "tool"] == []


def test_unknown_settlement_barrier_blocks_until_exact_explicit_user_turn(tmp_path: Path):
    db = _db(tmp_path)
    admission = _admit(db, _assistant(db, _call()))
    receipt = db.terminal_settle_execution(
        execution_id=admission["execution_id"],
        attempt_id=admission["attempt_id"],
        generation=admission["generation"],
        owner_uuid="owner-a",
        expected_state_revision=admission["state_revision"],
        content='{"status":"outcome_unknown"}',
        outcome="outcome_unknown",
        settled_by="executor",
    )
    barrier = db.get_manual_terminal_resume_barrier("s1")
    assert barrier["execution_id"] == admission["execution_id"]
    assert db.get_session("s1")["end_reason"] == "orphaned_tool_call"
    with pytest.raises(TerminalExecutionBlocked):
        db.assert_no_open_terminal_execution("s1", "provider_send")

    ack = db.acknowledge_manual_terminal_resume_and_append_user_turn(
        execution_id=admission["execution_id"],
        expected_barrier_revision=barrier["barrier_revision"],
        explicit_user_turn_id="explicit-turn-2",
        content="inspect status only",
    )
    assert ack["explicit_user_turn_id"] == "explicit-turn-2"
    assert db.get_manual_terminal_resume_barrier("s1") is None
    db.assert_no_open_terminal_execution(
        "s1", "provider_send", explicit_user_turn_id="explicit-turn-2"
    )
    assert receipt["outcome"] == "outcome_unknown"


def test_manual_ack_reopen_and_exact_user_turn_are_one_transaction(tmp_path: Path):
    db = _db(tmp_path)
    admission = _admit(db, _assistant(db, _call()))
    db.terminal_settle_execution(
        execution_id=admission["execution_id"],
        attempt_id=admission["attempt_id"],
        generation=admission["generation"],
        owner_uuid="owner-a",
        expected_state_revision=admission["state_revision"],
        content='{"status":"outcome_unknown"}',
        outcome="outcome_unknown",
        settled_by="executor",
    )
    barrier = db.get_manual_terminal_resume_barrier("s1")
    receipt = db.acknowledge_manual_terminal_resume_and_append_user_turn(
        execution_id=admission["execution_id"],
        expected_barrier_revision=barrier["barrier_revision"],
        explicit_user_turn_id="explicit-turn-3",
        content="do not rerun; inspect status",
    )
    assert db.get_manual_terminal_resume_barrier("s1") is None
    assert db.get_session("s1")["ended_at"] is None
    messages = db.get_messages("s1")
    assert messages[-1]["id"] == receipt["user_message_id"]
    assert messages[-1]["role"] == "user"
    assert messages[-1]["content"] == "do not rerun; inspect status"


def test_standalone_manual_ack_api_is_not_exposed(tmp_path: Path):
    db = _db(tmp_path)
    assert not hasattr(db, "acknowledge_manual_terminal_resume")


def _completion_event(event_id: str = "event-1") -> dict:
    return {
        "completion_event_id": event_id,
        "work_type": "delegate_task",
        "work_id": "work-1",
        "producer_kind": "async_delegation",
        "work_class": "finite_job",
        "owner_scope": "session",
        "event_kind": "terminal",
        "definition_id": "delegate_task",
        "occurrence_id": f"{event_id}:terminal:1",
        "delivery_mode": "session_inbox",
        "delivery_targets_json": "[]",
        "terminal_revision": 1,
        "origin_session_id": "s1",
        "origin_session_generation": "generation-1",
        "spawn_turn_id": "turn-0",
        "goal_id": None,
        "epoch_id": None,
        "terminal_state": "completed",
        "outcome_reference_json": "{}",
        "immutable_fingerprint": f"fingerprint-{event_id}",
        "created_at": time.time(),
    }


def test_unknown_settlement_fences_pending_completion_events(tmp_path: Path):
    db = _db(tmp_path)
    assert db.enqueue_completion_event(_completion_event())
    admission = _admit(db, _assistant(db, _call()))
    db.terminal_settle_execution(
        execution_id=admission["execution_id"],
        attempt_id=admission["attempt_id"],
        generation=admission["generation"],
        owner_uuid="owner-a",
        expected_state_revision=admission["state_revision"],
        content='{"status":"outcome_unknown"}',
        outcome="outcome_unknown",
        settled_by="executor",
    )
    event = db.get_completion_event("event-1")
    assert event["delivery_state"] == "disposed"
    assert event["last_error_category"] == "terminal_outcome_unknown"


def test_completion_enqueued_during_manual_barrier_is_fenced(tmp_path: Path):
    db = _db(tmp_path)
    admission = _admit(db, _assistant(db, _call()))
    db.terminal_settle_execution(
        execution_id=admission["execution_id"],
        attempt_id=admission["attempt_id"],
        generation=admission["generation"],
        owner_uuid="owner-a",
        expected_state_revision=admission["state_revision"],
        content='{"status":"outcome_unknown"}',
        outcome="outcome_unknown",
        settled_by="executor",
    )
    assert db.enqueue_completion_event(_completion_event("event-late"))
    event = db.get_completion_event("event-late")
    assert event["delivery_state"] == "disposed"
    assert event["last_error_category"] == "terminal_manual_barrier"


def test_supervisor_delivers_settlement_outbox_once(tmp_path: Path):
    db = _db(tmp_path)
    admission = _admit(db, _assistant(db, _call()))
    db.terminal_settle_execution(
        execution_id=admission["execution_id"],
        attempt_id=admission["attempt_id"],
        generation=admission["generation"],
        owner_uuid="owner-a",
        expected_state_revision=admission["state_revision"],
        content='{"status":"ok"}',
        outcome="succeeded",
        settled_by="executor",
    )
    delivered: list[dict] = []
    supervisor = TerminalExecutionSupervisor(
        db,
        outbox_handler=lambda row: delivered.append(row) or True,
    )
    supervisor.reconcile_startup()
    supervisor.reconcile_startup()
    assert len(delivered) == 1
    assert db.terminal_list_outbox()[0]["state"] == "delivered"


def test_executor_and_two_supervisors_have_one_cas_winner(tmp_path: Path):
    db = _db(tmp_path)
    admission = _admit(db, _assistant(db, _call()))
    db._execute_write(
        lambda conn: (
            conn.execute(
                "UPDATE terminal_executions SET settlement_deadline = 0 "
                "WHERE execution_id = ?",
                (admission["execution_id"],),
            ),
            conn.execute(
                "UPDATE terminal_execution_attempts SET lease_expires_at = 0 "
                "WHERE attempt_id = ?",
                (admission["attempt_id"],),
            ),
        )
    )

    barrier = threading.Barrier(3)
    outcomes: list[object] = []

    def supervisor() -> None:
        peer = SessionDB(db.db_path)
        barrier.wait()
        outcomes.append(peer.terminal_reconcile_expired(limit=1))
        peer.close()

    threads = [threading.Thread(target=supervisor) for _ in range(2)]
    for thread in threads:
        thread.start()
    barrier.wait()
    for thread in threads:
        thread.join(timeout=10)

    execution = db.terminal_get_execution(admission["execution_id"])
    assert execution["state"] == "settled"
    assert execution["outcome"] == "outcome_unknown"
    assert sum(len(item) for item in outcomes if isinstance(item, list)) == 1
    assert len(db.terminal_list_outbox()) == 1


def test_real_executor_and_supervisor_race_has_one_receipt(tmp_path: Path):
    db = _db(tmp_path)
    admission = _admit(db, _assistant(db, _call()))
    db._execute_write(
        lambda conn: (
            conn.execute(
                "UPDATE terminal_executions SET settlement_deadline=0 WHERE execution_id=?",
                (admission["execution_id"],),
            ),
            conn.execute(
                "UPDATE terminal_execution_attempts SET lease_expires_at=0 WHERE attempt_id=?",
                (admission["attempt_id"],),
            ),
        )
    )
    barrier = threading.Barrier(2)
    results: list[object] = []

    def supervisor() -> None:
        peer = SessionDB(db.db_path)
        barrier.wait()
        try:
            results.append(peer.terminal_reconcile_expired(limit=1))
        except TerminalSettlementConflict as exc:
            results.append(exc)
        finally:
            peer.close()

    thread = threading.Thread(target=supervisor)
    thread.start()
    barrier.wait()
    try:
        results.append(
            db.terminal_settle_execution(
                execution_id=admission["execution_id"],
                attempt_id=admission["attempt_id"],
                generation=admission["generation"],
                owner_uuid="owner-a",
                expected_state_revision=admission["state_revision"],
                content='{"status":"real-result"}',
                outcome="succeeded",
                settled_by="executor",
            )
        )
    except TerminalSettlementConflict as exc:
        results.append(exc)
    thread.join(timeout=10)

    root = db.terminal_get_execution(admission["execution_id"])
    assert root["state"] == "settled"
    assert root["outcome"] in {"succeeded", "outcome_unknown"}
    assert db.get_session("s1")["message_count"] == 2
    assert len(db.terminal_list_outbox()) == 1
    assert len([m for m in db.get_messages("s1") if m["role"] == "tool"]) == 1


def test_revision_overflow_fails_closed(tmp_path: Path):
    db = _db(tmp_path)
    admission = _admit(db, _assistant(db, _call()))
    db._execute_write(
        lambda conn: conn.execute(
            "UPDATE terminal_executions SET state_revision = ? WHERE execution_id = ?",
            (MAX_TERMINAL_REVISION, admission["execution_id"]),
        )
    )
    with pytest.raises(TerminalSettlementConflict, match="overflow"):
        db.terminal_settle_execution(
            execution_id=admission["execution_id"],
            attempt_id=admission["attempt_id"],
            generation=admission["generation"],
            owner_uuid="owner-a",
            expected_state_revision=MAX_TERMINAL_REVISION,
            content='{"status":"ok"}',
            outcome="succeeded",
            settled_by="executor",
        )
    assert db.has_open_terminal_execution("s1")


def test_expired_lease_before_deadline_cannot_renew_but_executor_can_settle(tmp_path: Path):
    db = _db(tmp_path)
    admission = _admit(db, _assistant(db, _call()))
    db._execute_write(
        lambda conn: conn.execute(
            "UPDATE terminal_execution_attempts SET lease_expires_at=0 WHERE attempt_id=?",
            (admission["attempt_id"],),
        )
    )
    with pytest.raises(TerminalSettlementConflict, match="renewal lost authority"):
        db.terminal_renew_attempt(
            execution_id=admission["execution_id"],
            attempt_id=admission["attempt_id"],
            generation=admission["generation"],
            owner_uuid="owner-a",
            expected_lease_revision=admission["lease_revision"],
        )
    assert db.terminal_reconcile_expired(limit=1) == []
    receipt = db.terminal_settle_execution(
        execution_id=admission["execution_id"],
        attempt_id=admission["attempt_id"],
        generation=admission["generation"],
        owner_uuid="owner-a",
        expected_state_revision=admission["state_revision"],
        content='{"status":"late-but-authoritative"}',
        outcome="succeeded",
        settled_by="executor",
    )
    assert receipt["outcome"] == "succeeded"


def test_supervisor_takeover_permanently_fences_old_owner(tmp_path: Path):
    db = _db(tmp_path)
    admission = _admit(db, _assistant(db, _call()))
    db._execute_write(
        lambda conn: (
            conn.execute(
                "UPDATE terminal_executions SET settlement_deadline=0 WHERE execution_id=?",
                (admission["execution_id"],),
            ),
            conn.execute(
                "UPDATE terminal_execution_attempts SET lease_expires_at=0 WHERE attempt_id=?",
                (admission["attempt_id"],),
            ),
        )
    )
    assert len(db.terminal_reconcile_expired(limit=1)) == 1
    with pytest.raises(TerminalSettlementConflict):
        db.terminal_settle_execution(
            execution_id=admission["execution_id"],
            attempt_id=admission["attempt_id"],
            generation=admission["generation"],
            owner_uuid="owner-a",
            expected_state_revision=admission["state_revision"],
            content='{"status":"stale"}',
            outcome="succeeded",
            settled_by="executor",
        )
    assert len(db.terminal_list_outbox()) == 1


def test_pid_is_diagnostic_and_owner_uuid_remains_authority(tmp_path: Path):
    db = _db(tmp_path)
    admission = _admit(db, _assistant(db, _call()))
    attempt = db._conn.execute(
        "SELECT process_id,process_create_time FROM terminal_execution_attempts "
        "WHERE attempt_id=?",
        (admission["attempt_id"],),
    ).fetchone()
    assert attempt["process_id"] == os.getpid()
    assert isinstance(attempt["process_create_time"], str)
    with pytest.raises(TerminalSettlementConflict):
        db.terminal_settle_execution(
            execution_id=admission["execution_id"],
            attempt_id=admission["attempt_id"],
            generation=admission["generation"],
            owner_uuid="same-pid-wrong-owner",
            expected_state_revision=admission["state_revision"],
            content="stale",
            outcome="succeeded",
            settled_by="executor",
        )


def test_outbox_claim_revision_rejects_late_aba_claimant(tmp_path: Path):
    db = _db(tmp_path)
    admission = _admit(db, _assistant(db, _call()))
    receipt = db.terminal_settle_execution(
        execution_id=admission["execution_id"],
        attempt_id=admission["attempt_id"],
        generation=admission["generation"],
        owner_uuid="owner-a",
        expected_state_revision=admission["state_revision"],
        content='{"status":"ok"}',
        outcome="succeeded",
        settled_by="executor",
    )
    first = db.terminal_claim_outbox(claimant_id="consumer-a", lease_seconds=0)[0]
    second = db.terminal_claim_outbox(claimant_id="consumer-b", lease_seconds=30)[0]
    assert second["claim_revision"] == first["claim_revision"] + 1
    assert not db.terminal_mark_outbox_delivered(
        execution_id=receipt["execution_id"],
        terminal_revision=receipt["terminal_revision"],
        claim_id=first["claim_id"],
        expected_claim_revision=first["claim_revision"],
    )
    assert db.terminal_mark_outbox_delivered(
        execution_id=receipt["execution_id"],
        terminal_revision=receipt["terminal_revision"],
        claim_id=second["claim_id"],
        expected_claim_revision=second["claim_revision"],
    )


def test_outbox_failed_delivery_is_observable_and_reclaimed_at_least_once(tmp_path: Path):
    db = _db(tmp_path)
    admission = _admit(db, _assistant(db, _call()))
    receipt = db.terminal_settle_execution(
        execution_id=admission["execution_id"],
        attempt_id=admission["attempt_id"],
        generation=admission["generation"],
        owner_uuid="owner-a",
        expected_state_revision=admission["state_revision"],
        content='{"status":"ok"}',
        outcome="succeeded",
        settled_by="executor",
    )
    first = db.terminal_claim_outbox(claimant_id="consumer-a")[0]
    assert db.terminal_release_outbox_claim(
        execution_id=receipt["execution_id"],
        terminal_revision=receipt["terminal_revision"],
        claim_id=first["claim_id"],
        expected_claim_revision=first["claim_revision"],
        error="fixture poison event",
    )
    second = db.terminal_claim_outbox(claimant_id="consumer-b")[0]
    assert second["delivery_attempts"] == 2
    assert second["claim_revision"] == 2
    assert second["last_error"] == "fixture poison event"
    assert second["payload_fingerprint"] == first["payload_fingerprint"]


def test_terminal_receipt_rows_are_immutable_even_via_raw_sql(tmp_path: Path):
    db = _db(tmp_path)
    assistant_id = _assistant(db, _call())
    admission = _admit(db, assistant_id)
    receipt = db.terminal_settle_execution(
        execution_id=admission["execution_id"],
        attempt_id=admission["attempt_id"],
        generation=admission["generation"],
        owner_uuid="owner-a",
        expected_state_revision=admission["state_revision"],
        content='{"status":"ok"}',
        outcome="succeeded",
        settled_by="executor",
    )
    for statement, row_id in (
        ("UPDATE messages SET content='tampered' WHERE id=?", assistant_id),
        ("DELETE FROM messages WHERE id=?", assistant_id),
        ("UPDATE messages SET content='tampered' WHERE id=?", receipt["result_message_id"]),
        ("DELETE FROM messages WHERE id=?", receipt["result_message_id"]),
    ):
        with pytest.raises(Exception, match="terminal .* receipt is protected"):
            db._execute_write(lambda conn, sql=statement, rid=row_id: conn.execute(sql, (rid,)))


def test_settled_terminal_receipts_allow_metadata_only_compaction_archive(tmp_path: Path):
    db = _db(tmp_path)
    assistant_id = _assistant(db, _call())
    admission = _admit(db, assistant_id)
    receipt = db.terminal_settle_execution(
        execution_id=admission["execution_id"],
        attempt_id=admission["attempt_id"],
        generation=admission["generation"],
        owner_uuid="owner-a",
        expected_state_revision=admission["state_revision"],
        content='{"status":"ok"}',
        outcome="succeeded",
        settled_by="executor",
    )
    before = {
        row["id"]: row
        for row in db.get_messages("s1", include_inactive=True)
        if row["id"] in {assistant_id, receipt["result_message_id"]}
    }

    db.archive_and_compact(
        "s1",
        [{"role": "assistant", "content": "summary", "_compressed_summary": True}],
    )

    after = {
        row["id"]: row
        for row in db.get_messages("s1", include_inactive=True)
        if row["id"] in before
    }
    assert set(after) == set(before)
    for message_id, old in before.items():
        new = after[message_id]
        assert new["active"] == 0
        assert new["compacted"] == 1
        for field in (
            "session_id",
            "role",
            "content",
            "tool_call_id",
            "tool_calls",
            "tool_name",
            "timestamp",
            "token_count",
            "finish_reason",
            "reasoning",
            "reasoning_content",
            "reasoning_details",
            "codex_reasoning_items",
            "codex_message_items",
            "platform_message_id",
            "observed",
            "message_kind",
            "source_message_id",
        ):
            assert new[field] == old[field]


def test_settled_terminal_receipt_archive_cannot_change_payload(tmp_path: Path):
    db = _db(tmp_path)
    assistant_id = _assistant(db, _call())
    admission = _admit(db, assistant_id)
    db.terminal_settle_execution(
        execution_id=admission["execution_id"],
        attempt_id=admission["attempt_id"],
        generation=admission["generation"],
        owner_uuid="owner-a",
        expected_state_revision=admission["state_revision"],
        content='{"status":"ok"}',
        outcome="succeeded",
        settled_by="executor",
    )

    with pytest.raises(Exception, match="terminal assistant receipt is protected"):
        db._execute_write(
            lambda conn: conn.execute(
                "UPDATE messages SET active=0, compacted=1, content='tampered' WHERE id=?",
                (assistant_id,),
            )
        )


@pytest.mark.parametrize(
    "operation",
    ["reopen", "archive", "replace", "compact", "rewind", "restore", "clear", "delete"],
)
def test_open_root_blocks_structural_mutations_in_their_write_transaction(
    tmp_path: Path, operation: str
):
    db = _db(tmp_path)
    user_id = db.append_message("s1", role="user", content="keep me")
    _admit(db, _assistant(db, _call()))
    before = db.get_messages("s1", include_inactive=True)
    action = {
        "reopen": lambda: db.reopen_session("s1"),
        "archive": lambda: db.set_session_archived("s1", True),
        "replace": lambda: db.replace_messages("s1", []),
        "compact": lambda: db.archive_and_compact("s1", []),
        "rewind": lambda: db.rewind_to_message("s1", user_id),
        "restore": lambda: db.restore_rewound("s1", user_id),
        "clear": lambda: db.clear_messages("s1"),
        "delete": lambda: db.delete_session("s1"),
    }[operation]
    with pytest.raises(TerminalExecutionBlocked):
        action()
    assert db.get_messages("s1", include_inactive=True) == before


def test_open_root_blocks_automatic_continuation_admission(tmp_path: Path):
    db = _db(tmp_path)
    _admit(db, _assistant(db, _call()))
    with pytest.raises(TerminalExecutionBlocked):
        db.arm_continuation_lease(
            lease_id="lease-1",
            session_id="s1",
            goal_id="goal-1",
            epoch_id="epoch-1",
            owner_type="timer",
            owner_id="timer-1",
            source="cron",
            event_type="timer",
            budget_remaining=1,
            expires_at=time.time() + 60,
        )


def test_supervisor_reconciles_before_ready_and_stops_before_db_close(tmp_path: Path):
    db = _db(tmp_path)
    calls: list[int] = []
    original = db.terminal_reconcile_expired

    def reconcile(*, limit: int = 100):
        calls.append(limit)
        return original(limit=limit)

    db.terminal_reconcile_expired = reconcile
    supervisor = TerminalExecutionSupervisor(
        db, interval_seconds=0.02, batch_size=7, jitter_ratio=0
    )
    supervisor.start()
    assert supervisor.ready.is_set()
    assert calls == [7]
    time.sleep(0.04)
    supervisor.stop(timeout=1)
    assert len(calls) >= 2
    db.close()


def test_supervisor_startup_failure_keeps_readiness_closed(tmp_path: Path):
    db = _db(tmp_path)
    db.terminal_reconcile_expired = lambda **_kwargs: (_ for _ in ()).throw(
        OSError("fixture DB unavailable")
    )
    supervisor = TerminalExecutionSupervisor(db, interval_seconds=0.01)
    with pytest.raises(OSError, match="DB unavailable"):
        supervisor.start()
    assert not supervisor.ready.is_set()
    assert supervisor._thread is None


def test_read_only_old_schema_without_terminal_tables_keeps_legacy_replay(tmp_path: Path):
    db_path = tmp_path / "old-state.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        "CREATE TABLE sessions (id TEXT PRIMARY KEY);"
        "CREATE TABLE messages (id INTEGER PRIMARY KEY AUTOINCREMENT,"
        "session_id TEXT,role TEXT,content TEXT,active INTEGER DEFAULT 1);"
        "INSERT INTO sessions(id) VALUES ('s1');"
        "INSERT INTO messages(session_id,role,content) VALUES ('s1','user','legacy');"
    )
    conn.close()
    db = SessionDB(db_path, read_only=True)
    try:
        assert db.get_messages("s1")[0]["content"] == "legacy"
    finally:
        db.close()
