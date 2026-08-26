"""Real-process crash recovery for the terminal settlement ledger."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from hermes_state import SessionDB


REPO_ROOT = Path(__file__).resolve().parents[2]


def _run_child(db_path: Path, body: str) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO_ROOT)
    return subprocess.run(
        [sys.executable, "-c", body, str(db_path)],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        timeout=20,
    )


def _child_prelude() -> str:
    return (
        "import json,os,sys\n"
        "from pathlib import Path\n"
        "from hermes_state import SessionDB\n"
        "p=Path(sys.argv[1])\n"
        "db=SessionDB(p)\n"
        "db.create_session('s1','cli')\n"
        "msg={'role':'assistant','content':'','finish_reason':'tool_calls',"
        "'tool_calls':[{'id':'call-7','type':'function','function':"
        "{'name':'terminal','arguments':json.dumps({'command':'fixture'})}}]}\n"
        "a=db.terminal_admit_execution(session_id='s1',assistant_message_id=None,"
        "assistant_message=msg,tool_call_id='call-7',tool_call_ordinal=0,"
        "owner_uuid='owner-child',timeout_seconds=30)\n"
    )


def test_process_crash_after_admission_is_reconciled_once(tmp_path: Path):
    db_path = tmp_path / "state.db"
    child = _run_child(db_path, _child_prelude() + "os._exit(91)\n")
    assert child.returncode == 91

    db = SessionDB(db_path)
    root = db.terminal_get_execution_by_message(1, "call-7")
    assert root["state"] == "open"
    db._execute_write(
        lambda conn: (
            conn.execute(
                "UPDATE terminal_executions SET settlement_deadline=0 WHERE execution_id=?",
                (root["execution_id"],),
            ),
            conn.execute(
                "UPDATE terminal_execution_attempts SET lease_expires_at=0 WHERE execution_id=?",
                (root["execution_id"],),
            ),
        )
    )
    assert len(db.terminal_reconcile_expired()) == 1
    assert db.terminal_reconcile_expired() == []
    assert db.terminal_get_execution(root["execution_id"])["outcome"] == "outcome_unknown"
    assert len(db.terminal_list_outbox()) == 1


def test_process_crash_during_settlement_rolls_back_transaction(tmp_path: Path):
    db_path = tmp_path / "state.db"
    body = _child_prelude() + (
        "db._terminal_fault_hook=lambda point: os._exit(92) if point=='after_result_insert' else None\n"
        "db.terminal_settle_execution(execution_id=a['execution_id'],attempt_id=a['attempt_id'],"
        "generation=a['generation'],owner_uuid='owner-child',"
        "expected_state_revision=a['state_revision'],content='ok',outcome='succeeded',"
        "settled_by='executor')\n"
    )
    child = _run_child(db_path, body)
    assert child.returncode == 92

    db = SessionDB(db_path)
    messages = db.get_messages("s1")
    root = db.terminal_get_execution_by_message(messages[0]["id"], "call-7")
    assert root["state"] == "open"
    assert [message for message in messages if message["role"] == "tool"] == []
    assert db.get_session("s1")["message_count"] == 1
    assert db.terminal_list_outbox() == []


def test_process_crash_after_commit_keeps_receipt_and_outbox(tmp_path: Path):
    db_path = tmp_path / "state.db"
    body = _child_prelude() + (
        "db.terminal_settle_execution(execution_id=a['execution_id'],attempt_id=a['attempt_id'],"
        "generation=a['generation'],owner_uuid='owner-child',"
        "expected_state_revision=a['state_revision'],content='ok',outcome='succeeded',"
        "settled_by='executor')\n"
        "os._exit(93)\n"
    )
    child = _run_child(db_path, body)
    assert child.returncode == 93

    db = SessionDB(db_path)
    messages = db.get_messages("s1")
    root = db.terminal_get_execution_by_message(messages[0]["id"], "call-7")
    assert root["state"] == "settled"
    assert root["outcome"] == "succeeded"
    assert len([message for message in messages if message["role"] == "tool"]) == 1
    assert db.get_session("s1")["message_count"] == 2
    assert len(db.terminal_list_outbox()) == 1
