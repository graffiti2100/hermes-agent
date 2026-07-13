"""Regression contract for pre-final verification.

Verification guidance must be present before the model writes its only user-visible
final response.  The built-in flow must not suppress a completed answer, append a
synthetic user message, and ask the model to generate a second final.
"""

from __future__ import annotations

import inspect
import json
from pathlib import Path
from types import SimpleNamespace

from agent.conversation_loop import (
    _sync_failover_system_message,
    _with_pre_final_verification_reminder,
    run_conversation,
)
from agent.verification_evidence import (
    mark_workspace_edited,
    record_terminal_result,
)


def _node_project(root: Path) -> Path:
    (root / "package.json").write_text(
        json.dumps({"scripts": {"test": "vitest"}}), encoding="utf-8"
    )
    (root / "pnpm-lock.yaml").write_text("", encoding="utf-8")
    changed = root / "src" / "app.ts"
    changed.parent.mkdir()
    changed.write_text("export const value = 1;\n", encoding="utf-8")
    return changed


def _agent(session_id: str, changed: Path):
    return SimpleNamespace(
        session_id=session_id,
        _turn_file_mutation_paths={str(changed)},
    )


def test_unverified_edit_adds_pre_final_system_reminder(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / ".hermes"))
    monkeypatch.setenv("HERMES_VERIFY_ON_STOP", "1")
    changed = _node_project(tmp_path)
    mark_workspace_edited(session_id="s1", cwd=tmp_path, paths=[str(changed)])

    base = "BASE SYSTEM\nUSER PROFILE: report status, blockers, and next step."
    result = _with_pre_final_verification_reminder(_agent("s1", changed), base)

    assert result.startswith(base)
    assert "PRE-FINAL VERIFICATION" in result
    assert "not a new user request" in result
    assert "standing reporting preferences" in result
    assert "one integrated final response" in result
    assert "`pnpm run test`" in result


def test_fresh_passing_evidence_leaves_system_prompt_unchanged(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / ".hermes"))
    monkeypatch.setenv("HERMES_VERIFY_ON_STOP", "1")
    changed = _node_project(tmp_path)
    mark_workspace_edited(session_id="s1", cwd=tmp_path, paths=[str(changed)])
    record_terminal_result(
        command="pnpm test",
        cwd=tmp_path,
        session_id="s1",
        exit_code=0,
        output="green",
    )

    base = "BASE SYSTEM"
    assert _with_pre_final_verification_reminder(_agent("s1", changed), base) == base


def test_failover_rebuild_keeps_pre_final_reminder(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / ".hermes"))
    monkeypatch.setenv("HERMES_VERIFY_ON_STOP", "1")
    changed = _node_project(tmp_path)
    mark_workspace_edited(session_id="s1", cwd=tmp_path, paths=[str(changed)])
    agent = _agent("s1", changed)
    agent._cached_system_prompt = "FAILOVER SYSTEM"
    agent.ephemeral_system_prompt = None
    api_messages = [
        {"role": "system", "content": "STALE SYSTEM"},
        {"role": "user", "content": "continue the original task"},
    ]

    result = _sync_failover_system_message(agent, api_messages, "STALE SYSTEM")

    assert result == "FAILOVER SYSTEM"
    assert api_messages[0]["content"].startswith("FAILOVER SYSTEM")
    assert "PRE-FINAL VERIFICATION" in api_messages[0]["content"]
    assert "not a new user request" in api_messages[0]["content"]


def test_builtin_flow_has_no_post_final_synthetic_verification_turn():
    source = inspect.getsource(run_conversation)

    assert 'finish_reason"] = "verification_required"' not in source
    assert '"_verification_stop_synthetic": True' not in source
    assert "messages.append(final_msg)" not in source.split(
        "# User verification-loop gate", 1
    )[0].split("if _verify_nudge", 1)[-1]
