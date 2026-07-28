"""Disposable Phase 3 stable-session folded-transcript canary.

Uses only a temporary state.db. It never reads the configured Hermes home,
production release pointer, gateway state, or service ports.
"""

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hermes_state import SessionDB


def main() -> None:
    with tempfile.TemporaryDirectory(
        prefix="hermes-phase3-canary-", ignore_cleanup_errors=True
    ) as temp_dir:
        db = SessionDB(Path(temp_dir) / "state.db")
        session_id = "phase3-canary-stable-session"
        db.create_session(session_id, source="local-canary", model="canary/model")

        original_ids: list[int] = []
        for index in range(6):
            original_ids.append(
                db.append_message(
                    session_id,
                    "user",
                    f"archived question {index}",
                )
            )
            original_ids.append(
                db.append_message(
                    session_id,
                    "assistant",
                    f"archived final answer {index}",
                    finish_reason="stop",
                )
            )
        db.append_message(
            session_id,
            "assistant",
            None,
            tool_calls=[
                {
                    "id": "canary-tool-call",
                    "type": "function",
                    "function": {"name": "terminal", "arguments": "{}"},
                }
            ],
            finish_reason="tool_calls",
        )
        db.append_message(
            session_id,
            "tool",
            "private canary tool output",
            tool_call_id="canary-tool-call",
        )

        active_before = db.get_messages(session_id)
        retained_tail = active_before[-4:-2]
        db.archive_and_compact(
            session_id,
            [
                {
                    "role": "assistant",
                    "content": "cumulative canary summary",
                    "_compressed_summary": True,
                },
                *retained_tail,
            ],
        )

        display = db.get_display_transcript(session_id)
        archive = db.get_archive_dialogue(session_id, limit=100)
        stable_session_count = db._conn.execute(
            "SELECT COUNT(*) FROM sessions WHERE id = ?", (session_id,)
        ).fetchone()[0]
        children = db._conn.execute(
            "SELECT id FROM sessions WHERE parent_session_id = ?", (session_id,)
        ).fetchall()

        assert stable_session_count == 1
        assert children == []
        assert display["folded"]["exists"] is True
        assert display["folded"]["summary"] == "cumulative canary summary"
        assert [row["message_kind"] for row in display["data"]] == [
            "user",
            "assistant_final",
        ]
        assert [row["source_message_id"] for row in display["data"]] == [
            retained_tail[0]["id"],
            retained_tail[1]["id"],
        ]
        assert {row["message_kind"] for row in archive["data"]} <= {
            "user",
            "assistant_final",
        }
        assert not any("private canary tool output" in str(row.get("content")) for row in archive["data"])
        archive_identities = [row.get("source_message_id") or row["id"] for row in archive["data"]]
        assert len(archive_identities) == len(set(archive_identities))
        retained_identities = {retained_tail[0]["id"], retained_tail[1]["id"]}
        assert set(original_ids) - retained_identities <= set(archive_identities)
        assert retained_identities.isdisjoint(archive_identities)

        report = {
            "archive_dialogue_count": len(archive["data"]),
            "archive_has_tools": False,
            "child_session_count": len(children),
            "display_kinds": [row["message_kind"] for row in display["data"]],
            "folded_exists": display["folded"]["exists"],
            "session_id": session_id,
            "stable_session_count": stable_session_count,
            "status": "passed",
        }
        print(json.dumps(report, ensure_ascii=False, sort_keys=True))
        db.close()


if __name__ == "__main__":
    main()
