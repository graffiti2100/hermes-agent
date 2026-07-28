from __future__ import annotations

import sqlite3

import pytest

from hermes_state import SessionDB


def _seed_dialogue(db: SessionDB, session_id: str) -> list[int]:
    db.create_session(session_id, source="test")
    ids = []
    ids.append(db.append_message(session_id, "user", "archived user prompt"))
    ids.append(
        db.append_message(
            session_id,
            "assistant",
            "archived final answer https://example.test/artifact",
            finish_reason="stop",
        )
    )
    ids.append(
        db.append_message(
            session_id,
            "assistant",
            None,
            tool_calls=[{"id": "call-1", "type": "function", "function": {"name": "terminal", "arguments": "{}"}}],
            finish_reason="tool_calls",
        )
    )
    ids.append(db.append_message(session_id, "tool", "internal stdout", tool_call_id="call-1"))
    return ids


def test_existing_messages_table_migrates_display_columns_idempotently(tmp_path):
    db_path = tmp_path / "legacy.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        """CREATE TABLE messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL,
            role TEXT NOT NULL,
            content TEXT,
            tool_call_id TEXT,
            tool_calls TEXT,
            tool_name TEXT,
            timestamp REAL NOT NULL,
            token_count INTEGER,
            finish_reason TEXT,
            reasoning TEXT,
            reasoning_content TEXT,
            reasoning_details TEXT,
            codex_reasoning_items TEXT,
            codex_message_items TEXT,
            platform_message_id TEXT,
            observed INTEGER DEFAULT 0,
            active INTEGER NOT NULL DEFAULT 1,
            compacted INTEGER NOT NULL DEFAULT 0
        )"""
    )
    conn.commit()
    conn.close()

    db = SessionDB(db_path)
    columns = {row["name"] for row in db._conn.execute("PRAGMA table_info(messages)")}
    assert {"message_kind", "source_message_id"} <= columns
    db.create_session("migrated", source="test")
    message_id = db.append_message("migrated", "assistant", "legacy-safe final", finish_reason="stop")
    row = db._conn.execute(
        "SELECT message_kind, source_message_id FROM messages WHERE id = ?", (message_id,)
    ).fetchone()
    assert row["message_kind"] == "assistant_final"
    assert row["source_message_id"] is None
    db.close()

    reopened = SessionDB(db_path)
    columns_after_reopen = {row["name"] for row in reopened._conn.execute("PRAGMA table_info(messages)")}
    assert columns_after_reopen == columns
    reopened.close()


def test_compaction_preserves_source_identity_and_summary_kind(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    session_id = "stable-session"
    original_ids = _seed_dialogue(db, session_id)
    original = db.get_messages(session_id)

    db.archive_and_compact(
        session_id,
        [
            {
                "role": "assistant",
                "content": "cumulative summary",
                "_compressed_summary": True,
            },
            original[0],
            original[1],
        ],
    )

    active = db.get_messages(session_id)
    assert active[0]["message_kind"] == "compression_summary"
    assert [row["source_message_id"] for row in active[1:]] == original_ids[:2]

    db.archive_and_compact(
        session_id,
        [
            {
                "role": "assistant",
                "content": "updated cumulative summary",
                "_compressed_summary": True,
            },
            active[1],
            active[2],
        ],
    )
    repeated = db.get_messages(session_id)
    assert [row["source_message_id"] for row in repeated[1:]] == original_ids[:2]
    assert len({row["source_message_id"] for row in repeated[1:]}) == 2


def test_archive_and_compact_rolls_back_archive_when_insert_fails(tmp_path, monkeypatch):
    db = SessionDB(tmp_path / "state.db")
    session_id = "rollback-session"
    _seed_dialogue(db, session_id)
    before = db.get_messages(session_id)

    def fail_insert(*_args, **_kwargs):
        raise sqlite3.IntegrityError("forced insert failure")

    monkeypatch.setattr(db, "_insert_message_rows", fail_insert)
    with pytest.raises(sqlite3.IntegrityError, match="forced insert failure"):
        db.archive_and_compact(
            session_id,
            [{"role": "assistant", "content": "must not commit", "_compressed_summary": True}],
        )

    after = db.get_messages(session_id)
    assert [(row["id"], row["active"], row["compacted"]) for row in after] == [
        (row["id"], row["active"], row["compacted"]) for row in before
    ]


def test_repeated_compaction_keeps_one_active_summary(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    session_id = "repeated-session"
    original_ids = _seed_dialogue(db, session_id)
    tail = db.get_messages(session_id)[:2]

    for generation in range(3):
        db.archive_and_compact(
            session_id,
            [
                {
                    "role": "assistant",
                    "content": f"summary generation {generation}",
                    "_compressed_summary": True,
                },
                *tail,
            ],
        )
        active = db.get_messages(session_id)
        summaries = [row for row in active if row.get("message_kind") == "compression_summary"]
        assert len(summaries) == 1
        tail = active[1:]

    assert [row["source_message_id"] for row in db.get_messages(session_id)[1:]] == original_ids[:2]
    archived = [row for row in db.get_messages(session_id, include_inactive=True) if not row["active"]]
    assert archived
    assert all(row["compacted"] for row in archived)
