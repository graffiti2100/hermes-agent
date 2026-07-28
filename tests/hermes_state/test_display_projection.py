from hermes_state import SessionDB


def _compacted_session(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    sid = "display-session"
    db.create_session(sid, source="test")
    user_id = db.append_message(sid, "user", "earlier user")
    answer_id = db.append_message(
        sid,
        "assistant",
        "earlier answer https://example.test/file",
        finish_reason="stop",
    )
    db.append_message(
        sid,
        "assistant",
        None,
        tool_calls=[{"id": "tc", "type": "function", "function": {"name": "terminal", "arguments": "{}"}}],
        finish_reason="tool_calls",
    )
    db.append_message(sid, "tool", "secret diagnostic output", tool_call_id="tc")
    originals = db.get_messages(sid)
    db.archive_and_compact(
        sid,
        [
            {"role": "assistant", "content": "summary for people", "_compressed_summary": True},
            originals[0],
            originals[1],
            {"role": "user", "content": "recent user"},
            {"role": "assistant", "content": "recent answer", "finish_reason": "stop"},
        ],
    )
    return db, sid, user_id, answer_id


def test_display_projection_has_one_card_and_recent_dialogue(tmp_path):
    db, sid, _, _ = _compacted_session(tmp_path)
    projection = db.get_display_transcript(sid)

    assert projection["session_id"] == sid
    assert projection["folded"] == {
        "exists": True,
        "summary": "summary for people",
        "dialogue_count": 0,
        "last_compacted_at": projection["folded"]["last_compacted_at"],
    }
    assert [row["content"] for row in projection["data"]] == [
        "earlier user",
        "earlier answer https://example.test/file",
        "recent user",
        "recent answer",
    ]
    assert all(row["message_kind"] in {"user", "assistant_final"} for row in projection["data"])


def test_archive_projection_hides_tools_and_deduplicates_copied_tail(tmp_path):
    db, sid, _, _ = _compacted_session(tmp_path)
    db.archive_and_compact(
        sid,
        [
            {"role": "assistant", "content": "updated summary", "_compressed_summary": True},
            {"role": "user", "content": "new recent user"},
            {"role": "assistant", "content": "new recent answer", "finish_reason": "stop"},
        ],
    )

    projection = db.get_display_transcript(sid)
    assert projection["folded"]["dialogue_count"] == 4
    page1 = db.get_archive_dialogue(sid, limit=2)
    assert [row["content"] for row in page1["data"]] == [
        "earlier user",
        "earlier answer https://example.test/file",
    ]
    assert page1["next_cursor"] is not None
    page2 = db.get_archive_dialogue(sid, cursor=page1["next_cursor"], limit=2)
    assert [row["content"] for row in page2["data"]] == ["recent user", "recent answer"]
    assert page2["next_cursor"] is None
    assert "secret diagnostic output" not in {
        row["content"] for row in page1["data"] + page2["data"]
    }


def test_legacy_rows_classify_without_schema_backfill(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    sid = "legacy"
    db.create_session(sid, source="test")
    db._conn.execute(
        "INSERT INTO messages (session_id, role, content, timestamp, active, compacted) VALUES (?, ?, ?, 1, 1, 0)",
        (sid, "user", "legacy user"),
    )
    db._conn.execute(
        "INSERT INTO messages (session_id, role, content, timestamp, active, compacted) VALUES (?, ?, ?, 2, 1, 0)",
        (sid, "assistant", "legacy final"),
    )
    db._conn.execute(
        "INSERT INTO messages (session_id, role, content, timestamp, active, compacted) VALUES (?, ?, ?, 3, 1, 0)",
        (sid, "assistant", "[CONTEXT SUMMARY]: untyped legacy text"),
    )
    db._conn.commit()

    projection = db.get_display_transcript(sid)
    assert [(row["message_kind"], row["content"]) for row in projection["data"]] == [
        ("user", "legacy user"),
        ("assistant_final", "legacy final"),
        ("assistant_final", "[CONTEXT SUMMARY]: untyped legacy text"),
    ]
    assert projection["folded"]["exists"] is False
