"""Tests for live session context breakdown."""

from unittest.mock import MagicMock, patch

from agent.context_breakdown import compute_session_context_breakdown


def _make_agent(
    *,
    stable: str = "identity and guidance",
    context: str = "",
    volatile: str = "timestamp line",
    tools: list | None = None,
    context_length: int = 200_000,
    last_prompt_tokens: int = 0,
):
    agent = MagicMock()
    agent.model = "openai/gpt-5.4"
    agent.tools = tools or [
        {"type": "function", "function": {"name": "terminal", "description": "run"}},
        {"type": "function", "function": {"name": "mcp_demo_tool", "description": "mcp"}},
        {"type": "function", "function": {"name": "delegate_task", "description": "spawn"}},
    ]
    agent._memory_store = None
    agent._memory_enabled = True
    agent._user_profile_enabled = True
    agent.context_compressor = MagicMock(
        context_length=context_length,
        last_prompt_tokens=last_prompt_tokens,
    )
    return agent, {"stable": stable, "context": context, "volatile": volatile}


def test_breakdown_includes_major_categories():
    stable = (
        "base guidance\n"
        "<available_skills>\n  demo:\n    - hello: hi\n</available_skills>"
    )
    context = "# Project Context\nFollow AGENTS.md"
    volatile = "Current time: now"
    history = [{"role": "user", "content": "hello there"}]
    agent, parts = _make_agent(stable=stable, context=context, volatile=volatile)

    with patch("agent.system_prompt.build_system_prompt_parts", return_value=parts):
        data = compute_session_context_breakdown(agent, history)

    ids = {item["id"] for item in data["categories"]}
    assert {
        "system_prompt",
        "tool_definitions",
        "rules",
        "skills",
        "mcp",
        "subagent_definitions",
        "conversation",
    } <= ids
    assert "skill_catalog" not in ids
    assert data["context_max"] == 200_000
    assert data["estimated_total"] > 0
    assert data["context_used_source"] == "estimated"
    assert data["estimated_total"] == sum(item["tokens"] for item in data["categories"])


def test_breakdown_splits_conversation_and_tool_result_sources():
    stable = (
        "base guidance\n"
        "<available_skills>\n  demo:\n    - hello: hi\n</available_skills>"
    )
    history = [
        {"role": "user", "content": "normal user message"},
        {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": "call_skill",
                    "type": "function",
                    "function": {"name": "skill_view", "arguments": '{"name":"demo"}'},
                }
            ],
        },
        {"role": "tool", "tool_call_id": "call_skill", "content": "full skill payload"},
        {
            "role": "user",
            "content": "[CONTEXT COMPACTION — REFERENCE ONLY] compacted history",
        },
        {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": "call_delegate",
                    "type": "function",
                    "function": {"name": "delegate_task", "arguments": '{"goal":"check"}'},
                },
                {
                    "id": "call_terminal",
                    "type": "function",
                    "function": {"name": "terminal", "arguments": '{"command":"pwd"}'},
                },
            ],
        },
        {"role": "tool", "tool_call_id": "call_delegate", "content": "delegation result"},
        {"role": "tool", "tool_call_id": "call_terminal", "content": "terminal result"},
        {"role": "tool", "tool_call_id": "missing", "content": "orphaned result"},
    ]
    agent, parts = _make_agent(stable=stable)

    with patch("agent.system_prompt.build_system_prompt_parts", return_value=parts):
        data = compute_session_context_breakdown(agent, history)

    by_id = {item["id"]: item["tokens"] for item in data["categories"]}
    assert by_id["conversation"] > 0
    assert by_id["compression_summaries"] > 0
    assert by_id["skill_payloads"] > 0
    assert by_id["delegation_results"] > 0
    assert by_id["tool_calls"] > 0
    assert by_id["other_tool_results"] > 0
    assert by_id["unknown_tool_results"] > 0
    assert data["estimated_total"] == sum(by_id.values())


def test_breakdown_only_classifies_real_compaction_summaries():
    history = [
        {
            "role": "user",
            "content": "What does [CONTEXT COMPACTION — REFERENCE ONLY] mean?",
        },
        {
            "role": "user",
            "content": (
                "[PRIOR CONTEXT — for reference only; not a new message]\n"
                "prior tail\n"
                "[END OF PRIOR CONTEXT — COMPACTION SUMMARY BELOW]\n"
                "[CONTEXT COMPACTION — REFERENCE ONLY] summary"
            ),
        },
    ]
    agent, parts = _make_agent()

    with patch("agent.system_prompt.build_system_prompt_parts", return_value=parts):
        data = compute_session_context_breakdown(agent, history)

    by_id = {item["id"]: item["tokens"] for item in data["categories"]}
    assert by_id["conversation"] > 0
    assert by_id["compression_summaries"] > 0


def test_breakdown_uses_measured_context_when_available():
    agent, parts = _make_agent(last_prompt_tokens=42_000)

    with patch("agent.system_prompt.build_system_prompt_parts", return_value=parts):
        data = compute_session_context_breakdown(agent, [])

    assert data["context_used"] == 42_000
    assert data["context_used_source"] == "measured"
    assert data["context_percent"] == 21
