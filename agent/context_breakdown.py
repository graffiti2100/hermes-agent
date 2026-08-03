"""Live session context-window breakdown for UI surfaces.

Estimates how the next provider request is composed: system prompt tiers,
tool schemas, and conversation history. Uses the same rough char/4 heuristic
as ``agent.model_metadata.estimate_request_tokens_rough`` so numbers align
with compression thresholds — not exact tokenizer counts.
"""

from __future__ import annotations

import json
import re
from typing import Any, Dict, List, Optional, Sequence, Tuple

_SKILLS_BLOCK_RE = re.compile(r"<available_skills>.*?</available_skills>", re.DOTALL)

_SUBAGENT_TOOL_NAMES = frozenset({"delegate_task"})

_CATEGORY_COLORS = {
    "system_prompt": "var(--context-usage-system)",
    "tool_definitions": "var(--context-usage-tools)",
    "rules": "var(--context-usage-rules)",
    "skills": "var(--context-usage-skills)",
    "mcp": "var(--context-usage-mcp)",
    "subagent_definitions": "var(--context-usage-subagents)",
    "memory": "var(--context-usage-memory)",
    "conversation": "var(--context-usage-conversation)",
    "compression_summaries": "var(--context-usage-rules)",
    "skill_payloads": "var(--context-usage-skills)",
    "delegation_results": "var(--context-usage-subagents)",
    "tool_calls": "var(--context-usage-tools)",
    "other_tool_results": "var(--context-usage-tools)",
    "unknown_tool_results": "var(--ui-text-tertiary)",
}

_COMPACTION_PREFIX = "[CONTEXT COMPACTION — REFERENCE ONLY]"
_LEGACY_COMPACTION_PREFIX = "[CONTEXT SUMMARY]:"
_MERGED_SUMMARY_DELIMITER = "[END OF PRIOR CONTEXT — COMPACTION SUMMARY BELOW]"


def _chars_to_tokens(text: str) -> int:
    if not text:
        return 0
    return (len(text) + 3) // 4


def _json_tokens(value: Any) -> int:
    if not value:
        return 0
    return _chars_to_tokens(json.dumps(value, ensure_ascii=False))


def _tool_name(tool: dict) -> str:
    fn = tool.get("function") if isinstance(tool, dict) else None
    if isinstance(fn, dict):
        return str(fn.get("name") or "")
    return str(tool.get("name") or "")


def _split_tools(tools: Sequence[dict]) -> Tuple[List[dict], List[dict], List[dict]]:
    builtin: List[dict] = []
    mcp: List[dict] = []
    subagent: List[dict] = []
    for tool in tools:
        name = _tool_name(tool)
        if name.startswith("mcp_"):
            mcp.append(tool)
        elif name in _SUBAGENT_TOOL_NAMES:
            subagent.append(tool)
        else:
            builtin.append(tool)
    return builtin, mcp, subagent


def _memory_blocks(agent: Any) -> Tuple[str, str]:
    memory_block = ""
    user_block = ""
    store = getattr(agent, "_memory_store", None)
    if store is None:
        return memory_block, user_block
    try:
        if getattr(agent, "_memory_enabled", True):
            memory_block = store.format_for_system_prompt("memory") or ""
        if getattr(agent, "_user_profile_enabled", True):
            user_block = store.format_for_system_prompt("user") or ""
    except Exception:
        pass
    return memory_block, user_block


def _strip_blocks(text: str, *blocks: str) -> str:
    out = text
    for block in blocks:
        if block:
            out = out.replace(block, "")
    return out.strip()


def _tool_call_names(messages: Sequence[dict]) -> Dict[str, str]:
    """Map tool-call IDs to function names without depending on message order."""
    names: Dict[str, str] = {}
    for message in messages:
        if not isinstance(message, dict) or message.get("role") != "assistant":
            continue
        for tool_call in message.get("tool_calls") or []:
            if not isinstance(tool_call, dict):
                continue
            call_id = str(tool_call.get("id") or tool_call.get("call_id") or "").strip()
            function = tool_call.get("function")
            name = (
                str(function.get("name") or "").strip()
                if isinstance(function, dict)
                else str(tool_call.get("name") or "").strip()
            )
            if call_id and name:
                names[call_id] = name
    return names


def _is_compaction_summary(message: dict) -> bool:
    if message.get("_compressed_summary"):
        return True
    content = message.get("content")
    if isinstance(content, str):
        stripped = content.lstrip()
        if stripped.startswith((_COMPACTION_PREFIX, _LEGACY_COMPACTION_PREFIX)):
            return True
        _, delimiter, summary = stripped.partition(_MERGED_SUMMARY_DELIMITER)
        return bool(delimiter and summary.lstrip().startswith(_COMPACTION_PREFIX))
    return False


def _split_conversation_messages(messages: Sequence[dict]) -> Dict[str, List[dict]]:
    """Assign every history message to one rough-cost bucket exactly once."""
    buckets: Dict[str, List[dict]] = {
        "conversation": [],
        "compression_summaries": [],
        "skill_payloads": [],
        "delegation_results": [],
        "tool_calls": [],
        "other_tool_results": [],
        "unknown_tool_results": [],
    }
    tool_names = _tool_call_names(messages)

    for message in messages:
        if not isinstance(message, dict):
            buckets["conversation"].append(message)
            continue

        role = message.get("role")
        if role == "tool":
            call_id = str(message.get("tool_call_id") or "").strip()
            tool_name = tool_names.get(call_id, "")
            if tool_name == "skill_view":
                bucket = "skill_payloads"
            elif tool_name == "delegate_task":
                bucket = "delegation_results"
            elif tool_name:
                bucket = "other_tool_results"
            else:
                bucket = "unknown_tool_results"
        elif role == "assistant" and message.get("tool_calls"):
            bucket = "tool_calls"
        elif _is_compaction_summary(message):
            bucket = "compression_summaries"
        else:
            bucket = "conversation"
        buckets[bucket].append(message)

    return buckets


def compute_session_context_breakdown(
    agent: Any,
    messages: Optional[List[dict]] = None,
) -> Dict[str, Any]:
    """Return a Cursor-style context usage breakdown for one live agent."""
    from agent.model_metadata import estimate_messages_tokens_rough
    from agent.system_prompt import build_system_prompt_parts

    parts = build_system_prompt_parts(agent)
    stable = parts.get("stable", "") or ""
    context = parts.get("context", "") or ""
    volatile = parts.get("volatile", "") or ""

    skills_match = _SKILLS_BLOCK_RE.search(stable)
    skills_index = skills_match.group(0) if skills_match else ""

    memory_block, user_block = _memory_blocks(agent)
    memory_text = "\n\n".join(part for part in (memory_block, user_block) if part).strip()

    system_core = _strip_blocks(stable, skills_index)
    system_tail = _strip_blocks(volatile, memory_block, user_block)
    system_prompt_text = "\n\n".join(part for part in (system_core, system_tail) if part).strip()

    tools = list(getattr(agent, "tools", None) or [])
    builtin_tools, mcp_tools, subagent_tools = _split_tools(tools)

    conversation_buckets = _split_conversation_messages(messages or [])
    conversation_tokens = {
        bucket: estimate_messages_tokens_rough(bucket_messages)
        for bucket, bucket_messages in conversation_buckets.items()
    }

    categories = [
        ("system_prompt", "System prompt", _chars_to_tokens(system_prompt_text)),
        ("tool_definitions", "Tool definitions", _json_tokens(builtin_tools)),
        ("rules", "Rules", _chars_to_tokens(context)),
        ("skills", "Skill catalog", _chars_to_tokens(skills_index)),
        ("mcp", "MCP", _json_tokens(mcp_tools)),
        ("subagent_definitions", "Subagent definitions", _json_tokens(subagent_tools)),
        ("memory", "Memory", _chars_to_tokens(memory_text)),
        ("conversation", "Conversation", conversation_tokens["conversation"]),
        (
            "compression_summaries",
            "Compression summaries",
            conversation_tokens["compression_summaries"],
        ),
        ("skill_payloads", "Skill payloads", conversation_tokens["skill_payloads"]),
        (
            "delegation_results",
            "Delegation results",
            conversation_tokens["delegation_results"],
        ),
        ("tool_calls", "Tool calls", conversation_tokens["tool_calls"]),
        (
            "other_tool_results",
            "Other tool results",
            conversation_tokens["other_tool_results"],
        ),
        (
            "unknown_tool_results",
            "Unknown tool results",
            conversation_tokens["unknown_tool_results"],
        ),
    ]

    estimated_total = sum(tokens for _, _, tokens in categories)

    comp = getattr(agent, "context_compressor", None)
    context_max = int(getattr(comp, "context_length", 0) or 0) if comp else 0
    measured_used = int(getattr(comp, "last_prompt_tokens", 0) or 0) if comp else 0
    context_used_source = "measured" if measured_used > 0 else "estimated"
    context_used = measured_used if measured_used > 0 else estimated_total
    context_percent = (
        max(0, min(100, round(context_used / context_max * 100)))
        if context_max
        else 0
    )

    return {
        "categories": [
            {
                "color": _CATEGORY_COLORS.get(category_id, "var(--ui-text-tertiary)"),
                "id": category_id,
                "label": label,
                "tokens": tokens,
            }
            for category_id, label, tokens in categories
            if tokens > 0
        ],
        "context_max": context_max,
        "context_percent": context_percent,
        "context_used": context_used,
        "context_used_source": context_used_source,
        "estimated_total": estimated_total,
        "model": getattr(agent, "model", "") or "",
    }
