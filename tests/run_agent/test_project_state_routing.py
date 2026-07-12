"""Regression tests for long-term memory vs PROJECT_STATE routing."""

from agent.background_review import (
    _COMBINED_REVIEW_PROMPT,
    _MEMORY_REVIEW_PROMPT,
    _SKILL_REVIEW_PROMPT,
)
from agent.prompt_builder import MEMORY_GUIDANCE, PROJECT_STATE_GUIDANCE
from tools.memory_tool import MEMORY_SCHEMA


def test_memory_guidance_requires_consent_and_routes_mutable_state():
    text = MEMORY_GUIDANCE.lower()
    assert "explicit user consent" in text
    assert "project_state" in text
    assert "reusable procedures belong in skills" in text
    assert "task progress" in text


def test_memory_tool_schema_no_longer_says_save_proactively():
    text = MEMORY_SCHEMA["description"].lower()
    assert "save proactively" not in text
    assert "only after the user has explicitly approved" in text
    assert "project_state" in text


def test_project_state_guidance_is_low_overhead_snapshot_contract():
    text = PROJECT_STATE_GUIDANCE.lower()
    assert "get directly" in text
    assert "resolve only when" in text
    assert "once per session" in text
    assert "real state delta" in text
    assert "unchanged content is a no-op" in text
    assert "without asking for approval" in text
    assert "history log" in text
    assert "read-only/explanatory work" in text
    assert "copy it into persistent memory" in text


def test_background_prompts_use_five_way_classification():
    for prompt in (_MEMORY_REVIEW_PROMPT, _COMBINED_REVIEW_PROMPT):
        for category in ("LONG_TERM_MEMORY", "PROJECT_STATE", "SKILL", "SESSION_HISTORY", "NOTHING"):
            assert category in prompt
    assert "current situation and state of your operations" not in _SKILL_REVIEW_PROMPT
    assert "Never use memory as a substitute for project" in _SKILL_REVIEW_PROMPT
