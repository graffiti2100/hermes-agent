"""Regression tests for the MCP hard result cap."""

from tools.mcp_tool import _MCP_HARD_RESULT_CAP_CHARS, _truncate_mcp_text_result
from tools.budget_config import BudgetConfig
from tools.tool_result_storage import maybe_persist_tool_result


def test_short_result_is_byte_stable():
    text = "短結果🧪"
    assert _truncate_mcp_text_result(text) == text


def test_spillover_sized_result_reaches_budget_layer_intact():
    text = "x" * 60_000
    assert _truncate_mcp_text_result(text) == text


def test_pathological_result_preserves_head_and_tail():
    text = "HEAD" + "x" * 5_000 + "TAIL"
    result = _truncate_mcp_text_result(text, max_chars=200)
    assert result.startswith("HEAD")
    assert result.endswith("TAIL")
    assert "MCP RESULT TRUNCATED" in result
    assert "chars omitted" in result
    assert len(result) <= 200


def test_hard_cap_is_well_above_spillover_threshold():
    from tools.budget_config import DEFAULT_MCP_RESULT_SIZE_CHARS

    assert _MCP_HARD_RESULT_CAP_CHARS > DEFAULT_MCP_RESULT_SIZE_CHARS * 10


def test_hard_capped_mcp_spillover_is_labeled_partial(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / ".hermes"))
    original = "HEAD" + "x" * 5_000 + "TAIL"
    hard_capped = _truncate_mcp_text_result(original, max_chars=200)

    result = maybe_persist_tool_result(
        content=hard_capped,
        tool_name="mcp_example_fetch",
        tool_use_id="call-hard-cap",
        config=BudgetConfig(default_result_size=100),
        source_is_hard_capped_mcp=getattr(hard_capped, "was_hard_capped", False),
    )

    assert "Hard-capped partial MCP output saved to:" in result
    assert "does not contain the complete upstream MCP payload" in result
    assert "Full output saved to:" not in result

    spill_file = tmp_path / ".hermes" / "cache" / "spillover" / "call-hard-cap.txt"
    assert spill_file.read_text(encoding="utf-8") == hard_capped
    assert spill_file.read_text(encoding="utf-8") != original
