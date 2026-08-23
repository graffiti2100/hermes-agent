"""Regression tests for the MCP hard result cap."""

from tools.mcp_tool import _MCP_HARD_RESULT_CAP_CHARS, _truncate_mcp_text_result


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
    assert "4,808" in result


def test_hard_cap_is_well_above_spillover_threshold():
    from tools.budget_config import DEFAULT_MCP_RESULT_SIZE_CHARS

    assert _MCP_HARD_RESULT_CAP_CHARS > DEFAULT_MCP_RESULT_SIZE_CHARS * 10
