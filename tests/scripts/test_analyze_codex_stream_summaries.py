from __future__ import annotations

import importlib.util
import json
from pathlib import Path


_SCRIPT = Path(__file__).parents[2] / "scripts" / "analyze_codex_stream_summaries.py"
_spec = importlib.util.spec_from_file_location("analyze_codex_stream_summaries", _SCRIPT)
assert _spec and _spec.loader
module = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(module)


def _summary(**overrides):
    value = {
        "event": "codex_stream_summary",
        "model": "gpt-5.6-sol",
        "reasoning_effort": "medium",
        "attempt": 1,
        "input_tokens": 20_000,
        "headers_ms": 100.0,
        "first_body_ms": 120.0,
        "first_sse_ms": 130.0,
        "first_token_ms": 500.0,
        "total_ms": 1_000.0,
        "max_event_gap_ms": 200.0,
        "outcome": "completed",
    }
    value.update(overrides)
    return value


def test_extract_summary_ignores_prefix_and_non_summary_lines():
    value = _summary()
    line = "2026-07-15 INFO agent " + json.dumps(value, separators=(",", ":"))

    assert module.extract_summary(line) == value
    assert module.extract_summary("ordinary log line") is None


def test_nearest_rank_percentiles_and_group_rates():
    records = [
        _summary(headers_ms=10, outcome="headers_timeout"),
        _summary(headers_ms=20, outcome="completed"),
        _summary(headers_ms=30, outcome="completed"),
        _summary(headers_ms=40, outcome="completed"),
        _summary(headers_ms=50, outcome="completed"),
        _summary(attempt=2, headers_ms=60, outcome="completed"),
        _summary(attempt=2, headers_ms=70, outcome="http_error"),
    ]

    rows = module.aggregate(records)
    first = next(row for row in rows if row["attempt"] == 1)
    retry = next(row for row in rows if row["attempt"] == 2)

    assert first["input_token_bucket"] == "10,000-49,999"
    assert first["headers_ms"]["p50"] == 30.0
    assert first["headers_ms"]["p95"] == 50.0
    assert first["timeout_rate"] == 0.2
    assert first["retry_success_rate"] is None
    assert retry["timeout_rate"] == 0.0
    assert retry["retry_success_rate"] == 0.5


def test_load_summaries_reads_only_structured_records(tmp_path):
    log_path = tmp_path / "agent.log"
    expected = _summary(input_tokens=None)
    log_path.write_text(
        "noise\n"
        + "INFO "
        + json.dumps(expected, separators=(",", ":"))
        + "\n",
        encoding="utf-8",
    )

    assert module.load_summaries([log_path]) == [expected]
    rows = module.aggregate([expected])
    assert rows[0]["input_token_bucket"] == "unknown"
