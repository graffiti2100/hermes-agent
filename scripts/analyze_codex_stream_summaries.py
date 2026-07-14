#!/usr/bin/env python
"""Aggregate ``codex_stream_summary`` JSON records from Hermes log files.

Uses nearest-rank percentiles (P50/P75/P90/P95/P99). A retry success is a
completed summary whose attempt number is greater than one. No request or
response content is read; malformed/non-summary lines are ignored.
"""

from __future__ import annotations

import argparse
import json
import math
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterable

PERCENTILES = (50, 75, 90, 95, 99)
LATENCY_FIELDS = (
    "headers_ms",
    "first_body_ms",
    "first_sse_ms",
    "first_token_ms",
    "total_ms",
    "max_event_gap_ms",
)
TIMEOUT_OUTCOMES = {
    "headers_timeout",
    "first_body_timeout",
    "first_sse_timeout",
    "event_stale_timeout",
}


def extract_summary(line: str) -> dict[str, Any] | None:
    if '"event":"codex_stream_summary"' not in line and '"event": "codex_stream_summary"' not in line:
        return None
    for index, char in enumerate(line):
        if char != "{":
            continue
        try:
            value = json.loads(line[index:])
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict) and value.get("event") == "codex_stream_summary":
            return value
    return None


def token_bucket(value: Any) -> str:
    try:
        tokens = int(value)
    except (TypeError, ValueError, OverflowError):
        return "unknown"
    if tokens < 10_000:
        return "0-9,999"
    if tokens < 50_000:
        return "10,000-49,999"
    if tokens < 100_000:
        return "50,000-99,999"
    if tokens < 200_000:
        return "100,000-199,999"
    return "200,000+"


def nearest_rank(values: Iterable[float], percentile: int) -> float | None:
    ordered = sorted(float(value) for value in values)
    if not ordered:
        return None
    rank = max(1, math.ceil((percentile / 100) * len(ordered)))
    return round(ordered[rank - 1], 3)


def aggregate(summaries: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str, str, int], list[dict[str, Any]]] = defaultdict(list)
    for summary in summaries:
        try:
            attempt = max(1, int(summary.get("attempt") or 1))
        except (TypeError, ValueError):
            attempt = 1
        key = (
            str(summary.get("model") or "unknown"),
            str(summary.get("reasoning_effort") or "unknown"),
            token_bucket(summary.get("input_tokens")),
            attempt,
        )
        groups[key].append(summary)

    rows: list[dict[str, Any]] = []
    for (model, reasoning_effort, input_bucket, attempt), records in sorted(groups.items()):
        count = len(records)
        timeout_count = sum(record.get("outcome") in TIMEOUT_OUTCOMES for record in records)
        completed_count = sum(record.get("outcome") == "completed" for record in records)
        row: dict[str, Any] = {
            "model": model,
            "reasoning_effort": reasoning_effort,
            "input_token_bucket": input_bucket,
            "attempt": attempt,
            "count": count,
            "timeout_rate": round(timeout_count / count, 6),
            "retry_success_rate": (
                round(completed_count / count, 6) if attempt > 1 else None
            ),
        }
        for field in LATENCY_FIELDS:
            values = [
                float(record[field])
                for record in records
                if isinstance(record.get(field), (int, float))
            ]
            row[field] = {
                f"p{percentile}": nearest_rank(values, percentile)
                for percentile in PERCENTILES
            }
            row[field]["samples"] = len(values)
        rows.append(row)
    return rows


def load_summaries(paths: Iterable[Path]) -> list[dict[str, Any]]:
    summaries: list[dict[str, Any]] = []
    for path in paths:
        with path.open("r", encoding="utf-8", errors="replace") as handle:
            for line in handle:
                summary = extract_summary(line)
                if summary is not None:
                    summaries.append(summary)
    return summaries


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("logs", nargs="+", type=Path, help="Hermes agent.log file(s)")
    parser.add_argument("--pretty", action="store_true", help="Pretty-print JSON")
    args = parser.parse_args()
    rows = aggregate(load_summaries(args.logs))
    print(json.dumps(rows, indent=2 if args.pretty else None, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
