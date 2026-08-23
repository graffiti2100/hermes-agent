#!/usr/bin/env python3
"""Deterministic size benchmark for session_search discovery shaping.

This does not read state.db or call a model. It compares the legacy full-message
projection with the discovery-only compact projection using fixed synthetic
messages, then exits non-zero when the requested minimum saving is not met.
"""

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from tools.session_search_tool import _shape_discovery_message, _shape_message


def _fixture_messages() -> List[Dict[str, Any]]:
    return [
        {
            "id": 101,
            "role": "user",
            "content": "benchmark HEAD-" + ("漢字內容" * 900) + "-TAIL",
            "timestamp": 1,
        },
        {
            "id": 102,
            "role": "assistant",
            "content": "Preparing the benchmark tool call.",
            "timestamp": 2,
            "tool_calls": [{
                "id": "call-benchmark",
                "type": "function",
                "function": {
                    "name": "terminal",
                    "arguments": json.dumps({"command": "x" * 20000}),
                },
            }],
        },
        {
            "id": 103,
            "role": "assistant",
            "content": "Final benchmark conclusion " + ("result " * 600),
            "timestamp": 3,
        },
    ]


def measure() -> Dict[str, Any]:
    messages = _fixture_messages()
    legacy = [_shape_message(message, anchor_id=101) for message in messages]
    compact = [_shape_discovery_message(message, anchor_id=101) for message in messages]
    legacy_json = json.dumps(legacy, ensure_ascii=False, separators=(",", ":"))
    compact_json = json.dumps(compact, ensure_ascii=False, separators=(",", ":"))

    assert [message["id"] for message in compact] == [101, 102, 103]
    assert compact[0]["anchor"] is True
    assert compact[1]["tool_calls"][0]["id"] == "call-benchmark"
    assert compact[1]["tool_calls"][0]["function"]["name"] == "terminal"
    assert "arguments" not in compact[1]["tool_calls"][0]["function"]

    original_chars = len(legacy_json)
    projected_chars = len(compact_json)
    saved_chars = original_chars - projected_chars
    return {
        "fixture": "session_search_discovery_v1",
        "original_chars": original_chars,
        "projected_chars": projected_chars,
        "saved_chars": saved_chars,
        "saved_percent": round(saved_chars * 100 / original_chars, 2),
        "message_count": len(messages),
        "identity_preserved": True,
        "anchor_preserved": True,
        "tool_arguments_omitted": True,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--min-savings-percent", type=float, default=50.0)
    args = parser.parse_args()
    result = measure()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["saved_percent"] >= args.min_savings_percent else 1


if __name__ == "__main__":
    raise SystemExit(main())
