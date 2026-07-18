#!/usr/bin/env python
"""Replay content-free context-pressure evidence against the stage-2 shadow model."""

from __future__ import annotations

import argparse
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from agent.request_pressure import (  # noqa: E402
    build_request_pressure_snapshot,
    evaluate_shadow_pressure,
)


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _snapshot(case: dict, *, previous: bool):
    prefix = "previous" if previous else "current"
    rough = case.get(f"{prefix}_rough_tokens")
    if rough is None:
        return None
    snapshot = build_request_pressure_snapshot(
        request_id=f"{case['id']}:{prefix}",
        turn_id="replay",
        session_id="replay-lineage",
        model="gpt-5.6-sol",
        provider="openai-codex",
        base_url="https://chatgpt.com/backend-api/codex",
        api_mode="codex_responses",
        attempt=1,
        context_length=372_000,
        output_reserve=0,
        threshold_tokens=316_200,
        rough_tokens=int(rough),
        legacy_decision=case.get("legacy_decision", "send"),
        legacy_reason="historical_replay_fixture",
        api_kwargs={
            "instructions": "stable-system",
            "input": [{"role": "user", "content": "content-free-fixture"}],
            "tools": [{"type": "function", "name": "fixture", "parameters": {}}],
        },
    )
    image_key = case.get(f"{prefix}_image_payload")
    if image_key is not None:
        snapshot = replace(
            snapshot,
            image_payload_digest=_digest(str(image_key)),
            image_count=int(case.get("image_count", 0)),
            image_data_bytes=int(case.get("image_data_bytes", 0)),
            image_rough_tokens=int(case.get("image_count", 0)) * 1500,
        )
    if not previous:
        snapshot = replace(
            snapshot,
            tool_result_bytes=int(case.get("tool_result_bytes", snapshot.tool_result_bytes)),
            tool_schema_bytes=int(case.get("tool_schema_bytes", snapshot.tool_schema_bytes)),
        )
    return snapshot


def replay(path: Path) -> dict:
    fixture = json.loads(path.read_text(encoding="utf-8"))
    results = []
    passed = True
    for case in fixture["cases"]:
        previous = _snapshot(case, previous=True)
        current = _snapshot(case, previous=False)
        decision = evaluate_shadow_pressure(
            current,
            previous_snapshot=previous,
            previous_prompt_tokens=int(case.get("previous_prompt_tokens", 0) or 0),
        )
        case_passed = decision.shadow_decision == case["expected_shadow_decision"]
        planner_status = None
        if "expected_planner_status" in case:
            planner_status = (
                "target_unreachable_stage3"
                if int(case["fixed_floor_tokens"]) + int(case["active_minimum_tokens"])
                >= int(case["soft_target_tokens"])
                else "target_reachable_stage3"
            )
            case_passed = case_passed and planner_status == case["expected_planner_status"]
        passed = passed and case_passed
        results.append(
            {
                "id": case["id"],
                "legacy_decision": case["legacy_decision"],
                "shadow_decision": decision.shadow_decision,
                "compatible": decision.compatible,
                "reason": decision.invalidation_reason,
                "projected_prompt_tokens": decision.projected_prompt_tokens,
                "planner_status": planner_status,
                "passed": case_passed,
            }
        )
    return {
        "fixture": str(path),
        "schema_version": fixture["schema_version"],
        "projection_method": "scalar_1to1_shadow_only",
        "behavior_changed": False,
        "passed": passed,
        "results": results,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "fixture",
        nargs="?",
        type=Path,
        default=ROOT / "tests" / "fixtures" / "request_pressure_replays.json",
    )
    args = parser.parse_args()
    result = replay(args.fixture.resolve())
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
