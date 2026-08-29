"""Fail-closed Phase 4 production-route closure validator."""

from __future__ import annotations

import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[2]
MANIFEST = ROOT / "docs/architecture/phase4/production-route-closure-manifest-v7.json"

EXPECTED_EXECUTORS = {
    "acp_managed_root",
    "api_chat_completions_managed_root",
    "api_responses_managed_root",
    "api_session_managed_root",
    "cli_managed_root",
    "tui_foreground_managed_root",
}

FORBIDDEN_CORE = {
    "acp_adapter/session.py": (r"\bAIAgent\(",),
    "hermes_cli/cli_agent_setup_mixin.py": (r"\bAIAgent\(",),
    "tui_gateway/server.py": (r"\bAIAgent\(", r"background_review_callback"),
    "tools/delegate_tool.py": (r"_tui_direct_child_compat",),
    "gateway/platforms/api_server.py": (r"def _handle_runs\(",),
    "agent/background_review.py": (r"spawn_background_review_thread",),
    "plugins/platforms/feishu/feishu_comment.py": (r"handle_drive_comment_event",),
}


def _text(relative: str) -> str:
    path = ROOT / relative
    return "" if not path.exists() else path.read_text(encoding="utf-8")


def validate() -> list[str]:
    errors: list[str] = []
    data = json.loads(MANIFEST.read_text(encoding="utf-8"))
    routes = data.get("routes", [])
    route_ids = [row.get("id") for row in routes]
    if len(routes) != 22 or len(set(route_ids)) != 22:
        errors.append("manifest must contain 22 unique route rows")
    required = [row for row in routes if row.get("required_ack") is True]
    if len(required) != data.get("required_ack_total") or len(required) != 13:
        errors.append("required-ack route count is not 13")
    if set(data.get("reviewed_executors", ())) != EXPECTED_EXECUTORS:
        errors.append("reviewed executor set mismatch")

    runtime = _text("agent/core_runtime/managed_root.py") + _text("gateway/core_surface_runtime.py")
    missing = sorted(item for item in EXPECTED_EXECUTORS if item not in runtime)
    if missing:
        errors.append(f"reviewed executors missing from runtime: {missing}")

    for relative, patterns in FORBIDDEN_CORE.items():
        source = _text(relative)
        for pattern in patterns:
            if re.search(pattern, source):
                errors.append(f"forbidden production path remains: {relative}:{pattern}")

    return errors


def main() -> int:
    errors = validate()
    if errors:
        print("PHASE4_ROUTE_CLOSURE_VALIDATOR: FAIL")
        for error in errors:
            print(error)
        return 1
    print("PHASE4_ROUTE_CLOSURE_VALIDATOR: PASS (13/13)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
