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
    "gateway/platforms/api_server.py": (
        r"add_post\(\s*[\"']/v1/runs[\"']\s*,\s*self\._handle_runs",
        r"add_post\([^\n]+self\._handle_run_approval",
        r"add_post\([^\n]+self\._handle_stop_run",
    ),
    "run_agent.py": (r"def _spawn_background_review\(",),
    "agent/turn_finalizer.py": (r"_spawn_background_review\(",),
    "agent/codex_runtime.py": (r"_spawn_background_review\(",),
    "plugins/platforms/feishu/adapter.py": (
        r"drive\.notice\.comment_add_v1",
        r"_on_drive_comment_event",
    ),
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

    runtime = _text("agent/core_runtime/managed_root.py") + _text("agent/core_surface_runtime.py")
    missing = sorted(item for item in EXPECTED_EXECUTORS if item not in runtime)
    if missing:
        errors.append(f"reviewed executors missing from runtime: {missing}")

    for relative, patterns in FORBIDDEN_CORE.items():
        source = _text(relative)
        for pattern in patterns:
            if re.search(pattern, source):
                errors.append(f"forbidden production path remains: {relative}:{pattern}")

    api_source = _text("gateway/platforms/api_server.py")
    disabled_routes = (
        'add_post("/v1/runs", self._handle_disabled_legacy_run_control)',
        'add_post("/v1/runs/{run_id}/approval", self._handle_disabled_legacy_run_control)',
        'add_post("/v1/runs/{run_id}/stop", self._handle_disabled_legacy_run_control)',
    )
    if any(route not in api_source for route in disabled_routes):
        errors.append("legacy /v1/runs mutations are not all bound to the 410 handler")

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
