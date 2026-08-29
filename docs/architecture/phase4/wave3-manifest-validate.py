"""Validate the reviewed Wave 3 creator registry against production Python AST."""

from __future__ import annotations

import argparse
import ast
import hashlib
import json
from pathlib import Path
import sys


EXPECTED_SCHEMA = "hermes.wave3-reviewed-creator-manifest/v1"
EXPECTED_DIGEST = "067a18fa55f517da31a32a84d44d77e02bd478061aad2a19a14454a5f8303931"
PROJECTION = ("creator_id", "creator_kind", "required_ack", "source_ref")
EXCLUDED_PARTS = {
    ".git",
    ".venv",
    "venv",
    "docs",
    "node_modules",
    "tests",
    "website",
}
M1_FACTORY_ROWS = {
    "CR-03": ("batch_runner.py", "creator.batch"),
    "CR-12": ("hermes_cli/oneshot.py", "creator.oneshot"),
    "CR-13": ("hermes_cli/prompt_size.py", "creator.prompt_size"),
    "CR-15": ("run_agent.py", "creator.run_agent"),
    "CR-16": ("scripts/tool_search_livetest.py", "creator.tool_search_livetest"),
}
M2_FACTORY_ROWS = {
    "CR-04": ("cron/scheduler.py", "creator.cron"),
    "CR-07": ("gateway/run.py", "creator.gateway_background"),
    "CR-11": ("hermes_cli/cli_commands_mixin.py", "creator.cli_background"),
    "CR-19": ("tui_gateway/server.py", "creator.tui_background"),
    "CR-20": ("tui_gateway/server.py", "creator.preview_restart"),
}
M3_FACTORY_ROWS = {
    "CR-17": ("tools/delegate_tool.py", "creator.delegated_child"),
}
M7_FACTORY_ROWS = {
    "CR-08": ("gateway/run.py", "creator.gateway_messaging"),
    "CR-14": (
        "plugins/platforms/feishu/feishu_comment.py",
        "creator.feishu_comment",
    ),
}
M8_FACTORY_ROWS = {
    "CR-06": ("gateway/run.py", "creator.gateway_hygiene"),
    "CR-09": ("gateway/slash_commands.py", "creator.session_compress"),
}
SEAM_FACTORY = ("cli.py", "creator.cli_alias")


def _canonical_digest(rows: list[dict[str, object]]) -> str:
    projected = [
        {key: row[key] for key in PROJECTION}
        for row in sorted(rows, key=lambda item: str(item["creator_id"]))
    ]
    encoded = json.dumps(
        projected, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _production_calls(
    root: Path,
) -> tuple[
    set[str],
    list[tuple[str, str | None]],
    list[tuple[str, str | None]],
    list[tuple[str, str | None]],
    list[tuple[str, str | None]],
    list[tuple[str, str | None]],
]:
    calls: set[str] = set()
    factory_calls: list[tuple[str, str | None]] = []
    detached_calls: list[tuple[str, str | None]] = []
    child_calls: list[tuple[str, str | None]] = []
    managed_root_calls: list[tuple[str, str | None]] = []
    compression_calls: list[tuple[str, str | None]] = []
    for path in sorted(root.rglob("*.py")):
        relative = path.relative_to(root)
        if any(part in EXCLUDED_PARTS for part in relative.parts):
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(relative))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            function = node.func
            name = function.id if isinstance(function, ast.Name) else None
            if name == "AIAgent":
                calls.add(f"{relative.as_posix()}:{node.lineno}")
            if name == "create_registered_agent":
                alias = None
                if node.args and isinstance(node.args[0], ast.Constant):
                    value = node.args[0].value
                    alias = value if isinstance(value, str) else None
                factory_calls.append((relative.as_posix(), alias))
            if name == "create_detached_job_agent":
                alias = None
                if node.args and isinstance(node.args[0], ast.Constant):
                    value = node.args[0].value
                    alias = value if isinstance(value, str) else None
                detached_calls.append((relative.as_posix(), alias))
            if name == "create_managed_child_agent":
                child_calls.append((relative.as_posix(), "creator.delegated_child"))
            if name == "create_managed_root_agent":
                alias = None
                if node.args and isinstance(node.args[0], ast.Constant):
                    value = node.args[0].value
                    alias = value if isinstance(value, str) else None
                managed_root_calls.append((relative.as_posix(), alias))
            if name == "admit_gateway_compression_if_authoritative":
                alias = {
                    "gateway/run.py": "creator.gateway_hygiene",
                    "gateway/slash_commands.py": "creator.session_compress",
                }.get(relative.as_posix())
                compression_calls.append((relative.as_posix(), alias))
    return (
        calls,
        factory_calls,
        detached_calls,
        child_calls,
        managed_root_calls,
        compression_calls,
    )


def validate(root: Path, manifest_path: Path) -> list[str]:
    errors: list[str] = []
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if "core_commit" in manifest or "core_tree" in manifest:
        errors.append("semantic manifest must not contain candidate Git identities")
    if manifest.get("schema") != EXPECTED_SCHEMA:
        errors.append("manifest schema is not supported")
    if tuple(manifest.get("row_projection", ())) != PROJECTION:
        errors.append("registry digest projection changed")
    rows = manifest.get("rows")
    if not isinstance(rows, list):
        return [*errors, "manifest rows must be a list"]
    identifiers = [row.get("creator_id") for row in rows]
    if identifiers != sorted(identifiers) or len(identifiers) != len(set(identifiers)):
        errors.append("creator IDs must be unique and ASCII sorted")
    required = set(PROJECTION) | {"execution_class", "stage", "action"}
    for row in rows:
        if not required <= set(row):
            errors.append(f"{row.get('creator_id')}: missing semantic fields")
    direct_rows = [row for row in rows if str(row.get("creator_id", "")).startswith("CR-")]
    if len(direct_rows) != 20:
        errors.append("reviewed registry must contain exactly 20 direct constructors")
    if len([row for row in rows if row.get("creator_id") == "SEAM-01"]) != 1:
        errors.append("reviewed registry must contain exactly one lazy alias seam")
    if len([row for row in rows if row.get("creator_id") == "RET-01"]) != 1:
        errors.append("reviewed registry must contain exactly one retired curator row")
    digest = _canonical_digest(rows)
    if digest != manifest.get("registry_digest") or digest != EXPECTED_DIGEST:
        errors.append(f"registry digest mismatch: {digest}")

    (
        actual_calls,
        actual_factory_calls,
        actual_detached_calls,
        actual_child_calls,
        actual_managed_root_calls,
        actual_compression_calls,
    ) = _production_calls(root)
    factory_implementation_calls = {
        call
        for call in actual_calls
        if call.startswith("agent/creator_factory.py:")
        or call.startswith("agent/core_runtime/detached.py:")
        or call.startswith("agent/core_runtime/delegation.py:")
    }
    if len(factory_implementation_calls) != 3:
        errors.append(
            "registered factories must own exactly three direct AIAgent constructions"
        )
    actual_calls -= factory_implementation_calls
    centralized_sources = {call.split(":", 1)[0] for call in actual_calls}
    if centralized_sources != {"gateway/platforms/api_server.py"} or len(actual_calls) != 1:
        errors.append(
            "production route closure must leave one centralized managed-root "
            f"constructor; actual={sorted(actual_calls)}"
        )

    reviewed_surface_clients = {
        "CR-01": ("acp_adapter/session.py", "acp_managed_root"),
        "CR-10": ("hermes_cli/cli_agent_setup_mixin.py", "cli_managed_root"),
        "CR-18": ("tui_gateway/server.py", "tui_foreground_managed_root"),
    }
    for creator_id, (relative, executor_id) in reviewed_surface_clients.items():
        source = (root / relative).read_text(encoding="utf-8")
        if "CoreManagedSurfaceAgent(" not in source or executor_id not in source:
            errors.append(f"{creator_id}: reviewed Core surface client is missing")

    expected_factory_calls = sorted([*M1_FACTORY_ROWS.values(), SEAM_FACTORY])
    if sorted(actual_factory_calls) != expected_factory_calls:
        errors.append(
            "registered factory mismatch; "
            f"expected={expected_factory_calls}; actual={sorted(actual_factory_calls)}"
        )
    expected_detached_calls = sorted(M2_FACTORY_ROWS.values())
    if sorted(actual_detached_calls) != expected_detached_calls:
        errors.append(
            "detached factory mismatch; "
            f"expected={expected_detached_calls}; actual={sorted(actual_detached_calls)}"
        )
    expected_child_calls = sorted(M3_FACTORY_ROWS.values())
    if sorted(actual_child_calls) != expected_child_calls:
        errors.append(
            "managed child factory mismatch; "
            f"expected={expected_child_calls}; actual={sorted(actual_child_calls)}"
        )
    expected_managed_root_calls = sorted(M7_FACTORY_ROWS.values())
    if sorted(actual_managed_root_calls) != expected_managed_root_calls:
        errors.append(
            "managed root factory mismatch; "
            f"expected={expected_managed_root_calls}; "
            f"actual={sorted(actual_managed_root_calls)}"
        )
    expected_compression_calls = sorted(M8_FACTORY_ROWS.values())
    if sorted(actual_compression_calls) != expected_compression_calls:
        errors.append(
            "compression factory mismatch; "
            f"expected={expected_compression_calls}; "
            f"actual={sorted(actual_compression_calls)}"
        )

    cli = (root / "cli.py").read_text(encoding="utf-8")
    cli_tree = ast.parse(cli, filename="cli.py")
    seam = next(
        (
            node
            for node in cli_tree.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name == "AIAgent"
        ),
        None,
    )
    if seam is None or seam.lineno != 834:
        errors.append("SEAM-01 lazy AIAgent alias is missing or moved")
    if (root / "agent" / "curator.py").exists():
        errors.append("RET-01 retired agent/curator.py unexpectedly exists")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument(
        "--manifest",
        type=Path,
        default=Path("docs/architecture/phase4/wave3-reviewed-manifest.json"),
    )
    args = parser.parse_args(argv)
    errors = validate(args.root.resolve(), args.manifest.resolve())
    for error in errors:
        print(error, file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
