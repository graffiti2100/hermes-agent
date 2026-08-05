"""Fail-closed source gate for Wave 3 production composition.

The reviewed creator validator proves constructor provenance.  This companion
gate proves that the API/PWA managed-root ingress is actually composed through
Core before authority promotion is permitted.
"""

from __future__ import annotations

import argparse
import ast
import re
import subprocess
from pathlib import Path


_HEX40 = re.compile(r"[0-9a-f]{40}\Z")


def _git_identity(root: Path) -> tuple[str, str]:
    def read(kind: str) -> str:
        completed = subprocess.run(
            ["git", "-C", str(root), "rev-parse", kind],
            check=True,
            capture_output=True,
            text=True,
        )
        value = completed.stdout.strip()
        if _HEX40.fullmatch(value) is None:
            raise ValueError(f"invalid Git identity for {kind}")
        return value

    return read("HEAD"), read("HEAD^{tree}")


def _api_server_keywords(core_root: Path) -> set[str]:
    path = core_root / "gateway" / "run.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    keywords: set[str] = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        if not isinstance(node.func, ast.Name) or node.func.id != "APIServerAdapter":
            continue
        keywords.update(
            item.arg for item in node.keywords if isinstance(item.arg, str)
        )
    return keywords


def _binding_fields(core_root: Path) -> set[str]:
    path = core_root / "agent" / "core_runtime" / "managed_root.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == "ManagedRootAPIBindings":
            return {
                child.target.id
                for child in node.body
                if isinstance(child, ast.AnnAssign)
                and isinstance(child.target, ast.Name)
            }
    return set()


def _pwa_candidate_identity(source: str) -> tuple[str | None, str | None]:
    commit = re.search(r"coreCandidateCommit:\s*'([0-9a-f]{40})'", source)
    tree = re.search(r"coreCandidateTree:\s*'([0-9a-f]{40})'", source)
    return (
        None if commit is None else commit.group(1),
        None if tree is None else tree.group(1),
    )


def validate(
    core_root: Path,
    pwa_root: Path,
    *,
    expected_core_identity: tuple[str, str] | None = None,
) -> list[str]:
    errors: list[str] = []
    keywords = _api_server_keywords(core_root)
    for required in (
        "core_query_client",
        "core_control_client",
        "core_shadow_recorder",
    ):
        if required not in keywords:
            errors.append(f"API Server production factory does not inject {required}")

    fields = _binding_fields(core_root)
    for required in ("query_client", "control_client", "shadow_recorder"):
        if required not in fields:
            errors.append(f"ManagedRootAPIBindings does not own {required}")

    run_source = (core_root / "gateway" / "run.py").read_text(encoding="utf-8")
    for identity_field in ("core_candidate_commit", "core_candidate_tree"):
        if identity_field not in run_source:
            errors.append(
                f"API Server production factory does not bind {identity_field}"
            )

    projection_path = pwa_root / "src" / "server" / "core-projection.js"
    pwa_source = projection_path.read_text(encoding="utf-8")
    if "async admit(" not in pwa_source:
        errors.append("PWA Core client has no admit method")
    if "'/v1/core/commands/admit'" not in pwa_source:
        errors.append("PWA Core client does not call /v1/core/commands/admit")

    server_source = (pwa_root / "src" / "server" / "index.js").read_text(
        encoding="utf-8"
    )
    start = server_source.find("async function startHermesApiRun(")
    end = server_source.find("\nasync function ", start + 1)
    start_body = server_source[start:end] if start >= 0 and end > start else ""
    if "CORE_AUTHORITY" not in start_body or "coreProjectionClient.admit(" not in start_body:
        errors.append("PWA run start does not route CORE_AUTHORITY through Core admit")

    core_identity = expected_core_identity or _git_identity(core_root)
    pwa_identity = _pwa_candidate_identity(pwa_source)
    if pwa_identity != core_identity:
        errors.append(
            "PWA Core candidate identity does not match the Core source HEAD/tree; "
            f"pwa={pwa_identity}; core={core_identity}"
        )
    return errors


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--core-root", type=Path, required=True)
    parser.add_argument("--pwa-root", type=Path, required=True)
    args = parser.parse_args()
    errors = validate(args.core_root.resolve(), args.pwa_root.resolve())
    for error in errors:
        print(error)
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
