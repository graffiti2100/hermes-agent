from __future__ import annotations

import json
from pathlib import Path
import subprocess


ACCEPTED_BASE = "85a03413135cabdac0a77e249d331bd519ece04e"
REVIEWED_MANIFEST = Path("docs/architecture/phase4/reviewed-manifest-v6.json")
EXPLICIT_PROTECTED_PATHS = (
    "agent/core_contracts",
    "docs/architecture/phase4/reviewed-artifact-sha256.md",
    "docs/architecture/phase4/reviewed-manifest-v6.json",
    "docs/architecture/phase4/reviewed-manifest-validate.py",
    "docs/architecture/phase4/reviewed-manifest-negative-tests.py",
    "run_agent.py",
    "cli.py",
    "gateway",
    "tui_gateway",
    "acp_adapter",
    "cron",
    "batch_runner.py",
    "tools/delegate_tool.py",
    "tools/async_delegation.py",
    "hermes_cli/shared_completion.py",
    "web",
)


def _git(*args: str) -> str:
    return subprocess.run(
        ("git", *args),
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    ).stdout


def _reviewed_creator_paths() -> tuple[Path, ...]:
    manifest = json.loads(REVIEWED_MANIFEST.read_text(encoding="utf-8"))
    paths = {
        Path(item["path"].split(":", 1)[0])
        for item in manifest["execution_paths"]
    }
    return tuple(sorted(paths))


def _tracked_protected_configuration_and_launcher_paths() -> tuple[str, ...]:
    protected = []
    dependency_names = {
        "pyproject.toml",
        "uv.lock",
        "setup.py",
        "setup.cfg",
        "package.json",
        "package-lock.json",
    }
    for raw_path in _git("ls-files").splitlines():
        path = Path(raw_path)
        lowered = raw_path.lower()
        name = path.name.lower()
        if (
            name in dependency_names
            or name.startswith("requirements") and name.endswith(".txt")
            or "config" in name
            or any(token in name for token in ("launcher", "wrapper", "autostart", "startup"))
            or lowered.startswith("apps/desktop/")
        ):
            protected.append(raw_path)
    return tuple(sorted(set(protected)))


def test_reviewed_creators_and_existing_surfaces_do_not_reference_core_runtime():
    violations = []
    for path in _reviewed_creator_paths():
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8")
        if "agent.core_runtime" in text or "from agent import core_runtime" in text:
            violations.append(str(path))
    assert violations == []


def test_wave2_has_zero_diff_in_c1_creators_pwa_launchers_config_and_dependencies():
    protected_files = {
        str(path).replace("\\", "/") for path in _reviewed_creator_paths()
    } | set(_tracked_protected_configuration_and_launcher_paths())
    protected_roots = tuple(
        path.rstrip("/") + "/"
        for path in EXPLICIT_PROTECTED_PATHS
        if "." not in Path(path).name
    )
    protected_files |= {
        path for path in EXPLICIT_PROTECTED_PATHS if "." in Path(path).name
    }
    changed = _git("diff", "--name-only", ACCEPTED_BASE, "--").splitlines()
    violations = [
        path
        for path in changed
        if path in protected_files or path.startswith(protected_roots)
    ]
    assert violations == []


def test_wave2_changed_paths_are_exactly_allowlisted():
    allowlist = {
        "agent/core_runtime/__init__.py",
        "agent/core_runtime/models.py",
        "agent/core_runtime/reducer.py",
        "agent/core_runtime/repository.py",
        "agent/core_runtime/workers.py",
        "agent/core_runtime/service.py",
        "agent/core_runtime/completion.py",
        "agent/core_runtime/external.py",
        "agent/core_runtime/reconcile.py",
        "agent/core_runtime/projection.py",
        "tests/agent/core_runtime/__init__.py",
        "tests/agent/core_runtime/test_models.py",
        "tests/agent/core_runtime/test_reducer.py",
        "tests/agent/core_runtime/test_repository.py",
        "tests/agent/core_runtime/test_workers.py",
        "tests/agent/core_runtime/test_service.py",
        "tests/agent/core_runtime/test_completion.py",
        "tests/agent/core_runtime/test_external.py",
        "tests/agent/core_runtime/test_reconcile.py",
        "tests/agent/core_runtime/test_projection.py",
        "tests/agent/core_runtime/test_integration.py",
        "tests/agent/core_runtime/test_surface_absence.py",
        "tests/agent/core_contracts/test_import_boundary.py",
        "docs/architecture/phase4/WAVE2-CORE-RUNTIME.md",
        "docs/architecture/phase4/WAVE2-ACCEPTANCE.md",
        "hermes_state.py",
    }
    changed = set(_git("diff", "--name-only", ACCEPTED_BASE, "--").splitlines())
    assert changed <= allowlist
