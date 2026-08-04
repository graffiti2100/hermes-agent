from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import subprocess
import sys


ROOT = Path.cwd()
MANIFEST = ROOT / "docs/architecture/phase4/wave3-reviewed-manifest.json"
VALIDATOR = ROOT / "docs/architecture/phase4/wave3-manifest-validate.py"


def _load_validator():
    spec = importlib.util.spec_from_file_location("wave3_manifest_validate", VALIDATOR)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_reviewed_creator_registry_matches_production_ast():
    result = subprocess.run(
        [sys.executable, str(VALIDATOR), "--root", str(ROOT), "--manifest", str(MANIFEST)],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_semantic_manifest_has_no_self_referential_git_identity():
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    assert "core_commit" not in manifest
    assert "core_tree" not in manifest
    assert len([row for row in manifest["rows"] if row["creator_id"].startswith("CR-")]) == 20
    assert sum(row["required_ack"] for row in manifest["rows"]) == 13


def test_m1_factory_alias_registry_is_exact_and_closed():
    from agent.creator_factory import registered_creator_definitions

    assert set(registered_creator_definitions()) == {
        "creator.batch",
        "creator.cli_alias",
        "creator.oneshot",
        "creator.prompt_size",
        "creator.run_agent",
        "creator.tool_search_livetest",
    }


def test_m2_detached_factory_alias_registry_is_exact_and_closed():
    from agent.core_runtime.detached import REGISTRY_DIGEST, registered_detached_creators

    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    assert REGISTRY_DIGEST == manifest["registry_digest"]

    assert set(registered_detached_creators()) == {
        "creator.cli_background",
        "creator.cron",
        "creator.gateway_background",
        "creator.preview_restart",
        "creator.tui_background",
    }


def test_m3_managed_child_factory_alias_registry_is_exact_and_closed():
    from agent.core_runtime.delegation import registered_managed_child_creators

    assert registered_managed_child_creators() == ("creator.delegated_child",)


def test_changed_or_unknown_constructor_fails_validation(tmp_path):
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    manifest["rows"][0]["source_ref"] = "acp_adapter/session.py:999999"
    changed = tmp_path / "changed.json"
    changed.write_text(json.dumps(manifest), encoding="utf-8")
    errors = _load_validator().validate(ROOT, changed)
    assert any("registry digest mismatch" in error for error in errors)
    assert any("constructor registry mismatch" in error for error in errors)
