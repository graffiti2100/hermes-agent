from __future__ import annotations

import importlib.util
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]
VALIDATOR = ROOT / "scripts" / "phase4" / "validate_wave3_production_composition.py"


def _validator():
    spec = importlib.util.spec_from_file_location("wave3_production_composition", VALIDATOR)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _fixture(tmp_path: Path, *, complete: bool) -> tuple[Path, Path]:
    core = tmp_path / "core"
    pwa = tmp_path / "pwa"
    (core / "gateway").mkdir(parents=True)
    (core / "agent" / "core_runtime").mkdir(parents=True)
    (pwa / "src" / "server").mkdir(parents=True)
    core_lines = ["def build(config, bindings):"]
    if complete:
        core_lines.extend(
            [
                "    core_candidate_commit = 'source'",
                "    core_candidate_tree = 'source'",
            ]
        )
    core_lines.extend(
        [
            "    return APIServerAdapter(",
            "        config,",
            "        core_query_client=bindings.query_client,",
            *(
                ["        core_control_client=bindings.control_client,"]
                if complete
                else []
            ),
            "        core_shadow_recorder=bindings.shadow_recorder,",
            "    )",
        ]
    )
    (core / "gateway" / "run.py").write_text(
        "\n".join(core_lines) + "\n",
        encoding="utf-8",
    )
    fields = "    control_client: object\n" if complete else ""
    (core / "agent" / "core_runtime" / "managed_root.py").write_text(
        "class ManagedRootAPIBindings:\n"
        "    query_client: object\n"
        f"{fields}"
        "    shadow_recorder: object\n",
        encoding="utf-8",
    )
    identity = "a" * 40 if complete else "c" * 40
    tree = "b" * 40 if complete else "d" * 40
    admit = (
        "  async admit() { return this.parse('/v1/core/commands/admit'); }\n"
        if complete
        else ""
    )
    (pwa / "src" / "server" / "core-projection.js").write_text(
        "const binding = {\n"
        f"  coreCandidateCommit: '{identity}',\n"
        f"  coreCandidateTree: '{tree}',\n"
        "};\nclass CoreProjectionClient {\n"
        f"{admit}"
        "}\n",
        encoding="utf-8",
    )
    authority = (
        "  if (mode === 'CORE_AUTHORITY') return coreProjectionClient.admit();\n"
        if complete
        else ""
    )
    (pwa / "src" / "server" / "index.js").write_text(
        "async function startHermesApiRun() {\n"
        f"{authority}"
        "  return legacy();\n}\n\nasync function next() {}\n",
        encoding="utf-8",
    )
    return core, pwa


def test_complete_composition_passes(tmp_path):
    core, pwa = _fixture(tmp_path, complete=True)
    assert _validator().validate(
        core,
        pwa,
        expected_core_identity=("a" * 40, "b" * 40),
    ) == []


def test_missing_control_and_authority_admit_fail_closed(tmp_path):
    core, pwa = _fixture(tmp_path, complete=False)
    errors = _validator().validate(
        core,
        pwa,
        expected_core_identity=("a" * 40, "b" * 40),
    )
    assert any("core_control_client" in error for error in errors)
    assert any("control_client" in error for error in errors)
    assert any("no admit method" in error for error in errors)
    assert any("CORE_AUTHORITY" in error for error in errors)
    assert any("candidate identity" in error for error in errors)
