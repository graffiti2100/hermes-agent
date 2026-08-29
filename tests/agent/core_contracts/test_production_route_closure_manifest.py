from __future__ import annotations

import json
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def test_v7_manifest_has_unique_complete_route_and_executor_sets():
    manifest = json.loads(
        (ROOT / "docs/architecture/phase4/production-route-closure-manifest-v7.json").read_text()
    )
    routes = manifest["routes"]
    assert len(routes) == 22
    assert len({row["id"] for row in routes}) == 22
    assert sum(row["required_ack"] for row in routes) == 13
    assert len(manifest["reviewed_executors"]) == len(set(manifest["reviewed_executors"])) == 6


def test_frozen_reviewed_artifacts_remain_present():
    assert (ROOT / "docs/architecture/phase4/reviewed-manifest-v6.json").is_file()
    assert (ROOT / "docs/architecture/phase4/wave3-reviewed-manifest.json").is_file()
