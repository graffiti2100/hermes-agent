"""Contracts for skill telemetry, provenance, pinning, and archive retirement."""

from __future__ import annotations

import importlib
import json
from pathlib import Path

import pytest


@pytest.fixture
def usage(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    (home / "skills").mkdir(parents=True)
    monkeypatch.setenv("HERMES_HOME", str(home))

    import hermes_constants
    import tools.skill_usage as skill_usage

    importlib.reload(hermes_constants)
    importlib.reload(skill_usage)
    return skill_usage, home


def _write_skill(home: Path, name: str, *, directory: str | None = None) -> Path:
    root = home / "skills" / (directory or name)
    root.mkdir(parents=True, exist_ok=True)
    (root / "SKILL.md").write_text(
        f"---\nname: {name}\ndescription: Test skill.\n---\n\n# {name}\n",
        encoding="utf-8",
    )
    return root


def test_usage_roundtrip_and_missing_record_defaults(usage):
    skill_usage, _ = usage
    payload = {"alpha": {"use_count": 2, "created_by": "agent"}}

    skill_usage.save_usage(payload)

    assert skill_usage.load_usage() == payload
    missing = skill_usage.get_record("missing")
    assert missing["state"] == skill_usage.STATE_ACTIVE
    assert missing["pinned"] is False
    assert missing["use_count"] == 0


def test_corrupt_usage_file_fails_open(usage):
    skill_usage, home = usage
    (home / "skills" / ".usage.json").write_text("{bad json", encoding="utf-8")
    assert skill_usage.load_usage() == {}


def test_counter_bumps_and_activity_helpers(usage):
    skill_usage, _ = usage

    skill_usage.bump_view("alpha")
    skill_usage.bump_use("alpha")
    skill_usage.bump_patch("alpha")

    record = skill_usage.get_record("alpha")
    assert record["view_count"] == 1
    assert record["use_count"] == 1
    assert record["patch_count"] == 1
    assert skill_usage.activity_count(record) == 3
    assert skill_usage.latest_activity_at(record) in {
        record["last_viewed_at"],
        record["last_used_at"],
        record["last_patched_at"],
    }


def test_invalid_state_is_ignored(usage):
    skill_usage, _ = usage
    skill_usage.set_state("alpha", "archived")
    assert skill_usage.get_record("alpha")["state"] == skill_usage.STATE_ACTIVE


def test_pin_and_forget(usage):
    skill_usage, home = usage
    _write_skill(home, "alpha")

    skill_usage.set_pinned("alpha", True)
    assert skill_usage.get_record("alpha")["pinned"] is True

    skill_usage.forget("alpha")
    assert "alpha" not in skill_usage.load_usage()


def test_agent_created_report_only_includes_marked_local_skills(usage):
    skill_usage, home = usage
    _write_skill(home, "agent-skill")
    _write_skill(home, "manual-skill")

    skill_usage.mark_agent_created("agent-skill")
    skill_usage.bump_view("manual-skill")

    rows = skill_usage.agent_created_report()
    assert [row["name"] for row in rows] == ["agent-skill"]
    assert rows[0]["created_by"] == "agent"


def test_bundled_and_hub_skills_are_not_locally_owned(usage):
    skill_usage, home = usage
    _write_skill(home, "bundled")
    _write_skill(home, "hub-skill")
    (home / "skills" / ".bundled_manifest").write_text(
        "bundled:deadbeef\n", encoding="utf-8"
    )
    hub = home / "skills" / ".hub"
    hub.mkdir()
    (hub / "lock.json").write_text(
        json.dumps({"installed": {"hub-skill": {}}}), encoding="utf-8"
    )

    assert skill_usage.is_bundled("bundled")
    assert skill_usage.is_hub_installed("hub-skill")
    assert not skill_usage.is_agent_created("bundled")
    assert not skill_usage.is_agent_created("hub-skill")
    assert not skill_usage.is_curation_eligible("bundled")
    assert not skill_usage.is_curation_eligible("hub-skill")


def test_external_skill_is_not_locally_owned(usage, tmp_path, monkeypatch):
    skill_usage, _ = usage
    external = tmp_path / "external"
    skill_dir = external / "external-skill"
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text(
        "---\nname: external-skill\ndescription: External.\n---\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(
        "agent.skill_utils.get_all_skills_dirs",
        lambda: [skill_usage._skills_dir(), external],
    )

    assert not skill_usage.is_agent_created("external-skill")
    assert not skill_usage.is_curation_eligible("external-skill")


def test_usage_report_covers_all_provenance(usage):
    skill_usage, home = usage
    _write_skill(home, "local")
    _write_skill(home, "bundled")
    _write_skill(home, "hub")
    (home / "skills" / ".bundled_manifest").write_text(
        "bundled:deadbeef\n", encoding="utf-8"
    )
    hub_root = home / "skills" / ".hub"
    hub_root.mkdir()
    (hub_root / "lock.json").write_text(
        json.dumps({"installed": {"hub": {}}}), encoding="utf-8"
    )

    rows = {row["name"]: row for row in skill_usage.usage_report()}
    assert rows["local"]["provenance"] == "agent"
    assert rows["bundled"]["provenance"] == "bundled"
    assert rows["hub"]["provenance"] == "hub"


def test_archive_and_restore_apis_are_retired(usage):
    skill_usage, home = usage

    assert not hasattr(skill_usage, "archive_skill")
    assert not hasattr(skill_usage, "restore_skill")
    assert not hasattr(skill_usage, "list_archived_skill_names")
    assert not hasattr(skill_usage, "STATE_ARCHIVED")
    assert not (home / "skills" / ".archive").exists()
