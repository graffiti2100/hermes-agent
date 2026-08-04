from __future__ import annotations

import shutil
import sqlite3
import tempfile
from pathlib import Path

import pytest

from scripts.phase4.rehearse_wave3_migration import (
    ALL_FAILURE_BOUNDARIES,
    CORE_V19_TABLES,
    RehearsalSafetyError,
    V17_RELEASE_COMMIT,
    V18_RELEASE_COMMIT,
    assert_disposable_paths,
    database_summary,
    materialize_historical_fixture,
    rehearse_migration,
    rehearsal_parser,
)


ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def historical_pair():
    root = Path(tempfile.mkdtemp(prefix="wave3-migration-"))
    try:
        v17_release = root / "release-v17"
        v18_release = root / "release-v18"
        v17_fixture = root / "fixture-v17.db"
        v18_fixture = root / "fixture-v18.db"
        v17 = materialize_historical_fixture(
            ROOT, V17_RELEASE_COMMIT, v17_release, v17_fixture
        )
        v18 = materialize_historical_fixture(
            ROOT, V18_RELEASE_COMMIT, v18_release, v18_fixture
        )
        yield {
            "root": root,
            "v17_release": v17_release,
            "v18_release": v18_release,
            "v17_fixture": v17_fixture,
            "v18_fixture": v18_fixture,
            "v17": v17,
            "v18": v18,
        }
    finally:
        shutil.rmtree(root, ignore_errors=True)


def test_wave3_rehearsal_command_exists_and_pins_genuine_predecessors():
    assert V17_RELEASE_COMMIT == "01495301e875b259951752f5838a2065bba72d72"
    assert V18_RELEASE_COMMIT == "ecee0cb301aacf4557e12b4147acc72ec03d53eb"
    parser = rehearsal_parser()
    parsed = parser.parse_args(
        [
            "--source-fixture",
            str(Path("fixture.db")),
            "--source-version",
            "18",
            "--old-release",
            str(Path("old-release")),
            "--work-dir",
            str(Path("work")),
        ]
    )
    assert parsed.source_version == 18


def test_historical_releases_create_genuine_v17_and_v18_fixtures(historical_pair):
    assert historical_pair["v17"]["schema_version"] == 17
    assert not {
        name for name in historical_pair["v17"]["tables"] if name.startswith("core_")
    }
    assert historical_pair["v18"]["schema_version"] == 18
    v18_core = {
        name for name in historical_pair["v18"]["tables"] if name.startswith("core_")
    }
    assert v18_core == {
        "core_executions",
        "core_execution_attempts",
        "core_execution_commands",
        "core_execution_events",
    }
    for version in ("v17", "v18"):
        assert historical_pair[version]["legacy"]["sessions"]["row_count"] == 1
        assert historical_pair[version]["legacy"]["messages"]["row_count"] == 2
        assert historical_pair[version]["legacy"]["completion_events"]["row_count"] == 1


def test_disposable_guard_rejects_active_pwa_and_nonempty_work(historical_pair):
    source = historical_pair["v18_fixture"]
    root = historical_pair["root"]
    active = root / "active-hermes"
    production_pwa = root / "production-pwa"
    active.mkdir()
    production_pwa.mkdir()
    active_source = active / "state.db"
    shutil.copy2(source, active_source)
    with pytest.raises(RehearsalSafetyError, match="protected path"):
        assert_disposable_paths(
            active_source,
            root / "work-a",
            active_hermes_home=active,
            production_pwa=production_pwa,
        )
    nonempty = root / "nonempty"
    nonempty.mkdir()
    (nonempty / "sentinel").write_text("keep", encoding="utf-8")
    with pytest.raises(RehearsalSafetyError, match="must be empty"):
        assert_disposable_paths(
            source,
            nonempty,
            active_hermes_home=active,
            production_pwa=production_pwa,
        )


@pytest.mark.parametrize("source_version", [17, 18])
def test_genuine_predecessor_migration_failure_restore_and_pointer_round_trip(
    historical_pair, source_version
):
    root = historical_pair["root"]
    fixture = historical_pair[f"v{source_version}_fixture"]
    source_before = fixture.read_bytes()
    report = rehearse_migration(
        source_fixture=fixture,
        source_version=source_version,
        old_release=historical_pair[f"v{source_version}_release"],
        v18_release=historical_pair["v18_release"],
        work_dir=root / f"work-v{source_version}",
        active_hermes_home=root / "active-home-unused",
        production_pwa=root / "production-pwa-unused",
    )
    assert fixture.read_bytes() == source_before
    assert report["source_zero_write"] is True
    assert report["predecessor_version_before_v19"] == 18
    assert report["migration_target"]["summary"]["schema_version"] == 19
    assert report["migration_target"]["behavior"] == {
        "query": True,
        "control": True,
        "cancel": True,
        "approval": True,
        "completion": True,
        "reconnect": True,
        "completion_event_count": 5,
    }
    assert {
        name
        for name in report["migration_target"]["summary"]["tables"]
        if name.startswith("core_")
    } == CORE_V19_TABLES
    assert [item["boundary"] for item in report["failure_injection"]] == list(
        ALL_FAILURE_BOUNDARIES
    )
    assert all(item["rolled_back"] for item in report["failure_injection"])
    assert report["restore"]["old_release_read_version"] == source_version
    pointer = report["pointer_round_trip"]
    assert pointer["b"]["previous_release_id"] == "aaaaaaaaaaaa"
    assert pointer["rollback"]["previous_release_id"] == "bbbbbbbbbbbb"
    assert (root / f"work-v{source_version}" / "rehearsal-report.json").is_file()


def test_malformed_and_corrupt_fixtures_fail_closed(tmp_path):
    malformed = tmp_path / "malformed.db"
    sqlite3.connect(malformed).close()
    with pytest.raises(ValueError, match="schema_version"):
        database_summary(malformed)
    corrupt = tmp_path / "corrupt.db"
    corrupt.write_bytes(b"not a sqlite database")
    with pytest.raises(sqlite3.DatabaseError):
        database_summary(corrupt)


def test_locked_source_fixture_is_rejected_before_backup(historical_pair):
    root = historical_pair["root"]
    locked = root / "locked-v18.db"
    shutil.copy2(historical_pair["v18_fixture"], locked)
    connection = sqlite3.connect(locked)
    try:
        connection.execute("PRAGMA journal_mode=DELETE")
        connection.execute("BEGIN EXCLUSIVE")
        connection.execute(
            "UPDATE sessions SET title='Locked fixture' WHERE id='historical-session'"
        )
        assert Path(f"{locked}-journal").exists()
        with pytest.raises(RehearsalSafetyError, match="active SQLite sidecars"):
            rehearse_migration(
                source_fixture=locked,
                source_version=18,
                old_release=historical_pair["v18_release"],
                work_dir=root / "locked-work",
                active_hermes_home=root / "active-home-unused-locked",
                production_pwa=root / "production-pwa-unused-locked",
            )
    finally:
        connection.rollback()
        connection.close()
