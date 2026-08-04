"""Disposable Wave 3 v17/v18 to v19 migration and restore rehearsal.

This command refuses active Hermes and production PWA paths.  It opens the
source fixture read-only, takes a SQLite online backup, migrates only closed
copies, and restores the unopened snapshot to a new path.  It never performs a
down-migration or changes a live release pointer.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import time
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import quote

from agent.core_contracts import (
    AgentGeneration,
    CapabilityManifestRevision,
    CommandKey,
    CredentialGrantId,
    CredentialGrantRevision,
    EXECUTION_ENVELOPE_SCHEMA_VERSION,
    ExecutionAdmissionEnvelope,
    ExecutionAttemptId,
    ExecutionClass,
    ExecutionFence,
    ExecutionId,
    ExecutionProfileRevision,
    OwnerGeneration,
    RequestId,
    ResourceBindingRevision,
    RuntimeDomainId,
    RuntimeEpoch,
    ThreadKey,
    sha256_bytes,
)
from agent.core_runtime.models import (
    CommandKind,
    CoreCommand,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)
from agent.core_runtime.repository import CoreExecutionRepository
from agent.core_runtime.service import CoreExecutionService
from hermes_state import SCHEMA_VERSION, SessionDB
from scripts.runtime_release.common import (
    FILE_MANIFEST_SCHEMA,
    MANIFEST_FILENAME,
    REQUIRED_PATHS,
    SOURCE_DIRNAME,
    atomic_json_write,
    aggregate_file_manifest,
    sha256_file,
)
from scripts.runtime_release.switch_release import switch_release


V17_RELEASE_COMMIT = "01495301e875b259951752f5838a2065bba72d72"
V18_RELEASE_COMMIT = "ecee0cb301aacf4557e12b4147acc72ec03d53eb"
REPORT_SCHEMA = "hermes.phase4.wave3.migration-rehearsal/v1"
HISTORICAL_IDENTITY_FILENAME = ".hermes-historical-release.json"

CORE_V19_TABLES = frozenset(
    {
        "core_executions",
        "core_execution_attempts",
        "core_execution_commands",
        "core_execution_events",
        "core_adoption_domains",
        "core_owner_handoffs",
        "core_legacy_authority_adapters",
        "core_adoption_creators",
        "core_adoption_fence_acks",
        "core_legacy_drain_executions",
        "core_shadow_executions",
        "core_shadow_events",
        "core_shadow_mismatches",
        "core_approvals",
        "core_approval_versions",
        "core_approval_set_revisions",
        "core_compression_lineages",
        "core_compression_operations",
        "core_compression_tip_transitions",
    }
)
V19_ONLY_TABLES = CORE_V19_TABLES - {
    "core_executions",
    "core_execution_attempts",
    "core_execution_commands",
    "core_execution_events",
}
CORE_V19_INDEXES = frozenset(
    {
        "idx_core_executions_projection",
        "idx_core_executions_thread_projection",
        "idx_core_executions_completion_reconcile",
        "idx_core_attempts_one_active",
        "idx_core_events_since",
        "core_compression_one_active_per_lineage",
        "idx_core_adoption_creators_required",
        "idx_core_drain_non_retired",
        "idx_core_shadow_mismatches_open",
        "idx_core_approval_versions_approval",
    }
)

FAILURE_BOUNDARIES = {
    "adoption_tables": "CREATE TABLE IF NOT EXISTS core_legacy_drain_executions",
    "shadow_tables": "CREATE TABLE IF NOT EXISTS core_shadow_mismatches",
    "approval_tables": "CREATE TABLE IF NOT EXISTS core_approval_set_revisions",
    "compression_tables": "CREATE TABLE IF NOT EXISTS core_compression_tip_transitions",
    "lineage_bootstrap_support": "CREATE UNIQUE INDEX IF NOT EXISTS core_compression_one_active_per_lineage",
    "core_indexes": "CREATE INDEX IF NOT EXISTS idx_core_approval_versions_approval",
}
ALL_FAILURE_BOUNDARIES = (*FAILURE_BOUNDARIES, "before_version_commit")
LEGACY_TABLES = ("sessions", "messages", "completion_events")


class RehearsalSafetyError(RuntimeError):
    """The requested rehearsal path is not provably disposable."""


class InjectedMigrationFailure(sqlite3.OperationalError):
    """Expected deterministic failure used to prove transaction rollback."""


def _canonical(path: Path) -> Path:
    return Path(path).expanduser().resolve()


def _is_within(path: Path, root: Path) -> bool:
    try:
        _canonical(path).relative_to(_canonical(root))
    except ValueError:
        return False
    return True


def default_active_hermes_home() -> Path:
    configured = os.environ.get("HERMES_HOME", "").strip()
    if configured:
        return _canonical(Path(configured))
    local = os.environ.get("LOCALAPPDATA", "").strip()
    base = Path(local) if local else Path.home() / "AppData" / "Local"
    return _canonical(base / "hermes")


def assert_disposable_paths(
    source_fixture: Path,
    work_dir: Path,
    *,
    active_hermes_home: Path | None = None,
    production_pwa: Path = Path("D:/Google antigravity/hermes-mobile-pwa"),
) -> None:
    source = _canonical(source_fixture)
    work = _canonical(work_dir)
    protected = (
        _canonical(active_hermes_home or default_active_hermes_home()),
        _canonical(production_pwa),
    )
    for root in protected:
        if _is_within(source, root) or _is_within(work, root):
            raise RehearsalSafetyError(f"protected path rejected: {root}")
    if source == work or _is_within(source, work) or _is_within(work, source):
        raise RehearsalSafetyError("source fixture and work directory must be disjoint")
    if not source.is_file():
        raise RehearsalSafetyError(f"source fixture is not a file: {source}")
    if work.exists() and any(work.iterdir()):
        raise RehearsalSafetyError(f"work directory must be empty: {work}")


def assert_closed_source_fixture(path: Path) -> None:
    active_sidecars = [
        Path(f"{path}{suffix}")
        for suffix in ("-wal", "-shm", "-journal")
        if Path(f"{path}{suffix}").exists()
    ]
    if active_sidecars:
        raise RehearsalSafetyError(
            "source fixture has active SQLite sidecars: "
            + ", ".join(item.name for item in active_sidecars)
        )


def _sqlite_ro(path: Path) -> sqlite3.Connection:
    uri_path = quote(_canonical(path).as_posix(), safe="/:")
    connection = sqlite3.connect(
        f"file:{uri_path}?mode=ro&immutable=1", uri=True, timeout=0.2
    )
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only=ON")
    return connection


def _jsonable(value: Any) -> Any:
    if isinstance(value, bytes):
        return {"bytes_hex": value.hex()}
    return value


def _rows_digest(connection: sqlite3.Connection, table: str) -> tuple[int, str]:
    exists = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    if exists is None:
        return 0, hashlib.sha256(b"[]").hexdigest()
    columns = [row[1] for row in connection.execute(f'PRAGMA table_info("{table}")')]
    order = ", ".join(f'"{column}"' for column in columns)
    rows = []
    for row in connection.execute(f'SELECT * FROM "{table}" ORDER BY {order}'):
        rows.append({column: _jsonable(row[column]) for column in columns})
    encoded = json.dumps(
        rows, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return len(rows), hashlib.sha256(encoded).hexdigest()


def _schema_version(connection: sqlite3.Connection) -> int:
    row = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_version'"
    ).fetchone()
    if row is None:
        raise ValueError("fixture has no schema_version table")
    version = connection.execute("SELECT version FROM schema_version LIMIT 1").fetchone()
    if version is None or type(version[0]) is not int:
        raise ValueError("fixture has no valid schema version")
    return int(version[0])


def database_summary(path: Path) -> dict[str, Any]:
    with _sqlite_ro(path) as connection:
        integrity = [row[0] for row in connection.execute("PRAGMA integrity_check")]
        foreign_keys = [tuple(row) for row in connection.execute("PRAGMA foreign_key_check")]
        tables = sorted(
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            )
        )
        indexes = sorted(
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='index' AND name NOT LIKE 'sqlite_%'"
            )
        )
        legacy = {
            table: {
                "row_count": (result := _rows_digest(connection, table))[0],
                "payload_sha256": result[1],
            }
            for table in LEGACY_TABLES
        }
        return {
            "schema_version": _schema_version(connection),
            "integrity_check": integrity,
            "foreign_key_check": foreign_keys,
            "tables": tables,
            "indexes": indexes,
            "legacy": legacy,
        }


def file_triplet_metadata(path: Path) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for suffix, label in (("", "main"), ("-wal", "wal"), ("-shm", "shm")):
        candidate = Path(f"{path}{suffix}")
        if candidate.exists():
            stat = candidate.stat()
            result[label] = {
                "exists": True,
                "size": stat.st_size,
                "mtime_ns": stat.st_mtime_ns,
                "sha256": sha256_file(candidate),
            }
        else:
            result[label] = {"exists": False}
    return result


def online_backup(source: Path, destination: Path) -> None:
    target = _canonical(destination)
    target.parent.mkdir(parents=True, exist_ok=False)
    with _sqlite_ro(source) as source_db:
        target_db = sqlite3.connect(target)
        try:
            source_db.backup(target_db)
            target_db.commit()
        finally:
            target_db.close()


def _safe_extract(archive: Path, destination: Path) -> None:
    root = destination.resolve()
    with tarfile.open(archive, "r:") as handle:
        for member in handle.getmembers():
            candidate = (destination / member.name).resolve()
            try:
                candidate.relative_to(root)
            except ValueError as exc:
                raise ValueError(f"unsafe archive member: {member.name}") from exc
        handle.extractall(destination, filter="data")


def export_historical_release(repo_root: Path, ref: str, destination: Path) -> Path:
    repo = _canonical(repo_root)
    target = _canonical(destination)
    if target.exists() and any(target.iterdir()):
        raise RehearsalSafetyError(f"historical release destination is not empty: {target}")
    target.mkdir(parents=True, exist_ok=True)
    archive_fd, archive_name = tempfile.mkstemp(
        prefix="wave3-history-", suffix=".tar", dir=target.parent
    )
    os.close(archive_fd)
    archive = Path(archive_name)
    try:
        subprocess.run(
            [
                "git",
                "-C",
                str(repo),
                "archive",
                "--format=tar",
                f"--output={archive}",
                ref,
            ],
            check=True,
        )
        _safe_extract(archive, target)
        commit = subprocess.run(
            ["git", "-C", str(repo), "rev-parse", ref],
            check=True,
            capture_output=True,
            text=True,
            encoding="utf-8",
        ).stdout.strip()
        tree = subprocess.run(
            ["git", "-C", str(repo), "show", "-s", "--format=%T", ref],
            check=True,
            capture_output=True,
            text=True,
            encoding="utf-8",
        ).stdout.strip()
        atomic_json_write(
            target / HISTORICAL_IDENTITY_FILENAME,
            {
                "schema": "hermes.historical-release/v1",
                "source_commit": commit,
                "source_tree": tree,
            },
        )
    finally:
        archive.unlink(missing_ok=True)
    return target


def historical_release_identity(release_root: Path) -> dict[str, str]:
    path = _canonical(release_root) / HISTORICAL_IDENTITY_FILENAME
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RehearsalSafetyError(f"unverified historical release: {release_root}") from exc
    if payload.get("schema") != "hermes.historical-release/v1":
        raise RehearsalSafetyError(f"invalid historical release identity: {release_root}")
    commit = str(payload.get("source_commit") or "")
    tree = str(payload.get("source_tree") or "")
    if len(commit) != 40 or len(tree) != 40:
        raise RehearsalSafetyError(f"incomplete historical release identity: {release_root}")
    return {"source_commit": commit, "source_tree": tree}


def _run_release_sessiondb(release_root: Path, db_path: Path, *, read_only: bool) -> int:
    code = (
        "import json\n"
        "from pathlib import Path\n"
        "from hermes_state import SCHEMA_VERSION, SessionDB\n"
        f"db=SessionDB(db_path=Path({str(_canonical(db_path))!r}), read_only={read_only!r})\n"
        "print(json.dumps({'schema_version': SCHEMA_VERSION, 'stored_version': "
        "db._conn.execute('SELECT version FROM schema_version').fetchone()[0]}))\n"
        "db.close()\n"
    )
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(_canonical(release_root))
    completed = subprocess.run(
        [sys.executable, "-c", code],
        cwd=_canonical(release_root),
        env=environment,
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    payload = json.loads(completed.stdout.strip().splitlines()[-1])
    return int(payload["stored_version"])


def _insert_representative_legacy_rows(path: Path) -> None:
    connection = sqlite3.connect(path)
    try:
        connection.execute(
            "INSERT INTO sessions(id,source,started_at,title,message_count) VALUES (?,?,?,?,?)",
            ("historical-session", "wave3-rehearsal", 1_700_000_000.0, "Historical fixture", 2),
        )
        connection.executemany(
            "INSERT INTO messages(session_id,role,content,timestamp) VALUES (?,?,?,?)",
            (
                ("historical-session", "user", "fixture question", 1_700_000_001.0),
                ("historical-session", "assistant", "fixture answer", 1_700_000_002.0),
            ),
        )
        connection.execute(
            """INSERT INTO completion_events(
                completion_event_id,work_type,work_id,terminal_revision,
                origin_session_id,origin_session_generation,spawn_turn_id,
                terminal_state,outcome_reference_json,immutable_fingerprint,
                created_at,updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                "historical-completion",
                "delegation",
                "historical-work",
                1,
                "historical-session",
                "generation-1",
                "turn-1",
                "completed",
                '{"summary":"historical"}',
                "fixture-fingerprint",
                1_700_000_003.0,
                1_700_000_003.0,
            ),
        )
        connection.commit()
        connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        connection.close()


def materialize_historical_fixture(
    repo_root: Path,
    release_ref: str,
    release_root: Path,
    fixture_path: Path,
) -> dict[str, Any]:
    export_historical_release(repo_root, release_ref, release_root)
    stored_version = _run_release_sessiondb(release_root, fixture_path, read_only=False)
    _insert_representative_legacy_rows(fixture_path)
    summary = database_summary(fixture_path)
    if summary["schema_version"] != stored_version:
        raise AssertionError("historical release did not create its declared schema")
    return summary


def _iter_sql_statements(script: str) -> Iterable[str]:
    lines: list[str] = []
    for line in script.splitlines():
        lines.append(line)
        candidate = "\n".join(lines).strip()
        if candidate and sqlite3.complete_statement(candidate):
            yield candidate
            lines.clear()
    if "\n".join(lines).strip():
        raise sqlite3.OperationalError("incomplete schema SQL statement")


def _injected_db_class(boundary: str) -> type[SessionDB]:
    if boundary not in ALL_FAILURE_BOUNDARIES:
        raise ValueError(f"unknown failure boundary: {boundary}")

    class InjectedSessionDB(SessionDB):
        @staticmethod
        def _execute_schema_script(cursor: sqlite3.Cursor, script: str) -> None:
            for statement in _iter_sql_statements(script):
                cursor.execute(statement)
                needle = FAILURE_BOUNDARIES.get(boundary)
                if needle is not None and needle in statement:
                    raise InjectedMigrationFailure(f"injected after {boundary}")

        def _migration_checkpoint(self, name: str) -> None:
            if boundary == "before_version_commit" and name == boundary:
                raise InjectedMigrationFailure(f"injected at {boundary}")

    return InjectedSessionDB


def _migrate_to_v18_if_needed(
    path: Path, source_version: int, v18_release: Path | None
) -> None:
    if source_version == 18:
        return
    if source_version != 17 or v18_release is None:
        raise ValueError("v17 rehearsal requires --v18-release")
    if _run_release_sessiondb(v18_release, path, read_only=False) != 18:
        raise AssertionError("genuine v18 release did not produce schema v18")


def _verify_v19(path: Path, expected_legacy: dict[str, Any]) -> dict[str, Any]:
    summary = database_summary(path)
    if summary["schema_version"] != 19 or SCHEMA_VERSION != 19:
        raise AssertionError("migration target is not schema v19")
    if summary["integrity_check"] != ["ok"] or summary["foreign_key_check"]:
        raise AssertionError("migrated database failed SQLite checks")
    core_tables = {name for name in summary["tables"] if name.startswith("core_")}
    core_indexes = {
        name
        for name in summary["indexes"]
        if name.startswith("idx_core_") or name.startswith("core_compression_")
    }
    if core_tables != CORE_V19_TABLES or not CORE_V19_INDEXES <= core_indexes:
        raise AssertionError("v19 table/index set does not match the accepted contract")
    if summary["legacy"] != expected_legacy:
        raise AssertionError("legacy row count or payload digest changed")
    return summary


def exercise_migrated_core(path: Path) -> dict[str, Any]:
    """Exercise durable V1 behavior against the migrated database itself."""

    digest = "d" * 64
    domain = RuntimeDomainId("migration-rehearsal-domain")

    def envelope(suffix: str) -> ExecutionAdmissionEnvelope:
        return ExecutionAdmissionEnvelope(
            schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION,
            execution_class=ExecutionClass.MANAGED_ROOT,
            runtime_domain_id=domain,
            execution_id=ExecutionId(f"migration-{suffix}"),
            request_id=RequestId(f"admit-{suffix}"),
            thread_key=ThreadKey("migration-thread"),
            parent_execution_id=None,
            child_invocation_id=None,
            execution_fence=ExecutionFence(
                ExecutionAttemptId(f"attempt-{suffix}"),
                RuntimeEpoch(1),
                OwnerGeneration(1),
                AgentGeneration(1),
            ),
            execution_profile_revision=ExecutionProfileRevision(
                "migration-profile", 1, digest
            ),
            resource_binding_revision=ResourceBindingRevision(
                "migration-resources", 1, digest
            ),
            capability_manifest_revision=CapabilityManifestRevision(
                "migration-capabilities", 1, digest
            ),
            credential_grant_revision=CredentialGrantRevision(
                CredentialGrantId("migration-credential"), 1, digest
            ),
            payload_fingerprint=sha256_bytes(f"payload-{suffix}".encode()),
        )

    def command(suffix: str, kind: CommandKind) -> CoreCommand:
        return CoreCommand(
            CommandKey(domain, RequestId(f"{kind.value}-{suffix}")),
            ExecutionId(f"migration-{suffix}"),
            kind,
            sha256_bytes(f"{kind.value}-{suffix}".encode()),
        )

    def observation(
        suffix: str,
        kind: WorkerObservationKind,
        *,
        terminal: TerminalState | None = None,
    ) -> WorkerObservation:
        current = envelope(suffix)
        return WorkerObservation(
            RequestId(f"{kind.value}-{suffix}"),
            current.execution_id,
            current.execution_fence,
            kind,
            outcome=(
                TerminalOutcome(terminal, f"migration {terminal.value}")
                if terminal is not None
                else None
            ),
        )

    db = SessionDB(path)
    repository = CoreExecutionRepository(db)
    service = CoreExecutionService(repository)
    service.start()
    try:
        for suffix in ("complete", "cancel", "approval"):
            current = envelope(suffix)
            repository.admit(current, command(suffix, CommandKind.ADMIT))
            repository.apply_command(command(suffix, CommandKind.QUEUE))
            repository.allocate_attempt(
                current.execution_id,
                current.execution_fence,
                lane="agent_io",
                worker_id=f"worker-{suffix}",
            )
            repository.apply_observation(
                observation(suffix, WorkerObservationKind.STARTING)
            )

        created = service.create_approval(
            execution_id=ExecutionId("migration-approval"),
            approval_id="migration-approval-1",
            fence=envelope("approval").execution_fence,
            choices=("once", "deny"),
            public_detail="Allow disposable migration rehearsal?",
        )
        resolved = service.respond_approval(
            execution_id=ExecutionId("migration-approval"),
            approval_id="migration-approval-1",
            approval_revision=created.approval_revision,
            expected_execution_revision=created.execution_revision,
            command_key=CommandKey(domain, RequestId("approval-response")),
            choice="once",
        )
        completed_projection = repository.apply_observation(
            observation(
                "complete",
                WorkerObservationKind.COMPLETED,
                terminal=TerminalState.COMPLETED,
            )
        )
        repository.mark_completion_enqueued(
            ExecutionId("migration-complete"),
            terminal_revision=completed_projection.terminal_revision,
            completion_event_id="migration-completion-event",
        )
        repository.apply_command(command("cancel", CommandKind.REQUEST_CANCEL))
        repository.apply_observation(
            observation(
                "cancel",
                WorkerObservationKind.CANCEL_ACKNOWLEDGED,
                terminal=TerminalState.CANCELLED,
            )
        )
        complete = repository.query(ExecutionId("migration-complete"))
        cancelled = repository.query(ExecutionId("migration-cancel"))
        first_page = repository.events(ExecutionId("migration-complete"), limit=2)
        second_page = repository.events(
            ExecutionId("migration-complete"),
            since_sequence=first_page[-1]["sequence"],
            limit=100,
        )
        if (
            complete is None
            or complete.terminal_state is not TerminalState.COMPLETED
            or cancelled is None
            or cancelled.terminal_state is not TerminalState.CANCELLED
            or resolved.state != "resolved"
            or not second_page
        ):
            raise AssertionError("migrated Core behavior smoke failed")
    finally:
        service.stop(drain=False, timeout=1)
        db.close()

    reopened_db = SessionDB(path)
    try:
        reopened = CoreExecutionRepository(reopened_db)
        completion = reopened.query(ExecutionId("migration-complete"))
        if completion is None or completion.terminal_state is not TerminalState.COMPLETED:
            raise AssertionError("reconnect did not recover durable terminal truth")
        return {
            "query": True,
            "control": True,
            "cancel": True,
            "approval": True,
            "completion": True,
            "reconnect": True,
            "completion_event_count": len(
                reopened.events(ExecutionId("migration-complete"))
            ),
        }
    finally:
        reopened_db.close()


def _exercise_failure_boundaries(
    snapshot: Path,
    source_version: int,
    v18_release: Path | None,
    failure_root: Path,
) -> list[dict[str, Any]]:
    results = []
    failure_root.mkdir(parents=True, exist_ok=False)
    for boundary in ALL_FAILURE_BOUNDARIES:
        case = failure_root / boundary
        case.mkdir()
        target = case / "state.db"
        shutil.copy2(snapshot, target)
        _migrate_to_v18_if_needed(target, source_version, v18_release)
        predecessor = database_summary(target)
        injected = _injected_db_class(boundary)
        try:
            injected(db_path=target)
        except InjectedMigrationFailure:
            pass
        else:  # pragma: no cover - hard assertion in deterministic evidence
            raise AssertionError(f"failure boundary did not fire: {boundary}")
        readback = database_summary(target)
        if readback["schema_version"] != predecessor["schema_version"]:
            raise AssertionError(f"false version marker after {boundary}")
        if V19_ONLY_TABLES.intersection(readback["tables"]):
            raise AssertionError(f"partial v19 table visibility after {boundary}")
        results.append(
            {
                "boundary": boundary,
                "predecessor_version": predecessor["schema_version"],
                "rolled_back": True,
            }
        )
    return results


def _aggregate_manifest(entries: list[dict[str, Any]]) -> str:
    canonical = json.dumps(entries, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(canonical).hexdigest()


def _make_pointer_fixture_release(home: Path, release_id: str) -> Path:
    release = home / "releases" / release_id
    source = release / SOURCE_DIRNAME
    for relative in REQUIRED_PATHS:
        path = source / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"{release_id}:{relative}\n", encoding="utf-8", newline="\n")
    entries = [
        {
            "path": relative.replace("\\", "/"),
            "size": (source / relative).stat().st_size,
            "sha256": sha256_file(source / relative),
        }
        for relative in sorted(REQUIRED_PATHS)
    ]
    manifest = {
        "schema_version": 1,
        "release_id": release_id,
        "source_commit": release_id,
        "source_tree": f"tree-{release_id}",
        "created_at": "2026-08-04T00:00:00+00:00",
        "verified": True,
        "immutable_policy": "disposable migration rehearsal",
        "required_hashes": {
            item["path"]: item["sha256"] for item in entries
        },
        "file_manifest_schema": FILE_MANIFEST_SCHEMA,
        "files": entries,
        "payload_aggregate_digest": aggregate_file_manifest(entries),
    }
    atomic_json_write(release / MANIFEST_FILENAME, manifest)
    return release


def rehearse_pointer_round_trip(home: Path) -> dict[str, Any]:
    pointer_home = _canonical(home)
    release_a = _make_pointer_fixture_release(pointer_home, "aaaaaaaaaaaa")
    release_b = _make_pointer_fixture_release(pointer_home, "bbbbbbbbbbbb")
    a = switch_release(pointer_home, release_a.name)
    b = switch_release(pointer_home, release_b.name, expected_current=release_a.name)
    rollback = switch_release(
        pointer_home, release_a.name, expected_current=release_b.name
    )
    return {"a": a, "b": b, "rollback": rollback}


def rehearse_migration(
    *,
    source_fixture: Path,
    source_version: int,
    old_release: Path,
    work_dir: Path,
    v18_release: Path | None = None,
    active_hermes_home: Path | None = None,
    production_pwa: Path = Path("D:/Google antigravity/hermes-mobile-pwa"),
) -> dict[str, Any]:
    started = time.monotonic()
    assert_disposable_paths(
        source_fixture,
        work_dir,
        active_hermes_home=active_hermes_home,
        production_pwa=production_pwa,
    )
    assert_closed_source_fixture(source_fixture)
    work = _canonical(work_dir)
    work.mkdir(parents=True, exist_ok=True)
    source_before_files = file_triplet_metadata(source_fixture)
    source_summary = database_summary(source_fixture)
    if source_summary["schema_version"] != source_version or source_version not in (17, 18):
        raise ValueError("source fixture is not the declared genuine v17/v18 predecessor")
    source_core = {name for name in source_summary["tables"] if name.startswith("core_")}
    if source_version == 17 and source_core:
        raise ValueError("v17 fixture contains Core v18/v19 structures")
    if source_version == 18 and (
        not {"core_executions", "core_execution_attempts"} <= source_core
        or V19_ONLY_TABLES.intersection(source_core)
    ):
        raise ValueError("v18 fixture is not a genuine pre-v19 Core predecessor")
    old_identity = historical_release_identity(old_release)
    expected_old_commit = (
        V17_RELEASE_COMMIT if source_version == 17 else V18_RELEASE_COMMIT
    )
    if old_identity["source_commit"] != expected_old_commit:
        raise RehearsalSafetyError("old release does not match the pinned predecessor")
    v18_identity = None
    if source_version == 17:
        if v18_release is None:
            raise ValueError("v17 rehearsal requires --v18-release")
        v18_identity = historical_release_identity(v18_release)
        if v18_identity["source_commit"] != V18_RELEASE_COMMIT:
            raise RehearsalSafetyError("v18 bridge release does not match the pinned predecessor")

    snapshot = work / "pre-migration" / "state.db"
    online_backup(source_fixture, snapshot)
    snapshot_sha256 = sha256_file(snapshot)
    target = work / "migration-target" / "state.db"
    target.parent.mkdir()
    shutil.copy2(snapshot, target)
    _migrate_to_v18_if_needed(target, source_version, v18_release)
    predecessor_version = database_summary(target)["schema_version"]

    failures = _exercise_failure_boundaries(
        snapshot, source_version, v18_release, work / "failure-injection"
    )
    migrated = SessionDB(db_path=target)
    migrated.close()
    migrated_summary = _verify_v19(target, source_summary["legacy"])
    behavior = exercise_migrated_core(target)
    stable_hash = sha256_file(target)
    for _ in range(2):
        reopened = SessionDB(db_path=target)
        reopened.close()
        _verify_v19(target, source_summary["legacy"])
        if sha256_file(target) != stable_hash:
            raise AssertionError("repeated open changed the closed migration target")

    restored = work / "restore" / "state.db"
    restored.parent.mkdir()
    shutil.copy2(snapshot, restored)
    old_read_version = _run_release_sessiondb(old_release, restored, read_only=True)
    restored_summary = database_summary(restored)
    if old_read_version != source_version or restored_summary["legacy"] != source_summary["legacy"]:
        raise AssertionError("old release could not read the restored unopened snapshot")

    pointer = rehearse_pointer_round_trip(work / "pointer-home")
    source_after_files = file_triplet_metadata(source_fixture)
    if source_after_files != source_before_files:
        raise AssertionError("source fixture bytes or WAL/SHM metadata changed")
    report = {
        "schema": REPORT_SCHEMA,
        "source_version": source_version,
        "predecessor_version_before_v19": predecessor_version,
        "source": {
            "path": str(_canonical(source_fixture)),
            "summary": source_summary,
            "files": source_before_files,
            "old_release": old_identity,
            "v18_bridge_release": v18_identity,
        },
        "snapshot": {"path": str(snapshot), "sha256": snapshot_sha256},
        "migration_target": {
            "path": str(target),
            "sha256": stable_hash,
            "summary": migrated_summary,
            "behavior": behavior,
        },
        "failure_injection": failures,
        "restore": {
            "path": str(restored),
            "old_release_read_version": old_read_version,
            "summary": restored_summary,
        },
        "pointer_round_trip": pointer,
        "source_zero_write": True,
        "elapsed_seconds": round(time.monotonic() - started, 6),
    }
    atomic_json_write(work / "rehearsal-report.json", report)
    return report


def rehearsal_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-fixture", required=True, type=Path)
    parser.add_argument("--source-version", required=True, type=int, choices=(17, 18))
    parser.add_argument("--old-release", required=True, type=Path)
    parser.add_argument("--v18-release", type=Path)
    parser.add_argument("--work-dir", required=True, type=Path)
    return parser


def main() -> int:
    args = rehearsal_parser().parse_args()
    report = rehearse_migration(
        source_fixture=args.source_fixture,
        source_version=args.source_version,
        old_release=args.old_release,
        v18_release=args.v18_release,
        work_dir=args.work_dir,
    )
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
