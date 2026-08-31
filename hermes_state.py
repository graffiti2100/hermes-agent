#!/usr/bin/env python3
"""
SQLite State Store for Hermes Agent.

Provides persistent session storage with FTS5 full-text search, replacing
the per-session JSONL file approach. Stores session metadata, full message
history, and model configuration for CLI and gateway sessions.

Key design decisions:
- WAL mode for concurrent readers + one writer (gateway multi-platform)
- FTS5 virtual table for fast text search across all session messages
- Compression-triggered session splitting via parent_session_id chains
- Batch runner and RL trajectories are NOT stored here (separate systems)
- Session source tagging ('cli', 'telegram', 'discord', etc.) for filtering
"""

import asyncio
import hashlib
import json
import logging
import random
import re
import sqlite3
import sys
import threading
import time
import uuid
from pathlib import Path

from agent.memory_manager import sanitize_context
from agent.terminal_settlement import TerminalSettlementMixin
from hermes_constants import get_hermes_home
from typing import Any, Callable, Dict, List, Optional, Tuple, TypeVar

logger = logging.getLogger(__name__)

# Schema parsing is an isolated reference operation, not a live DB open. Keep
# the original constructor so filesystem/WAL test factories patched onto
# ``sqlite3.connect`` cannot redirect the ``:memory:`` parser to the live test
# connection or alter optional-tokenizer capability detection.
_SCHEMA_REFERENCE_CONNECT = sqlite3.connect

def _delegate_from_json(col: str = "model_config") -> str:
    return f"json_extract(COALESCE({col}, '{{}}'), '$._delegate_from')"


def _cwd_prefix_clause(cwd_prefix: str) -> Tuple[str, List[str]]:
    prefix = cwd_prefix.rstrip("/\\") or cwd_prefix
    return "(s.cwd = ? OR s.cwd LIKE ? OR s.cwd LIKE ?)", [prefix, f"{prefix}/%", f"{prefix}\\%"]


# A child session counts as a /branch (kept visible, never cascade-deleted) if
# it carries the stable marker OR the legacy end_reason heuristic holds.
_BRANCH_CHILD_SQL = (
    "json_extract(COALESCE({a}.model_config, '{{}}'), '$._branched_from') IS NOT NULL"
    " OR EXISTS (SELECT 1 FROM sessions p"
    "            WHERE p.id = {a}.parent_session_id"
    "            AND p.end_reason = 'branched'"
    "            AND {a}.started_at >= p.ended_at)"
)

_COMPRESSION_CHILD_SQL = (
    "EXISTS (SELECT 1 FROM sessions p"
    "        WHERE p.id = {a}.parent_session_id"
    "        AND p.end_reason = 'compression')"
)

# Rows that surface in pickers: roots + branch children (subagent runs and
# compression continuations stay hidden).
_LISTABLE_CHILD_SQL = f"(s.parent_session_id IS NULL OR {_BRANCH_CHILD_SQL.format(a='s')})"


def _ephemeral_child_sql(alias: str = "s") -> str:
    """Subagent runs (cascade-delete targets), not branches or compression tips."""
    branch = _BRANCH_CHILD_SQL.format(a=alias)
    compression = _COMPRESSION_CHILD_SQL.format(a=alias)
    return (
        f"({alias}.parent_session_id IS NOT NULL"
        f" AND NOT ({branch})"
        f" AND NOT ({compression}))"
    )


def _collect_delegate_child_ids(conn, parent_ids: List[str]) -> List[str]:
    """Delegate-subagent ids to cascade-delete with *parent_ids*.

    Only rows carrying the ``_delegate_from`` marker (set at creation, and
    backfilled by the v16 migration) — generic untagged children keep the
    orphan-don't-delete contract. Walks marker chains recursively so an
    orchestrator subagent's own delegate children go too (FK safety).
    """
    df = _delegate_from_json()
    seeds = {sid for sid in parent_ids if sid}
    # Seed the visited set with the parents themselves. A delegation marker
    # chain can loop back onto a parent — a cycle, or a parent that is also
    # another parent's delegate child when several ids are deleted at once —
    # and without this guard that parent would be collected as one of its own
    # descendants and cascade-deleted along with all of its messages. Callers
    # delete the parents separately, so parents must never appear in the
    # returned child set. (#49148)
    found: set[str] = set(seeds)
    frontier = list(seeds)
    while frontier:
        ph = ",".join("?" * len(frontier))
        cursor = conn.execute(
            f"SELECT id FROM sessions WHERE {df} IN ({ph}) "
            f"OR (parent_session_id IN ({ph}) AND {df} IS NOT NULL)",
            frontier + frontier,
        )
        frontier = [row["id"] for row in cursor.fetchall() if row["id"] not in found]
        found.update(frontier)
    # Return only the discovered children — never the parents themselves.
    return [sid for sid in found if sid not in seeds]


def _delete_delegate_children(conn, parent_ids: List[str]) -> List[str]:
    ids = _collect_delegate_child_ids(conn, parent_ids)
    if ids:
        ph = ",".join("?" * len(ids))
        conn.execute(f"DELETE FROM messages WHERE session_id IN ({ph})", ids)
        # FK safety: orphan any untagged stragglers pointing at a doomed row.
        conn.execute(
            f"UPDATE sessions SET parent_session_id = NULL "
            f"WHERE parent_session_id IN ({ph})",
            ids,
        )
        conn.execute(f"DELETE FROM sessions WHERE id IN ({ph})", ids)
    return ids

T = TypeVar("T")

DEFAULT_DB_PATH = get_hermes_home() / "state.db"

SCHEMA_VERSION = 19

# Cap on user-controlled FTS5 query input before regex/sanitizer processing.
# Search queries do not need to be arbitrarily large, and bounding them keeps
# sanitizer/runtime behavior predictable under adversarial input.
MAX_FTS5_QUERY_CHARS = 2_048

_SQLITE_PRIMARY_RESULT_CODE_MASK = 0xFF
_SQLITE_CONTENTION_PRIMARY_CODES = frozenset(
    (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
)


def is_sqlite_contention_error(exc: BaseException) -> bool:
    """Return whether *exc* is an SQLite BUSY/LOCKED result.

    Python exposes SQLite's extended result code on ``sqlite_errorcode``.
    Masking it to the primary code classifies BUSY/LOCKED variants without
    treating unrelated errors whose message happens to mention those words as
    retryable contention.
    """
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    error_code = getattr(exc, "sqlite_errorcode", None)
    return (
        type(error_code) is int
        and error_code & _SQLITE_PRIMARY_RESULT_CODE_MASK
        in _SQLITE_CONTENTION_PRIMARY_CODES
    )

# ---------------------------------------------------------------------------
# WAL-compatibility fallback
# ---------------------------------------------------------------------------
# SQLite's WAL mode requires shared-memory (mmap) coordination and fcntl
# byte-range locks that don't reliably work on network filesystems (NFS,
# SMB/CIFS, some FUSE mounts, WSL1).  Upstream documents this explicitly:
# https://www.sqlite.org/wal.html#sometimes_queries_return_sqlite_busy_in_wal_mode
#
# On those filesystems ``PRAGMA journal_mode=WAL`` raises
# ``sqlite3.OperationalError: locking protocol`` (SQLITE_PROTOCOL).  If we
# propagate that, every feature backed by state.db / kanban.db breaks
# silently — /resume, /title, /history, /branch, kanban dispatcher, etc.
#
# Instead, fall back to ``journal_mode=DELETE`` (the pre-WAL default) which
# works on NFS.  Concurrency drops — concurrent readers are blocked during
# a write — but the feature works.
_WAL_INCOMPAT_MARKERS = (
    "locking protocol",       # SQLITE_PROTOCOL on NFS/SMB
    "not authorized",         # Some FUSE mounts block WAL pragma outright
)

# Last SessionDB() init error, per-process.  Surfaced in /resume and
# related slash-command error strings so users know WHY the DB is
# unavailable instead of getting a bare "Session database not available."
# Only SessionDB.__init__ writes to this; kanban_db.connect() failures
# do not update it (by design — kanban failures are reported via their
# own caller's error handling, not via /resume-style slash commands).
_last_init_error: Optional[str] = None
_last_init_error_lock = threading.Lock()

# Paths for which we've already logged a WAL-fallback WARNING.  Without
# this, kanban_db.connect() (called on every kanban operation — see
# hermes_cli/kanban_db.py for ~30 call sites) would re-log the same
# filesystem-incompat warning on every connection, filling errors.log.
_wal_fallback_warned_paths: set[str] = set()
_wal_fallback_warned_lock = threading.Lock()

_FTS_TRIGGERS = (
    "messages_fts_insert",
    "messages_fts_delete",
    "messages_fts_update",
    "messages_fts_trigram_insert",
    "messages_fts_trigram_delete",
    "messages_fts_trigram_update",
)


def _set_last_init_error(msg: Optional[str]) -> None:
    """Record (or clear) the most recent state.db init failure.

    Thread-safe via _last_init_error_lock.  Callers pass a message to
    record a failure or None to clear.  SessionDB.__init__ only calls
    this to SET on failure — it deliberately does NOT clear on success,
    because in a multi-threaded caller (e.g. gateway / web_server per-
    request SessionDB() instantiation), a concurrent successful open
    racing past a different thread's failure would erase the cause
    string that thread's /resume handler is about to format.  Explicit
    clears (e.g. test fixtures) are still supported by passing None.
    """
    global _last_init_error
    with _last_init_error_lock:
        _last_init_error = msg


def get_last_init_error() -> Optional[str]:
    """Return the most recent state.db init failure, if any.

    Slash-command handlers (``/resume``, ``/title``, ``/history``, ``/branch``)
    call this to surface the underlying cause in their error messages when
    ``_session_db is None``.  Returns ``None`` if SessionDB initialized
    successfully (or hasn't been attempted).
    """
    return _last_init_error


# Distinctive opening shared by both background-review harness prompts
# (_SKILL_REVIEW_PROMPT and _MEMORY_REVIEW_PROMPT in agent/background_review.py).
# Matched case-sensitively against the leading content of a user/system message.
_REVIEW_HARNESS_PREFIXES = (
    "Review the conversation above and update the skill library",
    "Review the conversation above and consider saving to memory",
)


def _is_background_review_harness_message(msg: Dict[str, Any]) -> bool:
    """True when ``msg`` is a persisted background-review harness prompt.

    These are user/system turns the forked skill/memory review agent wrote into
    a real session in older builds (before the ``_persist_disabled`` isolation
    fix). They instruct the agent to act as the curator under a hard tool
    restriction, so replaying them as live history hijacks the session.
    """
    if not isinstance(msg, dict):
        return False
    if msg.get("role") not in {"user", "system"}:
        return False
    content = msg.get("content")
    if not isinstance(content, str):
        return False
    head = content.lstrip()
    return any(head.startswith(p) for p in _REVIEW_HARNESS_PREFIXES)


def _strip_background_review_harness(
    messages: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Drop background-review harness messages and the curator-mode assistant
    reply that immediately followed each one.

    Walk the list once; when a harness user/system message is found, skip it and
    also skip the next message if it is the assistant turn that answered it.
    Everything else passes through untouched and in order.
    """
    if not messages:
        return messages
    out: List[Dict[str, Any]] = []
    skip_next_assistant = False
    for msg in messages:
        if _is_background_review_harness_message(msg):
            skip_next_assistant = True
            continue
        if skip_next_assistant:
            skip_next_assistant = False
            if isinstance(msg, dict) and msg.get("role") == "assistant":
                # The curator-mode reply to the harness prompt — drop it.
                continue
        out.append(msg)
    return out


def format_session_db_unavailable(prefix: str = "Session database not available") -> str:
    """Format a user-facing 'session DB unavailable' message with cause.

    When ``SessionDB()`` init fails, callers set ``_session_db = None`` and
    several slash commands (/resume, /title, /history, /branch) previously
    responded with a bare ``"Session database not available."`` — no
    indication of WHY.  This helper includes the captured cause (typically
    ``"locking protocol"`` from NFS/SMB) and points users at the known
    culprit so they can fix it themselves.

    Example output:
        Session database not available: locking protocol (state.db may be
        on NFS/SMB — see https://www.sqlite.org/wal.html).
    """
    cause = get_last_init_error()
    if not cause:
        return f"{prefix}."
    hint = ""
    if any(marker in cause.lower() for marker in _WAL_INCOMPAT_MARKERS):
        hint = " (state.db may be on NFS/SMB/FUSE — see https://www.sqlite.org/wal.html)"
    return f"{prefix}: {cause}{hint}."


def _on_disk_journal_mode(conn: sqlite3.Connection) -> Optional[str]:
    """Read the journal mode from the SQLite DB header on disk.

    Returns the mode string (e.g. ``"wal"``, ``"delete"``), or ``None``
    if the value cannot be determined (new DB, or PRAGMA read failed).
    """
    try:
        row = conn.execute("PRAGMA journal_mode").fetchone()
    except sqlite3.OperationalError:
        return None
    if row is None:
        return None
    mode = row[0]
    if isinstance(mode, bytes):  # defensive: sqlite3 occasionally returns bytes
        try:
            mode = mode.decode("ascii")
        except UnicodeDecodeError:
            return None
    return str(mode).strip().lower() if mode is not None else None


def _apply_macos_checkpoint_barrier(conn: sqlite3.Connection) -> None:
    """Enable ``PRAGMA checkpoint_fullfsync`` on macOS (no-op elsewhere).

    On Darwin, ``synchronous=FULL`` (the WAL default) issues a plain
    ``fsync()``, which Apple documents does *not* guarantee that data
    has reached stable storage or that writes are not reordered — see
    the ``fsync(2)`` man page.  SQLite's WAL corruption-safety guarantee
    assumes the OS honors the fsync write barrier; macOS does not unless
    the app uses ``F_FULLFSYNC``.

    During a launchd *system* shutdown/reboot the OS page cache is
    dropped (effectively a power-loss event for in-flight pages), so a
    WAL checkpoint whose ``fsync()`` "reported" durable may never have
    hit the platter — corrupting ``state.db`` with a malformed image.
    This is the trigger in issue #30636 ("SIGTERM during launchd
    shutdown under high load"), distinct from a plain in-session kill
    (which the page cache survives and SQLite recovers from).

    ``checkpoint_fullfsync=1`` forces an ``F_FULLFSYNC`` barrier only at
    checkpoint boundaries — where WAL frames land in the main DB — so the
    cost amortizes to roughly +0.1 ms/commit (vs ~+4 ms for the broader
    ``fullfsync=1`` that flushes on every commit's WAL sync).  Guarded by
    ``sys.platform == "darwin"`` because ``F_FULLFSYNC`` is macOS-only;
    on other platforms the PRAGMA is a no-op, so we skip it entirely.

    Best-effort: never raises.
    """
    if sys.platform != "darwin":
        return
    try:
        conn.execute("PRAGMA checkpoint_fullfsync=1")
    except sqlite3.OperationalError:
        pass


def apply_wal_with_fallback(
    conn: sqlite3.Connection,
    *,
    db_label: str = "state.db",
) -> str:
    """Set ``journal_mode=WAL`` on ``conn``, falling back to DELETE on failure.

    Returns the journal mode actually set (``"wal"`` or ``"delete"``).

    On WAL-incompatible filesystems (NFS, SMB, some FUSE), SQLite raises
    ``OperationalError("locking protocol")`` when setting WAL.  We fall
    back to DELETE mode — the pre-WAL default, which works on NFS — and
    log one WARNING explaining why.

    The WARNING is deduplicated per ``db_label``: repeated connections
    to the same underlying DB (e.g. kanban_db.connect() which is called
    on every kanban operation) log once per process, not once per call.
    Different db_labels log independently, so state.db and kanban.db
    each get one warning on the same NFS mount.

    Shared by :class:`SessionDB` and ``hermes_cli.kanban_db.connect`` so
    both databases get identical fallback behavior.

    Never downgrades to DELETE if the on-disk DB header reports WAL — see _on_disk_journal_mode.
    """
    # Read-only probe — no flock, no checkpoint, no WAL/SHM unlink.
    # Skipping the set-pragma prevents WAL-init from unlinking files other connections hold open.
    try:
        current_mode = conn.execute("PRAGMA journal_mode").fetchone()
        if current_mode and current_mode[0] == "wal":
            _apply_macos_checkpoint_barrier(conn)
            return "wal"
    except sqlite3.OperationalError:
        pass

    try:
        conn.execute("PRAGMA journal_mode=WAL")
        _apply_macos_checkpoint_barrier(conn)
        return "wal"
    except sqlite3.OperationalError as exc:
        msg = str(exc).lower()
        if not any(marker in msg for marker in _WAL_INCOMPAT_MARKERS):
            # Unrelated OperationalError — don't silently swallow.
            raise
        # Don't downgrade if another process already set WAL on disk.
        existing = _on_disk_journal_mode(conn)
        if existing == "wal":
            raise
        _log_wal_fallback_once(db_label, exc)
        conn.execute("PRAGMA journal_mode=DELETE")
        return "delete"


def _log_wal_fallback_once(db_label: str, exc: Exception) -> None:
    """Log a single WARNING per (process, db_label) about WAL fallback.

    Without this dedup, NFS users running kanban (which opens a fresh
    connection on every operation — see hermes_cli/kanban_db.py) would
    fill errors.log with hundreds of identical warnings per hour.
    """
    with _wal_fallback_warned_lock:
        if db_label in _wal_fallback_warned_paths:
            return
        _wal_fallback_warned_paths.add(db_label)
    logger.warning(
        "%s: WAL journal_mode unsupported on this filesystem (%s) — "
        "falling back to journal_mode=DELETE (slower rollback-journal "
        "mode; reduces concurrency but works on NFS/SMB/FUSE). See "
        "https://www.sqlite.org/wal.html for details. This warning "
        "fires once per process per database.",
        db_label,
        exc,
    )

# ---------------------------------------------------------------------------
# Malformed-schema recovery
# ---------------------------------------------------------------------------
# A distinct, nastier failure class than a malformed FTS *inverted index*:
# the ``sqlite_master`` schema table itself becomes inconsistent — most
# commonly a DUPLICATE object definition, e.g. two ``CREATE VIRTUAL TABLE
# messages_fts`` rows.  SQLite parses the entire schema while preparing the
# FIRST statement on a connection, so on this class *every* statement raises
# before it runs — including ``PRAGMA journal_mode`` (which is why this trips
# in ``apply_wal_with_fallback`` during ``SessionDB.__init__``, long before
# ``_init_schema`` is reached) and even ``PRAGMA integrity_check`` and a plain
# ``DROP TABLE``.  The only operations that still work are
# ``PRAGMA writable_schema=ON`` plus direct ``sqlite_master`` surgery.
#
# Symptom users hit (Desktop/Dashboard show "no sessions" while 200+ JSON
# files sit on disk):
#   sqlite3.DatabaseError: malformed database schema (messages_fts) -
#   table messages_fts already exists
#
# The canonical ``sessions`` / ``messages`` data is intact in these cases —
# only the derived schema is broken — so recovery preserves all transcripts
# and merely rebuilds the FTS layer.
_MALFORMED_SCHEMA_MARKERS = (
    "malformed database schema",
    "database disk image is malformed",
)

# Process-global guard so auto-repair is attempted at most once per DB path
# per process (prevents repair loops and serialises concurrent web_server /
# gateway opens against the same malformed file).
_repair_attempted_paths: set[str] = set()
_repair_attempt_lock = threading.Lock()


def is_malformed_db_error(exc: BaseException) -> bool:
    """True if *exc* is a SQLite 'malformed schema / disk image' error.

    These are the corruption classes where the schema fails to parse, so
    targeted ``sqlite_master`` surgery (not an ordinary FTS rebuild) is the
    only recovery path.
    """
    if not isinstance(exc, sqlite3.DatabaseError):
        return False
    return any(marker in str(exc).lower() for marker in _MALFORMED_SCHEMA_MARKERS)


def _claim_repair_attempt(db_path: Path) -> bool:
    """Claim the one-shot repair attempt for *db_path* in this process.

    Returns True for the first caller, False afterwards. Keeps a malformed
    DB from triggering an unbounded repair/reopen loop and stops concurrent
    callers from racing surgery on the same file.
    """
    key = str(db_path)
    with _repair_attempt_lock:
        if key in _repair_attempted_paths:
            return False
        _repair_attempted_paths.add(key)
        return True


def _backup_db_file(db_path: Path) -> Optional[Path]:
    """Copy a (possibly malformed) DB file to a timestamped backup beside it.

    Raw file copy on purpose: the DB won't open cleanly, so we preserve the
    bytes exactly for forensics / manual restore. WAL and SHM sidecars are
    copied too when present. Returns the backup path, or None on failure.
    """
    import datetime
    import shutil

    stamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_path = db_path.with_name(f"{db_path.name}.malformed-backup-{stamp}")
    try:
        shutil.copy2(db_path, backup_path)
        for suffix in ("-wal", "-shm"):
            sidecar = db_path.with_name(db_path.name + suffix)
            if sidecar.exists():
                shutil.copy2(sidecar, backup_path.with_name(backup_path.name + suffix))
        return backup_path
    except Exception as exc:  # pragma: no cover - best effort
        logger.warning("Could not back up malformed DB %s: %s", db_path, exc)
        return None


def _db_opens_cleanly(db_path: Path) -> Optional[str]:
    """Probe a DB on a fresh connection. Returns None if healthy, else a reason.

    Runs the same first-statement (``PRAGMA journal_mode``) that trips the
    malformed-schema parse, then ``PRAGMA integrity_check`` and a canonical
    ``sessions`` read, and finally a rolled-back ``messages`` write so that
    FTS5 index corruption — which leaves base-table reads and
    ``integrity_check`` passing while every ``INSERT INTO messages`` fails
    through the FTS triggers — is reported as unhealthy rather than slipping
    past as a false "ok" (#50502).
    """
    conn = sqlite3.connect(str(db_path), isolation_level=None)
    try:
        conn.execute("PRAGMA journal_mode").fetchone()
        rows = conn.execute("PRAGMA integrity_check").fetchall()
        problems = [str(r[0]) for r in rows if r and str(r[0]).lower() != "ok"]
        if problems:
            return "; ".join(problems[:3])
        conn.execute("SELECT COUNT(*) FROM sessions").fetchone()

        # FTS write probe: drive a row through the messages_fts* triggers in a
        # transaction that is always rolled back, so a corrupt FTS index that
        # rejects writes is caught even though reads look healthy. The probe is
        # best-effort — if the messages/sessions tables don't exist yet (brand
        # new file mid-init) the OperationalError is treated as "not yet a
        # populated DB", not corruption.
        probe_session_id = f"_hermes_fts_health_probe_{time.time_ns()}"
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "INSERT INTO sessions (id, source, started_at) VALUES (?, ?, ?)",
                (probe_session_id, "_health_probe", time.time()),
            )
            conn.execute(
                "INSERT INTO messages (session_id, role, content, timestamp) "
                "VALUES (?, ?, ?, ?)",
                (probe_session_id, "user", "_fts_health_probe", time.time()),
            )
            conn.execute("ROLLBACK")
        except sqlite3.OperationalError as exc:
            # Missing tables / FTS disabled — not the corruption class we probe.
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            msg = str(exc).lower()
            if "no such table" in msg or "no such column" in msg:
                return None
            return str(exc)
        return None
    except sqlite3.DatabaseError as exc:
        return str(exc)
    finally:
        conn.close()


def repair_state_db_schema(db_path: Path, *, backup: bool = True) -> Dict[str, Any]:
    """Repair a state.db whose ``sqlite_master`` schema is malformed or whose
    FTS indexes reject writes.

    Handles two corruption classes: the "duplicate object definition" /
    malformed-schema class where even ``PRAGMA`` statements fail, and the FTS
    write-corruption class (#50502) where base tables read fine and
    ``integrity_check`` passes but writes fail through the ``messages_fts*``
    triggers. Tries least-destructive recovery first and escalates:

      1. **Rebuild FTS indexes in place** via the FTS5 ``'rebuild'`` command,
         which rewrites the internal b-tree segments from the canonical
         ``messages`` rows without dropping or recreating anything. Fixes the
         FTS write-corruption class while preserving the schema intact.
      2. **De-duplicate** ``sqlite_master`` (keep the lowest rowid per
         ``type``/``name``). Fixes the canonical "table X already exists"
         case and PRESERVES the existing FTS index intact.
      3. **Drop the FTS schema** (every ``messages_fts*`` object) + ``VACUUM``.
         The next ``SessionDB()`` open rebuilds the FTS indexes from the
         canonical ``messages`` table.

    Canonical ``sessions`` / ``messages`` rows are never modified. A
    timestamped raw backup is taken first unless ``backup=False``.

    Returns a report dict: ``{repaired: bool, strategy: str|None,
    backup_path: str|None, error: str|None}``.
    """
    report: Dict[str, Any] = {
        "repaired": False,
        "strategy": None,
        "backup_path": None,
        "error": None,
    }

    db_path = Path(db_path)
    if not db_path.exists():
        report["error"] = f"{db_path} does not exist"
        return report

    if _db_opens_cleanly(db_path) is None:
        report["repaired"] = True
        report["strategy"] = "already_healthy"
        return report

    if backup:
        bpath = _backup_db_file(db_path)
        report["backup_path"] = str(bpath) if bpath else None

    # ── Strategy 0: rebuild FTS indexes in place (FTS write-corruption) ──
    # The FTS5 'rebuild' command rewrites the internal index from the canonical
    # content table. This is the recommended, least-destructive recovery for a
    # corrupt FTS index that rejects message writes while reads still succeed.
    try:
        conn = sqlite3.connect(str(db_path), isolation_level=None)
        try:
            for table_name in ("messages_fts", "messages_fts_trigram"):
                try:
                    conn.execute(
                        f"INSERT INTO {table_name}({table_name}) VALUES('rebuild')"
                    )
                except sqlite3.OperationalError:
                    # Table absent (FTS disabled / trigram off) — skip it.
                    continue
        finally:
            conn.close()
        if _db_opens_cleanly(db_path) is None:
            report["repaired"] = True
            report["strategy"] = "rebuild_fts"
            logger.warning(
                "state.db FTS indexes rebuilt in place (schema preserved): %s",
                db_path,
            )
            return report
    except sqlite3.DatabaseError as exc:
        logger.warning("state.db FTS in-place rebuild pass failed: %s", exc)

    # ── Strategy 1: de-duplicate sqlite_master (keeps FTS index) ──
    try:
        conn = sqlite3.connect(str(db_path), isolation_level=None)
        try:
            conn.execute("PRAGMA writable_schema=ON")
            dupes = conn.execute(
                "SELECT type, name, COUNT(*) AS c, MIN(rowid) AS keep "
                "FROM sqlite_master GROUP BY type, name HAVING c > 1"
            ).fetchall()
            for type_, name, _count, keep in dupes:
                conn.execute(
                    "DELETE FROM sqlite_master "
                    "WHERE type IS ? AND name IS ? AND rowid <> ?",
                    (type_, name, keep),
                )
            conn.execute("PRAGMA writable_schema=OFF")
            conn.commit()
        finally:
            conn.close()
        if _db_opens_cleanly(db_path) is None:
            report["repaired"] = True
            report["strategy"] = "dedup_schema"
            logger.warning(
                "state.db schema repaired by de-duplicating sqlite_master "
                "(FTS index preserved): %s", db_path
            )
            return report
    except sqlite3.DatabaseError as exc:
        logger.warning("state.db dedup repair pass failed: %s", exc)

    # ── Strategy 2: drop all FTS schema, VACUUM, rebuild on next open ──
    try:
        conn = sqlite3.connect(str(db_path), isolation_level=None)
        try:
            conn.execute("PRAGMA writable_schema=ON")
            conn.execute("DELETE FROM sqlite_master WHERE name LIKE 'messages_fts%'")
            conn.execute("PRAGMA writable_schema=OFF")
            conn.commit()
            conn.execute("VACUUM")
        finally:
            conn.close()
        reason = _db_opens_cleanly(db_path)
        if reason is None:
            report["repaired"] = True
            report["strategy"] = "drop_fts_rebuild"
            logger.warning(
                "state.db schema repaired by dropping FTS schema; indexes "
                "will rebuild from messages on next open: %s", db_path
            )
            return report
        report["error"] = reason
    except sqlite3.DatabaseError as exc:
        report["error"] = str(exc)

    if not report["repaired"]:
        logger.error(
            "state.db schema repair could not recover %s automatically "
            "(backup: %s); manual restore from backup may be required.",
            db_path, report["backup_path"],
        )
    return report


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS schema_version (
    version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    user_id TEXT,
    session_key TEXT,
    chat_id TEXT,
    chat_type TEXT,
    thread_id TEXT,
    model TEXT,
    model_config TEXT,
    system_prompt TEXT,
    parent_session_id TEXT,
    started_at REAL NOT NULL,
    ended_at REAL,
    end_reason TEXT,
    message_count INTEGER DEFAULT 0,
    tool_call_count INTEGER DEFAULT 0,
    input_tokens INTEGER DEFAULT 0,
    output_tokens INTEGER DEFAULT 0,
    cache_read_tokens INTEGER DEFAULT 0,
    cache_write_tokens INTEGER DEFAULT 0,
    reasoning_tokens INTEGER DEFAULT 0,
    cwd TEXT,
    git_branch TEXT,
    git_repo_root TEXT,
    billing_provider TEXT,
    billing_base_url TEXT,
    billing_mode TEXT,
    estimated_cost_usd REAL,
    actual_cost_usd REAL,
    cost_status TEXT,
    cost_source TEXT,
    pricing_version TEXT,
    title TEXT,
    api_call_count INTEGER DEFAULT 0,
    handoff_state TEXT,
    handoff_platform TEXT,
    handoff_error TEXT,
    compression_failure_cooldown_until REAL,
    compression_failure_error TEXT,
    compression_fallback_streak INTEGER NOT NULL DEFAULT 0,
    rewind_count INTEGER NOT NULL DEFAULT 0,
    archived INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (parent_session_id) REFERENCES sessions(id)
);

CREATE TABLE IF NOT EXISTS surface_pending_operations (
    logical_operation_id TEXT PRIMARY KEY,
    ingress TEXT NOT NULL,
    session_id TEXT NOT NULL,
    request_fingerprint TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending','completed')),
    execution_id TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_surface_pending_operation
ON surface_pending_operations(ingress, session_id) WHERE state='pending';

CREATE TABLE IF NOT EXISTS api_session_admissions (
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    idempotency_key TEXT NOT NULL,
    request_fingerprint TEXT NOT NULL,
    conversation_history TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (session_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    role TEXT NOT NULL,
    content TEXT,
    tool_call_id TEXT,
    tool_calls TEXT,
    tool_name TEXT,
    timestamp REAL NOT NULL,
    token_count INTEGER,
    finish_reason TEXT,
    reasoning TEXT,
    reasoning_content TEXT,
    reasoning_details TEXT,
    codex_reasoning_items TEXT,
    codex_message_items TEXT,
    platform_message_id TEXT,
    observed INTEGER DEFAULT 0,
    active INTEGER NOT NULL DEFAULT 1,
    compacted INTEGER NOT NULL DEFAULT 0,
    message_kind TEXT,
    source_message_id INTEGER
);

CREATE TABLE IF NOT EXISTS terminal_executions (
    execution_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    assistant_message_id INTEGER NOT NULL REFERENCES messages(id),
    tool_call_id TEXT NOT NULL,
    tool_call_ordinal INTEGER NOT NULL CHECK (
        tool_call_ordinal >= 0 AND tool_call_ordinal <= 9223372036854775807
    ),
    tool_name TEXT NOT NULL CHECK (tool_name = 'terminal'),
    canonical_arguments TEXT NOT NULL,
    request_fingerprint TEXT NOT NULL,
    turn_id TEXT,
    api_request_id TEXT,
    state TEXT NOT NULL CHECK (state IN ('open', 'settled')),
    current_generation INTEGER NOT NULL CHECK (
        current_generation > 0 AND current_generation <= 9223372036854775807
    ),
    state_revision INTEGER NOT NULL CHECK (
        state_revision > 0 AND state_revision <= 9223372036854775807
    ),
    terminal_revision INTEGER NOT NULL CHECK (
        terminal_revision >= 0 AND terminal_revision <= 9223372036854775807
    ),
    timeout_seconds REAL NOT NULL CHECK (timeout_seconds > 0),
    settlement_deadline REAL NOT NULL,
    settlement_write_token TEXT,
    result_message_id INTEGER REFERENCES messages(id),
    result_fingerprint TEXT,
    outcome TEXT CHECK (
        outcome IN ('succeeded', 'failed', 'cancelled', 'outcome_unknown')
    ),
    settled_by TEXT CHECK (settled_by IN ('executor', 'supervisor')),
    settled_at REAL,
    resume_barrier_state TEXT NOT NULL DEFAULT 'none' CHECK (
        resume_barrier_state IN ('none', 'manual_required', 'acknowledged')
    ),
    barrier_revision INTEGER NOT NULL DEFAULT 0 CHECK (
        barrier_revision >= 0 AND barrier_revision <= 9223372036854775807
    ),
    explicit_user_turn_id TEXT,
    barrier_acknowledged_at REAL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    UNIQUE(assistant_message_id, tool_call_id),
    CHECK (
        (state = 'open' AND result_message_id IS NULL
         AND result_fingerprint IS NULL AND outcome IS NULL
         AND settled_by IS NULL AND settled_at IS NULL
         AND terminal_revision = 0 AND resume_barrier_state = 'none')
        OR
        (state = 'settled' AND result_message_id IS NOT NULL
         AND result_fingerprint IS NOT NULL AND outcome IS NOT NULL
         AND settled_by IS NOT NULL AND settled_at IS NOT NULL
         AND terminal_revision > 0 AND settlement_write_token IS NULL)
    ),
    CHECK (
        resume_barrier_state = 'none'
        OR resume_barrier_state = 'manual_required'
        OR (resume_barrier_state = 'acknowledged'
            AND explicit_user_turn_id IS NOT NULL
            AND barrier_acknowledged_at IS NOT NULL)
    )
);

CREATE TABLE IF NOT EXISTS terminal_execution_attempts (
    attempt_id TEXT PRIMARY KEY,
    execution_id TEXT NOT NULL REFERENCES terminal_executions(execution_id),
    generation INTEGER NOT NULL CHECK (
        generation > 0 AND generation <= 9223372036854775807
    ),
    owner_uuid TEXT NOT NULL,
    process_id INTEGER,
    process_create_time TEXT,
    state TEXT NOT NULL CHECK (state IN ('active', 'settled', 'fenced')),
    lease_revision INTEGER NOT NULL CHECK (
        lease_revision > 0 AND lease_revision <= 9223372036854775807
    ),
    lease_expires_at REAL NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    settled_at REAL,
    fenced_at REAL,
    UNIQUE(execution_id, generation)
);

CREATE TABLE IF NOT EXISTS terminal_settlement_outbox (
    execution_id TEXT NOT NULL REFERENCES terminal_executions(execution_id),
    terminal_revision INTEGER NOT NULL CHECK (
        terminal_revision > 0 AND terminal_revision <= 9223372036854775807
    ),
    payload_json TEXT NOT NULL,
    payload_fingerprint TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'claimed', 'delivered')),
    claim_id TEXT,
    claimant_id TEXT,
    claim_revision INTEGER NOT NULL DEFAULT 0 CHECK (
        claim_revision >= 0 AND claim_revision <= 9223372036854775807
    ),
    claim_expires_at REAL,
    delivery_attempts INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    delivered_at REAL,
    last_error TEXT,
    PRIMARY KEY (execution_id, terminal_revision)
);

CREATE INDEX IF NOT EXISTS idx_terminal_executions_session_open
    ON terminal_executions(session_id, state, settlement_deadline);
CREATE INDEX IF NOT EXISTS idx_terminal_executions_state_deadline
    ON terminal_executions(state, settlement_deadline, execution_id);
CREATE INDEX IF NOT EXISTS idx_terminal_executions_result_receipt
    ON terminal_executions(result_message_id)
    WHERE result_message_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_terminal_attempt_one_active
    ON terminal_execution_attempts(execution_id)
    WHERE state = 'active';
CREATE INDEX IF NOT EXISTS idx_terminal_attempt_lease
    ON terminal_execution_attempts(state, lease_expires_at, execution_id);
CREATE INDEX IF NOT EXISTS idx_terminal_outbox_delivery
    ON terminal_settlement_outbox(state, claim_expires_at, created_at);

CREATE TRIGGER IF NOT EXISTS terminal_guard_tool_result_insert
BEFORE INSERT ON messages
WHEN NEW.role = 'tool'
 AND NEW.tool_call_id IS NOT NULL
 AND EXISTS (
     SELECT 1 FROM terminal_executions e
     WHERE e.assistant_message_id = (
         SELECT m.id FROM messages m
         WHERE m.session_id = NEW.session_id
           AND m.role = 'assistant'
           AND m.active = 1
           AND EXISTS (
               SELECT 1 FROM json_each(m.tool_calls) call
               WHERE json_extract(call.value, '$.id') = NEW.tool_call_id
           )
         ORDER BY m.id DESC LIMIT 1
     )
       AND e.tool_call_id = NEW.tool_call_id
 )
 AND NOT EXISTS (
     SELECT 1 FROM terminal_executions e
     WHERE e.assistant_message_id = NEW.source_message_id
       AND e.tool_call_id = NEW.tool_call_id
       AND e.settlement_write_token IS NOT NULL
       AND NEW.message_kind = 'terminal_settlement:' || e.settlement_write_token
 )
BEGIN
    SELECT RAISE(ABORT, 'terminal result requires typed settlement authority');
END;

CREATE TRIGGER IF NOT EXISTS terminal_guard_assistant_update
BEFORE UPDATE ON messages
WHEN EXISTS (
    SELECT 1 FROM terminal_executions e
    WHERE e.assistant_message_id = OLD.id
)
 AND NOT (
     OLD.active = 1 AND NEW.active = 0
     AND OLD.compacted = 0 AND NEW.compacted = 1
     AND NEW.id IS OLD.id
     AND NEW.session_id IS OLD.session_id
     AND NEW.role IS OLD.role
     AND NEW.content IS OLD.content
     AND NEW.tool_call_id IS OLD.tool_call_id
     AND NEW.tool_calls IS OLD.tool_calls
     AND NEW.tool_name IS OLD.tool_name
     AND NEW.timestamp IS OLD.timestamp
     AND NEW.token_count IS OLD.token_count
     AND NEW.finish_reason IS OLD.finish_reason
     AND NEW.reasoning IS OLD.reasoning
     AND NEW.reasoning_content IS OLD.reasoning_content
     AND NEW.reasoning_details IS OLD.reasoning_details
     AND NEW.codex_reasoning_items IS OLD.codex_reasoning_items
     AND NEW.codex_message_items IS OLD.codex_message_items
     AND NEW.platform_message_id IS OLD.platform_message_id
     AND NEW.observed IS OLD.observed
     AND NEW.message_kind IS OLD.message_kind
     AND NEW.source_message_id IS OLD.source_message_id
     AND NOT EXISTS (
         SELECT 1 FROM terminal_executions e
         WHERE e.assistant_message_id = OLD.id
           AND e.state != 'settled'
     )
 )
BEGIN
    SELECT RAISE(ABORT, 'terminal assistant receipt is protected');
END;

CREATE TRIGGER IF NOT EXISTS terminal_guard_assistant_delete
BEFORE DELETE ON messages
WHEN EXISTS (
    SELECT 1 FROM terminal_executions e
    WHERE e.assistant_message_id = OLD.id
)
BEGIN
    SELECT RAISE(ABORT, 'terminal assistant receipt is protected');
END;

CREATE TRIGGER IF NOT EXISTS terminal_guard_result_update
BEFORE UPDATE ON messages
WHEN EXISTS (
    SELECT 1 FROM terminal_executions e
    WHERE e.result_message_id = OLD.id
)
 AND NOT (
     OLD.active = 1 AND NEW.active = 0
     AND OLD.compacted = 0 AND NEW.compacted = 1
     AND NEW.id IS OLD.id
     AND NEW.session_id IS OLD.session_id
     AND NEW.role IS OLD.role
     AND NEW.content IS OLD.content
     AND NEW.tool_call_id IS OLD.tool_call_id
     AND NEW.tool_calls IS OLD.tool_calls
     AND NEW.tool_name IS OLD.tool_name
     AND NEW.timestamp IS OLD.timestamp
     AND NEW.token_count IS OLD.token_count
     AND NEW.finish_reason IS OLD.finish_reason
     AND NEW.reasoning IS OLD.reasoning
     AND NEW.reasoning_content IS OLD.reasoning_content
     AND NEW.reasoning_details IS OLD.reasoning_details
     AND NEW.codex_reasoning_items IS OLD.codex_reasoning_items
     AND NEW.codex_message_items IS OLD.codex_message_items
     AND NEW.platform_message_id IS OLD.platform_message_id
     AND NEW.observed IS OLD.observed
     AND NEW.message_kind IS OLD.message_kind
     AND NEW.source_message_id IS OLD.source_message_id
     AND NOT EXISTS (
         SELECT 1 FROM terminal_executions e
         WHERE e.result_message_id = OLD.id
           AND e.state != 'settled'
     )
 )
BEGIN
    SELECT RAISE(ABORT, 'terminal result receipt is protected');
END;

CREATE TRIGGER IF NOT EXISTS terminal_guard_result_delete
BEFORE DELETE ON messages
WHEN EXISTS (
    SELECT 1 FROM terminal_executions e
    WHERE e.result_message_id = OLD.id
)
BEGIN
    SELECT RAISE(ABORT, 'terminal result receipt is protected');
END;

CREATE TRIGGER IF NOT EXISTS terminal_guard_session_reopen
BEFORE UPDATE OF ended_at ON sessions
WHEN OLD.ended_at IS NOT NULL
 AND NEW.ended_at IS NULL
 AND EXISTS (
     SELECT 1 FROM terminal_executions e
     WHERE e.session_id = OLD.id
       AND (e.state = 'open' OR e.resume_barrier_state = 'manual_required')
 )
BEGIN
    SELECT RAISE(ABORT, 'terminal execution blocks session reopen');
END;

CREATE TRIGGER IF NOT EXISTS terminal_guard_session_delete
BEFORE DELETE ON sessions
WHEN EXISTS (
    SELECT 1 FROM terminal_executions e
    WHERE e.session_id = OLD.id
)
BEGIN
    SELECT RAISE(ABORT, 'terminal execution receipts protect session');
END;

CREATE TABLE IF NOT EXISTS state_meta (
    key TEXT PRIMARY KEY,
    value TEXT
);

CREATE TABLE IF NOT EXISTS continuation_leases (
    lease_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    goal_id TEXT NOT NULL,
    epoch_id TEXT NOT NULL,
    owner_type TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    source TEXT NOT NULL,
    event_type TEXT NOT NULL,
    event_id TEXT,
    budget_remaining INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (
        state IN ('armed', 'triggered', 'claimed', 'running',
                  'completed', 'cancelled', 'expired')
    ),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    triggered_at REAL,
    claimed_at REAL,
    running_at REAL,
    completed_at REAL,
    cancelled_at REAL,
    terminal_reason TEXT
);

CREATE TABLE IF NOT EXISTS completion_events (
    completion_event_id TEXT PRIMARY KEY,
    work_type TEXT NOT NULL,
    work_id TEXT NOT NULL,
    producer_kind TEXT NOT NULL DEFAULT 'legacy',
    work_class TEXT NOT NULL DEFAULT 'finite_job' CHECK (
        work_class IN ('finite_job', 'recurring_run', 'service_lifecycle', 'watcher_result', 'maintenance_job')
    ),
    owner_scope TEXT NOT NULL DEFAULT 'session' CHECK (
        owner_scope IN ('session', 'system', 'external')
    ),
    event_kind TEXT NOT NULL DEFAULT 'terminal' CHECK (
        event_kind IN ('terminal', 'lifecycle', 'occurrence')
    ),
    definition_id TEXT,
    occurrence_id TEXT,
    delivery_mode TEXT NOT NULL DEFAULT 'session_inbox' CHECK (
        delivery_mode IN ('session_inbox', 'configured_channel', 'fanout', 'local_only', 'reconnect_retrieval')
    ),
    delivery_targets_json TEXT NOT NULL DEFAULT '[]',
    terminal_revision INTEGER NOT NULL,
    origin_session_id TEXT NOT NULL,
    origin_session_generation TEXT NOT NULL,
    spawn_turn_id TEXT NOT NULL,
    goal_id TEXT,
    epoch_id TEXT,
    terminal_state TEXT NOT NULL,
    outcome_reference_json TEXT NOT NULL,
    immutable_fingerprint TEXT NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    delivery_state TEXT NOT NULL DEFAULT 'pending' CHECK (
        delivery_state IN ('pending', 'claimed', 'disposed', 'acknowledged')
    ),
    claim_id TEXT,
    claimant_id TEXT,
    claimed_at REAL,
    claim_expires_at REAL,
    delivery_attempts INTEGER NOT NULL DEFAULT 0,
    user_visible_disposition TEXT,
    message_id TEXT,
    disposed_at REAL,
    acknowledged_at REAL,
    last_error_category TEXT,
    cleanup_state TEXT CHECK (
        cleanup_state IN ('requested', 'succeeded', 'timed_out', 'failed', 'orphaned')
    ),
    cleanup_updated_at REAL,
    cleanup_error_category TEXT
);

CREATE TABLE IF NOT EXISTS core_executions (
    execution_id TEXT PRIMARY KEY,
    execution_class TEXT NOT NULL,
    runtime_domain_id TEXT,
    thread_key TEXT,
    parent_execution_id TEXT,
    child_invocation_id TEXT,
    admission_envelope_json TEXT NOT NULL,
    admission_fingerprint TEXT NOT NULL,
    responsibility_profile TEXT NOT NULL,
    seam TEXT NOT NULL,
    execution_phase TEXT NOT NULL,
    cancel_phase TEXT NOT NULL,
    terminal_state TEXT,
    current_attempt_id TEXT,
    next_attempt_ordinal INTEGER NOT NULL DEFAULT 1,
    next_event_sequence INTEGER NOT NULL DEFAULT 1,
    state_revision INTEGER NOT NULL DEFAULT 1,
    terminal_revision INTEGER NOT NULL DEFAULT 0,
    outcome_reference_json TEXT,
    outcome_fingerprint TEXT,
    completion_event_id TEXT,
    completion_enqueued_at REAL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    terminal_at REAL
);

CREATE TABLE IF NOT EXISTS core_execution_attempts (
    execution_attempt_id TEXT PRIMARY KEY,
    execution_id TEXT NOT NULL REFERENCES core_executions(execution_id),
    attempt_ordinal INTEGER NOT NULL,
    runtime_epoch INTEGER NOT NULL,
    owner_generation INTEGER NOT NULL,
    agent_generation INTEGER NOT NULL,
    lane TEXT NOT NULL,
    worker_id TEXT NOT NULL,
    phase TEXT NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    cancel_signal_at REAL,
    cancel_ack_at REAL,
    terminal_state TEXT,
    error_category TEXT,
    created_at REAL NOT NULL,
    started_at REAL,
    terminal_at REAL,
    UNIQUE(execution_id, attempt_ordinal)
);

CREATE TABLE IF NOT EXISTS core_execution_commands (
    command_key TEXT PRIMARY KEY,
    runtime_domain_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    execution_id TEXT NOT NULL REFERENCES core_executions(execution_id),
    command_kind TEXT NOT NULL,
    request_fingerprint TEXT NOT NULL,
    disposition TEXT NOT NULL,
    result_json TEXT NOT NULL,
    created_at REAL NOT NULL,
    applied_at REAL,
    UNIQUE(runtime_domain_id, request_id)
);

CREATE TABLE IF NOT EXISTS core_execution_events (
    execution_id TEXT NOT NULL REFERENCES core_executions(execution_id),
    sequence INTEGER NOT NULL,
    event_id TEXT NOT NULL UNIQUE,
    event_kind TEXT NOT NULL,
    execution_attempt_id TEXT,
    payload_json TEXT NOT NULL,
    payload_fingerprint TEXT NOT NULL,
    important INTEGER NOT NULL DEFAULT 1,
    created_at REAL NOT NULL,
    PRIMARY KEY(execution_id, sequence)
);

CREATE TABLE IF NOT EXISTS core_adoption_domains (
    runtime_domain_id TEXT PRIMARY KEY,
    mode TEXT NOT NULL CHECK (mode IN ('LEGACY_AUTHORITY','CORE_SHADOW','CORE_AUTHORITY')),
    transition_phase TEXT NOT NULL CHECK (transition_phase IN ('stable','freezing','draining','blocked')),
    adoption_generation INTEGER NOT NULL CHECK (adoption_generation > 0),
    contract_digest TEXT NOT NULL,
    registry_digest TEXT NOT NULL,
    owner_instance_id TEXT,
    runtime_epoch INTEGER NOT NULL DEFAULT 0 CHECK (runtime_epoch >= 0),
    owner_lease_expires_at TEXT,
    owner_revision INTEGER NOT NULL DEFAULT 0 CHECK (owner_revision >= 0),
    legacy_source_generation INTEGER,
    legacy_capture_digest TEXT,
    promotion_blocker_count INTEGER NOT NULL DEFAULT 0 CHECK (promotion_blocker_count >= 0),
    approval_set_revision INTEGER NOT NULL DEFAULT 0 CHECK (approval_set_revision >= 0),
    revision INTEGER NOT NULL DEFAULT 0 CHECK (revision >= 0),
    updated_at TEXT NOT NULL,
    CHECK (
        (mode='LEGACY_AUTHORITY' AND transition_phase='stable') OR
        (mode='CORE_SHADOW' AND transition_phase IN ('stable','freezing','draining','blocked')) OR
        (mode='CORE_AUTHORITY' AND transition_phase IN ('stable','blocked'))
    ),
    CHECK (
        (owner_instance_id IS NULL AND owner_lease_expires_at IS NULL) OR
        (owner_instance_id IS NOT NULL AND owner_lease_expires_at IS NOT NULL)
    ),
    CHECK (legacy_source_generation IS NULL OR legacy_source_generation < adoption_generation)
);

CREATE TABLE IF NOT EXISTS core_owner_handoffs (
    runtime_domain_id TEXT PRIMARY KEY REFERENCES core_adoption_domains(runtime_domain_id),
    handoff_id TEXT UNIQUE NOT NULL,
    current_owner_instance_id TEXT NOT NULL,
    current_runtime_epoch INTEGER NOT NULL,
    current_owner_revision INTEGER NOT NULL,
    candidate_owner_instance_id TEXT NOT NULL,
    requested_by_principal_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending','consumed','revoked','expired')),
    expires_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    consumed_at TEXT,
    revision INTEGER NOT NULL CHECK (revision >= 1),
    CHECK (
        (state='consumed' AND consumed_at IS NOT NULL) OR
        (state!='consumed' AND consumed_at IS NULL)
    )
);

CREATE TABLE IF NOT EXISTS core_legacy_authority_adapters (
    authority_kind TEXT NOT NULL,
    adapter_version INTEGER NOT NULL CHECK (adapter_version >= 1),
    creator_id TEXT NOT NULL,
    registry_digest TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0,1)),
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision >= 1),
    PRIMARY KEY(authority_kind, adapter_version, creator_id, registry_digest)
);

CREATE TABLE IF NOT EXISTS core_adoption_creators (
    runtime_domain_id TEXT NOT NULL,
    adoption_generation INTEGER NOT NULL,
    creator_id TEXT NOT NULL,
    creator_kind TEXT NOT NULL,
    required_ack INTEGER NOT NULL CHECK (required_ack IN (0,1)),
    source_ref TEXT NOT NULL,
    registry_digest TEXT NOT NULL,
    PRIMARY KEY(runtime_domain_id, adoption_generation, creator_id),
    FOREIGN KEY(runtime_domain_id) REFERENCES core_adoption_domains(runtime_domain_id)
);

CREATE TABLE IF NOT EXISTS core_adoption_fence_acks (
    runtime_domain_id TEXT NOT NULL,
    target_adoption_generation INTEGER NOT NULL,
    source_adoption_generation INTEGER NOT NULL,
    creator_id TEXT NOT NULL,
    creator_instance_id TEXT NOT NULL,
    creator_fence TEXT NOT NULL,
    last_legacy_admission_serial INTEGER NOT NULL,
    admitted_set_digest TEXT NOT NULL,
    admitted_execution_count INTEGER NOT NULL,
    acknowledged_at TEXT NOT NULL,
    revision INTEGER NOT NULL,
    PRIMARY KEY(runtime_domain_id, target_adoption_generation, creator_id),
    FOREIGN KEY(runtime_domain_id, target_adoption_generation, creator_id)
      REFERENCES core_adoption_creators(runtime_domain_id, adoption_generation, creator_id)
);

CREATE TABLE IF NOT EXISTS core_legacy_drain_executions (
    runtime_domain_id TEXT NOT NULL,
    target_adoption_generation INTEGER NOT NULL,
    legacy_execution_id TEXT NOT NULL,
    creator_id TEXT NOT NULL,
    creator_instance_id TEXT NOT NULL,
    captured_source_generation INTEGER NOT NULL,
    legacy_execution_fence TEXT NOT NULL,
    authority_kind TEXT NOT NULL,
    adapter_version INTEGER NOT NULL,
    adapter_registry_digest TEXT NOT NULL,
    durable_control_locator TEXT NOT NULL,
    can_query INTEGER NOT NULL CHECK (can_query IN (0,1)),
    can_cancel INTEGER NOT NULL CHECK (can_cancel IN (0,1)),
    can_respond_approval INTEGER NOT NULL CHECK (can_respond_approval IN (0,1)),
    state TEXT NOT NULL CHECK (state IN ('captured','running','waiting_for_user','cancelling','terminal_unreconciled','terminal_reconciled','retired')),
    terminal_state TEXT,
    terminal_identity TEXT,
    terminal_revision INTEGER,
    completion_reconciled_at TEXT,
    transcript_receipt TEXT,
    push_receipt TEXT,
    retirement_disposition TEXT,
    retired_at TEXT,
    revision INTEGER NOT NULL,
    captured_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY(runtime_domain_id, target_adoption_generation, legacy_execution_id),
    UNIQUE(runtime_domain_id, target_adoption_generation, creator_id, legacy_execution_id),
    FOREIGN KEY(authority_kind, adapter_version, creator_id, adapter_registry_digest)
      REFERENCES core_legacy_authority_adapters(authority_kind, adapter_version, creator_id, registry_digest)
);

CREATE TABLE IF NOT EXISTS core_shadow_executions (
    correlation_id TEXT PRIMARY KEY,
    legacy_run_id TEXT NOT NULL,
    runtime_domain_id TEXT NOT NULL,
    observed_adoption_generation INTEGER NOT NULL,
    contract_digest TEXT NOT NULL,
    registry_digest TEXT NOT NULL,
    payload_fingerprint TEXT NOT NULL,
    proposed_execution_id TEXT,
    legacy_started_at TEXT,
    legacy_terminal_at TEXT,
    retention_expires_at TEXT,
    shadow_state TEXT NOT NULL CHECK (shadow_state IN ('observed','running','terminal','mismatch')),
    legacy_phase TEXT NOT NULL,
    legacy_cancel_phase TEXT NOT NULL,
    legacy_terminal_state TEXT,
    immutable_fingerprint TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS core_shadow_events (
    correlation_id TEXT NOT NULL REFERENCES core_shadow_executions(correlation_id),
    sequence INTEGER NOT NULL,
    observation_id TEXT NOT NULL,
    event_kind TEXT NOT NULL CHECK (event_kind IN ('start','observation','terminal')),
    evidence_json TEXT NOT NULL,
    evidence_fingerprint TEXT NOT NULL,
    legacy_observed_at TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY(correlation_id, sequence),
    UNIQUE(correlation_id, observation_id)
);

CREATE TABLE IF NOT EXISTS core_shadow_mismatches (
    mismatch_id TEXT PRIMARY KEY,
    correlation_id TEXT NOT NULL REFERENCES core_shadow_executions(correlation_id),
    category TEXT NOT NULL,
    expected_fingerprint TEXT NOT NULL,
    observed_fingerprint TEXT NOT NULL,
    public_detail TEXT NOT NULL,
    mismatch_state TEXT NOT NULL CHECK (mismatch_state IN ('open','resolved')),
    first_observed_at TEXT NOT NULL,
    last_observed_at TEXT NOT NULL,
    retention_expires_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS core_approvals (
    approval_id TEXT PRIMARY KEY,
    execution_id TEXT NOT NULL REFERENCES core_executions(execution_id),
    execution_attempt_id TEXT NOT NULL,
    owner_generation INTEGER NOT NULL,
    agent_generation INTEGER NOT NULL,
    approval_revision INTEGER NOT NULL,
    execution_revision INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending','resolved','invalidated')),
    choices_json TEXT NOT NULL,
    choices_fingerprint TEXT NOT NULL,
    public_detail TEXT NOT NULL,
    resolved_choice TEXT,
    response_command_key TEXT,
    response_fingerprint TEXT,
    created_at TEXT NOT NULL,
    resolved_at TEXT,
    UNIQUE(execution_id, approval_id)
);

CREATE TABLE IF NOT EXISTS core_approval_versions (
    runtime_domain_id TEXT NOT NULL,
    approval_set_revision INTEGER NOT NULL CHECK (approval_set_revision > 0),
    approval_id TEXT NOT NULL,
    approval_revision INTEGER NOT NULL CHECK (approval_revision > 0),
    execution_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending','resolved','invalidated')),
    choices_json TEXT NOT NULL,
    public_detail TEXT NOT NULL,
    resolved_choice TEXT,
    reason TEXT,
    recorded_at TEXT NOT NULL,
    PRIMARY KEY(runtime_domain_id, approval_set_revision),
    UNIQUE(approval_id, approval_revision)
);

CREATE TABLE IF NOT EXISTS core_approval_set_revisions (
    runtime_domain_id TEXT PRIMARY KEY,
    approval_set_revision INTEGER NOT NULL CHECK (approval_set_revision >= 0)
);

CREATE TABLE IF NOT EXISTS core_compression_lineages (
    runtime_domain_id TEXT NOT NULL,
    lineage_root_id TEXT NOT NULL,
    current_tip_session_id TEXT NOT NULL,
    latest_generation INTEGER NOT NULL DEFAULT 0 CHECK (latest_generation >= 0),
    next_generation INTEGER NOT NULL DEFAULT 1 CHECK (next_generation >= 1),
    active_execution_id TEXT REFERENCES core_executions(execution_id),
    read_watermark INTEGER NOT NULL DEFAULT 0 CHECK (read_watermark >= 0),
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision >= 1),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY(runtime_domain_id, lineage_root_id),
    CHECK(next_generation = latest_generation + 1)
);

CREATE TABLE IF NOT EXISTS core_compression_operations (
    execution_id TEXT PRIMARY KEY REFERENCES core_executions(execution_id),
    runtime_domain_id TEXT NOT NULL,
    lineage_root_id TEXT NOT NULL,
    compression_generation INTEGER NOT NULL CHECK(compression_generation >= 1),
    admit_command_key TEXT NOT NULL UNIQUE,
    request_fingerprint TEXT NOT NULL,
    subject_tip_session_id TEXT NOT NULL,
    result_tip_session_id TEXT,
    predecessor_tip_session_id TEXT,
    successor_tip_session_id TEXT,
    state TEXT NOT NULL CHECK(state IN (
      'requested','running','cancelling','succeeded','failed','cancelled','interrupted'
    )),
    compression_event_sequence INTEGER NOT NULL DEFAULT 0,
    execution_state_revision INTEGER NOT NULL,
    terminal_revision INTEGER NOT NULL DEFAULT 0,
    terminal_outcome_fingerprint TEXT,
    admitted_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    terminal_at REAL,
    UNIQUE(runtime_domain_id, lineage_root_id, compression_generation),
    FOREIGN KEY(runtime_domain_id, lineage_root_id)
      REFERENCES core_compression_lineages(runtime_domain_id, lineage_root_id),
    CHECK (
      (state='succeeded' AND result_tip_session_id IS NOT NULL
       AND predecessor_tip_session_id IS NOT NULL AND successor_tip_session_id IS NOT NULL)
      OR
      (state!='succeeded' AND result_tip_session_id IS NULL
       AND predecessor_tip_session_id IS NULL AND successor_tip_session_id IS NULL)
    )
);

CREATE TABLE IF NOT EXISTS core_compression_tip_transitions (
    runtime_domain_id TEXT NOT NULL,
    lineage_root_id TEXT NOT NULL,
    compression_generation INTEGER NOT NULL,
    execution_id TEXT NOT NULL UNIQUE REFERENCES core_compression_operations(execution_id),
    transition_kind TEXT NOT NULL CHECK(transition_kind IN ('in_place','rotation')),
    predecessor_tip_session_id TEXT NOT NULL,
    successor_tip_session_id TEXT NOT NULL,
    terminal_revision INTEGER NOT NULL CHECK(terminal_revision >= 1),
    transition_event_sequence INTEGER NOT NULL,
    committed_at REAL NOT NULL,
    PRIMARY KEY(runtime_domain_id, lineage_root_id, compression_generation)
);

CREATE TABLE IF NOT EXISTS compression_locks (
    session_id TEXT PRIMARY KEY,
    holder TEXT NOT NULL,
    acquired_at REAL NOT NULL,
    expires_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sessions_source ON sessions(source);
CREATE INDEX IF NOT EXISTS idx_sessions_source_id ON sessions(source, id);
CREATE INDEX IF NOT EXISTS idx_sessions_parent ON sessions(parent_session_id);
CREATE INDEX IF NOT EXISTS idx_sessions_started ON sessions(started_at DESC);
CREATE INDEX IF NOT EXISTS idx_messages_session ON messages(session_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_compression_locks_expires ON compression_locks(expires_at);
CREATE INDEX IF NOT EXISTS idx_continuation_leases_lookup
    ON continuation_leases(session_id, owner_type, owner_id, source, event_type, state);
CREATE INDEX IF NOT EXISTS idx_continuation_leases_expires
    ON continuation_leases(expires_at, state);
CREATE UNIQUE INDEX IF NOT EXISTS idx_continuation_leases_one_live_owner
    ON continuation_leases(session_id, goal_id, epoch_id, owner_type, owner_id, source, event_type)
    WHERE state IN ('armed', 'triggered', 'claimed', 'running');
CREATE INDEX IF NOT EXISTS idx_completion_events_origin_delivery
    ON completion_events(origin_session_id, origin_session_generation, delivery_state, created_at);
CREATE INDEX IF NOT EXISTS idx_completion_events_claim_expiry
    ON completion_events(delivery_state, claim_expires_at);
CREATE INDEX IF NOT EXISTS idx_core_executions_projection
    ON core_executions(execution_phase, terminal_state, updated_at);
CREATE INDEX IF NOT EXISTS idx_core_executions_thread_projection
    ON core_executions(runtime_domain_id, thread_key, created_at DESC, execution_id DESC);
CREATE INDEX IF NOT EXISTS idx_core_executions_completion_reconcile
    ON core_executions(terminal_state, completion_enqueued_at, terminal_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_core_attempts_one_active
    ON core_execution_attempts(execution_id) WHERE active = 1;
CREATE INDEX IF NOT EXISTS idx_core_events_since
    ON core_execution_events(execution_id, sequence);
CREATE UNIQUE INDEX IF NOT EXISTS core_compression_one_active_per_lineage
    ON core_compression_operations(runtime_domain_id, lineage_root_id)
    WHERE state IN ('requested','running','cancelling');
CREATE INDEX IF NOT EXISTS idx_core_adoption_creators_required
    ON core_adoption_creators(runtime_domain_id, adoption_generation, required_ack, creator_id);
CREATE INDEX IF NOT EXISTS idx_core_drain_non_retired
    ON core_legacy_drain_executions(runtime_domain_id, target_adoption_generation, state, creator_id);
CREATE INDEX IF NOT EXISTS idx_core_shadow_mismatches_open
    ON core_shadow_mismatches(correlation_id, mismatch_state);
CREATE INDEX IF NOT EXISTS idx_core_approval_versions_approval
    ON core_approval_versions(approval_id, approval_revision);

CREATE TRIGGER IF NOT EXISTS core_authority_guard_execution_insert
BEFORE INSERT ON core_executions
WHEN NEW.runtime_domain_id IS NOT NULL
 AND EXISTS (SELECT 1 FROM core_adoption_domains WHERE runtime_domain_id=NEW.runtime_domain_id)
 AND NOT EXISTS (
   SELECT 1 FROM core_adoption_domains d
   WHERE d.runtime_domain_id=NEW.runtime_domain_id
     AND d.mode='CORE_AUTHORITY' AND d.transition_phase='stable'
     AND d.owner_lease_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now')
     AND core_authority_matches(d.runtime_domain_id,d.adoption_generation,
       d.owner_instance_id,d.runtime_epoch,d.owner_revision,
       d.contract_digest,d.registry_digest)=1
     AND CAST(json_extract(NEW.admission_envelope_json,
       '$.execution_fence.owner_generation.value') AS INTEGER)=d.adoption_generation
     AND CAST(json_extract(NEW.admission_envelope_json,
       '$.execution_fence.runtime_epoch.value') AS INTEGER)=d.runtime_epoch
 )
BEGIN SELECT RAISE(ABORT,'core authority fence failed'); END;

CREATE TRIGGER IF NOT EXISTS core_authority_guard_execution_update
BEFORE UPDATE ON core_executions
WHEN NEW.runtime_domain_id IS NOT NULL
 AND EXISTS (SELECT 1 FROM core_adoption_domains WHERE runtime_domain_id=NEW.runtime_domain_id)
 AND NOT EXISTS (
   SELECT 1 FROM core_adoption_domains d
   WHERE d.runtime_domain_id=NEW.runtime_domain_id
     AND d.mode='CORE_AUTHORITY' AND d.transition_phase='stable'
     AND d.owner_lease_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now')
     AND core_authority_matches(d.runtime_domain_id,d.adoption_generation,
       d.owner_instance_id,d.runtime_epoch,d.owner_revision,
       d.contract_digest,d.registry_digest)=1
 )
BEGIN SELECT RAISE(ABORT,'core authority fence failed'); END;

CREATE TRIGGER IF NOT EXISTS core_authority_guard_attempt_insert
BEFORE INSERT ON core_execution_attempts
WHEN EXISTS (
  SELECT 1 FROM core_executions e JOIN core_adoption_domains d
    ON d.runtime_domain_id=e.runtime_domain_id
  WHERE e.execution_id=NEW.execution_id
)
 AND NOT EXISTS (
   SELECT 1 FROM core_executions e JOIN core_adoption_domains d
     ON d.runtime_domain_id=e.runtime_domain_id
   WHERE e.execution_id=NEW.execution_id
     AND d.mode='CORE_AUTHORITY' AND d.transition_phase='stable'
     AND d.owner_lease_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now')
     AND core_authority_matches(d.runtime_domain_id,d.adoption_generation,
       d.owner_instance_id,d.runtime_epoch,d.owner_revision,
       d.contract_digest,d.registry_digest)=1
     AND NEW.owner_generation=d.adoption_generation
     AND NEW.runtime_epoch=d.runtime_epoch
 )
BEGIN SELECT RAISE(ABORT,'core authority fence failed'); END;

CREATE TRIGGER IF NOT EXISTS core_authority_guard_attempt_update
BEFORE UPDATE ON core_execution_attempts
WHEN EXISTS (
  SELECT 1 FROM core_executions e JOIN core_adoption_domains d
    ON d.runtime_domain_id=e.runtime_domain_id
  WHERE e.execution_id=NEW.execution_id
)
 AND NOT EXISTS (
   SELECT 1 FROM core_executions e JOIN core_adoption_domains d
     ON d.runtime_domain_id=e.runtime_domain_id
   WHERE e.execution_id=NEW.execution_id
     AND d.mode='CORE_AUTHORITY' AND d.transition_phase='stable'
     AND d.owner_lease_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now')
     AND core_authority_matches(d.runtime_domain_id,d.adoption_generation,
       d.owner_instance_id,d.runtime_epoch,d.owner_revision,
       d.contract_digest,d.registry_digest)=1
     AND (
       (NEW.owner_generation=d.adoption_generation
        AND NEW.runtime_epoch=d.runtime_epoch)
       OR
       (OLD.active=1 AND NEW.active=0 AND NEW.phase='terminal'
        AND OLD.runtime_epoch<d.runtime_epoch
        AND OLD.owner_generation<=d.adoption_generation)
     )
 )
BEGIN SELECT RAISE(ABORT,'core authority fence failed'); END;

CREATE TRIGGER IF NOT EXISTS core_authority_guard_command_insert
BEFORE INSERT ON core_execution_commands
WHEN EXISTS (SELECT 1 FROM core_adoption_domains WHERE runtime_domain_id=NEW.runtime_domain_id)
 AND NOT EXISTS (
   SELECT 1 FROM core_adoption_domains d
   WHERE d.runtime_domain_id=NEW.runtime_domain_id
     AND d.mode='CORE_AUTHORITY' AND d.transition_phase='stable'
     AND d.owner_lease_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now')
     AND core_authority_matches(d.runtime_domain_id,d.adoption_generation,
       d.owner_instance_id,d.runtime_epoch,d.owner_revision,
       d.contract_digest,d.registry_digest)=1
 )
BEGIN SELECT RAISE(ABORT,'core authority fence failed'); END;

CREATE TRIGGER IF NOT EXISTS core_authority_guard_event_insert
BEFORE INSERT ON core_execution_events
WHEN EXISTS (
  SELECT 1 FROM core_executions e JOIN core_adoption_domains d
    ON d.runtime_domain_id=e.runtime_domain_id
  WHERE e.execution_id=NEW.execution_id
)
 AND NOT EXISTS (
   SELECT 1 FROM core_executions e JOIN core_adoption_domains d
     ON d.runtime_domain_id=e.runtime_domain_id
   WHERE e.execution_id=NEW.execution_id
     AND d.mode='CORE_AUTHORITY' AND d.transition_phase='stable'
     AND d.owner_lease_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now')
     AND core_authority_matches(d.runtime_domain_id,d.adoption_generation,
       d.owner_instance_id,d.runtime_epoch,d.owner_revision,
       d.contract_digest,d.registry_digest)=1
 )
BEGIN SELECT RAISE(ABORT,'core authority fence failed'); END;

CREATE TRIGGER IF NOT EXISTS core_authority_guard_approval_insert
BEFORE INSERT ON core_approvals
WHEN EXISTS (
  SELECT 1 FROM core_executions e JOIN core_adoption_domains d
    ON d.runtime_domain_id=e.runtime_domain_id
  WHERE e.execution_id=NEW.execution_id
)
 AND NOT EXISTS (
   SELECT 1 FROM core_executions e JOIN core_adoption_domains d
     ON d.runtime_domain_id=e.runtime_domain_id
   WHERE e.execution_id=NEW.execution_id
     AND d.mode='CORE_AUTHORITY' AND d.transition_phase='stable'
     AND d.owner_lease_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now')
     AND NEW.owner_generation=d.adoption_generation
     AND core_authority_matches(d.runtime_domain_id,d.adoption_generation,
       d.owner_instance_id,d.runtime_epoch,d.owner_revision,
       d.contract_digest,d.registry_digest)=1
 )
BEGIN SELECT RAISE(ABORT,'core authority fence failed'); END;

CREATE TRIGGER IF NOT EXISTS core_authority_guard_approval_update
BEFORE UPDATE ON core_approvals
WHEN EXISTS (
  SELECT 1 FROM core_executions e JOIN core_adoption_domains d
    ON d.runtime_domain_id=e.runtime_domain_id
  WHERE e.execution_id=NEW.execution_id
)
 AND NOT EXISTS (
   SELECT 1 FROM core_executions e JOIN core_adoption_domains d
     ON d.runtime_domain_id=e.runtime_domain_id
   WHERE e.execution_id=NEW.execution_id
     AND d.mode='CORE_AUTHORITY' AND d.transition_phase='stable'
     AND d.owner_lease_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now')
     AND NEW.owner_generation=d.adoption_generation
     AND core_authority_matches(d.runtime_domain_id,d.adoption_generation,
       d.owner_instance_id,d.runtime_epoch,d.owner_revision,
       d.contract_digest,d.registry_digest)=1
 )
BEGIN SELECT RAISE(ABORT,'core authority fence failed'); END;

CREATE TRIGGER IF NOT EXISTS core_authority_guard_completion_insert
BEFORE INSERT ON completion_events
WHEN NEW.producer_kind='core_runtime'
 AND EXISTS (
   SELECT 1 FROM core_executions e JOIN core_adoption_domains d
     ON d.runtime_domain_id=e.runtime_domain_id WHERE e.execution_id=NEW.work_id
 )
 AND NOT EXISTS (
   SELECT 1 FROM core_executions e JOIN core_adoption_domains d
     ON d.runtime_domain_id=e.runtime_domain_id
   WHERE e.execution_id=NEW.work_id
     AND d.mode='CORE_AUTHORITY' AND d.transition_phase='stable'
     AND d.owner_lease_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now')
     AND core_authority_matches(d.runtime_domain_id,d.adoption_generation,
       d.owner_instance_id,d.runtime_epoch,d.owner_revision,
       d.contract_digest,d.registry_digest)=1
 )
BEGIN SELECT RAISE(ABORT,'core authority fence failed'); END;
"""

_TERMINAL_GUARD_TRIGGERS = tuple(
    re.findall(
        r"^CREATE TRIGGER IF NOT EXISTS (terminal_guard_[A-Za-z0-9_]+)\b",
        SCHEMA_SQL,
        re.MULTILINE,
    )
)

# Indexes that reference columns added in later schema versions must be
# created AFTER _reconcile_columns() has had a chance to ADD them on
# existing databases. SCHEMA_SQL above is run by sqlite executescript
# which would otherwise fail on legacy DBs ("no such column: active").
DEFERRED_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_messages_session_active
    ON messages(session_id, active, timestamp);
CREATE INDEX IF NOT EXISTS idx_sessions_session_key
    ON sessions(session_key, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_sessions_gateway_peer
    ON sessions(source, user_id, chat_id, chat_type, thread_id, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_sessions_handoff_state
    ON sessions(handoff_state, started_at);
CREATE INDEX IF NOT EXISTS idx_completion_events_delivery_mode_state
    ON completion_events(delivery_mode, delivery_state, created_at);
CREATE INDEX IF NOT EXISTS idx_completion_events_definition_occurrence
    ON completion_events(producer_kind, definition_id, occurrence_id);
"""

FTS_SQL = """
CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
    content
);

CREATE TRIGGER IF NOT EXISTS messages_fts_insert AFTER INSERT ON messages BEGIN
    INSERT INTO messages_fts(rowid, content) VALUES (
        new.id,
        COALESCE(new.content, '') || ' ' || COALESCE(new.tool_name, '') || ' ' || COALESCE(new.tool_calls, '')
    );
END;

CREATE TRIGGER IF NOT EXISTS messages_fts_delete AFTER DELETE ON messages BEGIN
    DELETE FROM messages_fts WHERE rowid = old.id;
END;

CREATE TRIGGER IF NOT EXISTS messages_fts_update AFTER UPDATE ON messages BEGIN
    DELETE FROM messages_fts WHERE rowid = old.id;
    INSERT INTO messages_fts(rowid, content) VALUES (
        new.id,
        COALESCE(new.content, '') || ' ' || COALESCE(new.tool_name, '') || ' ' || COALESCE(new.tool_calls, '')
    );
END;
"""

# Trigram FTS5 table for CJK substring search.  The default unicode61
# tokenizer splits CJK characters into individual tokens, breaking phrase
# matching.  The trigram tokenizer creates overlapping 3-byte sequences so
# substring queries work natively for any script (CJK, Thai, etc.).
FTS_TRIGRAM_SQL = """
CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts_trigram USING fts5(
    content,
    tokenize='trigram'
);

CREATE TRIGGER IF NOT EXISTS messages_fts_trigram_insert AFTER INSERT ON messages BEGIN
    INSERT INTO messages_fts_trigram(rowid, content) VALUES (
        new.id,
        COALESCE(new.content, '') || ' ' || COALESCE(new.tool_name, '') || ' ' || COALESCE(new.tool_calls, '')
    );
END;

CREATE TRIGGER IF NOT EXISTS messages_fts_trigram_delete AFTER DELETE ON messages BEGIN
    DELETE FROM messages_fts_trigram WHERE rowid = old.id;
END;

CREATE TRIGGER IF NOT EXISTS messages_fts_trigram_update AFTER UPDATE ON messages BEGIN
    DELETE FROM messages_fts_trigram WHERE rowid = old.id;
    INSERT INTO messages_fts_trigram(rowid, content) VALUES (
        new.id,
        COALESCE(new.content, '') || ' ' || COALESCE(new.tool_name, '') || ' ' || COALESCE(new.tool_calls, '')
    );
END;
"""


class SessionDB(TerminalSettlementMixin):
    """
    SQLite-backed session storage with FTS5 search.

    Thread-safe for the common gateway pattern (multiple reader threads,
    single writer via WAL mode). Each method opens its own cursor.
    """

    # ── Write-contention tuning ──
    # With multiple hermes processes (gateway + CLI sessions + worktree agents)
    # all sharing one state.db, WAL write-lock contention causes visible TUI
    # freezes.  SQLite's built-in busy handler uses a deterministic sleep
    # schedule that causes convoy effects under high concurrency.
    #
    # Instead, we keep the SQLite timeout short (1s) and handle retries at the
    # application level with random jitter, which naturally staggers competing
    # writers and avoids the convoy.
    _WRITE_MAX_RETRIES = 15
    _WRITE_RETRY_MIN_S = 0.020   # 20ms
    _WRITE_RETRY_MAX_S = 0.150   # 150ms
    def __init__(self, db_path: Path = None, read_only: bool = False):
        self.db_path = db_path or DEFAULT_DB_PATH
        self.read_only = read_only

        self._lock = threading.Lock()
        self._fts_enabled = False
        self._trigram_available = False
        self._fts_unavailable_warned = False
        self._core_authority_binding = None
        self._terminal_settlement_binding = None
        self._terminal_fault_hook = None
        self._terminal_schema_available = False
        self._conn = None
        try:
            if read_only:
                # Read-only attach for cross-profile aggregation: SELECT-only,
                # so we skip schema init entirely (no DDL, no FTS probe, no
                # column reconcile). Crucially this takes NO write lock, so
                # polling another profile's live DB on every sidebar refresh
                # never contends with that profile's running backend. The DB
                # must already exist + be initialised (callers guard on
                # db_path.exists()); a SELECT against an empty file raises and
                # the caller degrades per-profile.
                self._conn = sqlite3.connect(
                    f"file:{self.db_path}?mode=ro",
                    uri=True,
                    check_same_thread=False,
                    timeout=1.0,
                    isolation_level=None,
                )
                self._conn.row_factory = sqlite3.Row
                self._terminal_schema_available = bool(
                    self._conn.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' "
                        "AND name='terminal_executions'"
                    ).fetchone()
                )
                return

            self.db_path.parent.mkdir(parents=True, exist_ok=True)

            def _connect_and_init():
                self._conn = sqlite3.connect(
                    str(self.db_path),
                    check_same_thread=False,
                    # Short timeout — application-level retry with random
                    # jitter handles contention instead of sitting in
                    # SQLite's internal busy handler for up to 30s.
                    timeout=1.0,
                    # auto-starts transactions on DML, which conflicts with
                    # our explicit BEGIN IMMEDIATE.  None = we manage
                    # transactions ourselves.
                    isolation_level=None,
                )
                self._conn.row_factory = sqlite3.Row
                self._conn.create_function(
                    "core_authority_matches", 7, self._core_authority_matches
                )
                apply_wal_with_fallback(self._conn, db_label="state.db")
                self._conn.execute("PRAGMA foreign_keys=ON")
                self._init_schema()
                self._terminal_schema_available = True

            try:
                _connect_and_init()
            except sqlite3.DatabaseError as exc:
                # The malformed-schema class (e.g. a duplicate sqlite_master
                # row for messages_fts) fails on the very first statement —
                # before _init_schema can run — so it can't be caught at the
                # FTS-rebuild layer. Recover by repairing sqlite_master in
                # place (backup first; canonical sessions/messages preserved),
                # then reopen once. This is what lets Desktop/Dashboard
                # self-heal instead of silently showing "no sessions".
                if not is_malformed_db_error(exc) or not _claim_repair_attempt(self.db_path):
                    raise
                logger.error(
                    "state.db schema is malformed (%s) — attempting automatic "
                    "repair (a backup copy is made first).", exc,
                )
                try:
                    if self._conn is not None:
                        self._conn.close()
                except Exception:
                    pass
                report = repair_state_db_schema(self.db_path)
                if not report.get("repaired"):
                    raise
                _connect_and_init()
        except Exception as exc:
            # Capture the cause so /resume and friends can surface WHY the
            # session DB is unavailable instead of a bare "Session database
            # not available."  Callers that catch this exception keep their
            # existing ``self._session_db = None`` degradation path.
            #
            # Note: we deliberately do NOT clear _last_init_error on the
            # success path (no else branch).  In multi-threaded callers
            # (gateway, web_server per-request SessionDB()), a concurrent
            # successful open racing past this failure would erase the
            # cause that another thread's /resume is about to format.
            # Tests that need to reset the state can call
            # ``hermes_state._set_last_init_error(None)`` explicitly.
            _set_last_init_error(f"{type(exc).__name__}: {exc}")
            if self._conn is not None:
                try:
                    self._conn.rollback()
                finally:
                    self._conn.close()
                    self._conn = None
            raise

    def _core_authority_matches(
        self,
        runtime_domain_id,
        adoption_generation,
        owner_instance_id,
        runtime_epoch,
        owner_revision,
        contract_digest,
        registry_digest,
    ):
        """SQLite trigger UDF bound to one process-local fenced owner tuple."""

        binding = self._core_authority_binding
        if binding is None:
            return 0
        return int(
            binding["runtime_domain_id"] == runtime_domain_id
            and binding["adoption_generation"] == adoption_generation
            and binding["owner_instance_id"] == owner_instance_id
            and binding["runtime_epoch"] == runtime_epoch
            and binding["owner_revision"] == owner_revision
            and binding["contract_digest"] == contract_digest
            and binding["registry_digest"] == registry_digest
        )

    def bind_core_authority(self, binding) -> None:
        """Install a complete immutable owner binding for same-transaction triggers."""

        owner = getattr(binding, "owner_instance_id", None)
        if not owner:
            raise ValueError("binding must name a current owner")
        self._core_authority_binding = {
            "runtime_domain_id": binding.runtime_domain_id,
            "adoption_generation": binding.adoption_generation,
            "owner_instance_id": owner,
            "runtime_epoch": binding.runtime_epoch,
            "owner_revision": binding.owner_revision,
            "contract_digest": binding.contract_digest,
            "registry_digest": binding.registry_digest,
        }

    def clear_core_authority(self) -> None:
        """Immediately close this connection's authoritative mutation gate."""

        self._core_authority_binding = None

    # ── Core write helper ──

    @staticmethod
    def _is_fts5_unavailable_error(exc: sqlite3.OperationalError) -> bool:
        err = str(exc).lower()
        if "no such module" in err and "fts5" in err:
            return True
        # SQLite builds that have FTS5 but lack the optional trigram tokenizer
        # raise "no such tokenizer: trigram" instead of "no such module".
        # Scope to trigram specifically to avoid masking unrelated tokenizer errors.
        if "no such tokenizer: trigram" in err:
            return True
        return False

    @staticmethod
    def _is_trigram_unavailable_error(exc: sqlite3.OperationalError) -> bool:
        """True when only the trigram tokenizer is missing (FTS5 itself works)."""
        return "no such tokenizer: trigram" in str(exc).lower()

    def _warn_trigram_unavailable(self, exc: sqlite3.OperationalError) -> None:
        """Log once that the trigram tokenizer is missing; base FTS5 stays enabled."""
        if getattr(self, "_trigram_unavailable_warned", False):
            return
        self._trigram_unavailable_warned = True
        logger.info(
            "SQLite trigram tokenizer unavailable for %s "
            "(requires SQLite >= 3.34, this build is %s); "
            "CJK/substring search will fall back to LIKE: %s",
            self.db_path,
            sqlite3.sqlite_version,
            exc,
        )

    def _warn_fts5_unavailable(self, exc: sqlite3.OperationalError) -> None:
        self._fts_enabled = False
        if self._fts_unavailable_warned:
            return
        self._fts_unavailable_warned = True
        logger.warning(
            "SQLite FTS5 unavailable for %s; full-text session search "
            "disabled. Run `hermes update` to rebuild the venv with a "
            "current Python (managed uv guarantees FTS5). "
            "(underlying error: %s)",
            self.db_path,
            exc,
        )

    def _sqlite_supports_fts5(self, cursor: sqlite3.Cursor) -> bool:
        try:
            cursor.execute("CREATE VIRTUAL TABLE temp._hermes_fts5_probe USING fts5(x)")
            cursor.execute("DROP TABLE temp._hermes_fts5_probe")
            return True
        except sqlite3.OperationalError as exc:
            if not self._is_fts5_unavailable_error(exc):
                raise
            self._warn_fts5_unavailable(exc)
            return False

    @staticmethod
    def _drop_fts_triggers(cursor: sqlite3.Cursor) -> None:
        for trigger in _FTS_TRIGGERS:
            try:
                cursor.execute(f"DROP TRIGGER IF EXISTS {trigger}")
            except sqlite3.OperationalError:
                pass

    @staticmethod
    def _repair_declared_trigger(cursor: sqlite3.Cursor, trigger_name: str) -> None:
        """Reconcile one declarative trigger without weakening schema identity."""

        pattern = re.compile(
            rf"CREATE TRIGGER IF NOT EXISTS {re.escape(trigger_name)}\b.*?END;",
            re.DOTALL,
        )
        match = pattern.search(SCHEMA_SQL)
        if match is None:
            raise sqlite3.OperationalError(
                f"declared trigger not found in schema: {trigger_name}"
            )
        declared = match.group(0)
        row = cursor.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
            (trigger_name,),
        ).fetchone()

        def normalize(sql: str | None) -> str:
            value = (sql or "").replace(
                "CREATE TRIGGER IF NOT EXISTS", "CREATE TRIGGER", 1
            )
            return " ".join(value.rstrip(";").split())

        if row is not None and normalize(row[0]) == normalize(declared):
            return
        cursor.execute(f'DROP TRIGGER IF EXISTS "{trigger_name}"')
        SessionDB._execute_schema_script(cursor, declared)

    @staticmethod
    def _fts_trigger_count(cursor: sqlite3.Cursor) -> int:
        placeholders = ",".join("?" for _ in _FTS_TRIGGERS)
        row = cursor.execute(
            f"SELECT COUNT(*) FROM sqlite_master "
            f"WHERE type = 'trigger' AND name IN ({placeholders})",
            _FTS_TRIGGERS,
        ).fetchone()
        return int(row[0] if not isinstance(row, sqlite3.Row) else row[0])

    @staticmethod
    def _rebuild_fts_indexes(
        cursor: sqlite3.Cursor,
        *,
        include_trigram: bool = True,
    ) -> None:
        cursor.execute("DELETE FROM messages_fts")
        cursor.execute(
            "INSERT INTO messages_fts(rowid, content) "
            "SELECT id, "
            "COALESCE(content, '') || ' ' || "
            "COALESCE(tool_name, '') || ' ' || "
            "COALESCE(tool_calls, '') "
            "FROM messages"
        )
        if not include_trigram:
            return
        cursor.execute("DELETE FROM messages_fts_trigram")
        cursor.execute(
            "INSERT INTO messages_fts_trigram(rowid, content) "
            "SELECT id, "
            "COALESCE(content, '') || ' ' || "
            "COALESCE(tool_name, '') || ' ' || "
            "COALESCE(tool_calls, '') "
            "FROM messages"
        )

    def _fts_table_probe(self, cursor: sqlite3.Cursor, table_name: str) -> Optional[bool]:
        try:
            cursor.execute(f"SELECT * FROM {table_name} LIMIT 0")
            return True
        except sqlite3.OperationalError as exc:
            if self._is_fts5_unavailable_error(exc):
                # Only disable FTS entirely when the whole module is missing.
                # A missing trigram tokenizer only affects trigram searches.
                if self._is_trigram_unavailable_error(exc):
                    self._warn_trigram_unavailable(exc)
                else:
                    self._warn_fts5_unavailable(exc)
                return None
            if "no such table" in str(exc).lower():
                return False
            raise

    def _ensure_fts_schema(
        self,
        cursor: sqlite3.Cursor,
        table_name: str,
        ddl: str,
    ) -> bool:
        status = self._fts_table_probe(cursor, table_name)
        if status is None:
            return False
        try:
            # Run even when the virtual table exists so any dropped or missing
            # triggers are recreated after a previous no-FTS5 runtime disabled
            # them to keep message writes working.
            self._execute_schema_script(cursor, ddl)
            return True
        except sqlite3.OperationalError as exc:
            if not self._is_fts5_unavailable_error(exc):
                raise
            # Only disable FTS entirely when the whole FTS5 module is missing.
            # A missing specific tokenizer (e.g. trigram) means only that
            # particular table cannot be created — the base FTS5 table is fine.
            if self._is_trigram_unavailable_error(exc):
                self._warn_trigram_unavailable(exc)
            else:
                self._warn_fts5_unavailable(exc)
            return False

    def _execute_write(
        self,
        fn: Callable[[sqlite3.Connection], T],
        *,
        max_retries: Optional[int] = None,
    ) -> T:
        """Execute a write transaction with BEGIN IMMEDIATE and jitter retry.

        *fn* receives the connection and should perform INSERT/UPDATE/DELETE
        statements.  The caller must NOT call ``commit()`` — that's handled
        here after *fn* returns.

        BEGIN IMMEDIATE acquires the WAL write lock at transaction start
        (not at commit time), so lock contention surfaces immediately.
        On ``database is locked``, we release the Python lock, sleep a
        random 20-150ms, and retry — breaking the convoy pattern that
        SQLite's built-in deterministic backoff creates.

        Returns whatever *fn* returns.
        """
        retry_limit = self._WRITE_MAX_RETRIES if max_retries is None else max_retries
        if type(retry_limit) is not int or retry_limit < 1:
            raise ValueError("max_retries must be a positive integer")
        last_err: Optional[Exception] = None
        for attempt in range(retry_limit):
            try:
                with self._lock:
                    self._conn.execute("BEGIN IMMEDIATE")
                    try:
                        result = fn(self._conn)
                        self._conn.commit()
                    except BaseException:
                        try:
                            self._conn.rollback()
                        except Exception:
                            pass
                        raise
                return result
            except sqlite3.OperationalError as exc:
                if is_sqlite_contention_error(exc):
                    last_err = exc
                    if attempt < retry_limit - 1:
                        jitter = random.uniform(
                            self._WRITE_RETRY_MIN_S,
                            self._WRITE_RETRY_MAX_S,
                        )
                        time.sleep(jitter)
                        continue
                # Non-lock error or retries exhausted — propagate.
                raise
        # Retries exhausted (shouldn't normally reach here).
        raise last_err or sqlite3.OperationalError(
            "database is locked after max retries"
        )

    def close(self):
        """Close this client's database connection."""
        with self._lock:
            if self._conn:
                self._conn.close()
                self._conn = None

    @staticmethod
    def _parse_schema_columns(schema_sql: str) -> Dict[str, Dict[str, str]]:
        """Extract expected columns per table from SCHEMA_SQL.

        Uses an in-memory SQLite database to parse the SQL — SQLite itself
        handles all syntax (DEFAULT expressions with commas, inline
        REFERENCES, CHECK constraints, etc.) so there are zero regex
        edge cases.  The in-memory DB is opened, the schema DDL is
        executed, and PRAGMA table_info extracts the column metadata.

        Adding a column to SCHEMA_SQL is all that's needed; the
        reconciliation loop picks it up automatically.
        """
        ref = _SCHEMA_REFERENCE_CONNECT(":memory:")
        try:
            ref.executescript(schema_sql)
            table_columns: Dict[str, Dict[str, str]] = {}
            for (tbl,) in ref.execute(
                "SELECT name FROM sqlite_master "
                "WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall():
                cols: Dict[str, str] = {}
                for row in ref.execute(
                    f'PRAGMA table_info("{tbl}")'
                ).fetchall():
                    # row: (cid, name, type, notnull, dflt_value, pk)
                    col_name = row[1]
                    col_type = row[2] or ""
                    notnull = row[3]
                    default = row[4]
                    pk = row[5]
                    # Reconstruct the type expression for ALTER TABLE ADD COLUMN
                    parts = [col_type] if col_type else []
                    if notnull and not pk:
                        parts.append("NOT NULL")
                    if default is not None:
                        parts.append(f"DEFAULT {default}")
                    cols[col_name] = " ".join(parts)
                table_columns[tbl] = cols
            return table_columns
        finally:
            ref.close()

    def _reconcile_columns(self, cursor: sqlite3.Cursor) -> None:
        """Ensure live tables have every column declared in SCHEMA_SQL.

        Follows the Beets/sqlite-utils pattern: the CREATE TABLE definition
        in SCHEMA_SQL is the single source of truth for the desired schema.
        On every startup this method diffs the live columns (via PRAGMA
        table_info) against the declared columns, and ADDs any that are
        missing.

        This makes column additions a declarative operation — just add
        the column to SCHEMA_SQL and it appears on the next startup.
        Version-gated migration blocks are no longer needed for ADD COLUMN.
        """
        expected = self._parse_schema_columns(SCHEMA_SQL)
        for table_name, declared_cols in expected.items():
            # Get current columns from the live table
            try:
                rows = cursor.execute(
                    f'PRAGMA table_info("{table_name}")'
                ).fetchall()
            except sqlite3.OperationalError:
                continue  # Table doesn't exist yet (shouldn't happen after executescript)
            live_cols = set()
            for row in rows:
                # PRAGMA table_info returns (cid, name, type, notnull, dflt_value, pk)
                name = row[1] if isinstance(row, (tuple, list)) else row["name"]
                live_cols.add(name)

            for col_name, col_type in declared_cols.items():
                if col_name not in live_cols:
                    safe_name = col_name.replace('"', '""')
                    try:
                        cursor.execute(
                            f'ALTER TABLE "{table_name}" ADD COLUMN "{safe_name}" {col_type}'
                        )
                    except sqlite3.OperationalError as exc:
                        # Expected: "duplicate column name" from a race or
                        # re-run.  Unexpected: "Cannot add a NOT NULL column
                        # with default value NULL" from a schema mistake.
                        # Log at DEBUG so it's visible in agent.log.
                        logger.debug(
                            "reconcile %s.%s: %s", table_name, col_name, exc,
                        )

    @staticmethod
    def _execute_schema_script(cursor: sqlite3.Cursor, script: str) -> None:
        """Execute a SQL script without sqlite3.executescript's implicit COMMIT.

        ``sqlite3.complete_statement`` preserves trigger bodies while every
        statement remains inside the caller-owned transaction.  This is
        required for v18-to-v19 adoption DDL: a late constraint/index failure
        must roll back every preceding v19 table and the version marker.
        """

        statement_lines: list[str] = []
        for line in script.splitlines():
            statement_lines.append(line)
            candidate = "\n".join(statement_lines).strip()
            if candidate and sqlite3.complete_statement(candidate):
                cursor.execute(candidate)
                statement_lines.clear()
        remainder = "\n".join(statement_lines).strip()
        if remainder:
            raise sqlite3.OperationalError("incomplete schema SQL statement")

    def _migration_checkpoint(self, name: str) -> None:
        """No-op fault-injection seam for disposable migration rehearsals."""

        del name

    def _init_schema(self):
        """Create tables and FTS if they don't exist, reconcile columns.

        Schema management follows the declarative reconciliation pattern
        (Beets, sqlite-utils): SCHEMA_SQL is the single source of truth.
        On existing databases, _reconcile_columns() diffs live columns
        against SCHEMA_SQL and ADDs any missing ones.  This eliminates
        the version-gated migration chain for column additions, making
        it impossible for reordered or inserted migrations to skip columns.

        The schema_version table is retained for future data migrations
        (transforming existing rows) which cannot be handled declaratively.
        """
        cursor = self._conn.cursor()

        cursor.execute("BEGIN IMMEDIATE")
        self._execute_schema_script(cursor, SCHEMA_SQL)
        self._repair_declared_trigger(cursor, "core_authority_guard_attempt_update")

        # ── Declarative column reconciliation ──────────────────────────
        # Diff live tables against SCHEMA_SQL and ADD any missing columns.
        # This is idempotent and self-healing: even if a version-gated
        # migration was skipped (e.g. due to version renumbering), the
        # column gets created here.
        self._reconcile_columns(cursor)

        # ``CREATE TRIGGER IF NOT EXISTS`` cannot update an existing trigger.
        # Reconcile every terminal guard after column reconciliation so a DB
        # opened by an intermediate P1 build cannot retain the retired
        # connection-local ``terminal_settlement_bound()`` authority or any
        # other stale guard definition. The surrounding BEGIN IMMEDIATE makes
        # the whole drop/recreate set atomic and serializes concurrent opens.
        for trigger_name in _TERMINAL_GUARD_TRIGGERS:
            self._repair_declared_trigger(cursor, trigger_name)

        # Indexes that reference reconciler-added columns must be created
        # AFTER _reconcile_columns runs — declaring them in SCHEMA_SQL
        # makes the initial executescript fail on legacy DBs (the index's
        # WHERE clause references a column that doesn't exist yet).
        try:
            cursor.execute(
                "CREATE INDEX IF NOT EXISTS idx_messages_platform_msg_id "
                "ON messages(session_id, platform_message_id) "
                "WHERE platform_message_id IS NOT NULL"
            )
        except sqlite3.OperationalError as exc:
            logger.debug("idx_messages_platform_msg_id create skipped: %s", exc)

        # Deferred indexes that reference the reconciler-added ``active``
        # column (idx_messages_session_active) — same ordering constraint.
        self._execute_schema_script(cursor, DEFERRED_INDEX_SQL)

        fts5_available = self._sqlite_supports_fts5(cursor)
        fts_migrations_complete = True
        if not fts5_available:
            # Existing FTS triggers can still fire on messages INSERT/UPDATE
            # even though the current sqlite runtime cannot read the virtual
            # tables they target. Drop only the triggers so core persistence
            # continues; if a future runtime has FTS5, _ensure_fts_schema()
            # recreates them.
            self._drop_fts_triggers(cursor)

        # ── Schema version bookkeeping ─────────────────────────────────
        # Bump to current so future data migrations (if any) can gate on
        # version.  No version-gated column additions remain.
        cursor.execute("SELECT version FROM schema_version LIMIT 1")
        row = cursor.fetchone()
        if row is None:
            cursor.execute(
                "INSERT INTO schema_version (version) VALUES (?)",
                (SCHEMA_VERSION,),
            )
        else:
            current_version = row["version"] if isinstance(row, sqlite3.Row) else row[0]
            # Data migrations that can't be expressed declaratively (row
            # backfills, index changes tied to a specific version step) stay
            # in a version-gated chain. Column additions are handled by
            # _reconcile_columns() above and no longer need entries here.
            if current_version < 10 and SCHEMA_VERSION == 10:
                # v10: trigram FTS5 table for CJK/substring search. The
                # virtual table + triggers are created unconditionally via
                # FTS_TRIGRAM_SQL below, but existing rows need a one-time
                # backfill into the FTS index.
                #
                # Only run this when v10 itself is the target schema. Current
                # v11+ code drops and rebuilds both FTS tables below, so doing
                # the v10-only trigram backfill first only burns startup time
                # and WAL space before v11 throws the work away.
                if fts5_available:
                    _fts_trigram_exists = self._fts_table_probe(
                        cursor, "messages_fts_trigram"
                    )
                    if _fts_trigram_exists is False:
                        if self._ensure_fts_schema(
                            cursor, "messages_fts_trigram", FTS_TRIGRAM_SQL
                        ):
                            cursor.execute(
                                "INSERT INTO messages_fts_trigram(rowid, content) "
                                "SELECT id, content FROM messages WHERE content IS NOT NULL"
                            )
                        else:
                            fts_migrations_complete = False
                    elif _fts_trigram_exists is None:
                        fts_migrations_complete = False
                else:
                    fts_migrations_complete = False
            if current_version < 11:
                # v11: re-index FTS5 tables to cover tool_name + tool_calls and
                # switch from external-content to inline mode. Existing DBs have
                # old-schema FTS tables and triggers that IF NOT EXISTS won't
                # overwrite, so we drop them explicitly and let the post-migration
                # existence checks (below) recreate them from FTS_SQL /
                # FTS_TRIGRAM_SQL, then backfill every message row. Fixes #16751.
                if fts5_available:
                    self._drop_fts_triggers(cursor)
                    for _tbl in ("messages_fts", "messages_fts_trigram"):
                        try:
                            cursor.execute(f"DROP TABLE IF EXISTS {_tbl}")
                        except sqlite3.OperationalError as exc:
                            if not self._is_fts5_unavailable_error(exc):
                                raise
                            if self._is_trigram_unavailable_error(exc):
                                self._warn_trigram_unavailable(exc)
                            else:
                                self._warn_fts5_unavailable(exc)
                                fts5_available = False
                                fts_migrations_complete = False
                            break

                    if fts5_available:
                        # Recreate virtual tables + triggers with the new inline-mode
                        # schema that indexes content || tool_name || tool_calls.
                        # Handle base and trigram independently — a missing
                        # trigram tokenizer should not prevent base FTS backfill.
                        base_fts_ok = self._ensure_fts_schema(
                            cursor, "messages_fts", FTS_SQL
                        )
                        if base_fts_ok:
                            cursor.execute(
                                "INSERT INTO messages_fts(rowid, content) "
                                "SELECT id, "
                                "COALESCE(content, '') || ' ' || "
                                "COALESCE(tool_name, '') || ' ' || "
                                "COALESCE(tool_calls, '') "
                                "FROM messages"
                            )
                        trigram_ok = self._ensure_fts_schema(
                            cursor, "messages_fts_trigram", FTS_TRIGRAM_SQL
                        )
                        if trigram_ok:
                            cursor.execute(
                                "INSERT INTO messages_fts_trigram(rowid, content) "
                                "SELECT id, "
                                "COALESCE(content, '') || ' ' || "
                                "COALESCE(tool_name, '') || ' ' || "
                                "COALESCE(tool_calls, '') "
                                "FROM messages"
                            )
                        if not base_fts_ok:
                            fts_migrations_complete = False
                        # Track trigram availability for CJK LIKE fallback.
                        self._trigram_available = trigram_ok
                    else:
                        fts_migrations_complete = False
                else:
                    fts_migrations_complete = False
            if current_version < 12:
                # v12: messages.active flag for rewind/undo soft-deletion.
                # The declarative reconcile_columns() above adds the
                # column itself; this UPDATE is belt-and-suspenders to
                # ensure any rows that pre-existed the ADD COLUMN have
                # active=1 rather than NULL.
                try:
                    cursor.execute(
                        "UPDATE messages SET active = 1 WHERE active IS NULL"
                    )
                except sqlite3.OperationalError:
                    pass
            if current_version < 16:
                # v16: tag delegate subagent rows so pickers stay clean after
                # parent deletes that used to orphan them (parent_session_id → NULL).
                try:
                    cursor.execute(
                        "UPDATE sessions SET model_config = json_set("
                        "COALESCE(model_config, '{}'), '$._delegate_from', parent_session_id) "
                        f"WHERE parent_session_id IS NOT NULL "
                        "AND json_extract(COALESCE(model_config, '{}'), '$._delegate_from') IS NULL "
                        f"AND {_ephemeral_child_sql('sessions')}"
                    )
                    cursor.execute(
                        "UPDATE sessions SET model_config = json_set("
                        "COALESCE(model_config, '{}'), '$._delegate_from', '__orphaned__') "
                        "WHERE parent_session_id IS NULL "
                        "AND json_extract(COALESCE(model_config, '{}'), '$._delegate_from') IS NULL "
                        "AND json_extract(COALESCE(model_config, '{}'), '$._branched_from') IS NULL "
                        "AND title IS NULL "
                        "AND message_count <= 25 "
                        "AND EXISTS (SELECT 1 FROM messages m "
                        "            WHERE m.session_id = sessions.id AND m.role = 'tool') "
                        "AND NOT EXISTS (SELECT 1 FROM sessions ch "
                        "                WHERE ch.parent_session_id = sessions.id)"
                    )
                except sqlite3.OperationalError:
                    pass
            if current_version < SCHEMA_VERSION and fts_migrations_complete:
                if current_version in (17, 18) and SCHEMA_VERSION == 19:
                    self._migration_checkpoint("before_version_commit")
                cursor.execute(
                    "UPDATE schema_version SET version = ?",
                    (SCHEMA_VERSION,),
                )

        # Unique title index — always ensure it exists
        try:
            cursor.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_sessions_title_unique "
                "ON sessions(title) WHERE title IS NOT NULL"
            )
        except sqlite3.OperationalError:
            pass  # Index already exists

        if fts5_available:
            # FTS5 setup. Run the DDL even when the virtual table exists so
            # CREATE TRIGGER IF NOT EXISTS repairs trigger-only degradation from
            # an earlier no-FTS5 runtime.
            triggers_need_repair = self._fts_trigger_count(cursor) < len(_FTS_TRIGGERS)
            self._fts_enabled = self._ensure_fts_schema(cursor, "messages_fts", FTS_SQL)

            # Trigram FTS5 for CJK/substring search. This is optional relative
            # to the main FTS table; if it cannot be created, CJK search falls
            # back to LIKE.
            if self._fts_enabled:
                trigram_enabled = self._ensure_fts_schema(
                    cursor, "messages_fts_trigram", FTS_TRIGRAM_SQL
                )
                self._trigram_available = trigram_enabled
                if triggers_need_repair:
                    self._rebuild_fts_indexes(
                        cursor,
                        include_trigram=trigram_enabled,
                    )

        self._conn.commit()

    # =========================================================================
    # Session lifecycle
    # =========================================================================

    def _insert_session_row(
        self,
        session_id: str,
        source: str,
        model: str = None,
        model_config: Dict[str, Any] = None,
        system_prompt: str = None,
        user_id: str = None,
        session_key: str = None,
        chat_id: str = None,
        chat_type: str = None,
        thread_id: str = None,
        parent_session_id: str = None,
        cwd: str = None,
    ) -> None:
        """Insert a session row, enriching NULL metadata on conflict.

        The gateway's ``get_or_create_session`` creates a bare row (source +
        user_id) *before* the agent exists; the agent's later
        ``create_session`` then carries the real ``model`` / ``model_config`` /
        ``system_prompt``. A plain ``INSERT OR IGNORE`` silently dropped that
        enrichment, leaving gateway sessions with NULL model/billing metadata.
        The ``ON CONFLICT`` upsert backfills those fields via ``COALESCE`` —
        only filling columns that are still NULL, never overwriting values an
        earlier writer already set (so a later bare call with source="unknown"
        can't clobber a real source/model).

        ``chat_id``/``thread_id`` record the messaging origin (the chat/room and
        thread the session was started in) so that gateway ``/resume`` can prove
        a persisted, now-inactive row belongs to the caller's chat/thread before
        switching to it (IDOR scoping — without them the ``sessions`` table has
        no chat/thread to compare).
        """
        def _do(conn):
            conn.execute(
                """INSERT INTO sessions (
                   id, source, user_id, session_key, chat_id, chat_type, thread_id,
                   model, model_config, system_prompt, parent_session_id, cwd, started_at
                )
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(id) DO UPDATE SET
                       model = COALESCE(sessions.model, excluded.model),
                       model_config = COALESCE(sessions.model_config, excluded.model_config),
                       system_prompt = COALESCE(sessions.system_prompt, excluded.system_prompt),
                       session_key = COALESCE(sessions.session_key, excluded.session_key),
                       chat_id = COALESCE(sessions.chat_id, excluded.chat_id),
                       chat_type = COALESCE(sessions.chat_type, excluded.chat_type),
                       thread_id = COALESCE(sessions.thread_id, excluded.thread_id),
                       parent_session_id = COALESCE(sessions.parent_session_id, excluded.parent_session_id),
                       cwd = COALESCE(sessions.cwd, excluded.cwd)""",
                (
                    session_id,
                    source,
                    user_id,
                    session_key,
                    chat_id,
                    chat_type,
                    thread_id,
                    model,
                    json.dumps(model_config) if model_config else None,
                    system_prompt,
                    parent_session_id,
                    cwd,
                    time.time(),
                ),
            )
        self._execute_write(_do)

    def reserve_surface_operation(
        self, *, ingress: str, session_id: str, request_fingerprint: str
    ) -> str:
        """Persist a retryable logical turn identity before Core admission."""

        if not ingress or not session_id or not re.fullmatch(r"[0-9a-f]{64}", request_fingerprint):
            raise ValueError("invalid surface operation identity")
        now = time.time()

        def _do(conn):
            existing = conn.execute(
                "SELECT * FROM surface_pending_operations "
                "WHERE ingress=? AND session_id=? AND state='pending'",
                (ingress, session_id),
            ).fetchone()
            if existing is not None:
                if existing["request_fingerprint"] != request_fingerprint:
                    raise RuntimeError(
                        "a different surface operation is still pending receipt recovery"
                    )
                return str(existing["logical_operation_id"])
            operation_id = f"op-{uuid.uuid4().hex}"
            conn.execute(
                "INSERT INTO surface_pending_operations "
                "(logical_operation_id,ingress,session_id,request_fingerprint,state,"
                "execution_id,created_at,updated_at) VALUES (?,?,?,?,'pending',NULL,?,?)",
                (operation_id, ingress, session_id, request_fingerprint, now, now),
            )
            return operation_id

        return str(self._execute_write(_do))

    def get_pending_surface_operation(
        self, *, ingress: str, session_id: str
    ) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM surface_pending_operations "
                "WHERE ingress=? AND session_id=? AND state='pending'",
                (ingress, session_id),
            ).fetchone()
        return None if row is None else dict(row)

    def complete_surface_operation(
        self, logical_operation_id: str, *, execution_id: str
    ) -> None:
        if not logical_operation_id or not execution_id:
            raise ValueError("operation and execution identities are required")
        now = time.time()

        def _do(conn):
            conn.execute(
                "UPDATE surface_pending_operations SET state='completed',execution_id=?,"
                "updated_at=? WHERE logical_operation_id=? AND state='pending'",
                (execution_id, now, logical_operation_id),
            )

        self._execute_write(_do)

    def reserve_api_session_admission(
        self,
        *,
        session_id: str,
        idempotency_key: str,
        request_fingerprint: str,
        conversation_history: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """Freeze the first transcript snapshot for an idempotent API turn."""

        if (
            not session_id
            or not idempotency_key
            or not re.fullmatch(r"[0-9a-f]{64}", request_fingerprint)
        ):
            raise ValueError("invalid API session admission identity")
        history_json = json.dumps(
            conversation_history,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )

        def _do(conn):
            existing = conn.execute(
                "SELECT request_fingerprint,conversation_history "
                "FROM api_session_admissions WHERE session_id=? AND idempotency_key=?",
                (session_id, idempotency_key),
            ).fetchone()
            if existing is not None:
                if existing["request_fingerprint"] != request_fingerprint:
                    raise RuntimeError(
                        "Idempotency-Key was already used for a different session request"
                    )
                return json.loads(existing["conversation_history"])
            conn.execute(
                "INSERT INTO api_session_admissions "
                "(session_id,idempotency_key,request_fingerprint,conversation_history,created_at) "
                "VALUES (?,?,?,?,?)",
                (
                    session_id,
                    idempotency_key,
                    request_fingerprint,
                    history_json,
                    time.time(),
                ),
            )
            return json.loads(history_json)

        return list(self._execute_write(_do))

    def create_session(self, session_id: str, source: str, **kwargs) -> str:
        """Create a new session record. Returns the session_id."""
        self._insert_session_row(session_id, source, **kwargs)
        return session_id

    def record_gateway_session_peer(
        self,
        session_id: str,
        *,
        source: str,
        user_id: str = None,
        session_key: str = None,
        chat_id: str = None,
        chat_type: str = None,
        thread_id: str = None,
    ) -> None:
        """Persist the gateway routing peer for an existing session row."""
        if not session_id or not session_key:
            return

        def _do(conn):
            conn.execute(
                """UPDATE sessions
                   SET session_key = ?, source = ?, user_id = ?, chat_id = ?,
                       chat_type = ?, thread_id = ?
                   WHERE id = ?""",
                (
                    session_key,
                    source,
                    user_id,
                    chat_id,
                    chat_type,
                    thread_id,
                    session_id,
                ),
            )

        self._execute_write(_do)

    def find_latest_gateway_session_for_peer(
        self,
        *,
        source: str,
        user_id: Optional[str] = None,
        session_key: Optional[str] = None,
        chat_id: Optional[str] = None,
        chat_type: Optional[str] = None,
        thread_id: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Find the latest recoverable gateway session for a routing peer.

        ``sessions.json`` is the fast routing index, but it can be missing or
        pruned after process-level restart bugs.  New gateway sessions persist
        the deterministic ``session_key`` on the durable session row so the
        mapping can be rebuilt exactly.  Rows ended only by older gateway
        cleanup's ``agent_close`` bug are treated as recoverable; explicit
        conversation boundaries such as /new, /resume switches, and compression
        splits are not.
        """
        if not session_key:
            return None
        with self._lock:
            row = self._conn.execute(
                """
                SELECT * FROM sessions
                WHERE session_key = ?
                  AND source = ?
                  AND (ended_at IS NULL OR end_reason = 'agent_close')
                  AND (COALESCE(message_count, 0) > 0 OR EXISTS (
                      SELECT 1 FROM messages WHERE messages.session_id = sessions.id LIMIT 1
                  ))
                ORDER BY started_at DESC
                LIMIT 1
                """,
                (session_key, source),
            ).fetchone()
            if row is not None:
                return dict(row)

            # Conservative fallback for rows created by current code but with a
            # temporarily-missing exact key: still require the complete peer
            # tuple so we never cross chats/threads/users.
            if chat_id is None or chat_type is None:
                return None
            row = self._conn.execute(
                """
                SELECT * FROM sessions
                WHERE source = ?
                  AND COALESCE(user_id, '') = COALESCE(?, '')
                  AND COALESCE(chat_id, '') = COALESCE(?, '')
                  AND COALESCE(chat_type, '') = COALESCE(?, '')
                  AND COALESCE(thread_id, '') = COALESCE(?, '')
                  AND (ended_at IS NULL OR end_reason = 'agent_close')
                  AND (COALESCE(message_count, 0) > 0 OR EXISTS (
                      SELECT 1 FROM messages WHERE messages.session_id = sessions.id LIMIT 1
                  ))
                ORDER BY started_at DESC
                LIMIT 1
                """,
                (source, user_id, chat_id, chat_type, thread_id),
            ).fetchone()
        return dict(row) if row else None

    def end_session(self, session_id: str, end_reason: str) -> None:
        """Mark a session as ended.

        No-ops when the session is already ended. The first end_reason wins:
        compression-split sessions must keep their ``end_reason = 'compression'``
        record even if a later stale ``end_session()`` call (e.g. from a
        desynced CLI session_id after ``/resume`` or ``/branch``) targets them
        with a different reason. Use ``reopen_session()`` first if you
        intentionally need to re-end a closed session with a new reason.
        """
        def _do(conn):
            conn.execute(
                "UPDATE sessions SET ended_at = ?, end_reason = ? "
                "WHERE id = ? AND ended_at IS NULL",
                (time.time(), end_reason, session_id),
            )
        self._execute_write(_do)

    def reopen_session(self, session_id: str) -> None:
        """Clear ended_at/end_reason so a session can be resumed."""
        def _do(conn):
            self._terminal_guard_session_mutation(
                conn, session_id=session_id, operation="session_reopen"
            )
            conn.execute(
                "UPDATE sessions SET ended_at = NULL, end_reason = NULL WHERE id = ?",
                (session_id,),
            )
        self._execute_write(_do)

    def update_session_cwd(
        self, session_id: str, cwd: str, git_branch: str = None, git_repo_root: str = None
    ) -> None:
        """Persist the session working directory when a frontend knows it.

        ``git_branch`` records the git branch checked out in ``cwd`` at the time
        the session started/resumed. The sidebar groups main-checkout sessions
        by this so feature-branch work doesn't pile under a single "main" row
        (the main checkout's *current* branch is transient and would
        misattribute past sessions).

        ``git_repo_root`` records the git repo this cwd belongs to — the
        authoritative project key. Resolving it here, at the lowest level, means
        every surface reads the same membership instead of re-probing git in the
        GUI over a partial page. Each field is only written when non-empty so a
        probe failure never clobbers a previously-captured value.
        """
        if not session_id or not cwd:
            return

        branch = (git_branch or "").strip()
        repo_root = (git_repo_root or "").strip()

        sets = ["cwd = ?"]
        params: List[Any] = [cwd]
        if branch:
            sets.append("git_branch = ?")
            params.append(branch)
        if repo_root:
            sets.append("git_repo_root = ?")
            params.append(repo_root)
        params.append(session_id)

        def _do(conn):
            conn.execute(f"UPDATE sessions SET {', '.join(sets)} WHERE id = ?", params)

        self._execute_write(_do)

    def backfill_repo_roots(self, cwd_to_root: Dict[str, str]) -> None:
        """Persist resolved git repo roots for cwds that don't have one yet.

        Backfills history so projects light up for sessions created before the
        column existed, without clobbering an already-recorded root. Only
        non-empty roots are written (a non-git cwd stays NULL).
        """
        pairs = [(root, cwd) for cwd, root in cwd_to_root.items() if root and cwd]
        if not pairs:
            return

        def _do(conn):
            for root, cwd in pairs:
                conn.execute(
                    "UPDATE sessions SET git_repo_root = ? "
                    "WHERE cwd = ? AND COALESCE(git_repo_root, '') = ''",
                    (root, cwd),
                )

        self._execute_write(_do)

    def record_compression_failure_cooldown(
        self,
        session_id: str,
        cooldown_until: float,
        error: Optional[str] = None,
    ) -> None:
        """Persist the active compression-failure cooldown for a session."""
        if not session_id:
            return

        def _do(conn):
            conn.execute(
                "UPDATE sessions SET compression_failure_cooldown_until = ?, "
                "compression_failure_error = ? WHERE id = ?",
                (cooldown_until, error, session_id),
            )

        try:
            self._execute_write(_do)
        except sqlite3.Error as exc:
            logger.warning(
                "record_compression_failure_cooldown(%s) failed: %s",
                session_id, exc,
            )

    def get_compression_failure_cooldown(
        self,
        session_id: str,
    ) -> Optional[Dict[str, Any]]:
        """Return the active compression-failure cooldown for ``session_id``."""
        if not session_id:
            return None
        now = time.time()
        with self._lock:
            row = self._conn.execute(
                "SELECT compression_failure_cooldown_until, compression_failure_error "
                "FROM sessions WHERE id = ?",
                (session_id,),
            ).fetchone()
        if row is None:
            return None
        cooldown_until = (
            row["compression_failure_cooldown_until"]
            if isinstance(row, sqlite3.Row)
            else row[0]
        )
        if cooldown_until is None:
            return None
        cooldown_until = float(cooldown_until)
        if cooldown_until <= now:
            return None
        error = (
            row["compression_failure_error"]
            if isinstance(row, sqlite3.Row)
            else row[1]
        )
        return {
            "cooldown_until": cooldown_until,
            "remaining_seconds": cooldown_until - now,
            "error": error,
        }

    def clear_compression_failure_cooldown(self, session_id: str) -> None:
        """Clear any persisted compression-failure cooldown for a session."""
        if not session_id:
            return

        def _do(conn):
            conn.execute(
                "UPDATE sessions SET compression_failure_cooldown_until = NULL, "
                "compression_failure_error = NULL WHERE id = ?",
                (session_id,),
            )

        try:
            self._execute_write(_do)
        except sqlite3.Error as exc:
            logger.warning(
                "clear_compression_failure_cooldown(%s) failed: %s",
                session_id, exc,
            )

    def get_compression_fallback_streak(self, session_id: str) -> int:
        """Return the persisted deterministic-fallback streak."""
        if not session_id:
            return 0
        with self._lock:
            row = self._conn.execute(
                "SELECT compression_fallback_streak FROM sessions WHERE id = ?",
                (session_id,),
            ).fetchone()
        if row is None:
            return 0
        value = row["compression_fallback_streak"] if isinstance(row, sqlite3.Row) else row[0]
        try:
            return max(0, int(value or 0))
        except (TypeError, ValueError):
            return 0

    def set_compression_fallback_streak(self, session_id: str, streak: int) -> None:
        """Persist the deterministic-fallback streak for one session."""
        if not session_id:
            return
        normalized = max(0, int(streak))

        def _do(conn):
            conn.execute(
                "UPDATE sessions SET compression_fallback_streak = ? WHERE id = ?",
                (normalized, session_id),
            )

        self._execute_write(_do)
    # ──────────────────────────────────────────────────────────────────────
    # Compression locks
    # ──────────────────────────────────────────────────────────────────────
    # Atomic per-session locks that prevent two compression paths from
    # racing on the same session_id and producing orphan child sessions.
    #
    # The race: ``conversation_compression.py`` rotates ``agent.session_id``
    # as a side effect of a successful compression (end old session, create
    # new). That mutation is local to the AIAgent instance — but ``state.db``
    # is shared across all instances. Two AIAgents that share the same
    # ``session_id`` at the moment they both decide to compress (most
    # commonly the parent turn's agent + a background-review fork started
    # right after the turn ended) each end the parent and create their own
    # NEW session, parented to the same old id. The gateway SessionEntry
    # only catches one rotation; the other child silently accumulates
    # writes — Damien's "parent → two orphan children" repro shape.
    #
    # The lock is keyed by ``session_id`` and is held for the duration of
    # the compress() call plus the rotation. ``holder`` identifies the
    # current owner (pid:tid:nonce) for diagnostics; the lock is recovered
    # via ``expires_at`` if the holder process crashed without releasing.
    def refresh_compression_lock(
        self,
        session_id: str,
        holder: str,
        ttl_seconds: float = 300.0,
    ) -> bool:
        """Extend the compression lock lease if ``holder`` still owns it."""
        if not session_id or not holder:
            return False
        now = time.time()
        expires_at = now + ttl_seconds

        def _do(conn):
            cur = conn.execute(
                "UPDATE compression_locks SET expires_at = ? "
                "WHERE session_id = ? AND holder = ? AND expires_at >= ?",
                (expires_at, session_id, holder, now),
            )
            return cur.rowcount > 0

        try:
            return bool(self._execute_write(_do))
        except sqlite3.Error as exc:
            logger.warning(
                "refresh_compression_lock(%s) failed: %s",
                session_id, exc,
            )
            return False

    def try_acquire_compression_lock(
        self,
        session_id: str,
        holder: str,
        ttl_seconds: float = 300.0,
    ) -> bool:
        """Try to atomically acquire the compression lock for ``session_id``.

        Returns ``True`` on success (caller now owns the lock and must
        release via :meth:`release_compression_lock`).  Returns ``False``
        if another holder already owns a non-expired lock — the caller
        MUST NOT proceed with compression in that case (its rotation would
        race against the holder's, splitting the session lineage).

        Expired locks (``expires_at < now``) are reclaimed transparently:
        the stale row is deleted and the new holder acquires it. This
        prevents a crashed compressor from permanently blocking the
        session.

        Implementation: single-transaction DELETE-expired + INSERT-or-IGNORE,
        followed by a SELECT to confirm we got the row. SQLite serialises
        writes, so the whole sequence is atomic against other writers.
        """
        if not session_id:
            return False
        now = time.time()
        expires_at = now + ttl_seconds

        def _do(conn):
            # First: reclaim any expired lock for this session_id.
            conn.execute(
                "DELETE FROM compression_locks "
                "WHERE session_id = ? AND expires_at < ?",
                (session_id, now),
            )
            # Then: try to insert. INSERT OR IGNORE returns no rowcount
            # difference — verify ownership via SELECT.
            conn.execute(
                "INSERT OR IGNORE INTO compression_locks "
                "(session_id, holder, acquired_at, expires_at) "
                "VALUES (?, ?, ?, ?)",
                (session_id, holder, now, expires_at),
            )
            row = conn.execute(
                "SELECT holder FROM compression_locks WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            return row is not None and (
                row["holder"] if isinstance(row, sqlite3.Row) else row[0]
            ) == holder

        try:
            return bool(self._execute_write(_do))
        except sqlite3.Error as exc:
            logger.warning(
                "try_acquire_compression_lock(%s) failed: %s",
                session_id, exc,
            )
            # Fail open: returning False makes the caller skip compression,
            # which is the safe behaviour when the lock subsystem is broken.
            return False

    def release_compression_lock(self, session_id: str, holder: str) -> None:
        """Release the compression lock for ``session_id`` iff we own it.

        Idempotent: no-op when the lock has already expired and been
        reclaimed by a different holder, or when no lock exists. The
        ``holder`` check prevents a late-returning compressor from
        clobbering a fresh lock held by someone else.
        """
        if not session_id:
            return

        def _do(conn):
            conn.execute(
                "DELETE FROM compression_locks "
                "WHERE session_id = ? AND holder = ?",
                (session_id, holder),
            )

        try:
            self._execute_write(_do)
        except sqlite3.Error as exc:
            logger.warning(
                "release_compression_lock(%s) failed: %s",
                session_id, exc,
            )

    def get_compression_lock_holder(self, session_id: str) -> Optional[str]:
        """Return the current (non-expired) holder for ``session_id``, or None.

        Diagnostic helper — not used by the locking protocol itself.
        """
        if not session_id:
            return None
        now = time.time()
        row = self._conn.execute(
            "SELECT holder FROM compression_locks "
            "WHERE session_id = ? AND expires_at >= ?",
            (session_id, now),
        ).fetchone()
        if row is None:
            return None
        return row["holder"] if isinstance(row, sqlite3.Row) else row[0]

    def update_session_meta(
        self,
        session_id: str,
        model_config_json: str,
        model: Optional[str] = None,
    ) -> None:
        """Update model_config and optionally model for an existing session.

        Uses COALESCE so that passing model=None leaves the stored model
        column unchanged.  Routes through _execute_write for the standard
        BEGIN IMMEDIATE + jitter-retry + lock guarantee.
        """
        def _do(conn):
            conn.execute(
                "UPDATE sessions SET model_config = ?, model = COALESCE(?, model) WHERE id = ?",
                (model_config_json, model, session_id),
            )
        self._execute_write(_do)

    def update_system_prompt(self, session_id: str, system_prompt: str) -> None:
        """Store the full assembled system prompt snapshot."""
        def _do(conn):
            conn.execute(
                "UPDATE sessions SET system_prompt = ? WHERE id = ?",
                (system_prompt, session_id),
            )
        self._execute_write(_do)

    def update_session_model(self, session_id: str, model: str) -> None:
        """Update the model for a session after a mid-session switch.

        Unlike ``update_token_counts`` which uses ``COALESCE(model, ?)``
        (only filling in NULL), this unconditionally sets the model column
        so that the dashboard reflects the user's latest /model choice.
        """
        def _do(conn):
            conn.execute(
                "UPDATE sessions SET model = ? WHERE id = ?",
                (model, session_id),
            )
        self._execute_write(_do)

    def update_session_billing_route(
        self,
        session_id: str,
        *,
        provider: str,
        base_url: str,
        billing_mode: Optional[str] = None,
    ) -> None:
        """Unconditionally update the billing provider/base_url for a session.

        Unlike ``update_token_counts`` which uses ``COALESCE(billing_provider, ?)``
        (only filling in NULL), this unconditionally sets the billing fields so
        that the dashboard reflects the user's latest /model switch.

        Also nulls ``system_prompt`` so the cached snapshot (which embeds a
        stale ``Model:`` / ``Provider:`` header) is rebuilt — matching the
        behavior of ``update_session_model`` (see #48173, #48248).
        """
        def _do(conn):
            conn.execute(
                """UPDATE sessions SET
                   billing_provider = ?,
                   billing_base_url = ?,
                   billing_mode = COALESCE(?, billing_mode),
                   system_prompt = NULL
                   WHERE id = ?""",
                (provider, base_url, billing_mode, session_id),
            )
        self._execute_write(_do)

    def update_token_counts(
        self,
        session_id: str,
        input_tokens: int = 0,
        output_tokens: int = 0,
        model: str = None,
        cache_read_tokens: int = 0,
        cache_write_tokens: int = 0,
        reasoning_tokens: int = 0,
        estimated_cost_usd: Optional[float] = None,
        actual_cost_usd: Optional[float] = None,
        cost_status: Optional[str] = None,
        cost_source: Optional[str] = None,
        pricing_version: Optional[str] = None,
        billing_provider: Optional[str] = None,
        billing_base_url: Optional[str] = None,
        billing_mode: Optional[str] = None,
        api_call_count: int = 0,
        absolute: bool = False,
    ) -> None:
        """Update token counters and backfill model if not already set.

        When *absolute* is False (default), values are **incremented** — use
        this for per-API-call deltas (CLI path).

        When *absolute* is True, values are **set directly** — use this when
        the caller already holds cumulative totals (gateway path, where the
        cached agent accumulates across messages).
        """
        # Ensure the session row exists so the UPDATE doesn't silently affect
        # 0 rows.  Under concurrent load (cron + kanban + delegate_task) the
        # initial create_session() may have failed due to SQLite locking.
        # INSERT OR IGNORE is cheap and idempotent.
        self._insert_session_row(session_id, "unknown", model=model)
        if absolute:
            sql = """UPDATE sessions SET
                   input_tokens = ?,
                   output_tokens = ?,
                   cache_read_tokens = ?,
                   cache_write_tokens = ?,
                   reasoning_tokens = ?,
                   estimated_cost_usd = COALESCE(?, 0),
                   actual_cost_usd = CASE
                       WHEN ? IS NULL THEN actual_cost_usd
                       ELSE ?
                   END,
                   cost_status = COALESCE(?, cost_status),
                   cost_source = COALESCE(?, cost_source),
                   pricing_version = COALESCE(?, pricing_version),
                   billing_provider = COALESCE(billing_provider, ?),
                   billing_base_url = COALESCE(billing_base_url, ?),
                   billing_mode = COALESCE(billing_mode, ?),
                   model = COALESCE(model, ?),
                   api_call_count = ?
                   WHERE id = ?"""
        else:
            sql = """UPDATE sessions SET
                   input_tokens = input_tokens + ?,
                   output_tokens = output_tokens + ?,
                   cache_read_tokens = cache_read_tokens + ?,
                   cache_write_tokens = cache_write_tokens + ?,
                   reasoning_tokens = reasoning_tokens + ?,
                   estimated_cost_usd = COALESCE(estimated_cost_usd, 0) + COALESCE(?, 0),
                   actual_cost_usd = CASE
                       WHEN ? IS NULL THEN actual_cost_usd
                       ELSE COALESCE(actual_cost_usd, 0) + ?
                   END,
                   cost_status = COALESCE(?, cost_status),
                   cost_source = COALESCE(?, cost_source),
                   pricing_version = COALESCE(?, pricing_version),
                   billing_provider = COALESCE(billing_provider, ?),
                   billing_base_url = COALESCE(billing_base_url, ?),
                   billing_mode = COALESCE(billing_mode, ?),
                   model = COALESCE(model, ?),
                   api_call_count = COALESCE(api_call_count, 0) + ?
                   WHERE id = ?"""
        params = (
            input_tokens,
            output_tokens,
            cache_read_tokens,
            cache_write_tokens,
            reasoning_tokens,
            estimated_cost_usd,
            actual_cost_usd,
            actual_cost_usd,
            cost_status,
            cost_source,
            pricing_version,
            billing_provider,
            billing_base_url,
            billing_mode,
            model,
            api_call_count,
            session_id,
        )
        def _do(conn):
            conn.execute(sql, params)
        self._execute_write(_do)

    def ensure_session(
        self,
        session_id: str,
        source: str = "unknown",
        model: str = None,
        **kwargs,
    ) -> str:
        """Ensure a session row exists (INSERT OR IGNORE). Accepts optional kwargs."""
        self._insert_session_row(session_id, source, model=model, **kwargs)
        return session_id

    def prune_empty_ghost_sessions(self, sessions_dir: "Optional[Path]" = None) -> int:
        """Remove empty TUI ghost sessions (no messages, no title, >24hr old)."""
        cutoff = time.time() - 86400  # Only sessions older than 24 hours

        def _do(conn):
            rows = conn.execute("""
                SELECT id FROM sessions
                WHERE source = 'tui'
                  AND title IS NULL
                  AND ended_at IS NOT NULL
                  AND started_at < ?
                  AND NOT EXISTS (
                      SELECT 1 FROM messages WHERE messages.session_id = sessions.id
                  )
            """, (cutoff,)).fetchall()
            ids = [r[0] if isinstance(r, (tuple, list)) else r["id"] for r in rows]
            if ids:
                placeholders = ",".join("?" * len(ids))
                conn.execute(
                    f"DELETE FROM sessions WHERE id IN ({placeholders})", ids
                )
            return ids

        removed_ids = self._execute_write(_do) or []
        # Clean up any on-disk session files (belt-and-suspenders)
        if sessions_dir and removed_ids:
            for sid in removed_ids:
                self._remove_session_files(sessions_dir, sid)
        return len(removed_ids)

    def finalize_orphaned_compression_sessions(self) -> int:
        """Mark orphaned compression continuation sessions as ended.

        Targets child sessions that were never finalized: parent is ended
        with reason='compression', child has messages but no end_reason/ended_at
        and api_call_count=0.  Non-destructive: preserves all messages and sets
        end_reason='orphaned_compression'.  Fix for #20001.
        """
        cutoff = time.time() - 604800  # 7 days

        def _do(conn):
            now = time.time()
            result = conn.execute(
                """
                UPDATE sessions
                SET ended_at = ?,
                    end_reason = 'orphaned_compression'
                WHERE api_call_count = 0
                  AND end_reason IS NULL
                  AND ended_at IS NULL
                  AND started_at < ?
                  AND parent_session_id IS NOT NULL
                  AND EXISTS (
                      SELECT 1 FROM sessions p
                      WHERE p.id = sessions.parent_session_id
                        AND p.end_reason = 'compression'
                        AND p.ended_at IS NOT NULL
                  )
                  AND EXISTS (
                      SELECT 1 FROM messages m
                      WHERE m.session_id = sessions.id
                  )
                """,
                (now, cutoff),
            )
            return result.rowcount

        return self._execute_write(_do) or 0

    def get_session(self, session_id: str) -> Optional[Dict[str, Any]]:
        """Get a session by ID."""
        with self._lock:
            cursor = self._conn.execute(
                "SELECT * FROM sessions WHERE id = ?", (session_id,)
            )
            row = cursor.fetchone()
        return dict(row) if row else None

    def resolve_session_id(self, session_id_or_prefix: str) -> Optional[str]:
        """Resolve an exact or uniquely prefixed session ID to the full ID.

        Returns the exact ID when it exists. Otherwise treats the input as a
        prefix and returns the single matching session ID if the prefix is
        unambiguous. Returns None for no matches or ambiguous prefixes.
        """
        exact = self.get_session(session_id_or_prefix)
        if exact:
            return exact["id"]

        escaped = (
            session_id_or_prefix
            .replace("\\", "\\\\")
            .replace("%", "\\%")
            .replace("_", "\\_")
        )
        with self._lock:
            cursor = self._conn.execute(
                "SELECT id FROM sessions WHERE id LIKE ? ESCAPE '\\' ORDER BY started_at DESC LIMIT 2",
                (f"{escaped}%",),
            )
            matches = [row["id"] for row in cursor.fetchall()]
        if len(matches) == 1:
            return matches[0]
        return None

    # Maximum length for session titles
    MAX_TITLE_LENGTH = 100

    @staticmethod
    def sanitize_title(title: Optional[str]) -> Optional[str]:
        """Validate and sanitize a session title.

        - Strips leading/trailing whitespace
        - Removes ASCII control characters (0x00-0x1F, 0x7F) and problematic
          Unicode control chars (zero-width, RTL/LTR overrides, etc.)
        - Collapses internal whitespace runs to single spaces
        - Normalizes empty/whitespace-only strings to None
        - Enforces MAX_TITLE_LENGTH

        Returns the cleaned title string or None.
        Raises ValueError if the title exceeds MAX_TITLE_LENGTH after cleaning.
        """
        if not title:
            return None

        # Remove ASCII control characters (0x00-0x1F, 0x7F) but keep
        # whitespace chars (\t=0x09, \n=0x0A, \r=0x0D) so they can be
        # normalized to spaces by the whitespace collapsing step below
        cleaned = re.sub(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]', '', title)

        # Remove problematic Unicode control characters:
        # - Zero-width chars (U+200B-U+200F, U+FEFF)
        # - Directional overrides (U+202A-U+202E, U+2066-U+2069)
        # - Object replacement (U+FFFC), interlinear annotation (U+FFF9-U+FFFB)
        cleaned = re.sub(
            r'[\u200b-\u200f\u2028-\u202e\u2060-\u2069\ufeff\ufffc\ufff9-\ufffb]',
            '', cleaned,
        )

        # Collapse internal whitespace runs and strip
        cleaned = re.sub(r'\s+', ' ', cleaned).strip()

        if not cleaned:
            return None

        if len(cleaned) > SessionDB.MAX_TITLE_LENGTH:
            raise ValueError(
                f"Title too long ({len(cleaned)} chars, max {SessionDB.MAX_TITLE_LENGTH})"
            )

        return cleaned

    def _is_compression_ancestor(
        self, conn, *, ancestor_id: str, descendant_id: str
    ) -> bool:
        """Return True if *ancestor_id* is a compression predecessor of
        *descendant_id* (walking parent links up the continuation chain).

        The continuation edge is the canonical one shared with
        :func:`_ephemeral_child_sql` / :meth:`set_session_archived`
        (``_COMPRESSION_CHILD_SQL``): a parent → child edge counts only when the
        parent ended with ``end_reason = 'compression'`` and the child started
        at or after the parent's ``ended_at``, which distinguishes continuations
        from delegate subagents / branch children that also carry a
        ``parent_session_id``. Expressed as a single recursive CTE rather than a
        per-hop Python walk so the edge definition lives in exactly one place.
        """
        if not ancestor_id or not descendant_id or ancestor_id == descendant_id:
            return False
        # Walk parent links up from the descendant, following only compression
        # continuation edges, and check whether ancestor_id is reached.
        edge = _COMPRESSION_CHILD_SQL.format(a="child")
        row = conn.execute(
            f"""
            WITH RECURSIVE ancestors(id) AS (
                SELECT ?
                UNION
                SELECT parent.id
                FROM ancestors a
                JOIN sessions child ON child.id = a.id
                JOIN sessions parent ON parent.id = child.parent_session_id
                WHERE {edge}
            )
            SELECT 1 FROM ancestors WHERE id = ? AND id != ? LIMIT 1
            """,
            (descendant_id, ancestor_id, descendant_id),
        ).fetchone()
        return row is not None

    def set_session_title(self, session_id: str, title: str) -> bool:
        """Set or update a session's title.

        Returns True if session was found and title was set.
        Raises ValueError if title is already in use by another session,
        or if the title fails validation (too long, invalid characters).
        Empty/whitespace-only strings are normalized to None (clearing the title).
        """
        title = self.sanitize_title(title)
        def _do(conn):
            if title:
                # Check uniqueness (allow the same session to keep its own title)
                cursor = conn.execute(
                    "SELECT id FROM sessions WHERE title = ? AND id != ?",
                    (title, session_id),
                )
                conflict = cursor.fetchone()
                if conflict:
                    conflict_id = conflict["id"]
                    # A compression continuation is the live, projected-forward
                    # head of its conversation; its compressed predecessors are
                    # ended and hidden from the session list (list_sessions_rich
                    # projects roots → tip). When the title that "conflicts" is
                    # held by such a hidden ancestor, the user has no way to free
                    # it — renaming the visible tip back to the base name would
                    # dead-end with "already in use by <session they can't see>".
                    # Treat this as a transfer: move the title off the ancestor
                    # onto the continuation. Uniqueness is preserved (still only
                    # one session carries the exact title) and the parent-link
                    # lineage is untouched.
                    if self._is_compression_ancestor(
                        conn, ancestor_id=conflict_id, descendant_id=session_id
                    ):
                        conn.execute(
                            "UPDATE sessions SET title = NULL WHERE id = ?",
                            (conflict_id,),
                        )
                    else:
                        raise ValueError(
                            f"Title '{title}' is already in use by session {conflict_id}"
                        )
            cursor = conn.execute(
                "UPDATE sessions SET title = ? WHERE id = ?",
                (title, session_id),
            )
            return cursor.rowcount
        rowcount = self._execute_write(_do)
        return rowcount > 0

    def get_session_title(self, session_id: str) -> Optional[str]:
        """Get the title for a session, or None."""
        with self._lock:
            cursor = self._conn.execute(
                "SELECT title FROM sessions WHERE id = ?", (session_id,)
            )
            row = cursor.fetchone()
        return row["title"] if row else None

    def set_session_archived(self, session_id: str, archived: bool) -> bool:
        """Archive or unarchive a session.

        Archived sessions are hidden from the default session list but keep all
        their messages — this is a soft hide, not a delete. For compression
        chains, archive the whole logical conversation. Desktop lists compression
        roots projected forward to their latest continuation; updating only the
        displayed tip lets the still-unarchived root resurrect it on refresh.
        Returns True when at least one row was updated.
        """
        def _do(conn):
            self._terminal_guard_session_mutation(
                conn, session_id=session_id, operation="session_archive"
            )
            cursor = conn.execute(
                """
                WITH RECURSIVE
                  ancestors(id) AS (
                    SELECT ?
                    UNION
                    SELECT parent.id
                    FROM ancestors a
                    JOIN sessions child ON child.id = a.id
                    JOIN sessions parent ON parent.id = child.parent_session_id
                    WHERE parent.end_reason = 'compression'
                  ),
                  descendants(id) AS (
                    SELECT ?
                    UNION
                    SELECT child.id
                    FROM descendants d
                    JOIN sessions parent ON parent.id = d.id
                    JOIN sessions child ON child.parent_session_id = parent.id
                    WHERE parent.end_reason = 'compression'
                  ),
                  lineage(id) AS (
                    SELECT id FROM ancestors
                    UNION
                    SELECT id FROM descendants
                  )
                UPDATE sessions
                SET archived = ?
                WHERE id IN (SELECT id FROM lineage)
                """,
                (session_id, session_id, 1 if archived else 0),
            )
            rowcount = cursor.rowcount
            if rowcount is None or rowcount < 0:
                rowcount = conn.execute("SELECT changes()").fetchone()[0]
            return rowcount
        rowcount = self._execute_write(_do)
        return rowcount > 0

    def get_session_by_title(self, title: str) -> Optional[Dict[str, Any]]:
        """Look up a session by exact title. Returns session dict or None."""
        with self._lock:
            cursor = self._conn.execute(
                "SELECT * FROM sessions WHERE title = ?", (title,)
            )
            row = cursor.fetchone()
        return dict(row) if row else None

    def resolve_session_by_title(self, title: str) -> Optional[str]:
        """Resolve a title to a session ID, preferring the latest in a lineage.

        If the exact title exists, returns that session's ID.
        If not, searches for "title #N" variants and returns the latest one.
        If the exact title exists AND numbered variants exist, returns the
        latest numbered variant (the most recent continuation).
        """
        # First try exact match
        exact = self.get_session_by_title(title)

        # Also search for numbered variants: "title #2", "title #3", etc.
        # Escape SQL LIKE wildcards (%, _) in the title to prevent false matches
        escaped = title.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        with self._lock:
            cursor = self._conn.execute(
                "SELECT id, title, started_at FROM sessions "
                "WHERE title LIKE ? ESCAPE '\\' ORDER BY started_at DESC",
                (f"{escaped} #%",),
            )
            numbered = cursor.fetchall()

        if numbered:
            # Return the most recent numbered variant
            return numbered[0]["id"]
        elif exact:
            return exact["id"]
        return None

    def get_next_title_in_lineage(self, base_title: str) -> str:
        """Generate the next title in a lineage (e.g., "my session" → "my session #2").

        Strips any existing " #N" suffix to find the base name, then finds
        the highest existing number and increments.
        """
        # Strip existing #N suffix to find the true base
        match = re.match(r'^(.*?) #(\d+)$', base_title)
        if match:
            base = match.group(1)
        else:
            base = base_title

        # Find all existing numbered variants
        # Escape SQL LIKE wildcards (%, _) in the base to prevent false matches
        escaped = base.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        with self._lock:
            cursor = self._conn.execute(
                "SELECT title FROM sessions WHERE title = ? OR title LIKE ? ESCAPE '\\'",
                (base, f"{escaped} #%"),
            )
            existing = [row["title"] for row in cursor.fetchall()]

        if not existing:
            return base  # No conflict, use the base name as-is

        # Find the highest number
        max_num = 1  # The unnumbered original counts as #1
        for t in existing:
            m = re.match(r'^.* #(\d+)$', t)
            if m:
                max_num = max(max_num, int(m.group(1)))

        return f"{base} #{max_num + 1}"

    def get_compression_tip(self, session_id: str) -> Optional[str]:
        """Walk the compression-continuation chain forward and return the tip.

        A compression continuation is a child of a session whose
        ``end_reason = 'compression'``.  Older builds tried to distinguish
        continuations from branches/subagents by requiring
        ``child.started_at >= parent.ended_at``.  That ordering is too brittle:
        gateway + compression races can insert the real continuation row before
        the parent row's ``ended_at`` is written, while a stale websocket later
        creates/reuses a sibling that *does* satisfy the timestamp test.  The
        visible symptom is brutal: desktop resume follows the stale sibling and
        the user's latest messages look "lost" even though they are persisted in
        the real continuation chain.

        Instead, only follow children of compression-ended parents, exclude
        explicit branch/delegate/tool children, and prefer children that are
        themselves continuing the compression chain (``end_reason='compression'``)
        or still live over stale closed siblings such as ``ws_orphan_reap``.
        Returns the latest continuation tip, or the input id when no
        continuation exists.
        """
        current = session_id
        seen = {current} if current else set()
        # Bound the walk defensively — compression chains this deep are
        # pathological and shouldn't happen in practice. 100 = plenty.
        for _ in range(100):
            with self._lock:
                cursor = self._conn.execute(
                    """
                    SELECT child.id
                    FROM sessions parent
                    JOIN sessions child ON child.parent_session_id = parent.id
                    WHERE parent.id = ?
                      AND parent.end_reason = 'compression'
                      AND json_extract(COALESCE(child.model_config, '{}'), '$._branched_from') IS NULL
                      AND json_extract(COALESCE(child.model_config, '{}'), '$._delegate_from') IS NULL
                      AND COALESCE(child.source, '') != 'tool'
                    ORDER BY
                      CASE
                        WHEN child.end_reason = 'compression' THEN 0
                        WHEN child.ended_at IS NULL THEN 1
                        ELSE 2
                      END,
                      COALESCE(
                        (SELECT MAX(m.timestamp) FROM messages m WHERE m.session_id = child.id),
                        child.started_at
                      ) DESC,
                      child.started_at DESC,
                      child.id DESC
                    LIMIT 1
                    """,
                    (current,),
                )
                row = cursor.fetchone()
            if row is None:
                return current
            child_id = row["id"]
            if not child_id or child_id in seen:
                return current
            seen.add(child_id)
            current = child_id
        return current

    def distinct_session_cwds(self, include_archived: bool = False) -> List[Dict[str, Any]]:
        """Distinct non-empty session cwds with usage stats, for repo discovery.

        Aggregates across ALL session history (not a single page), so the desktop
        can surface every git repo the user has worked in — not just the repos
        that happen to be in the currently-loaded recents. Children/branches
        count: a worktree session is still a real workspace signal.
        """
        where = "cwd IS NOT NULL AND TRIM(cwd) != ''"
        if not include_archived:
            where += " AND archived = 0"
        with self._lock:
            rows = self._conn.execute(
                "SELECT cwd AS cwd, COUNT(*) AS sessions, "
                "MAX(COALESCE(ended_at, started_at, 0)) AS last_active "
                f"FROM sessions WHERE {where} GROUP BY cwd"
            ).fetchall()
        return [
            {
                "cwd": r["cwd"],
                "sessions": int(r["sessions"] or 0),
                "last_active": float(r["last_active"] or 0),
            }
            for r in rows
        ]

    def list_sessions_rich(
        self,
        source: str = None,
        exclude_sources: List[str] = None,
        cwd_prefix: str = None,
        limit: int = 20,
        offset: int = 0,
        include_children: bool = False,
        min_message_count: int = 0,
        project_compression_tips: bool = True,
        order_by_last_active: bool = False,
        include_archived: bool = False,
        archived_only: bool = False,
        id_query: str = None,
        search_query: str = None,
    ) -> List[Dict[str, Any]]:
        """List sessions with preview (first user message) and last active timestamp.

        Returns dicts with keys: id, source, model, title, started_at, ended_at,
        message_count, preview (first 60 chars of first user message),
        last_active (timestamp of last message).

        Uses a single query with correlated subqueries instead of N+2 queries.

        By default, child sessions (subagent runs, compression continuations)
        are excluded.  Pass ``include_children=True`` to include them.

        With ``project_compression_tips=True`` (default), sessions that are
        roots of compression chains are projected forward to their latest
        continuation — one logical conversation = one list entry, showing the
        live continuation's id/message_count/title/last_active. This prevents
        compressed continuations from being invisible to users while keeping
        delegate subagents and branches hidden. Pass ``False`` to return the
        raw root rows (useful for admin/debug UIs).

        Pass ``order_by_last_active=True`` to sort by most-recent activity
        instead of original conversation start time. For compression chains,
        the "most-recent activity" is taken from the live tip (not the root),
        so an old conversation that was compressed and continued recently
        surfaces in the correct slot. Ordering is computed at SQL level via
        a recursive CTE that walks compression-continuation edges, so LIMIT
        and OFFSET still apply efficiently.

        ``search_query`` matches case-insensitive substrings against each
        surfaced row's title and id (and, like ``id_query``, every title/id in
        its forward compression chain). A punctuation-stripped variant is also
        matched so e.g. ``an94`` finds ``AN-94``. Only honored in the
        ``order_by_last_active`` path.
        """
        where_clauses = []
        params = []

        if not include_children:
            # Show root sessions and branch sessions, while still hiding
            # sub-agent runs and compression continuations (which also carry a
            # parent_session_id but were spawned while the parent was still
            # live — i.e., started_at < parent.ended_at).
            #
            # Branch sessions are identified two ways, OR'd for robustness:
            #   1. A stable ``_branched_from`` marker in model_config, written
            #      by /branch at creation time. This survives the parent being
            #      reopened and re-ended with a different end_reason (e.g.
            #      tui_shutdown overwriting 'branched'), which otherwise hides
            #      the branch — see issue #20856.
            #   2. The legacy heuristic (parent ended with 'branched' before the
            #      child started), covering branch sessions created before the
            #      marker existed.
            where_clauses.append(_LISTABLE_CHILD_SQL)
            where_clauses.append(f"{_delegate_from_json('s.model_config')} IS NULL")

        if source:
            where_clauses.append("s.source = ?")
            params.append(source)
        if exclude_sources:
            placeholders = ",".join("?" for _ in exclude_sources)
            where_clauses.append(f"s.source NOT IN ({placeholders})")
            params.extend(exclude_sources)
        if cwd_prefix:
            clause, clause_params = _cwd_prefix_clause(cwd_prefix)
            where_clauses.append(clause)
            params.extend(clause_params)
        if min_message_count > 0:
            where_clauses.append("s.message_count >= ?")
            params.append(min_message_count)
        if archived_only:
            where_clauses.append("s.archived = 1")
        elif not include_archived:
            where_clauses.append("s.archived = 0")

        where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""

        # Optional session-id filter, pushed into SQL so callers (Desktop
        # session-id search) don't have to fetch every row and filter in
        # Python. ``id_query`` is matched as a case-insensitive substring
        # against each surfaced row's id AND every id in its forward
        # compression chain — so searching a compression *root* id or a *tip*
        # id both resolve to the same projected conversation. Only used in the
        # order_by_last_active path (which builds the chain CTE); other callers
        # pass id_query=None.
        id_needle = (id_query or "").strip().lower()
        search_needle = (search_query or "").strip().lower()
        if order_by_last_active:
            # Compute effective_last_active by walking each surfaced session's
            # compression-continuation chain forward in SQL and taking the MAX
            # timestamp across the chain. This lets us ORDER BY + LIMIT at SQL
            # level instead of fetching every row and sorting in Python, while
            # still surfacing old compression roots whose live tip is fresh.
            #
            # The CTE seeds from rows the outer WHERE admits (roots + branch
            # children), then recursively joins forward through robust
            # compression-continuation edges. Do NOT require
            # child.started_at >= parent.ended_at here: real desktop/gateway
            # races can insert the continuation row before the parent's
            # ended_at is written, while stale websocket siblings may satisfy
            # the timestamp test and hijack resume/list projection.
            outer_where = where_sql
            id_params: List[Any] = []
            filter_clauses: List[str] = []

            def _like_pattern(needle: str) -> str:
                escaped = (
                    needle.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                )
                return f"%{escaped}%"

            if id_needle:
                # Admit a surfaced row if its own id or any id in its forward
                # compression chain matches the needle. LIKE with a leading
                # wildcard can't use an index, but the chain membership and
                # the small result set keep this bounded — far cheaper than
                # fetching every session and scanning in Python.
                filter_clauses.append(
                    "EXISTS (SELECT 1 FROM chain cq"
                    "        WHERE cq.root_id = s.id"
                    "          AND LOWER(cq.cur_id) LIKE ? ESCAPE '\\')"
                )
                id_params.append(_like_pattern(id_needle))
            if search_needle:
                # Same chain-membership trick as id_query, but matching either
                # the title or the id of any session in the chain. The compact
                # (punctuation-stripped) variant lets `an94` match `AN-94`.
                compact_needle = re.sub(r"[\W_]+", "", search_needle)
                compact_sql = (
                    "REPLACE(REPLACE(REPLACE(REPLACE(LOWER(COALESCE({0}, '')),"
                    " '-', ''), '_', ''), '.', ''), ' ', '')"
                )
                search_clause = (
                    "EXISTS (SELECT 1 FROM chain cq"
                    " JOIN sessions cs ON cs.id = cq.cur_id"
                    " WHERE cq.root_id = s.id"
                    " AND (LOWER(COALESCE(cs.title, '')) LIKE ? ESCAPE '\\'"
                    " OR LOWER(cq.cur_id) LIKE ? ESCAPE '\\'"
                )
                id_params.extend([_like_pattern(search_needle)] * 2)
                if compact_needle:
                    search_clause += (
                        f" OR {compact_sql.format('cs.title')} LIKE ? ESCAPE '\\'"
                    )
                    id_params.append(_like_pattern(compact_needle))
                filter_clauses.append(search_clause + "))")
            if filter_clauses:
                combined = " AND ".join(filter_clauses)
                outer_where = (
                    f"{where_sql} AND {combined}" if where_sql else f"WHERE {combined}"
                )
            query = f"""
                WITH RECURSIVE chain(root_id, cur_id) AS (
                    SELECT s.id, s.id FROM sessions s {where_sql}
                    UNION ALL
                    SELECT c.root_id, child.id
                    FROM chain c
                    JOIN sessions parent ON parent.id = c.cur_id
                    JOIN sessions child ON child.parent_session_id = c.cur_id
                    WHERE parent.end_reason = 'compression'
                      AND json_extract(COALESCE(child.model_config, '{{}}'), '$._branched_from') IS NULL
                      AND json_extract(COALESCE(child.model_config, '{{}}'), '$._delegate_from') IS NULL
                      AND COALESCE(child.source, '') != 'tool'
                ),
                chain_max AS (
                    SELECT
                        root_id,
                        MAX(COALESCE(
                            (SELECT MAX(m.timestamp) FROM messages m WHERE m.session_id = cur_id),
                            (SELECT started_at FROM sessions ss WHERE ss.id = cur_id)
                        )) AS effective_last_active
                    FROM chain
                    GROUP BY root_id
                )
                SELECT s.*,
                    COALESCE(
                        (SELECT SUBSTR(REPLACE(REPLACE(m.content, X'0A', ' '), X'0D', ' '), 1, 63)
                         FROM messages m
                         WHERE m.session_id = s.id AND m.role = 'user' AND m.content IS NOT NULL
                         ORDER BY m.timestamp, m.id LIMIT 1),
                        ''
                    ) AS _preview_raw,
                    COALESCE(
                        (SELECT MAX(m2.timestamp) FROM messages m2 WHERE m2.session_id = s.id),
                        s.started_at
                    ) AS last_active,
                    COALESCE(cm.effective_last_active, s.started_at) AS _effective_last_active
                FROM sessions s
                LEFT JOIN chain_max cm ON cm.root_id = s.id
                {outer_where}
                ORDER BY _effective_last_active DESC, s.started_at DESC, s.id DESC
                LIMIT ? OFFSET ?
            """
            # WHERE params apply twice (CTE seed + outer select); the id filter
            # only applies to the outer select.
            params = params + params + id_params + [limit, offset]
        else:
            query = f"""
                SELECT s.*,
                    COALESCE(
                        (SELECT SUBSTR(REPLACE(REPLACE(m.content, X'0A', ' '), X'0D', ' '), 1, 63)
                         FROM messages m
                         WHERE m.session_id = s.id AND m.role = 'user' AND m.content IS NOT NULL
                         ORDER BY m.timestamp, m.id LIMIT 1),
                        ''
                    ) AS _preview_raw,
                    COALESCE(
                        (SELECT MAX(m2.timestamp) FROM messages m2 WHERE m2.session_id = s.id),
                        s.started_at
                    ) AS last_active
                FROM sessions s
                {where_sql}
                ORDER BY s.started_at DESC
                LIMIT ? OFFSET ?
            """
            params.extend([limit, offset])
        with self._lock:
            cursor = self._conn.execute(query, params)
            rows = cursor.fetchall()
        sessions = []
        for row in rows:
            s = dict(row)
            # Build the preview from the raw substring
            raw = s.pop("_preview_raw", "").strip()
            if raw:
                text = raw[:60]
                s["preview"] = text + ("..." if len(raw) > 60 else "")
            else:
                s["preview"] = ""
            # Drop the internal ordering column so callers see a clean dict.
            s.pop("_effective_last_active", None)
            sessions.append(s)

        # Project compression roots forward to their tips. Each row whose
        # end_reason is 'compression' has a continuation child; replace the
        # surfaced fields (id, message_count, title, last_active, ended_at,
        # end_reason, preview) with the tip's values so the list entry acts
        # as the live conversation. Keep the root's started_at to preserve
        # chronological ordering by original conversation start.
        if project_compression_tips and not include_children:
            projected = []
            for s in sessions:
                if s.get("end_reason") != "compression":
                    projected.append(s)
                    continue
                tip_id = self.get_compression_tip(s["id"])
                if tip_id == s["id"]:
                    projected.append(s)
                    continue
                tip_row = self._get_session_rich_row(tip_id)
                if not tip_row:
                    projected.append(s)
                    continue
                # Preserve the root's started_at for stable sort order, but
                # surface the tip's identity and activity data.
                merged = dict(s)
                for key in (
                    "id", "ended_at", "end_reason", "message_count",
                    "tool_call_count", "title", "last_active", "preview",
                    "model", "system_prompt", "cwd", "git_branch", "git_repo_root",
                ):
                    if key in tip_row:
                        merged[key] = tip_row[key]
                merged["_lineage_root_id"] = s["id"]
                projected.append(merged)
            sessions = projected

        return sessions

    def list_cron_job_runs(
        self,
        job_id: str,
        limit: int = 20,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """List the run sessions produced by a single cron job, newest first.

        Cron runs are flat, independent sessions whose id is
        ``cron_{job_id}_{timestamp}`` (see ``cron/scheduler.run_job``). They are
        never compression roots and never branch, so this deliberately skips the
        ``list_sessions_rich`` recursive compression-chain CTE / leading-wildcard
        ``id_query`` path — that path seeds from *every* ``source='cron'`` row in
        the DB and only filters to one job's runs after the scan, so it scales
        with the whole cron pile (a heavy history makes the desktop run-history
        endpoint time out before it eventually populates).

        Instead this binds to one job with a ``[prefix, prefix_hi)`` range over
        the id (an index range scan, not a ``%...%`` substring), filters
        ``source='cron'``, and orders by ``started_at DESC``. Work scales with
        the requested window, not the total cron history.

        Returns the same enriched row shape as ``list_sessions_rich`` (adds
        ``preview`` + ``last_active``) so callers can reuse it.
        """
        prefix = f"cron_{job_id}_"
        # Half-open upper bound for an index range scan: increment the final
        # byte of the prefix so the range covers exactly the ids that start
        # with ``prefix`` and nothing else. ``prefix`` always ends in '_', but
        # compute it generically rather than hardcoding the successor char.
        prefix_hi = prefix[:-1] + chr(ord(prefix[-1]) + 1)

        query = """
            SELECT s.*,
                COALESCE(
                    (SELECT SUBSTR(REPLACE(REPLACE(m.content, X'0A', ' '), X'0D', ' '), 1, 63)
                     FROM messages m
                     WHERE m.session_id = s.id AND m.role = 'user' AND m.content IS NOT NULL
                     ORDER BY m.timestamp, m.id LIMIT 1),
                    ''
                ) AS _preview_raw,
                COALESCE(
                    (SELECT MAX(m2.timestamp) FROM messages m2 WHERE m2.session_id = s.id),
                    s.started_at
                ) AS last_active
            FROM sessions s
            WHERE s.source = 'cron' AND s.id >= ? AND s.id < ?
            ORDER BY s.started_at DESC, s.id DESC
            LIMIT ? OFFSET ?
        """
        with self._lock:
            cursor = self._conn.execute(query, (prefix, prefix_hi, limit, offset))
            rows = cursor.fetchall()

        runs: List[Dict[str, Any]] = []
        for row in rows:
            s = dict(row)
            raw = s.pop("_preview_raw", "").strip()
            if raw:
                text = raw[:60]
                s["preview"] = text + ("..." if len(raw) > 60 else "")
            else:
                s["preview"] = ""
            runs.append(s)
        return runs

    def _get_session_rich_row(self, session_id: str) -> Optional[Dict[str, Any]]:
        """Fetch a single session with the same enriched columns as
        ``list_sessions_rich`` (preview + last_active). Returns None if the
        session doesn't exist.
        """
        query = """
            SELECT s.*,
                COALESCE(
                    (SELECT SUBSTR(REPLACE(REPLACE(m.content, X'0A', ' '), X'0D', ' '), 1, 63)
                     FROM messages m
                     WHERE m.session_id = s.id AND m.role = 'user' AND m.content IS NOT NULL
                     ORDER BY m.timestamp, m.id LIMIT 1),
                    ''
                ) AS _preview_raw,
                COALESCE(
                    (SELECT MAX(m2.timestamp) FROM messages m2 WHERE m2.session_id = s.id),
                    s.started_at
                ) AS last_active
            FROM sessions s
            WHERE s.id = ?
        """
        with self._lock:
            cursor = self._conn.execute(query, (session_id,))
            row = cursor.fetchone()
        if not row:
            return None
        s = dict(row)
        raw = s.pop("_preview_raw", "").strip()
        if raw:
            text = raw[:60]
            s["preview"] = text + ("..." if len(raw) > 60 else "")
        else:
            s["preview"] = ""
        return s

    # =========================================================================
    # Message storage
    # =========================================================================

    # Sentinel prefix used to distinguish JSON-encoded structured content
    # (multimodal messages: lists of parts like text + image_url) from plain
    # string content. The NUL byte is not legal in normal text, so this
    # cannot collide with real user content.
    _CONTENT_JSON_PREFIX = "\x00json:"

    @classmethod
    def _encode_content(cls, content: Any) -> Any:
        """Serialize structured (list/dict) message content for sqlite.

        sqlite3 can only bind ``str``, ``bytes``, ``int``, ``float``, and ``None``
        to query parameters. Multimodal messages have ``content`` as a list of
        parts (``[{"type": "text", ...}, {"type": "image_url", ...}]``), which
        raises ``ProgrammingError: Error binding parameter N: type 'list' is
        not supported`` when bound directly.

        Returns the value unchanged when it's already a safe scalar, or a
        sentinel-prefixed JSON string for lists/dicts. Paired with
        :meth:`_decode_content` on read.
        """
        if content is None or isinstance(content, (str, bytes, int, float)):
            return content
        try:
            return cls._CONTENT_JSON_PREFIX + json.dumps(content)
        except (TypeError, ValueError):
            # Last-resort fallback: stringify so persistence never fails.
            return str(content)

    @classmethod
    def _decode_content(cls, content: Any) -> Any:
        """Reverse :meth:`_encode_content`; returns scalars unchanged."""
        if isinstance(content, str) and content.startswith(cls._CONTENT_JSON_PREFIX):
            try:
                return json.loads(content[len(cls._CONTENT_JSON_PREFIX):])
            except (json.JSONDecodeError, TypeError):
                logger.warning(
                    "Failed to decode JSON-encoded message content; "
                    "returning raw string"
                )
                return content
        return content

    @staticmethod
    def _derive_display_message_kind(message: Dict[str, Any]) -> Optional[str]:
        """Classify rows that are safe for the user-visible dialogue projection.

        Explicit compression metadata wins. Legacy rows use a conservative
        durable-field fallback: real user text remains visible, while assistant
        tool/interim/reasoning-only rows remain hidden.
        """
        explicit = message.get("message_kind")
        if explicit in {"user", "assistant_final", "compression_summary"}:
            return explicit
        if message.get("_compressed_summary"):
            return "compression_summary"
        role = message.get("role")
        content = message.get("content")
        if isinstance(content, list):
            has_content = bool(content)
        else:
            has_content = bool(str(content or "").strip())
        if role == "user" and has_content:
            return "user"
        if role != "assistant" or not has_content or message.get("tool_calls"):
            return None
        if message.get("finish_reason") in {"tool_calls", "incomplete"}:
            return None
        return "assistant_final"

    def append_message(
        self,
        session_id: str,
        role: str,
        content: str = None,
        tool_name: str = None,
        tool_calls: Any = None,
        tool_call_id: str = None,
        token_count: int = None,
        finish_reason: str = None,
        reasoning: str = None,
        reasoning_content: str = None,
        reasoning_details: Any = None,
        codex_reasoning_items: Any = None,
        codex_message_items: Any = None,
        platform_message_id: str = None,
        observed: bool = False,
        timestamp: Any = None,
        message_kind: str = None,
        source_message_id: int = None,
    ) -> int:
        """
        Append a message to a session. Returns the message row ID.

        Also increments the session's message_count (and tool_call_count
        if role is 'tool' or tool_calls is present).

        ``platform_message_id`` is the external messaging platform's own
        message ID (e.g. Telegram update_id, Yuanbao msg_id).  It is
        independent of the SQLite autoincrement primary key and is used by
        platform-specific flows like yuanbao's recall guard to redact a
        message by its platform-side identifier.
        """
        # Serialize structured fields to JSON before entering the write txn
        reasoning_details_json = (
            json.dumps(reasoning_details)
            if reasoning_details else None
        )
        codex_items_json = (
            json.dumps(codex_reasoning_items)
            if codex_reasoning_items else None
        )
        codex_message_items_json = (
            json.dumps(codex_message_items)
            if codex_message_items else None
        )
        tool_calls_json = json.dumps(tool_calls) if tool_calls else None
        # Multimodal content (list of parts) must be JSON-encoded: sqlite3
        # cannot bind list/dict parameters directly.
        stored_content = self._encode_content(content)

        message_timestamp = time.time()
        if timestamp is not None:
            try:
                if hasattr(timestamp, "timestamp"):
                    message_timestamp = float(timestamp.timestamp())
                else:
                    message_timestamp = float(timestamp)
            except (TypeError, ValueError):
                logger.debug("Ignoring invalid explicit message timestamp: %r", timestamp)

        # Pre-compute tool call count
        num_tool_calls = 0
        if tool_calls is not None:
            num_tool_calls = len(tool_calls) if isinstance(tool_calls, list) else 1

        if message_kind is None:
            message_kind = self._derive_display_message_kind(
                {
                    "role": role,
                    "content": content,
                    "tool_calls": tool_calls,
                    "finish_reason": finish_reason,
                }
            )

        def _do(conn):
            self._terminal_guard_message_insert(
                conn,
                session_id=session_id,
                role=role,
                tool_call_id=tool_call_id,
            )
            cursor = conn.execute(
                """INSERT INTO messages (session_id, role, content, tool_call_id,
                   tool_calls, tool_name, timestamp, token_count, finish_reason,
                   reasoning, reasoning_content, reasoning_details, codex_reasoning_items,
                   codex_message_items, platform_message_id, observed, message_kind,
                   source_message_id)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    session_id,
                    role,
                    stored_content,
                    tool_call_id,
                    tool_calls_json,
                    tool_name,
                    message_timestamp,
                    token_count,
                    finish_reason,
                    reasoning,
                    reasoning_content,
                    reasoning_details_json,
                    codex_items_json,
                    codex_message_items_json,
                    platform_message_id,
                    1 if observed else 0,
                    message_kind,
                    source_message_id,
                ),
            )
            msg_id = cursor.lastrowid

            # Update counters
            if num_tool_calls > 0:
                conn.execute(
                    """UPDATE sessions SET message_count = message_count + 1,
                       tool_call_count = tool_call_count + ? WHERE id = ?""",
                    (num_tool_calls, session_id),
                )
            else:
                conn.execute(
                    "UPDATE sessions SET message_count = message_count + 1 WHERE id = ?",
                    (session_id,),
                )
            return msg_id

        return self._execute_write(_do)

    def update_message_content(
        self,
        session_id: str,
        message_id: int,
        content: Any,
    ) -> bool:
        """Update one already-appended message body without changing counters.

        Tool results are appended incrementally for crash safety. Aggregate
        tool-output budgeting can subsequently replace an oversized body with
        a spillover reference; this targeted update keeps resume/FTS aligned
        with the final in-memory representation without appending a duplicate.
        """
        stored_content = self._encode_content(content)

        def _do(conn):
            cursor = conn.execute(
                "UPDATE messages SET content = ? WHERE id = ? AND session_id = ?",
                (stored_content, message_id, session_id),
            )
            return cursor.rowcount == 1

        return bool(self._execute_write(_do))

    def _insert_message_rows(self, conn, session_id: str, messages: List[Dict[str, Any]]) -> tuple[int, int]:
        """Insert *messages* as fresh active rows for *session_id*.

        Shared by :meth:`replace_messages` (delete-then-insert) and
        :meth:`archive_and_compact` (soft-archive-then-insert). Runs inside the
        caller's write transaction (takes the live ``conn``). Returns
        ``(inserted_count, tool_call_count)``. Does NOT touch sessions.* counters
        — the caller owns that, since the two flows reconcile counts differently.
        """
        now_ts = time.time()
        inserted = 0
        tool_calls_total = 0
        for msg in messages:
            role = msg.get("role", "unknown")
            tool_calls = msg.get("tool_calls")
            message_timestamp = now_ts
            if msg.get("timestamp") is not None:
                try:
                    ts_value = msg.get("timestamp")
                    if hasattr(ts_value, "timestamp"):
                        message_timestamp = float(ts_value.timestamp())
                    else:
                        message_timestamp = float(ts_value)
                except (TypeError, ValueError):
                    logger.debug("Ignoring invalid explicit message timestamp: %r", msg.get("timestamp"))
            reasoning_details = msg.get("reasoning_details") if role == "assistant" else None
            codex_reasoning_items = (
                msg.get("codex_reasoning_items") if role == "assistant" else None
            )
            codex_message_items = (
                msg.get("codex_message_items") if role == "assistant" else None
            )
            reasoning_details_json = (
                json.dumps(reasoning_details) if reasoning_details else None
            )
            codex_items_json = (
                json.dumps(codex_reasoning_items) if codex_reasoning_items else None
            )
            codex_message_items_json = (
                json.dumps(codex_message_items) if codex_message_items else None
            )
            tool_calls_json = json.dumps(tool_calls) if tool_calls else None
            # Accept either `platform_message_id` (new explicit name) or
            # `message_id` (yuanbao's existing convention on message dicts).
            platform_msg_id = (
                msg.get("platform_message_id") or msg.get("message_id")
            )

            source_message_id = msg.get("source_message_id") or msg.get("id")
            message_kind = msg.get("message_kind")
            if msg.get("_compressed_summary"):
                message_kind = "compression_summary"
            elif message_kind is None:
                message_kind = self._derive_display_message_kind(msg)

            conn.execute(
                """INSERT INTO messages (session_id, role, content, tool_call_id,
                   tool_calls, tool_name, timestamp, token_count, finish_reason,
                   reasoning, reasoning_content, reasoning_details, codex_reasoning_items,
                   codex_message_items, platform_message_id, observed, message_kind,
                   source_message_id)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    session_id,
                    role,
                    self._encode_content(msg.get("content")),
                    msg.get("tool_call_id"),
                    tool_calls_json,
                    msg.get("tool_name"),
                    message_timestamp,
                    msg.get("token_count"),
                    msg.get("finish_reason"),
                    msg.get("reasoning") if role == "assistant" else None,
                    msg.get("reasoning_content") if role == "assistant" else None,
                    reasoning_details_json,
                    codex_items_json,
                    codex_message_items_json,
                    platform_msg_id,
                    1 if msg.get("observed") else 0,
                    message_kind,
                    source_message_id,
                ),
            )
            inserted += 1
            if tool_calls is not None:
                tool_calls_total += (
                    len(tool_calls) if isinstance(tool_calls, list) else 1
                )
            now_ts = max(now_ts + 1e-6, message_timestamp + 1e-6)
        return inserted, tool_calls_total

    def replace_messages(
        self,
        session_id: str,
        messages: List[Dict[str, Any]],
        active_only: bool = False,
    ) -> None:
        """Atomically replace the stored messages for a session.

        Used by transcript-rewrite flows such as /retry, /undo, and /compress.
        The delete + reinsert sequence must commit as one transaction so a
        mid-rewrite failure does not leave SQLite with a partial transcript.

        DESTRUCTIVE by default: every row for the session is DELETEd (and drops
        out of the FTS index). For compaction that must preserve the
        pre-compaction transcript under the same id, use
        :meth:`archive_and_compact` instead.

        Pass ``active_only=True`` to replace ONLY the live (``active = 1``) rows,
        leaving soft-archived rows (``active = 0`` — e.g. the ``compacted = 1``
        turns that :meth:`archive_and_compact` keeps on disk for #38763
        durability, or rewind/undo rows) untouched. Callers that share a session
        id with an agent already running in-place compaction must use this so a
        full-history rewrite doesn't wipe the rows the agent deliberately
        archived. ``message_count``/``tool_call_count`` then track the live set,
        matching :meth:`archive_and_compact`.
        """

        active_clause = " AND active = 1" if active_only else ""

        def _do(conn):
            self._terminal_guard_session_mutation(
                conn, session_id=session_id, operation="replace_messages"
            )
            conn.execute(
                f"DELETE FROM messages WHERE session_id = ?{active_clause}",
                (session_id,),
            )
            conn.execute(
                "UPDATE sessions SET message_count = 0, tool_call_count = 0 WHERE id = ?",
                (session_id,),
            )
            total_messages, total_tool_calls = self._insert_message_rows(
                conn, session_id, messages
            )
            conn.execute(
                "UPDATE sessions SET message_count = ?, tool_call_count = ? WHERE id = ?",
                (total_messages, total_tool_calls, session_id),
            )

        self._execute_write(_do)

    def has_archived_messages(self, session_id: str) -> bool:
        """Return True if the session has any soft-archived (``active = 0``) rows.

        Used by callers (e.g. the ACP adapter's ``_persist``) that must decide
        whether a full-history :meth:`replace_messages` would destroy durable
        compaction-archived turns. Cheap existence probe — does not load rows.
        """
        with self._lock:
            cursor = self._conn.execute(
                "SELECT 1 FROM messages WHERE session_id = ? AND active = 0 LIMIT 1",
                (session_id,),
            )
            return cursor.fetchone() is not None

    def archive_and_compact(
        self,
        session_id: str,
        compacted_messages: List[Dict[str, Any]],
        *,
        system_prompt: Optional[str] = None,
    ) -> int:
        """Non-destructive in-place compaction for a single durable session id.

        Soft-archives every currently-active message (``active = 0``) and
        inserts *compacted_messages* as fresh active rows — atomically, in one
        write transaction. The conversation keeps ONE session id for life
        (#38763) WITHOUT destroying history:

        - The live-context load (:meth:`get_messages_as_conversation`,
          :meth:`get_messages`) filters ``active = 1`` by default, so the model
          reloads ONLY the compacted set.
        - The archived pre-compaction turns stay on disk (active=0) and stay
          DISCOVERABLE: they are marked compacted=1, and search_messages()
          includes compacted=1 rows by default — so session_search still finds
          them, unlike rewind/undo rows (active=0, compacted=0) which stay
          hidden. They remain in the FTS index (the messages_fts* triggers
          index on INSERT / drop on DELETE and don't key on active/compacted;
          flipping to active=0 is a content-preserving UPDATE) and are
          recoverable via get_messages(..., include_inactive=True).

        This is the durability-preserving alternative to :meth:`replace_messages`
        for compaction. ``message_count`` is set to the ACTIVE (compacted) count,
        matching what the live load returns. Returns the new active count.
        """

        def _do(conn):
            self._terminal_guard_session_mutation(
                conn, session_id=session_id, operation="archive_and_compact"
            )
            # Soft-archive the live turns: active=0 hides them from the live
            # context load, compacted=1 marks them as "summarized away" (vs
            # rewind/undo's active=0+compacted=0, which means "user took it
            # back"). search_messages includes compacted=1 rows by default so
            # the pre-compaction transcript stays discoverable; live-context
            # loads (active=1 only) still exclude them.
            conn.execute(
                "UPDATE messages SET active = 0, compacted = 1 "
                "WHERE session_id = ? AND active = 1",
                (session_id,),
            )
            inserted, tool_calls_total = self._insert_message_rows(
                conn, session_id, compacted_messages
            )
            # message_count / tool_call_count reflect the LIVE (active) set —
            # the archived rows are still on disk but not part of the live count.
            conn.execute(
                "UPDATE sessions SET message_count = ?, tool_call_count = ?, "
                "system_prompt = COALESCE(?, system_prompt) WHERE id = ?",
                (inserted, tool_calls_total, system_prompt, session_id),
            )
            return inserted

        return self._execute_write(_do)


    def get_messages(
        self, session_id: str, include_inactive: bool = False
    ) -> List[Dict[str, Any]]:
        """Load messages for a session in insertion order.

        By default only active messages are returned. Pass
        ``include_inactive=True`` to load soft-deleted rows (e.g. for
        audit / debug views of rewound history). See
        :meth:`rewind_to_message` for the soft-delete mechanic.

        Ordered by AUTOINCREMENT id (true insertion order) rather than
        timestamp — see c03acca50 for the WSL2 clock-regression rationale.
        """
        active_clause = "" if include_inactive else " AND active = 1"
        with self._lock:
            if self._terminal_schema_available:
                query = (
                    "SELECT m.*, e.execution_id AS _terminal_execution_id, "
                    "e.terminal_revision AS _terminal_revision, "
                    "e.outcome AS _terminal_outcome, "
                    "e.resume_barrier_state AS _terminal_resume_barrier_state "
                    "FROM messages m LEFT JOIN terminal_executions e "
                    "ON e.result_message_id=m.id WHERE m.session_id = ?"
                    f"{active_clause} ORDER BY m.id"
                )
            else:
                query = (
                    "SELECT * FROM messages WHERE session_id = ?"
                    f"{active_clause} ORDER BY id"
                )
            cursor = self._conn.execute(query, (session_id,))
            rows = cursor.fetchall()
        result = []
        for row in rows:
            msg = dict(row)
            for terminal_key in (
                "_terminal_execution_id",
                "_terminal_revision",
                "_terminal_outcome",
                "_terminal_resume_barrier_state",
            ):
                if msg.get(terminal_key) is None:
                    msg.pop(terminal_key, None)
            if "content" in msg:
                msg["content"] = self._decode_content(msg["content"])
            if msg.get("tool_calls"):
                try:
                    msg["tool_calls"] = json.loads(msg["tool_calls"])
                except (json.JSONDecodeError, TypeError):
                    logger.warning("Failed to deserialize tool_calls in get_messages, falling back to []")
                    msg["tool_calls"] = []
            result.append(msg)
        return result

    def get_message_by_id(
        self,
        session_id: str,
        message_id: int,
        *,
        include_inactive: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Load one exact message row scoped to its durable session identity."""
        if type(message_id) is not int or message_id <= 0:
            raise ValueError("message_id must be a positive integer")
        active_clause = "" if include_inactive else " AND active = 1"
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM messages WHERE session_id = ? AND id = ?"
                f"{active_clause} LIMIT 1",
                (session_id, message_id),
            ).fetchone()
        if row is None:
            return None
        message = dict(row)
        if "content" in message:
            message["content"] = self._decode_content(message["content"])
        if message.get("tool_calls"):
            try:
                message["tool_calls"] = json.loads(message["tool_calls"])
            except (json.JSONDecodeError, TypeError):
                logger.warning(
                    "Failed to deserialize tool_calls in get_message_by_id, "
                    "falling back to []"
                )
                message["tool_calls"] = []
        return message

    @staticmethod
    def _display_identity(message: Dict[str, Any]) -> int:
        return int(message.get("source_message_id") or message["id"])

    @staticmethod
    def _summary_display_text(content: Any) -> str:
        text = str(content or "").strip()
        try:
            from agent.context_compressor import SUMMARY_PREFIX

            if text.startswith(SUMMARY_PREFIX):
                return text[len(SUMMARY_PREFIX):].lstrip(" :\n")
        except Exception:
            pass
        if text.startswith("[CONTEXT SUMMARY]:"):
            return text[len("[CONTEXT SUMMARY]:"):].lstrip()
        return text

    def _display_dialogue_rows(self, session_id: str) -> tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        rows = self.get_messages(session_id, include_inactive=True)
        active_dialogue: List[Dict[str, Any]] = []
        archived_candidates: List[Dict[str, Any]] = []
        for row in rows:
            kind = self._derive_display_message_kind(row)
            row["message_kind"] = kind
            if kind not in {"user", "assistant_final"}:
                continue
            if row.get("active", 1):
                active_dialogue.append(row)
            elif row.get("compacted"):
                archived_candidates.append(row)

        active_identities = {self._display_identity(row) for row in active_dialogue}
        archived_dialogue: List[Dict[str, Any]] = []
        seen: set[int] = set()
        for row in archived_candidates:
            identity = self._display_identity(row)
            if identity in active_identities or identity in seen:
                continue
            seen.add(identity)
            archived_dialogue.append(row)
        return active_dialogue, archived_dialogue

    def get_display_transcript(self, session_id: str) -> Dict[str, Any]:
        """Return the folded user-facing projection for one stable session."""
        active_dialogue, archived_dialogue = self._display_dialogue_rows(session_id)
        all_rows = self.get_messages(session_id, include_inactive=True)
        summaries = [
            row for row in all_rows
            if row.get("active", 1)
            and self._derive_display_message_kind(row) == "compression_summary"
        ]
        summary = summaries[-1] if summaries else None
        compacted_rows = [row for row in all_rows if not row.get("active", 1) and row.get("compacted")]
        folded = {
            "exists": bool(summary or archived_dialogue),
            "summary": self._summary_display_text(summary.get("content")) if summary else "",
            "dialogue_count": len(archived_dialogue),
            "last_compacted_at": max((row.get("timestamp") or 0 for row in compacted_rows), default=0),
        }
        return {"session_id": session_id, "folded": folded, "data": active_dialogue}

    def get_archive_dialogue(
        self,
        session_id: str,
        *,
        cursor: Optional[int] = None,
        limit: int = 50,
    ) -> Dict[str, Any]:
        """Return a stable-id page of archived user/final-Assistant dialogue."""
        _, archived = self._display_dialogue_rows(session_id)
        if cursor is not None:
            archived = [row for row in archived if int(row["id"]) > cursor]
        bounded = max(1, min(int(limit), 100))
        page = archived[:bounded]
        next_cursor = int(page[-1]["id"]) if len(archived) > len(page) and page else None
        return {"session_id": session_id, "data": page, "next_cursor": next_cursor}

    def get_messages_around(
        self,
        session_id: str,
        around_message_id: int,
        window: int = 5,
    ) -> Dict[str, Any]:
        """Load a window of messages anchored on a specific message id.

        Returns a dict with:
          - ``window``: up to ``window`` messages before the anchor, the anchor
            itself, and up to ``window`` messages after, ordered by id ascending.
          - ``messages_before``: count of messages strictly before the anchor
            still in the session (== window unless we hit the start).
          - ``messages_after``: count of messages strictly after the anchor
            still in the session (== window unless we hit the end).

        Used by ``session_search`` for both the discovery shape (anchored on the
        FTS5 match) and the scroll shape (anchored on any message id). The
        ``messages_before`` / ``messages_after`` counts let the caller detect
        session boundaries: when either is less than ``window``, the agent has
        reached one end of the session.

        Returns an empty window when ``around_message_id`` is not a real id in
        ``session_id`` — callers decide how to surface that.
        """
        if window < 0:
            window = 0
        with self._lock:
            # Confirm the anchor exists in this session.
            anchor_exists = self._conn.execute(
                "SELECT 1 FROM messages WHERE id = ? AND session_id = ? LIMIT 1",
                (around_message_id, session_id),
            ).fetchone()
            if not anchor_exists:
                return {"window": [], "messages_before": 0, "messages_after": 0}

            # Two queries: anchor + before (DESC, take window+1), and after
            # (ASC, take window). Final order is id ASC.
            before_rows = self._conn.execute(
                "SELECT * FROM messages "
                "WHERE session_id = ? AND id <= ? "
                "ORDER BY id DESC LIMIT ?",
                (session_id, around_message_id, window + 1),
            ).fetchall()
            after_rows = self._conn.execute(
                "SELECT * FROM messages "
                "WHERE session_id = ? AND id > ? "
                "ORDER BY id ASC LIMIT ?",
                (session_id, around_message_id, window),
            ).fetchall()

        # before_rows is DESC; reverse so it's ASC, then concatenate after_rows.
        rows = list(reversed(before_rows)) + list(after_rows)
        result = []
        for row in rows:
            msg = dict(row)
            if "content" in msg:
                msg["content"] = self._decode_content(msg["content"])
            if msg.get("tool_calls"):
                try:
                    msg["tool_calls"] = json.loads(msg["tool_calls"])
                except (json.JSONDecodeError, TypeError):
                    logger.warning(
                        "Failed to deserialize tool_calls in get_messages_around, falling back to []"
                    )
                    msg["tool_calls"] = []
            result.append(msg)

        # before_rows includes the anchor itself; subtract 1 for the count of
        # messages strictly before the anchor in the returned slice.
        messages_before = max(0, len(before_rows) - 1)
        messages_after = len(after_rows)
        return {
            "window": result,
            "messages_before": messages_before,
            "messages_after": messages_after,
        }

    def get_anchored_view(
        self,
        session_id: str,
        around_message_id: int,
        window: int = 5,
        bookend: int = 3,
        keep_roles: Optional[Tuple[str, ...]] = ("user", "assistant"),
    ) -> Dict[str, Any]:
        """Return an anchored window plus session bookends.

        Built on top of ``get_messages_around``. Three slices:

          - ``window``: messages immediately surrounding the anchor. Filtered
            to ``keep_roles`` (tool-response noise dropped by default), EXCEPT
            the anchor itself is always preserved regardless of role.
          - ``bookend_start``: first ``bookend`` user/assistant messages of the
            session — but only those whose id is strictly before the window's
            first message id. Empty when the window already overlaps the
            session head. Empty-content messages (tool-call-only assistant
            turns) are skipped so they don't crowd out actual prose openings.
          - ``bookend_end``: last ``bookend`` user/assistant messages of the
            session, same non-overlap rule at the tail.

        Bookends let an FTS5 hit anywhere in a long session yield the goal
        (opening) and the resolution (closing) on a single call — without
        loading the whole transcript.

        Returns ``{"window": [], "messages_before": 0, "messages_after": 0,
        "bookend_start": [], "bookend_end": []}`` when the anchor isn't in
        the session.

        ``keep_roles=None`` disables role filtering (raw window + raw
        bookends).
        """
        if bookend < 0:
            bookend = 0

        # Reuse the primitive — handles anchor-existence, content decoding,
        # tool_calls deserialisation, and boundary counts.
        primitive = self.get_messages_around(
            session_id, around_message_id, window=window
        )
        window_rows = primitive["window"]
        if not window_rows:
            return {
                "window": [],
                "messages_before": 0,
                "messages_after": 0,
                "bookend_start": [],
                "bookend_end": [],
            }

        # Apply role filter to the window, but never drop the anchor itself.
        if keep_roles is not None:
            keep_set = set(keep_roles)
            filtered_window = [
                m for m in window_rows
                if m.get("id") == around_message_id or m.get("role") in keep_set
            ]
        else:
            filtered_window = window_rows

        window_min_id = window_rows[0]["id"]
        window_max_id = window_rows[-1]["id"]

        # Fetch bookends only when there's room outside the window. SQL filters
        # by id range, role, and non-empty content — tool-call-only assistant
        # turns (content='' with tool_calls populated) are excluded so they
        # don't crowd out actual prose openings/closings.
        bookend_start_rows: List[Any] = []
        bookend_end_rows: List[Any] = []
        if bookend > 0:
            with self._lock:
                role_clause = ""
                role_params: list = []
                if keep_roles is not None:
                    role_placeholders = ",".join("?" for _ in keep_roles)
                    role_clause = f" AND role IN ({role_placeholders})"
                    role_params = list(keep_roles)

                bookend_start_rows = self._conn.execute(
                    f"SELECT * FROM messages "
                    f"WHERE session_id = ? AND id < ?{role_clause} "
                    f"AND length(content) > 0 "
                    f"ORDER BY id ASC LIMIT ?",
                    (session_id, window_min_id, *role_params, bookend),
                ).fetchall()

                bookend_end_rows = self._conn.execute(
                    f"SELECT * FROM messages "
                    f"WHERE session_id = ? AND id > ?{role_clause} "
                    f"AND length(content) > 0 "
                    f"ORDER BY id DESC LIMIT ?",
                    (session_id, window_max_id, *role_params, bookend),
                ).fetchall()
                # End rows came back DESC for the LIMIT cap; flip to ASC.
                bookend_end_rows = list(reversed(bookend_end_rows))

        def _hydrate(row) -> Dict[str, Any]:
            msg = dict(row)
            if "content" in msg:
                msg["content"] = self._decode_content(msg["content"])
            if msg.get("tool_calls"):
                try:
                    msg["tool_calls"] = json.loads(msg["tool_calls"])
                except (json.JSONDecodeError, TypeError):
                    logger.warning(
                        "Failed to deserialize tool_calls in get_anchored_view, falling back to []"
                    )
                    msg["tool_calls"] = []
            return msg

        return {
            "window": filtered_window,
            "messages_before": primitive["messages_before"],
            "messages_after": primitive["messages_after"],
            "bookend_start": [_hydrate(r) for r in bookend_start_rows],
            "bookend_end": [_hydrate(r) for r in bookend_end_rows],
        }

    def resolve_resume_session_id(self, session_id: str) -> str:
        """Redirect a resume target to the descendant session that holds the messages.

        Context compression ends the current session and forks a new child session
        (linked via ``parent_session_id``). The flush cursor is reset, so the
        child is where new messages actually land — the parent ends up with
        ``message_count = 0`` rows unless messages had already been flushed to
        it before compression. See #15000.

        This helper walks ``parent_session_id`` forward from ``session_id`` and
        returns the descendant in the chain that has the **most recent** messages.
        Unlike the original logic, it does NOT short-circuit when the starting
        session already has messages — a descendant that was created by
        compression may hold the continuation content and should be preferred
        by the WebUI and gateway for ``--resume`` and session loading.

        If no descendant (including the starting session) has any messages,
        the original ``session_id`` is returned unchanged.

        The chain is always walked via the child whose ``started_at`` is
        latest; that matches the single-chain shape that compression creates.
        A depth cap (32) guards against accidental loops in malformed data.
        """
        if not session_id:
            return session_id

        # Follow the compression-continuation chain forward to the live tip
        # FIRST. Auto-compression ends the current session and forks a
        # continuation child, but a long-lived parent keeps its own flushed
        # message rows — so the empty-head walk below never redirects it, and
        # resuming the parent id reloads the pre-compression transcript while
        # the turns generated *after* compression (and their responses) sit in
        # the continuation. ``get_compression_tip`` is lineage-aware: it only
        # follows children whose parent ended with ``end_reason='compression'``
        # (created after the parent was ended), so delegation / branch children
        # never hijack the resume. This is the fix for the desktop "I came back
        # and the reply isn't there" report on large sessions.
        try:
            tip = self.get_compression_tip(session_id)
        except Exception:
            tip = session_id
        if tip and tip != session_id:
            session_id = tip

        with self._lock:
            current = session_id
            seen = {current}
            best = None  # tracks the last (deepest) node with messages

            for _ in range(32):
                # Check if the current node has messages.
                try:
                    row = self._conn.execute(
                        "SELECT 1 FROM messages WHERE session_id = ? LIMIT 1",
                        (current,),
                    ).fetchone()
                except Exception:
                    return session_id
                if row is not None:
                    best = current

                # Walk to the most-recently-started child — but skip explicit
                # branch (`_branched_from`), delegate/subagent (`_delegate_from`),
                # and tool children. They also carry a ``parent_session_id`` yet
                # are NOT compression continuations; following them would hijack
                # the resume target to an unrelated session (e.g. a subagent
                # run). This mirrors the child-exclusion in ``get_compression_tip``.
                try:
                    child_row = self._conn.execute(
                        "SELECT id FROM sessions "
                        "WHERE parent_session_id = ? "
                        "  AND json_extract(COALESCE(model_config, '{}'), '$._branched_from') IS NULL "
                        "  AND json_extract(COALESCE(model_config, '{}'), '$._delegate_from') IS NULL "
                        "  AND COALESCE(source, '') != 'tool' "
                        "ORDER BY started_at DESC, id DESC LIMIT 1",
                        (current,),
                    ).fetchone()
                except Exception:
                    return session_id
                if child_row is None:
                    break
                child_id = child_row["id"] if hasattr(child_row, "keys") else child_row[0]
                if not child_id or child_id in seen:
                    break
                seen.add(child_id)
                current = child_id

            return best if best is not None else session_id

    def get_messages_as_conversation(
        self,
        session_id: str,
        include_ancestors: bool = False,
        include_inactive: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        Load messages in the OpenAI conversation format (role + content dicts).
        Used by the gateway to restore conversation history.

        By default only active messages are returned. Pass
        ``include_inactive=True`` to load soft-deleted (rewound) rows
        as well. See :meth:`rewind_to_message`.
        """
        session_ids = [session_id]
        if include_ancestors:
            session_ids = self._session_lineage_root_to_tip(session_id)

        active_clause = "" if include_inactive else " AND active = 1"
        with self._lock:
            placeholders = ",".join("?" for _ in session_ids)
            rows = self._conn.execute(
                "SELECT role, content, tool_call_id, tool_calls, tool_name, "
                "finish_reason, reasoning, reasoning_content, reasoning_details, "
                "codex_reasoning_items, codex_message_items, platform_message_id, observed, timestamp "
                f"FROM messages WHERE session_id IN ({placeholders})"
                # Order by AUTOINCREMENT id (true insertion order), NOT timestamp:
                # append_message stamps rows with time.time(), which is not
                # monotonic (WSL2, NTP steps, VM/laptop sleep resume). A later
                # row can carry an earlier timestamp than its predecessor, and
                # ORDER BY timestamp would then sort an assistant tool_calls row
                # after its tool response, breaking tool-call/response adjacency
                # and triggering an HTTP 400 on replay. This matches get_messages
                # — see c03acca50 for the original fix.
                f"{active_clause} ORDER BY id",
                tuple(session_ids),
            ).fetchall()

        messages = []
        for row in rows:
            content = self._decode_content(row["content"])
            if row["role"] in {"user", "assistant"} and isinstance(content, str):
                content = sanitize_context(content).strip()
            msg = {"role": row["role"], "content": content}
            if row["timestamp"]:
                msg["timestamp"] = row["timestamp"]
            if row["tool_call_id"]:
                msg["tool_call_id"] = row["tool_call_id"]
            if row["tool_name"]:
                msg["tool_name"] = row["tool_name"]
            if row["tool_calls"]:
                try:
                    msg["tool_calls"] = json.loads(row["tool_calls"])
                except (json.JSONDecodeError, TypeError):
                    logger.warning("Failed to deserialize tool_calls in conversation replay, falling back to []")
                    msg["tool_calls"] = []
            # Surface the platform-side message id (e.g. yuanbao msg_id,
            # telegram update_id) so platform-specific flows like recall
            # can match by external identifier instead of having to fall
            # back to content-match heuristics.  Exposed as ``message_id``
            # for backward compatibility with the JSONL transcript shape.
            if row["platform_message_id"]:
                msg["message_id"] = row["platform_message_id"]
            if row["observed"]:
                msg["observed"] = True
            # Restore reasoning fields on assistant messages so providers
            # that replay reasoning (OpenRouter, OpenAI, Nous) receive
            # coherent multi-turn reasoning context.
            if row["role"] == "assistant":
                if row["finish_reason"]:
                    msg["finish_reason"] = row["finish_reason"]
                if row["reasoning"]:
                    msg["reasoning"] = row["reasoning"]
                if row["reasoning_content"] is not None:
                    msg["reasoning_content"] = row["reasoning_content"]
                if row["reasoning_details"]:
                    try:
                        msg["reasoning_details"] = json.loads(row["reasoning_details"])
                    except (json.JSONDecodeError, TypeError):
                        logger.warning("Failed to deserialize reasoning_details, falling back to None")
                        msg["reasoning_details"] = None
                if row["codex_reasoning_items"]:
                    try:
                        msg["codex_reasoning_items"] = json.loads(row["codex_reasoning_items"])
                    except (json.JSONDecodeError, TypeError):
                        logger.warning("Failed to deserialize codex_reasoning_items, falling back to None")
                        msg["codex_reasoning_items"] = None
                if row["codex_message_items"]:
                    try:
                        msg["codex_message_items"] = json.loads(row["codex_message_items"])
                    except (json.JSONDecodeError, TypeError):
                        logger.warning("Failed to deserialize codex_message_items, falling back to None")
                        msg["codex_message_items"] = None
            if include_ancestors and self._is_duplicate_replayed_user_message(messages, msg):
                continue
            messages.append(msg)
        # DEFENSE-IN-DEPTH against background-review session pollution: a forked
        # skill/memory review that (in older builds, before the _persist_disabled
        # fix) shared the parent's session_id wrote its harness turn into this
        # real session. The harness is a user/system message instructing the
        # agent to "Review the conversation above and update the skill library /
        # save to memory" under a hard tool restriction; re-loading it as live
        # history makes the agent adopt the curator role and refuse the user's
        # actual task. Strip any such harness message AND the curator-mode
        # assistant reply immediately following it, so a polluted session
        # resumes clean even if stray rows exist.
        messages = _strip_background_review_harness(messages)
        return messages

    def _session_lineage_root_to_tip(self, session_id: str) -> List[str]:
        if not session_id:
            return [session_id]

        chain = []
        current = session_id
        seen = set()
        with self._lock:
            for _ in range(100):
                if not current or current in seen:
                    break
                seen.add(current)
                chain.append(current)
                row = self._conn.execute(
                    "SELECT parent_session_id FROM sessions WHERE id = ?",
                    (current,),
                ).fetchone()
                if row is None:
                    break
                current = row["parent_session_id"] if hasattr(row, "keys") else row[0]
        return list(reversed(chain)) or [session_id]

    @staticmethod
    def _is_duplicate_replayed_user_message(messages: List[Dict[str, Any]], msg: Dict[str, Any]) -> bool:
        if msg.get("role") != "user":
            return False
        content = msg.get("content")
        if not isinstance(content, str) or not content:
            return False
        for prev in reversed(messages):
            if prev.get("role") == "user" and prev.get("content") == content:
                return True
            if prev.get("role") == "assistant" and (prev.get("content") or prev.get("tool_calls")):
                return False
        return False

    # =========================================================================
    # Rewind (soft-delete) — see /rewind slash command + issue #21910
    # =========================================================================

    def rewind_to_message(
        self, session_id: str, target_message_id: int
    ) -> Dict[str, Any]:
        """Soft-delete all messages with id >= ``target_message_id`` in *session_id*.

        The target message itself becomes inactive as well so the caller
        can pre-fill it as the next user prompt without it appearing
        twice in the replayed transcript.  Rewound rows are kept on
        disk with ``active=0`` for audit / forensic inspection — use
        :meth:`get_messages` with ``include_inactive=True`` to see them.

        Returns a dict::

            {
                "rewound_count": int,    # number of rows newly flipped to active=0
                "target_message": dict,  # full row dict of the target
                "new_head_id":   int|None  # id of the last still-active row, or None
            }

        Raises ``ValueError`` if the target message does not exist in
        *session_id* or if its role is not ``"user"``.

        Always increments ``sessions.rewind_count`` — even when the
        target is already inactive — so the counter accurately reflects
        the number of rewind operations performed against the session.
        Idempotent on the ``active`` flag: re-rewinding past the same
        target is a no-op on row state but still bumps the counter.
        """

        # 1) Validate target up-front (read-only, outside the write txn).
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM messages WHERE id = ? AND session_id = ?",
                (target_message_id, session_id),
            ).fetchone()
        if row is None:
            raise ValueError(
                f"message {target_message_id} not found in session {session_id}"
            )
        target_row = dict(row)
        if target_row.get("role") != "user":
            raise ValueError(
                f"rewind target must be a 'user' message (got role="
                f"{target_row.get('role')!r}, id={target_message_id})"
            )

        # Decode content for callers (prefill the prompt buffer).
        target_row["content"] = self._decode_content(target_row.get("content"))

        rewound: List[int] = []

        def _do(conn):
            self._terminal_guard_session_mutation(
                conn, session_id=session_id, operation="rewind_to_message"
            )
            cursor = conn.execute(
                "SELECT id FROM messages "
                "WHERE session_id = ? AND id >= ? AND active = 1",
                (session_id, target_message_id),
            )
            ids = [r[0] for r in cursor.fetchall()]
            if ids:
                placeholders = ",".join("?" for _ in ids)
                conn.execute(
                    f"UPDATE messages SET active = 0 WHERE id IN ({placeholders})",
                    ids,
                )
            conn.execute(
                "UPDATE sessions SET rewind_count = COALESCE(rewind_count, 0) + 1 "
                "WHERE id = ?",
                (session_id,),
            )
            return ids

        rewound = self._execute_write(_do)

        # 2) Compute new head id (largest still-active row id in session).
        with self._lock:
            head_row = self._conn.execute(
                "SELECT MAX(id) FROM messages WHERE session_id = ? AND active = 1",
                (session_id,),
            ).fetchone()
        new_head_id = head_row[0] if head_row and head_row[0] is not None else None

        return {
            "rewound_count": len(rewound),
            "target_message": target_row,
            "new_head_id": new_head_id,
        }

    def restore_rewound(self, session_id: str, since_message_id: int) -> int:
        """Mark inactive messages with id >= *since_message_id* active again.

        Returns the number of rows flipped back to ``active=1``.
        Intended for undo-of-rewind and test cleanup; not wired to a
        slash command in v1.
        """
        def _do(conn):
            self._terminal_guard_session_mutation(
                conn, session_id=session_id, operation="restore_rewound"
            )
            cursor = conn.execute(
                "SELECT id FROM messages "
                "WHERE session_id = ? AND id >= ? AND active = 0",
                (session_id, since_message_id),
            )
            ids = [r[0] for r in cursor.fetchall()]
            if ids:
                placeholders = ",".join("?" for _ in ids)
                conn.execute(
                    f"UPDATE messages SET active = 1 WHERE id IN ({placeholders})",
                    ids,
                )
            return len(ids)

        return self._execute_write(_do)

    def list_recent_user_messages(
        self,
        session_id: str,
        limit: int = 20,
        include_inactive: bool = False,
    ) -> List[Dict[str, Any]]:
        """Return the *limit* most-recent user messages, newest first.

        Each entry is a dict with keys ``id``, ``timestamp``, ``preview``.
        ``preview`` is the first 80 characters of the message content
        (with line breaks collapsed to spaces). Used by the /rewind
        slash command picker.

        By default only active messages are returned.
        """
        active_clause = "" if include_inactive else " AND active = 1"
        with self._lock:
            cursor = self._conn.execute(
                "SELECT id, timestamp, content FROM messages "
                "WHERE session_id = ? AND role = 'user'"
                f"{active_clause} "
                "ORDER BY id DESC LIMIT ?",
                (session_id, int(limit)),
            )
            rows = cursor.fetchall()

        result: List[Dict[str, Any]] = []
        for row in rows:
            decoded = self._decode_content(row["content"])
            if isinstance(decoded, list):
                # Multimodal — flatten text parts.
                text_parts = [
                    p.get("text", "") for p in decoded
                    if isinstance(p, dict) and p.get("type") == "text"
                ]
                preview = " ".join(t for t in text_parts if t).strip()
                if not preview:
                    preview = "[multimodal content]"
            elif isinstance(decoded, str):
                preview = decoded
            else:
                preview = ""
            preview = " ".join(preview.split())  # collapse whitespace
            if len(preview) > 80:
                preview = preview[:77] + "..."
            result.append(
                {
                    "id": row["id"],
                    "timestamp": row["timestamp"],
                    "preview": preview,
                }
            )
        return result

    # =========================================================================
    # Search
    # =========================================================================

    @staticmethod
    def _sanitize_fts5_query(query: str) -> str:
        """Sanitize user input for safe use in FTS5 MATCH queries.

        FTS5 has its own query syntax where characters like ``"``, ``(``, ``)``,
        ``+``, ``*``, ``{``, ``}``, the column-filter operator ``:`` and bare
        boolean operators (``AND``, ``OR``, ``NOT``) have special meaning.
        Passing raw user input directly to MATCH can cause
        ``sqlite3.OperationalError``.

        Strategy:
        - Preserve properly paired quoted phrases (``"exact phrase"``)
        - Strip unmatched FTS5-special characters that would cause errors
        - Wrap unquoted hyphenated and dotted terms in quotes so FTS5
          matches them as exact phrases instead of splitting on the
          hyphen/dot (e.g. ``chat-send``, ``P2.2``, ``my-app.config.ts``)
        """
        # Cap user-controlled FTS input before any regex processing. Search
        # queries do not need to be arbitrarily large, and bounding them keeps
        # sanitizer/runtime behavior predictable under adversarial input.
        query = query[:MAX_FTS5_QUERY_CHARS]

        # Step 1: Extract balanced double-quoted phrases and protect them
        # from further processing via numbered placeholders. Do this with a
        # single linear scan rather than a regex so pathological quote runs
        # cannot induce backtracking.
        _quoted_parts: list = []
        pieces: list[str] = []
        i = 0
        while i < len(query):
            ch = query[i]
            if ch != '"':
                pieces.append(ch)
                i += 1
                continue
            end = query.find('"', i + 1)
            if end == -1:
                # Unmatched quote: replace with whitespace like the old
                # sanitizer's special-char stripping step.
                pieces.append(" ")
                i += 1
                continue
            _quoted_parts.append(query[i:end + 1])
            pieces.append(f"\x00Q{len(_quoted_parts) - 1}\x00")
            i = end + 1

        sanitized = "".join(pieces)

        # Step 2: Strip remaining (unmatched) FTS5-special characters.  ``:`` is
        # FTS5's column-filter operator (``col:term``); since the FTS table has a
        # single ``content`` column, an unquoted colon query like ``TODO: fix``
        # parses as ``column:term`` and raises "no such column" — swallowed at
        # the execute site into zero results.  Strip it like the others.
        sanitized = re.sub(r'[+{}():\"^]', " ", sanitized)

        # Step 3: Collapse repeated * (e.g. "***") into a single one,
        # and remove leading * (prefix-only needs at least one char before *)
        sanitized = re.sub(r"\*+", "*", sanitized)
        sanitized = re.sub(r"(^|\s)\*", r"\1", sanitized)

        # Step 4: Remove dangling boolean operators at start/end that would
        # cause syntax errors (e.g. "hello AND" or "OR world")
        sanitized = re.sub(r"(?i)^(AND|OR|NOT)\b\s*", "", sanitized.strip())
        sanitized = re.sub(r"(?i)\s+(AND|OR|NOT)\s*$", "", sanitized.strip())

        # Step 5: Wrap unquoted dotted and/or hyphenated terms in double
        # quotes.  FTS5's tokenizer splits on dots and hyphens, turning
        # ``chat-send`` into ``chat AND send`` and ``P2.2`` into ``p2 AND 2``.
        # Quoting preserves phrase semantics.  A single pass avoids the
        # double-quoting bug that would occur if dotted, hyphenated and underscored
        # patterns were applied sequentially (e.g. ``my-app.config``).
        sanitized = re.sub(r"\b(\w+(?:[._-]\w+)+)\b", r'"\1"', sanitized)

        # Step 6: Restore preserved quoted phrases
        for i, quoted in enumerate(_quoted_parts):
            sanitized = sanitized.replace(f"\x00Q{i}\x00", quoted)

        return sanitized.strip()


    @staticmethod
    def _is_cjk_codepoint(cp: int) -> bool:
        return (0x4E00 <= cp <= 0x9FFF or    # CJK Unified Ideographs
                0x3400 <= cp <= 0x4DBF or    # CJK Extension A
                0x20000 <= cp <= 0x2A6DF or  # CJK Extension B
                0x3000 <= cp <= 0x303F or    # CJK Symbols
                0x3040 <= cp <= 0x309F or    # Hiragana
                0x30A0 <= cp <= 0x30FF or    # Katakana
                0xAC00 <= cp <= 0xD7AF)      # Hangul Syllables

    @staticmethod
    def _contains_cjk(text: str) -> bool:
        """Check if text contains CJK (Chinese, Japanese, Korean) characters."""
        for ch in text:
            cp = ord(ch)
            if (0x4E00 <= cp <= 0x9FFF or    # CJK Unified Ideographs
                0x3400 <= cp <= 0x4DBF or    # CJK Extension A
                0x20000 <= cp <= 0x2A6DF or  # CJK Extension B
                0x3000 <= cp <= 0x303F or    # CJK Symbols
                0x3040 <= cp <= 0x309F or    # Hiragana
                0x30A0 <= cp <= 0x30FF or    # Katakana
                0xAC00 <= cp <= 0xD7AF):     # Hangul Syllables
                return True
        return False

    @classmethod
    def _count_cjk(cls, text: str) -> int:
        """Count CJK characters in text."""
        return sum(1 for ch in text if cls._is_cjk_codepoint(ord(ch)))

    def search_messages(
        self,
        query: str,
        source_filter: List[str] = None,
        exclude_sources: List[str] = None,
        role_filter: List[str] = None,
        limit: int = 20,
        offset: int = 0,
        sort: str = None,
        include_inactive: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        Full-text search across session messages using FTS5.

        Supports FTS5 query syntax:
          - Simple keywords: "docker deployment"
          - Phrases: '"exact phrase"'
          - Boolean: "docker OR kubernetes", "python NOT java"
          - Prefix: "deploy*"

        Returns matching messages with session metadata, content snippet,
        and surrounding context (1 message before and after the match).

        ``sort`` controls temporal ordering:
          - ``None`` (default): FTS5 BM25 relevance only. Time-neutral.
          - ``"newest"``: order by message timestamp DESC, then by rank.
          - ``"oldest"``: order by message timestamp ASC, then by rank.

        The short-CJK LIKE fallback already orders by timestamp DESC and
        ignores ``sort``. The trigram CJK path honours ``sort`` like the main
        FTS5 path.

        Rewound (``active=0``, ``compacted=0``) rows are excluded by default —
        the user took those back. Compaction-archived rows (``active=0``,
        ``compacted=1``) ARE included by default: they were summarized away from
        the live context but remain part of the conversation's record, so the
        pre-compaction transcript stays discoverable after in-place compaction
        (#38763). Pass ``include_inactive=True`` to search every row regardless.
        """
        if not self._fts_enabled:
            return []

        if not query or not query.strip():
            return []

        query = self._sanitize_fts5_query(query)
        if not query:
            return []

        # Normalise sort. Anything not in the allowed set falls back to None
        # (FTS5 rank-only) so callers can pass through user input without
        # validation.
        if isinstance(sort, str):
            sort_norm = sort.strip().lower()
            if sort_norm not in ("newest", "oldest"):
                sort_norm = None
        else:
            sort_norm = None

        # ORDER BY shared across the main FTS5 path and trigram CJK path.
        # With sort set, timestamp is primary and rank is the tiebreaker.
        if sort_norm == "newest":
            order_by_sql = "ORDER BY m.timestamp DESC, rank"
        elif sort_norm == "oldest":
            order_by_sql = "ORDER BY m.timestamp ASC, rank"
        else:
            order_by_sql = "ORDER BY rank"

        # Build WHERE clauses dynamically
        where_clauses = ["messages_fts MATCH ?"]
        params: list = [query]
        if not include_inactive:
            # Live rows (active=1) AND compaction-archived rows (compacted=1)
            # are discoverable; only rewind/undo rows (active=0, compacted=0)
            # are hidden. See archive_and_compact() / #38763.
            where_clauses.append("(m.active = 1 OR m.compacted = 1)")

        if source_filter is not None:
            source_placeholders = ",".join("?" for _ in source_filter)
            where_clauses.append(f"s.source IN ({source_placeholders})")
            params.extend(source_filter)

        if exclude_sources is not None:
            exclude_placeholders = ",".join("?" for _ in exclude_sources)
            where_clauses.append(f"s.source NOT IN ({exclude_placeholders})")
            params.extend(exclude_sources)

        if role_filter:
            role_placeholders = ",".join("?" for _ in role_filter)
            where_clauses.append(f"m.role IN ({role_placeholders})")
            params.extend(role_filter)

        where_sql = " AND ".join(where_clauses)
        params.extend([limit, offset])

        sql = f"""
            SELECT
                m.id,
                m.session_id,
                m.role,
                snippet(messages_fts, 0, '>>>', '<<<', '...', 40) AS snippet,
                m.content,
                m.timestamp,
                m.tool_name,
                s.source,
                s.model,
                s.started_at AS session_started
            FROM messages_fts
            JOIN messages m ON m.id = messages_fts.rowid
            JOIN sessions s ON s.id = m.session_id
            WHERE {where_sql}
            {order_by_sql}
            LIMIT ? OFFSET ?
        """

        # CJK queries bypass the unicode61 FTS5 table.  The default tokenizer
        # splits CJK characters into individual tokens, so "大别山项目" becomes
        # "大 AND 别 AND 山 AND 项 AND 目" — producing false positives and
        # missing exact phrase matches.
        #
        # For queries with 3+ CJK characters, we use the trigram FTS5 table
        # (indexed substring matching with ranking and snippets).  For shorter
        # CJK queries (1-2 chars), trigram can't match (it needs ≥9 UTF-8
        # bytes = 3 CJK chars), so we fall back to LIKE.
        is_cjk = self._contains_cjk(query)
        if is_cjk:
            raw_query = query.strip('"').strip()
            cjk_count = self._count_cjk(raw_query)

            # Per-token CJK length check (#20494): trigram needs >=3 CJK chars
            # per token. A query like "广西 OR 桂林 OR 漓江" has cjk_count=6
            # (>=3) but each individual token is only 2 chars — trigram returns 0.
            # Route to LIKE when any non-operator CJK token is <3 CJK chars.
            _tokens_for_check = [
                t for t in raw_query.split()
                if t.upper() not in {"AND", "OR", "NOT"} and self._contains_cjk(t)
            ]
            _any_short_cjk = any(
                self._count_cjk(t) < 3 for t in _tokens_for_check
            )

            _trigram_succeeded = False
            if cjk_count >= 3 and not _any_short_cjk and self._trigram_available:
                # Trigram FTS5 path — quote each non-operator token to handle
                # FTS5 special chars (%, *, etc.) while preserving boolean
                # operators (AND, OR, NOT) for multi-term queries.
                tokens = raw_query.split()
                parts = []
                for tok in tokens:
                    if tok.upper() in {"AND", "OR", "NOT"}:
                        parts.append(tok)
                    else:
                        parts.append('"' + tok.replace('"', '""') + '"')
                trigram_query = " ".join(parts)
                tri_where = ["messages_fts_trigram MATCH ?"]
                tri_params: list = [trigram_query]
                if not include_inactive:
                    tri_where.append("(m.active = 1 OR m.compacted = 1)")
                if source_filter is not None:
                    tri_where.append(f"s.source IN ({','.join('?' for _ in source_filter)})")
                    tri_params.extend(source_filter)
                if exclude_sources is not None:
                    tri_where.append(f"s.source NOT IN ({','.join('?' for _ in exclude_sources)})")
                    tri_params.extend(exclude_sources)
                if role_filter:
                    tri_where.append(f"m.role IN ({','.join('?' for _ in role_filter)})")
                    tri_params.extend(role_filter)
                tri_sql = f"""
                    SELECT
                        m.id,
                        m.session_id,
                        m.role,
                        snippet(messages_fts_trigram, 0, '>>>', '<<<', '...', 40) AS snippet,
                        m.content,
                        m.timestamp,
                        m.tool_name,
                        s.source,
                        s.model,
                        s.started_at AS session_started
                    FROM messages_fts_trigram
                    JOIN messages m ON m.id = messages_fts_trigram.rowid
                    JOIN sessions s ON s.id = m.session_id
                    WHERE {' AND '.join(tri_where)}
                    {order_by_sql}
                    LIMIT ? OFFSET ?
                """
                tri_params.extend([limit, offset])
                with self._lock:
                    try:
                        tri_cursor = self._conn.execute(tri_sql, tri_params)
                    except sqlite3.OperationalError:
                        # Trigram query failed at runtime — fall through to LIKE.
                        pass
                    else:
                        matches = [dict(row) for row in tri_cursor.fetchall()]
                        _trigram_succeeded = True
            if not _trigram_succeeded:
                # Short / mixed CJK query, trigram unavailable, or trigram
                # <3 CJK chars. Fall back to LIKE substring search.
                # For multi-token OR queries (e.g. "广西 OR 桂林 OR 漓江"),
                # build one LIKE condition per non-operator token so each term
                # is matched independently (#20494).
                non_op_tokens = [
                    t for t in raw_query.split()
                    if t.upper() not in {"AND", "OR", "NOT"}
                ] or [raw_query]
                token_clauses = []
                like_params: list = []
                for tok in non_op_tokens:
                    esc = tok.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                    token_clauses.append(
                        "(m.content LIKE ? ESCAPE '\\' OR m.tool_name LIKE ? ESCAPE '\\' OR m.tool_calls LIKE ? ESCAPE '\\')"
                    )
                    like_params += [f"%{esc}%", f"%{esc}%", f"%{esc}%"]
                like_where = [f"({' OR '.join(token_clauses)})"]
                if source_filter is not None:
                    like_where.append(f"s.source IN ({','.join('?' for _ in source_filter)})")
                    like_params.extend(source_filter)
                if exclude_sources is not None:
                    like_where.append(f"s.source NOT IN ({','.join('?' for _ in exclude_sources)})")
                    like_params.extend(exclude_sources)
                if role_filter:
                    like_where.append(f"m.role IN ({','.join('?' for _ in role_filter)})")
                    like_params.extend(role_filter)
                like_sql = f"""
                    SELECT m.id, m.session_id, m.role,
                           substr(m.content,
                                  max(1, instr(m.content, ?) - 40),
                                  120) AS snippet,
                           m.content, m.timestamp, m.tool_name,
                           s.source, s.model, s.started_at AS session_started
                    FROM messages m
                    JOIN sessions s ON s.id = m.session_id
                    WHERE {' AND '.join(like_where)}
                    ORDER BY m.timestamp DESC
                    LIMIT ? OFFSET ?
                """
                like_params.extend([limit, offset])
                # instr() for snippet uses first search token
                like_params = [non_op_tokens[0]] + like_params
                with self._lock:
                    like_cursor = self._conn.execute(like_sql, like_params)
                    matches = [dict(row) for row in like_cursor.fetchall()]
        else:
            with self._lock:
                try:
                    cursor = self._conn.execute(sql, params)
                except sqlite3.OperationalError:
                    # FTS5 query syntax error despite sanitization — return empty
                    return []
                else:
                    matches = [dict(row) for row in cursor.fetchall()]

        # Add surrounding context (1 message before + after each match).
        # Done outside the lock so we don't hold it across N sequential queries.
        for match in matches:
            try:
                with self._lock:
                    ctx_cursor = self._conn.execute(
                        """WITH target AS (
                               SELECT session_id, timestamp, id
                               FROM messages
                               WHERE id = ?
                           )
                           SELECT role, content
                           FROM (
                               SELECT m.id, m.timestamp, m.role, m.content
                               FROM messages m
                               JOIN target t ON t.session_id = m.session_id
                               WHERE (m.timestamp < t.timestamp)
                                  OR (m.timestamp = t.timestamp AND m.id < t.id)
                               ORDER BY m.timestamp DESC, m.id DESC
                               LIMIT 1
                           )
                           UNION ALL
                           SELECT role, content
                           FROM messages
                           WHERE id = ?
                           UNION ALL
                           SELECT role, content
                           FROM (
                               SELECT m.id, m.timestamp, m.role, m.content
                               FROM messages m
                               JOIN target t ON t.session_id = m.session_id
                               WHERE (m.timestamp > t.timestamp)
                                  OR (m.timestamp = t.timestamp AND m.id > t.id)
                               ORDER BY m.timestamp ASC, m.id ASC
                               LIMIT 1
                           )""",
                        (match["id"], match["id"]),
                    )
                    context_msgs = []
                    for r in ctx_cursor.fetchall():
                        raw = r["content"]
                        decoded = self._decode_content(raw)
                        # Multimodal context: render a compact text-only
                        # summary for search previews.
                        if isinstance(decoded, list):
                            text_parts = [
                                p.get("text", "") for p in decoded
                                if isinstance(p, dict) and p.get("type") == "text"
                            ]
                            text = " ".join(t for t in text_parts if t).strip()
                            preview = text or "[multimodal content]"
                        elif isinstance(decoded, str):
                            preview = decoded
                        else:
                            preview = ""
                        context_msgs.append(
                            {"role": r["role"], "content": preview[:200]}
                        )
                match["context"] = context_msgs
            except Exception:
                match["context"] = []

        # Remove full content from result (snippet is enough, saves tokens)
        for match in matches:
            match.pop("content", None)

        return matches

    def search_sessions_by_id(
        self,
        query: str,
        limit: int = 20,
        include_archived: bool = True,
    ) -> List[Dict[str, Any]]:
        """Search surfaced sessions by exact/prefix/substring session id.

        Desktop search uses this alongside FTS message search so users can paste
        a session id from logs, CLI output, or another Hermes surface and jump
        straight to that conversation.  Matching also checks ``_lineage_root_id``
        for projected compression-chain tips, so an old root id still resolves to
        the live continuation row.
        """
        needle = (query or "").strip().lower()
        if not needle or limit <= 0:
            return []

        # SQL-bounded: list_sessions_rich pushes the id LIKE filter into the
        # query (matching the row's own id AND any id in its forward
        # compression chain), so we only materialize matching rows instead of
        # scanning every session. Fetch a small multiple of `limit` so the
        # in-Python exact/prefix/substring ranking below has enough candidates
        # to order, then truncate.
        candidates = self.list_sessions_rich(
            limit=max(limit * 4, limit),
            offset=0,
            include_archived=include_archived,
            order_by_last_active=True,
            id_query=needle,
        )

        def score(row: Dict[str, Any]) -> int:
            ids = [str(row.get("id") or ""), str(row.get("_lineage_root_id") or "")]
            normalized = [value.lower() for value in ids if value]
            if any(value == needle for value in normalized):
                return 0
            if any(value.startswith(needle) for value in normalized):
                return 1
            return 2

        ranked = sorted(
            enumerate(candidates),
            key=lambda item: (score(item[1]), item[0]),
        )
        return [row for _, row in ranked[:limit]]

    def search_sessions(
        self,
        source: str = None,
        limit: int = 20,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """List sessions, optionally filtered by source.

        Returns rows enriched with a computed ``last_active`` column (latest
        message timestamp for the session, falling back to ``started_at``),
        ordered by most-recently-used first.
        """
        select_with_last_active = (
            "SELECT s.*, COALESCE(m.last_active, s.started_at) AS last_active "
            "FROM sessions s "
            "LEFT JOIN ("
            "SELECT session_id, MAX(timestamp) AS last_active "
            "FROM messages GROUP BY session_id"
            ") m ON m.session_id = s.id "
        )
        with self._lock:
            if source:
                cursor = self._conn.execute(
                    f"{select_with_last_active}"
                    "WHERE s.source = ? "
                    "ORDER BY last_active DESC, s.started_at DESC, s.id DESC LIMIT ? OFFSET ?",
                    (source, limit, offset),
                )
            else:
                cursor = self._conn.execute(
                    f"{select_with_last_active}"
                    "ORDER BY last_active DESC, s.started_at DESC, s.id DESC LIMIT ? OFFSET ?",
                    (limit, offset),
                )
            return [dict(row) for row in cursor.fetchall()]

    # =========================================================================
    # Utility
    # =========================================================================

    def session_count(
        self,
        source: str = None,
        cwd_prefix: str = None,
        min_message_count: int = 0,
        include_archived: bool = False,
        archived_only: bool = False,
        exclude_children: bool = False,
        exclude_sources: List[str] = None,
    ) -> int:
        """Count sessions, optionally filtered by source.

        Pass ``exclude_children=True`` to count only the conversations that
        ``list_sessions_rich`` surfaces (root + branch sessions), hiding
        sub-agent runs and compression continuations. Use it whenever the count
        is paired with a ``list_sessions_rich`` page (e.g. sidebar "load more"
        totals) so the total matches the number of listable rows — otherwise the
        raw row count is inflated by children and "load more" never settles.

        Pass ``exclude_sources`` to drop whole source classes from the count
        (e.g. ``["cron"]`` so the recents "load more" total matches a
        cron-excluded ``list_sessions_rich`` page and doesn't keep "load more"
        stuck on for buried scheduler sessions).
        """
        where_clauses = []
        params = []

        if exclude_children:
            # Mirror list_sessions_rich's child-exclusion clause exactly so the
            # count lines up with the rows: roots (no parent) plus branch
            # children (parent ended with end_reason='branched').
            where_clauses.append(_LISTABLE_CHILD_SQL)
            where_clauses.append(f"{_delegate_from_json('s.model_config')} IS NULL")
        if source:
            where_clauses.append("s.source = ?")
            params.append(source)
        if exclude_sources:
            placeholders = ",".join("?" for _ in exclude_sources)
            where_clauses.append(f"s.source NOT IN ({placeholders})")
            params.extend(exclude_sources)
        if cwd_prefix:
            clause, clause_params = _cwd_prefix_clause(cwd_prefix)
            where_clauses.append(clause)
            params.extend(clause_params)
        if min_message_count > 0:
            where_clauses.append("s.message_count >= ?")
            params.append(min_message_count)
        if archived_only:
            where_clauses.append("s.archived = 1")
        elif not include_archived:
            where_clauses.append("s.archived = 0")

        where_sql = f" WHERE {' AND '.join(where_clauses)}" if where_clauses else ""

        with self._lock:
            cursor = self._conn.execute(f"SELECT COUNT(*) FROM sessions s{where_sql}", params)
            return cursor.fetchone()[0]

    def message_count(self, session_id: str = None) -> int:
        """Count messages, optionally for a specific session."""
        with self._lock:
            if session_id:
                cursor = self._conn.execute(
                    "SELECT COUNT(*) FROM messages WHERE session_id = ?", (session_id,)
                )
            else:
                cursor = self._conn.execute("SELECT COUNT(*) FROM messages")
            return cursor.fetchone()[0]

    def has_platform_message_id(
        self, session_id: str, platform_message_id: str
    ) -> bool:
        """Check if a message with the given platform_message_id exists.

        Uses the idx_messages_platform_msg_id partial index for efficient
        lookup. Used by the gateway's transient-failure dedupe guard (#47237)
        to skip re-persisting a user message that was already saved on a
        prior retry of the same inbound platform message.
        """
        with self._lock:
            cursor = self._conn.execute(
                "SELECT 1 FROM messages "
                "WHERE session_id = ? AND platform_message_id = ? LIMIT 1",
                (session_id, platform_message_id),
            )
            return cursor.fetchone() is not None

    # =========================================================================
    # Export and cleanup
    # =========================================================================

    def export_session(self, session_id: str) -> Optional[Dict[str, Any]]:
        """Export a single session with all its messages as a dict."""
        session = self.get_session(session_id)
        if not session:
            return None
        messages = self.get_messages(session_id)
        return {**session, "messages": messages}

    def export_all(self, source: str = None) -> List[Dict[str, Any]]:
        """
        Export all sessions (with messages) as a list of dicts.
        Suitable for writing to a JSONL file for backup/analysis.
        """
        sessions = self.search_sessions(source=source, limit=100000)
        results = []
        for session in sessions:
            messages = self.get_messages(session["id"])
            results.append({**session, "messages": messages})
        return results

    def clear_messages(self, session_id: str) -> None:
        """Delete all messages for a session and reset its counters."""
        def _do(conn):
            self._terminal_guard_session_mutation(
                conn, session_id=session_id, operation="clear_messages"
            )
            conn.execute(
                "DELETE FROM messages WHERE session_id = ?", (session_id,)
            )
            conn.execute(
                "UPDATE sessions SET message_count = 0, tool_call_count = 0 WHERE id = ?",
                (session_id,),
            )
        self._execute_write(_do)

    @staticmethod
    def _remove_session_files(sessions_dir: Optional[Path], session_id: str) -> None:
        """Remove on-disk transcript files for a session.

        Cleans up ``{session_id}.json``, ``{session_id}.jsonl``, and any
        ``request_dump_{session_id}_*.json`` files left by the gateway.
        Silently skips files that don't exist and swallows OSError so a
        filesystem hiccup never blocks a DB operation.
        """
        if sessions_dir is None:
            return
        for suffix in (".json", ".jsonl"):
            p = sessions_dir / f"{session_id}{suffix}"
            try:
                p.unlink(missing_ok=True)
            except OSError:
                pass
        # request_dump files use session_id as a prefix component
        try:
            for p in sessions_dir.glob(f"request_dump_{session_id}_*.json"):
                try:
                    p.unlink(missing_ok=True)
                except OSError:
                    pass
        except OSError:
            pass

    def delete_session(
        self,
        session_id: str,
        sessions_dir: Optional[Path] = None,
    ) -> bool:
        """Delete a session and all its messages.

        Delegate subagent children (``model_config._delegate_from``) are
        cascade-deleted with the parent so they never resurface in session
        pickers as orphaned rows. Branch / compression children are orphaned
        (``parent_session_id → NULL``) so they remain accessible independently.
        When *sessions_dir* is provided, also removes on-disk transcript
        files (``.json`` / ``.jsonl`` / ``request_dump_*``) for every deleted
        session. Returns True if the session was found and deleted.
        """
        removed_delegate_ids: List[str] = []

        def _do(conn):
            self._terminal_guard_session_mutation(
                conn, session_id=session_id, operation="delete_session"
            )
            cursor = conn.execute(
                "SELECT COUNT(*) FROM sessions WHERE id = ?", (session_id,)
            )
            if cursor.fetchone()[0] == 0:
                return False
            removed_delegate_ids.extend(_delete_delegate_children(conn, [session_id]))
            # Orphan remaining child sessions (branches, etc.) so FK is satisfied.
            conn.execute(
                "UPDATE sessions SET parent_session_id = NULL "
                "WHERE parent_session_id = ?",
                (session_id,),
            )
            conn.execute("DELETE FROM messages WHERE session_id = ?", (session_id,))
            conn.execute("DELETE FROM sessions WHERE id = ?", (session_id,))
            return True

        deleted = self._execute_write(_do)
        if deleted:
            for delegate_id in removed_delegate_ids:
                self._remove_session_files(sessions_dir, delegate_id)
            self._remove_session_files(sessions_dir, session_id)
        return bool(deleted)

    def delete_session_if_empty(
        self,
        session_id: str,
        sessions_dir: Optional[Path] = None,
    ) -> bool:
        """Delete *session_id* only when it never gained resumable content.

        A session is considered empty when it has no messages and no
        user-assigned title. Used by CLI exit / session-rotation paths so
        immediately-started-and-quit sessions don't pile up in ``/resume``
        and ``hermes sessions list`` output. (Pattern ported from
        google-gemini/gemini-cli#27770.)

        The emptiness check and delete run in one transaction, so a message
        flushed concurrently by another writer can't be lost. Sessions with
        children (delegate subagent runs) are preserved — a parent that
        spawned work is not "empty" even if its own transcript never
        flushed. Returns True if the session was deleted.
        """
        def _do(conn):
            cursor = conn.execute(
                """
                DELETE FROM sessions
                WHERE id = ?
                  AND title IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM messages WHERE messages.session_id = sessions.id
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM sessions child
                      WHERE child.parent_session_id = sessions.id
                  )
                """,
                (session_id,),
            )
            return cursor.rowcount > 0

        deleted = self._execute_write(_do)
        if deleted:
            self._remove_session_files(sessions_dir, session_id)
        return bool(deleted)

    def delete_sessions(
        self,
        session_ids: List[str],
        sessions_dir: Optional[Path] = None,
    ) -> int:
        """Delete every session in *session_ids* in a single transaction.

        Backs the dashboard's bulk-select-then-delete flow on the
        sessions page (``POST /api/sessions/bulk-delete``). Mirrors the
        single-session :meth:`delete_session` contract per row:

        * Unknown IDs are silently skipped (no 404) — selection state
          in the UI can race against another tab's delete, and we'd
          rather succeed-on-the-rest than fail-the-whole-batch.
        * Delegate subagent children (``model_config._delegate_from``) are
          cascade-deleted with their parent; branch children are orphaned
          (``parent_session_id → NULL``) so they stay accessible.
        * Messages and the session row both go in one
          ``_execute_write`` call so a partial failure can't leave the
          DB in a "messages gone but session row still there" state.
        * On-disk transcript / ``request_dump_*`` files are cleaned up
          outside the DB transaction when *sessions_dir* is provided,
          matching :meth:`prune_sessions` and
          :meth:`delete_empty_sessions`.

        Returns the count of sessions that actually existed and were
        deleted (may be less than ``len(session_ids)`` if some IDs were
        already gone).
        """
        if not session_ids:
            return 0
        # Dedup + drop any non-string entries up-front. Avoids
        # double-counting in the WHERE-IN list and protects against
        # callers that pass a list with stray ``None`` values.
        unique_ids = list({sid for sid in session_ids if isinstance(sid, str) and sid})
        if not unique_ids:
            return 0

        removed_ids: list[str] = []
        removed_delegate_ids: list[str] = []

        def _do(conn):
            placeholders = ",".join("?" * len(unique_ids))
            # First, filter to IDs that actually exist — we want to
            # return the real deleted count, not the input length.
            cursor = conn.execute(
                f"SELECT id FROM sessions WHERE id IN ({placeholders})",
                unique_ids,
            )
            existing = [row["id"] for row in cursor.fetchall()]
            if not existing:
                return 0

            for existing_id in existing:
                self._terminal_guard_session_mutation(
                    conn,
                    session_id=existing_id,
                    operation="delete_sessions",
                )

            existing_placeholders = ",".join("?" * len(existing))
            removed_delegate_ids.extend(_delete_delegate_children(conn, existing))
            # Orphan remaining children whose parent is in the kill list so the
            # FK constraint stays satisfied. Pin children whose parent
            # is itself in the kill list rather than NULL-ing parents
            # of survivors — the IN list on ``parent_session_id`` does
            # exactly this.
            conn.execute(
                f"UPDATE sessions SET parent_session_id = NULL "
                f"WHERE parent_session_id IN ({existing_placeholders})",
                existing,
            )
            conn.execute(
                f"DELETE FROM messages WHERE session_id IN ({existing_placeholders})",
                existing,
            )
            conn.execute(
                f"DELETE FROM sessions WHERE id IN ({existing_placeholders})",
                existing,
            )
            removed_ids.extend(existing)
            return len(existing)

        count = self._execute_write(_do)
        for sid in removed_delegate_ids:
            self._remove_session_files(sessions_dir, sid)
        for sid in removed_ids:
            self._remove_session_files(sessions_dir, sid)
        return count

    def count_empty_sessions(self) -> int:
        """Return the count of empty, non-active, non-archived sessions.

        "Empty" = ``message_count = 0`` AND the session has ended
        (``ended_at IS NOT NULL``) AND is not archived. The ``ended_at``
        guard matches the safety contract used by :meth:`prune_sessions`:
        only ended sessions are candidates for bulk deletion, so a freshly
        spawned session whose first message hasn't landed yet — or one
        held open by the live agent — is never sniped out from under
        the runtime.

        Backs the ``GET /api/sessions/empty/count`` endpoint that lets the
        web dashboard hide its "Delete empty" button when there's nothing
        to clean up, and pre-populate the confirm dialog with the actual
        count.
        """
        with self._lock:
            cursor = self._conn.execute(
                "SELECT COUNT(*) FROM sessions "
                "WHERE message_count = 0 "
                "AND ended_at IS NOT NULL "
                "AND archived = 0"
            )
            return cursor.fetchone()[0]

    def delete_empty_sessions(
        self,
        sessions_dir: Optional[Path] = None,
    ) -> int:
        """Delete every empty, ended, non-archived session.

        Mirrors :meth:`prune_sessions`' transactional shape:

        * Selects candidate IDs first (``message_count = 0`` AND
          ``ended_at IS NOT NULL`` AND ``archived = 0``) so we never
          touch a live session or one the user deliberately archived.
        * Orphans any child whose parent is in the kill list — children
          of an empty parent are kept and re-parented to ``NULL`` rather
          than cascade-deleted, matching ``delete_session`` /
          ``prune_sessions`` semantics so branch/subagent transcripts
          survive an inadvertent parent cleanup.
        * Deletes the rows in a single ``_execute_write`` callback so
          the operation is atomic — a partial failure (e.g. SIGKILL
          mid-loop) doesn't leave the DB in a "messages-deleted but
          session-row-still-there" half-state.
        * Cleans up on-disk transcript files (``.json`` / ``.jsonl`` /
          ``request_dump_*``) outside the DB transaction when
          ``sessions_dir`` is provided. Empty sessions don't typically
          have transcript files, but the gateway can leave a stub
          ``request_dump_*`` if it crashed before the first reply —
          so we still sweep, matching ``prune_sessions``.

        Returns the number of sessions deleted.
        """
        removed_ids: list[str] = []

        def _do(conn):
            cursor = conn.execute(
                "SELECT id FROM sessions "
                "WHERE message_count = 0 "
                "AND ended_at IS NOT NULL "
                "AND archived = 0"
            )
            session_ids = {row["id"] for row in cursor.fetchall()}

            if not session_ids:
                return 0

            placeholders = ",".join("?" * len(session_ids))
            conn.execute(
                f"UPDATE sessions SET parent_session_id = NULL "
                f"WHERE parent_session_id IN ({placeholders})",
                list(session_ids),
            )

            for sid in session_ids:
                # DELETE FROM messages is paranoia — by construction
                # these rows have ``message_count = 0`` — but if a
                # bookkeeping bug ever lets the counter drift below the
                # real row count, we still leave a clean FK state.
                conn.execute(
                    "DELETE FROM messages WHERE session_id = ?", (sid,)
                )
                conn.execute("DELETE FROM sessions WHERE id = ?", (sid,))
                removed_ids.append(sid)
            return len(session_ids)

        count = self._execute_write(_do)
        for sid in removed_ids:
            self._remove_session_files(sessions_dir, sid)
        return count

    def prune_sessions(
        self,
        older_than_days: int = 90,
        source: str = None,
        sessions_dir: Optional[Path] = None,
    ) -> int:
        """Delete sessions older than N days. Returns count of deleted sessions.

        Only prunes ended sessions (not active ones).  Child sessions outside
        the prune window are orphaned (parent_session_id set to NULL) rather
        than cascade-deleted.  When *sessions_dir* is provided, also removes
        on-disk transcript files (``.json`` / ``.jsonl`` /
        ``request_dump_*``) for every pruned session, outside the DB
        transaction.
        """
        cutoff = time.time() - (older_than_days * 86400)
        removed_ids: list[str] = []

        def _do(conn):
            if source:
                cursor = conn.execute(
                    """SELECT id FROM sessions
                       WHERE started_at < ? AND ended_at IS NOT NULL AND source = ?""",
                    (cutoff, source),
                )
            else:
                cursor = conn.execute(
                    "SELECT id FROM sessions WHERE started_at < ? AND ended_at IS NOT NULL",
                    (cutoff,),
                )
            session_ids = {row["id"] for row in cursor.fetchall()}

            if not session_ids:
                return 0

            # Orphan any sessions whose parent is about to be deleted
            placeholders = ",".join("?" * len(session_ids))
            conn.execute(
                f"UPDATE sessions SET parent_session_id = NULL "
                f"WHERE parent_session_id IN ({placeholders})",
                list(session_ids),
            )

            for sid in session_ids:
                conn.execute("DELETE FROM messages WHERE session_id = ?", (sid,))
                conn.execute("DELETE FROM sessions WHERE id = ?", (sid,))
                removed_ids.append(sid)
            return len(session_ids)

        count = self._execute_write(_do)
        # Clean up on-disk files outside the DB transaction
        for sid in removed_ids:
            self._remove_session_files(sessions_dir, sid)
        return count

    # ── Goal-owned controlled background continuation leases ──

    _CONTINUATION_TERMINAL_STATES = ("completed", "cancelled", "expired")

    def arm_continuation_lease(
        self, *, lease_id: str, session_id: str, goal_id: str, epoch_id: str,
        owner_type: str, owner_id: str, source: str, event_type: str,
        budget_remaining: int, expires_at: float,
    ) -> bool:
        """Atomically arm one exact, Goal-owned continuation authority.

        Invalid, expired, budgetless, duplicate, or ambiguous leases are denied.
        The caller supplies ``lease_id`` so retries are idempotent.
        """
        fields = (lease_id, session_id, goal_id, epoch_id, owner_type, owner_id, source, event_type)
        now = time.time()
        if any(not isinstance(v, str) or not v.strip() for v in fields):
            return False
        if owner_type not in {"process_session", "timer"}:
            return False
        if event_type not in {"completion", "watch_match", "timer"}:
            return False
        try:
            budget = int(budget_remaining)
            expiry = float(expires_at)
        except (TypeError, ValueError):
            return False
        if budget <= 0 or expiry <= now:
            return False

        def _do(conn):
            self._terminal_guard_session_mutation(
                conn, session_id=session_id, operation="arm_continuation_lease"
            )
            try:
                cur = conn.execute(
                    """INSERT INTO continuation_leases (
                           lease_id, session_id, goal_id, epoch_id, owner_type,
                           owner_id, source, event_type, budget_remaining, state,
                           created_at, updated_at, expires_at
                       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'armed', ?, ?, ?)""",
                    (lease_id, session_id, goal_id, epoch_id, owner_type,
                     owner_id, source, event_type, budget, now, now, expiry),
                )
                return cur.rowcount == 1
            except sqlite3.IntegrityError:
                return False

        return bool(self._execute_write(_do))

    def get_continuation_lease(self, lease_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM continuation_leases WHERE lease_id = ?", (lease_id,)
            ).fetchone()
        return dict(row) if row is not None else None

    def trigger_continuation_lease(
        self, *, session_id: str, owner_type: str, owner_id: str,
        source: str, event_type: str, event_id: str,
    ) -> bool:
        """Bind one armed lease to one stable event identity.

        A query yielding zero or more than one candidate fails closed. Replaying
        the same event is idempotent but does not create additional authority.
        """
        values = (session_id, owner_type, owner_id, source, event_type, event_id)
        if any(not isinstance(v, str) or not v.strip() for v in values):
            return False
        now = time.time()

        def _do(conn):
            self._terminal_guard_session_mutation(
                conn, session_id=session_id, operation="trigger_continuation_lease"
            )
            conn.execute(
                """UPDATE continuation_leases
                   SET state='expired', updated_at=?, terminal_reason='lease expired'
                   WHERE state IN ('armed','triggered') AND expires_at <= ?""",
                (now, now),
            )
            rows = conn.execute(
                """SELECT lease_id, state, event_id FROM continuation_leases
                   WHERE session_id=? AND owner_type=? AND owner_id=? AND source=?
                     AND event_type=? AND state IN ('armed','triggered')
                     AND expires_at > ? AND budget_remaining > 0""",
                (session_id, owner_type, owner_id, source, event_type, now),
            ).fetchall()
            if len(rows) != 1:
                return False
            row = rows[0]
            if row["state"] == "triggered":
                return row["event_id"] == event_id
            cur = conn.execute(
                """UPDATE continuation_leases
                   SET state='triggered', event_id=?, triggered_at=?, updated_at=?
                   WHERE lease_id=? AND state='armed'""",
                (event_id, now, now, row["lease_id"]),
            )
            return cur.rowcount == 1

        return bool(self._execute_write(_do))

    def claim_continuation_lease(
        self, *, session_id: str, goal_id: str, epoch_id: str,
        owner_type: str, owner_id: str, source: str, event_type: str,
        event_id: str,
    ) -> Optional[Dict[str, Any]]:
        """Atomically claim an exact triggered event; at most one caller wins."""
        values = (session_id, goal_id, epoch_id, owner_type, owner_id, source, event_type, event_id)
        if any(not isinstance(v, str) or not v.strip() for v in values):
            return None
        now = time.time()

        def _do(conn):
            self._terminal_guard_session_mutation(
                conn, session_id=session_id, operation="claim_continuation_lease"
            )
            rows = conn.execute(
                """SELECT lease_id FROM continuation_leases
                   WHERE session_id=? AND goal_id=? AND epoch_id=?
                     AND owner_type=? AND owner_id=? AND source=? AND event_type=?
                     AND event_id=? AND state='triggered' AND expires_at > ?
                     AND budget_remaining > 0""",
                (*values, now),
            ).fetchall()
            if len(rows) != 1:
                return None
            lease_id = rows[0]["lease_id"]
            cur = conn.execute(
                """UPDATE continuation_leases
                   SET state='claimed', claimed_at=?, updated_at=?
                   WHERE lease_id=? AND state='triggered'""",
                (now, now, lease_id),
            )
            if cur.rowcount != 1:
                return None
            row = conn.execute(
                "SELECT * FROM continuation_leases WHERE lease_id=?", (lease_id,)
            ).fetchone()
            return dict(row) if row else None

        return self._execute_write(_do)

    def _transition_continuation_lease(
        self, lease_id: str, *, from_state: str, to_state: str,
        timestamp_column: str, reason: Optional[str] = None,
    ) -> bool:
        now = time.time()

        def _do(conn):
            sql = (
                f"UPDATE continuation_leases SET state=?, {timestamp_column}=?, "
                "updated_at=?, terminal_reason=COALESCE(?, terminal_reason) "
                "WHERE lease_id=? AND state=?"
            )
            return conn.execute(
                sql, (to_state, now, now, reason, lease_id, from_state)
            ).rowcount == 1

        return bool(self._execute_write(_do))

    def mark_continuation_lease_running(self, lease_id: str) -> bool:
        return self._transition_continuation_lease(
            lease_id, from_state="claimed", to_state="running", timestamp_column="running_at"
        )

    def complete_continuation_lease(self, lease_id: str) -> bool:
        return self._transition_continuation_lease(
            lease_id, from_state="running", to_state="completed", timestamp_column="completed_at"
        )

    def cancel_continuation_lease(self, lease_id: str, *, reason: str = "cancelled") -> bool:
        now = time.time()

        def _do(conn):
            return conn.execute(
                """UPDATE continuation_leases
                   SET state='cancelled', cancelled_at=?, updated_at=?, terminal_reason=?
                   WHERE lease_id=? AND state IN ('armed','triggered','claimed')""",
                (now, now, reason, lease_id),
            ).rowcount == 1

        return bool(self._execute_write(_do))

    def cancel_continuation_leases(
        self, *, session_id: str, goal_id: Optional[str] = None,
        reason: str = "cancelled",
    ) -> int:
        now = time.time()

        def _do(conn):
            sql = (
                "UPDATE continuation_leases SET state='cancelled', cancelled_at=?, "
                "updated_at=?, terminal_reason=? WHERE session_id=? "
                "AND state IN ('armed','triggered','claimed')"
            )
            params: list = [now, now, reason, session_id]
            if goal_id is not None:
                sql += " AND goal_id=?"
                params.append(goal_id)
            return conn.execute(sql, params).rowcount

        return int(self._execute_write(_do))

    def expire_continuation_leases(self, *, now: Optional[float] = None) -> int:
        when = float(now if now is not None else time.time())

        def _do(conn):
            return conn.execute(
                """UPDATE continuation_leases
                   SET state='expired', updated_at=?, terminal_reason='lease expired'
                   WHERE expires_at <= ? AND state IN ('armed','triggered','claimed')""",
                (when, when),
            ).rowcount

        return int(self._execute_write(_do))

    def list_continuation_leases(
        self, *, session_id: Optional[str] = None, goal_id: Optional[str] = None,
        owner_type: Optional[str] = None, states: Optional[tuple[str, ...]] = None,
    ) -> list[Dict[str, Any]]:
        sql = "SELECT * FROM continuation_leases WHERE 1=1"
        params: list[Any] = []
        if session_id is not None:
            sql += " AND session_id = ?"
            params.append(session_id)
        if goal_id is not None:
            sql += " AND goal_id = ?"
            params.append(goal_id)
        if owner_type is not None:
            sql += " AND owner_type = ?"
            params.append(owner_type)
        if states:
            placeholders = ",".join("?" for _ in states)
            sql += f" AND state IN ({placeholders})"
            params.extend(states)
        sql += " ORDER BY created_at ASC, lease_id ASC"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return [dict(row) for row in rows]

    def migrate_continuation_leases(
        self, *, old_session_id: str, new_session_id: str, now: Optional[float] = None,
    ) -> int:
        when = float(now if now is not None else time.time())
        if not old_session_id or not new_session_id or old_session_id == new_session_id:
            return 0

        def _do(conn):
            active_states = ("armed", "triggered", "claimed", "running")
            old_active = conn.execute(
                """SELECT 1 FROM continuation_leases
                   WHERE session_id = ? AND state IN (?, ?, ?, ?)
                   LIMIT 1""",
                (old_session_id, *active_states),
            ).fetchone()
            if old_active is None:
                return 0
            child_conflict = conn.execute(
                """SELECT 1 FROM continuation_leases
                   WHERE session_id = ? AND state IN (?, ?, ?, ?)
                   LIMIT 1""",
                (new_session_id, *active_states),
            ).fetchone()
            if child_conflict is not None:
                conn.execute(
                    """UPDATE continuation_leases
                       SET state='cancelled', cancelled_at=?, updated_at=?, terminal_reason=?
                       WHERE session_id IN (?, ?)
                         AND state IN ('armed','triggered','claimed','running')""",
                    (when, when, "compression ownership conflict", old_session_id, new_session_id),
                )
                return -1
            return conn.execute(
                """UPDATE continuation_leases
                   SET session_id=?, updated_at=?
                   WHERE session_id=?
                     AND state IN ('armed','triggered','claimed','running')""",
                (new_session_id, when, old_session_id),
            ).rowcount

        return int(self._execute_write(_do))

    def list_due_timer_continuation_leases(self, *, session_id: str, now: Optional[float] = None) -> list[Dict[str, Any]]:
        when = float(now if now is not None else time.time())
        with self._lock:
            rows = self._conn.execute(
                """SELECT * FROM continuation_leases
                   WHERE session_id = ?
                     AND owner_type = 'timer'
                     AND event_type = 'timer'
                     AND state = 'armed'
                     AND expires_at >= ?
                     AND budget_remaining > 0
                   ORDER BY created_at ASC, lease_id ASC""",
                (session_id, when),
            ).fetchall()
        return [dict(row) for row in rows]

    def release_stale_claimed_continuation_leases(
        self, *, session_id: str, now: Optional[float] = None, stale_after_seconds: float = 30.0,
    ) -> int:
        when = float(now if now is not None else time.time())
        stale_cutoff = when - float(stale_after_seconds)

        def _do(conn):
            return conn.execute(
                """UPDATE continuation_leases
                   SET state='triggered', updated_at=?
                   WHERE session_id = ?
                     AND state='claimed'
                     AND claimed_at IS NOT NULL
                     AND claimed_at <= ?
                     AND expires_at > ?
                     AND budget_remaining > 0""",
                (when, session_id, stale_cutoff, when),
            ).rowcount

        return int(self._execute_write(_do))

    # ── Universal Core execution ledger ──

    def core_get_execution(self, execution_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM core_executions WHERE execution_id=?", (execution_id,)
            ).fetchone()
        return dict(row) if row is not None else None

    def core_list_nonterminal_executions(
        self, execution_class: str, *, limit: int = 100
    ) -> List[Dict[str, Any]]:
        capped = max(1, min(int(limit), 1000))
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM core_executions WHERE execution_class=? "
                "AND terminal_state IS NULL ORDER BY created_at, execution_id LIMIT ?",
                (execution_class, capped),
            ).fetchall()
        return [dict(row) for row in rows]

    def core_list_commands(self, execution_id: str) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM core_execution_commands WHERE execution_id=? "
                "ORDER BY created_at, command_key",
                (execution_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    def core_list_events(
        self, execution_id: str, *, since_sequence: int = 0, limit: int = 1000
    ) -> List[Dict[str, Any]]:
        capped = max(1, min(int(limit), 1000))
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM core_execution_events "
                "WHERE execution_id=? AND sequence>? ORDER BY sequence LIMIT ?",
                (execution_id, int(since_sequence), capped),
            ).fetchall()
        return [dict(row) for row in rows]

    def core_read_execution_page(
        self,
        execution_id: str,
        *,
        after_sequence: int,
        event_kinds: tuple[str, ...],
        limit: int,
    ) -> Optional[Dict[str, Any]]:
        """Read one execution snapshot and bounded event page atomically.

        The explicit deferred transaction fixes the SQLite read snapshot at the
        execution-row SELECT.  A concurrent writer may commit in WAL mode, but
        the commands, observation receipts, watermark, and page below continue
        to describe the same durable point in time.
        """

        placeholders = ",".join("?" for _ in event_kinds)
        with self._lock:
            self._conn.execute("BEGIN")
            try:
                execution = self._conn.execute(
                    "SELECT * FROM core_executions WHERE execution_id=?",
                    (execution_id,),
                ).fetchone()
                if execution is None:
                    self._conn.commit()
                    return None
                read_watermark = max(0, int(execution["next_event_sequence"]) - 1)
                commands = self._conn.execute(
                    "SELECT * FROM core_execution_commands WHERE execution_id=? "
                    "ORDER BY created_at, command_key",
                    (execution_id,),
                ).fetchall()
                observation_events = self._conn.execute(
                    "SELECT * FROM core_execution_events "
                    "WHERE execution_id=? AND sequence<=? "
                    "AND event_kind LIKE 'observation:%' ORDER BY sequence",
                    (execution_id, read_watermark),
                ).fetchall()
                latest_important = self._conn.execute(
                    "SELECT COALESCE(MAX(sequence), 0) AS sequence "
                    "FROM core_execution_events WHERE execution_id=? "
                    "AND sequence<=? AND important=1",
                    (execution_id, read_watermark),
                ).fetchone()
                events = self._conn.execute(
                    "SELECT event.*, ? AS state_revision FROM core_execution_events AS event "
                    "WHERE execution_id=? AND sequence>? AND sequence<=? "
                    f"AND event_kind IN ({placeholders}) "
                    "ORDER BY sequence LIMIT ?",
                    (
                        int(execution["state_revision"]),
                        execution_id,
                        after_sequence,
                        read_watermark,
                        *event_kinds,
                        limit + 1,
                    ),
                ).fetchall()
                result = {
                    "execution": dict(execution),
                    "commands": [dict(row) for row in commands],
                    "observation_events": [dict(row) for row in observation_events],
                    "read_watermark": read_watermark,
                    "latest_important_event_sequence": int(latest_important["sequence"]),
                    "events": [dict(row) for row in events],
                }
                self._conn.commit()
                return result
            except BaseException:
                try:
                    self._conn.rollback()
                except Exception:
                    pass
                raise

    def core_get_event(self, event_id: str) -> Optional[Dict[str, Any]]:
        """Look up one durable event by its globally unique indexed identity."""

        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM core_execution_events WHERE event_id=?", (event_id,)
            ).fetchone()
        return dict(row) if row is not None else None

    def core_latest_important_event_sequence(self, execution_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(MAX(sequence), 0) AS sequence "
                "FROM core_execution_events WHERE execution_id=? AND important=1",
                (execution_id,),
            ).fetchone()
        return int(row["sequence"])

    def core_list_active_attempts_before_epoch(
        self, current_runtime_epoch: int, *, limit: int = 100
    ) -> List[Dict[str, Any]]:
        """List non-terminal active attempts owned by an earlier process epoch."""

        capped = max(1, min(int(limit), 1000))
        with self._lock:
            rows = self._conn.execute(
                """SELECT attempt.* FROM core_execution_attempts AS attempt
                   JOIN core_executions AS execution
                     ON execution.execution_id = attempt.execution_id
                   WHERE attempt.active=1
                     AND attempt.runtime_epoch<?
                     AND execution.terminal_state IS NULL
                   ORDER BY attempt.runtime_epoch, attempt.created_at,
                            attempt.execution_attempt_id
                   LIMIT ?""",
                (int(current_runtime_epoch), capped),
            ).fetchall()
        return [dict(row) for row in rows]

    def core_admit_execution(
        self,
        execution: Dict[str, Any],
        command: Dict[str, Any],
        event: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Atomically admit one execution, its command receipt, and event 1."""

        def _do(conn):
            existing = conn.execute(
                "SELECT * FROM core_executions WHERE execution_id=?",
                (execution["execution_id"],),
            ).fetchone()
            if existing is not None:
                existing_command = conn.execute(
                    "SELECT * FROM core_execution_commands WHERE command_key=?",
                    (command["command_key"],),
                ).fetchone()
                exact = (
                    existing["admission_fingerprint"] == execution["admission_fingerprint"]
                    and existing["responsibility_profile"] == execution["responsibility_profile"]
                    and existing["seam"] == execution["seam"]
                    and existing_command is not None
                    and existing_command["execution_id"] == execution["execution_id"]
                    and existing_command["command_kind"] == command["command_kind"]
                    and existing_command["request_fingerprint"]
                    == command["request_fingerprint"]
                )
                return {"status": "duplicate" if exact else "conflict", "row": dict(existing)}

            conn.execute(
                """INSERT INTO core_executions (
                       execution_id, execution_class, runtime_domain_id, thread_key,
                       parent_execution_id, child_invocation_id,
                       admission_envelope_json, admission_fingerprint,
                       responsibility_profile, seam, execution_phase, cancel_phase,
                       terminal_state, current_attempt_id, next_attempt_ordinal,
                       next_event_sequence, state_revision, terminal_revision,
                       outcome_reference_json, outcome_fingerprint,
                       completion_event_id, completion_enqueued_at,
                       created_at, updated_at, terminal_at
                   ) VALUES (
                       :execution_id, :execution_class, :runtime_domain_id, :thread_key,
                       :parent_execution_id, :child_invocation_id,
                       :admission_envelope_json, :admission_fingerprint,
                       :responsibility_profile, :seam, :execution_phase, :cancel_phase,
                       :terminal_state, NULL, 1, 2, 1, :terminal_revision,
                       :outcome_reference_json, :outcome_fingerprint,
                       NULL, NULL, :created_at, :updated_at, :terminal_at
                   )""",
                execution,
            )
            conn.execute(
                """INSERT INTO core_execution_commands (
                       command_key, runtime_domain_id, request_id, execution_id,
                       command_kind, request_fingerprint, disposition, result_json,
                       created_at, applied_at
                   ) VALUES (
                       :command_key, :runtime_domain_id, :request_id, :execution_id,
                       :command_kind, :request_fingerprint, :disposition, :result_json,
                       :created_at, :applied_at
                   )""",
                command,
            )
            conn.execute(
                """INSERT INTO core_execution_events (
                       execution_id, sequence, event_id, event_kind,
                       execution_attempt_id, payload_json, payload_fingerprint,
                       important, created_at
                   ) VALUES (
                       :execution_id, 1, :event_id, :event_kind,
                       :execution_attempt_id, :payload_json, :payload_fingerprint,
                       :important, :created_at
                   )""",
                event,
            )
            row = conn.execute(
                "SELECT * FROM core_executions WHERE execution_id=?",
                (execution["execution_id"],),
            ).fetchone()
            return {"status": "inserted", "row": dict(row)}

        return self._execute_write(_do)

    def core_append_projection_event(
        self,
        execution_id: str,
        *,
        execution_attempt_id: str,
        event: Dict[str, Any],
        max_events: int,
        max_bytes: int,
    ) -> Dict[str, Any]:
        """Append bounded non-authoritative UI projection without revising state."""

        def _do(conn):
            persisted_event = event
            existing = conn.execute(
                "SELECT payload_fingerprint FROM core_execution_events WHERE event_id=?",
                (persisted_event["event_id"],),
            ).fetchone()
            if existing is not None:
                exact = existing["payload_fingerprint"] == persisted_event["payload_fingerprint"]
                return {"status": "duplicate" if exact else "conflict"}
            current = conn.execute(
                "SELECT next_event_sequence,current_attempt_id,terminal_state "
                "FROM core_executions WHERE execution_id=?",
                (execution_id,),
            ).fetchone()
            if current is None:
                return {"status": "not_found"}
            attempt = conn.execute(
                "SELECT active FROM core_execution_attempts "
                "WHERE execution_id=? AND execution_attempt_id=?",
                (execution_id, execution_attempt_id),
            ).fetchone()
            if (
                current["terminal_state"] is not None
                or current["current_attempt_id"] != execution_attempt_id
                or attempt is None
                or int(attempt["active"]) != 1
            ):
                return {"status": "stale_attempt"}
            usage = conn.execute(
                "SELECT COUNT(*) AS event_count, "
                "COALESCE(SUM(LENGTH(CAST(payload_json AS BLOB))),0) AS byte_count "
                "FROM core_execution_events WHERE execution_id=? "
                "AND event_kind LIKE 'projection.%'",
                (execution_id,),
            ).fetchone()
            payload_bytes = len(persisted_event["payload_json"].encode("utf-8"))
            exhausted = (
                int(usage["event_count"]) >= max_events
                or int(usage["byte_count"]) + payload_bytes > max_bytes
            )
            if exhausted:
                truncated_id = f"projection:{execution_id}:truncated"
                if conn.execute(
                    "SELECT 1 FROM core_execution_events WHERE event_id=?",
                    (truncated_id,),
                ).fetchone() is not None:
                    return {"status": "exhausted"}
                persisted_event = {
                    **persisted_event,
                    "event_id": truncated_id,
                    "event_kind": "projection.truncated",
                    "payload_json": '{"reason":"execution_projection_limit"}',
                    "payload_fingerprint": hashlib.sha256(
                        b'{"reason":"execution_projection_limit"}'
                    ).hexdigest(),
                }
            sequence = int(current["next_event_sequence"])
            changed = conn.execute(
                "UPDATE core_executions SET next_event_sequence=? "
                "WHERE execution_id=? AND next_event_sequence=? "
                "AND current_attempt_id=? AND terminal_state IS NULL",
                (sequence + 1, execution_id, sequence, execution_attempt_id),
            ).rowcount
            if changed != 1:
                return {"status": "stale_attempt"}
            conn.execute(
                "INSERT INTO core_execution_events "
                "(execution_id,sequence,event_id,event_kind,execution_attempt_id,"
                "payload_json,payload_fingerprint,important,created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                (
                    execution_id,
                    sequence,
                    persisted_event["event_id"],
                    persisted_event["event_kind"],
                    execution_attempt_id,
                    persisted_event["payload_json"],
                    persisted_event["payload_fingerprint"],
                    0,
                    persisted_event["created_at"],
                ),
            )
            return {
                "status": "truncated" if exhausted else "applied",
                "sequence": sequence,
            }

        return self._execute_write(_do)

    def core_admit_queued_attempt(
        self,
        execution: Dict[str, Any],
        admit_command: Dict[str, Any],
        admit_event: Dict[str, Any],
        queue_command: Dict[str, Any],
        queue_event: Dict[str, Any],
        attempt: Dict[str, Any],
        attempt_event: Dict[str, Any],
        *,
        inject_failure_at: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Atomically admit, queue, and allocate the initial fenced attempt."""

        def _command_matches(row, expected):
            return row is not None and all(
                row[key] == expected[key]
                for key in (
                    "execution_id",
                    "command_kind",
                    "request_fingerprint",
                )
            )

        def _attempt_matches(row):
            return row is not None and all(
                row[key] == attempt[key]
                for key in (
                    "execution_id",
                    "runtime_epoch",
                    "owner_generation",
                    "agent_generation",
                    "lane",
                    "worker_id",
                )
            )

        def _insert_command(conn, command):
            conn.execute(
                """INSERT INTO core_execution_commands (
                       command_key, runtime_domain_id, request_id, execution_id,
                       command_kind, request_fingerprint, disposition, result_json,
                       created_at, applied_at
                   ) VALUES (
                       :command_key, :runtime_domain_id, :request_id, :execution_id,
                       :command_kind, :request_fingerprint, :disposition, :result_json,
                       :created_at, :applied_at
                   )""",
                command,
            )

        def _insert_event(conn, sequence, event):
            conn.execute(
                """INSERT INTO core_execution_events (
                       execution_id, sequence, event_id, event_kind,
                       execution_attempt_id, payload_json, payload_fingerprint,
                       important, created_at
                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    event["execution_id"],
                    sequence,
                    event["event_id"],
                    event["event_kind"],
                    event.get("execution_attempt_id"),
                    event["payload_json"],
                    event["payload_fingerprint"],
                    event["important"],
                    event["created_at"],
                ),
            )

        def _do(conn):
            existing = conn.execute(
                "SELECT * FROM core_executions WHERE execution_id=?",
                (execution["execution_id"],),
            ).fetchone()
            if existing is not None:
                durable_admit = conn.execute(
                    "SELECT * FROM core_execution_commands WHERE command_key=?",
                    (admit_command["command_key"],),
                ).fetchone()
                durable_queue = conn.execute(
                    "SELECT * FROM core_execution_commands WHERE command_key=?",
                    (queue_command["command_key"],),
                ).fetchone()
                durable_attempt = conn.execute(
                    "SELECT * FROM core_execution_attempts WHERE execution_attempt_id=?",
                    (attempt["execution_attempt_id"],),
                ).fetchone()
                exact = (
                    existing["admission_fingerprint"]
                    == execution["admission_fingerprint"]
                    and existing["responsibility_profile"]
                    == execution["responsibility_profile"]
                    and existing["seam"] == execution["seam"]
                    and existing["current_attempt_id"]
                    == attempt["execution_attempt_id"]
                    and _command_matches(durable_admit, admit_command)
                    and _command_matches(durable_queue, queue_command)
                    and _attempt_matches(durable_attempt)
                )
                return {
                    "status": "duplicate" if exact else "conflict",
                    "row": dict(existing),
                    "attempt": None
                    if durable_attempt is None
                    else dict(durable_attempt),
                }

            conn.execute(
                """INSERT INTO core_executions (
                       execution_id, execution_class, runtime_domain_id, thread_key,
                       parent_execution_id, child_invocation_id,
                       admission_envelope_json, admission_fingerprint,
                       responsibility_profile, seam, execution_phase, cancel_phase,
                       terminal_state, current_attempt_id, next_attempt_ordinal,
                       next_event_sequence, state_revision, terminal_revision,
                       outcome_reference_json, outcome_fingerprint,
                       completion_event_id, completion_enqueued_at,
                       created_at, updated_at, terminal_at
                   ) VALUES (
                       :execution_id, :execution_class, :runtime_domain_id, :thread_key,
                       :parent_execution_id, :child_invocation_id,
                       :admission_envelope_json, :admission_fingerprint,
                       :responsibility_profile, :seam, :execution_phase, :cancel_phase,
                       :terminal_state, :current_attempt_id, :next_attempt_ordinal,
                       :next_event_sequence, :state_revision, :terminal_revision,
                       :outcome_reference_json, :outcome_fingerprint,
                       NULL, NULL, :created_at, :updated_at, :terminal_at
                   )""",
                execution,
            )
            if inject_failure_at == "after_execution":
                raise RuntimeError("injected Core atomic admission failure")

            _insert_command(conn, admit_command)
            _insert_event(conn, 1, admit_event)
            if inject_failure_at == "after_admit_command":
                raise RuntimeError("injected Core atomic admission failure")

            _insert_command(conn, queue_command)
            _insert_event(conn, 2, queue_event)
            if inject_failure_at == "after_queue_command":
                raise RuntimeError("injected Core atomic admission failure")

            attempt_values = {**attempt, "attempt_ordinal": 1}
            conn.execute(
                """INSERT INTO core_execution_attempts (
                       execution_attempt_id, execution_id, attempt_ordinal,
                       runtime_epoch, owner_generation, agent_generation,
                       lane, worker_id, phase, active, created_at
                   ) VALUES (
                       :execution_attempt_id, :execution_id, :attempt_ordinal,
                       :runtime_epoch, :owner_generation, :agent_generation,
                       :lane, :worker_id, :phase, 1, :created_at
                   )""",
                attempt_values,
            )
            _insert_event(conn, 3, attempt_event)
            if inject_failure_at == "after_attempt":
                raise RuntimeError("injected Core atomic admission failure")

            row = conn.execute(
                "SELECT * FROM core_executions WHERE execution_id=?",
                (execution["execution_id"],),
            ).fetchone()
            attempt_row = conn.execute(
                "SELECT * FROM core_execution_attempts WHERE execution_attempt_id=?",
                (attempt["execution_attempt_id"],),
            ).fetchone()
            return {
                "status": "inserted",
                "row": dict(row),
                "attempt": dict(attempt_row),
            }

        return self._execute_write(_do)

    def core_apply_execution_state(
        self,
        execution_id: str,
        *,
        expected_state_revision: int,
        state: Dict[str, Any],
        event: Dict[str, Any],
        command: Optional[Dict[str, Any]] = None,
        inject_failure: bool = False,
    ) -> Dict[str, Any]:
        """Atomically persist one reducer result, receipt, and ordered event."""

        def _do(conn):
            if command is not None:
                existing_command = conn.execute(
                    "SELECT * FROM core_execution_commands WHERE command_key=?",
                    (command["command_key"],),
                ).fetchone()
                if existing_command is not None:
                    exact = (
                        existing_command["execution_id"] == execution_id
                        and existing_command["command_kind"] == command["command_kind"]
                        and existing_command["request_fingerprint"]
                        == command["request_fingerprint"]
                    )
                    return {"status": "duplicate" if exact else "conflict"}

            existing_event = conn.execute(
                "SELECT payload_fingerprint FROM core_execution_events WHERE event_id=?",
                (event["event_id"],),
            ).fetchone()
            if existing_event is not None:
                exact = existing_event["payload_fingerprint"] == event["payload_fingerprint"]
                return {"status": "duplicate" if exact else "conflict"}

            current = conn.execute(
                "SELECT state_revision, next_event_sequence, runtime_domain_id FROM core_executions "
                "WHERE execution_id=?",
                (execution_id,),
            ).fetchone()
            if current is None:
                return {"status": "not_found"}
            if current["state_revision"] != expected_state_revision:
                return {"status": "stale_revision"}
            sequence = current["next_event_sequence"]
            changed = conn.execute(
                """UPDATE core_executions SET
                       execution_phase=:execution_phase,
                       cancel_phase=:cancel_phase,
                       terminal_state=:terminal_state,
                       terminal_revision=:terminal_revision,
                       outcome_reference_json=:outcome_reference_json,
                       outcome_fingerprint=:outcome_fingerprint,
                       terminal_at=:terminal_at,
                       updated_at=:updated_at,
                       next_event_sequence=:next_event_sequence,
                       state_revision=:next_state_revision
                   WHERE execution_id=:execution_id
                     AND state_revision=:expected_state_revision""",
                {
                    **state,
                    "execution_id": execution_id,
                    "next_event_sequence": sequence + 1,
                    "next_state_revision": expected_state_revision + 1,
                    "expected_state_revision": expected_state_revision,
                },
            ).rowcount
            if changed != 1:
                return {"status": "stale_revision"}
            if command is not None:
                conn.execute(
                    """INSERT INTO core_execution_commands (
                           command_key, runtime_domain_id, request_id, execution_id,
                           command_kind, request_fingerprint, disposition, result_json,
                           created_at, applied_at
                       ) VALUES (
                           :command_key, :runtime_domain_id, :request_id, :execution_id,
                           :command_kind, :request_fingerprint, :disposition, :result_json,
                           :created_at, :applied_at
                       )""",
                    command,
                )
            conn.execute(
                """INSERT INTO core_execution_events (
                       execution_id, sequence, event_id, event_kind,
                       execution_attempt_id, payload_json, payload_fingerprint,
                       important, created_at
                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    execution_id,
                    sequence,
                    event["event_id"],
                    event["event_kind"],
                    event.get("execution_attempt_id"),
                    event["payload_json"],
                    event["payload_fingerprint"],
                    event["important"],
                    event["created_at"],
                ),
            )
            if state["terminal_state"] is not None:
                pending = conn.execute(
                    "SELECT * FROM core_approvals WHERE execution_id=? AND state='pending' "
                    "ORDER BY approval_id",
                    (execution_id,),
                ).fetchall()
                if pending:
                    domain_id = current["runtime_domain_id"]
                    conn.execute(
                        "INSERT INTO core_approval_set_revisions"
                        "(runtime_domain_id,approval_set_revision) VALUES (?,0) "
                        "ON CONFLICT(runtime_domain_id) DO NOTHING",
                        (domain_id,),
                    )
                    for approval in pending:
                        conn.execute(
                            "UPDATE core_approvals SET state='invalidated',"
                            "approval_revision=approval_revision+1,resolved_choice=NULL,"
                            "resolved_at=? WHERE approval_id=? AND state='pending'",
                            (state["terminal_at"], approval["approval_id"]),
                        )
                        invalidated = conn.execute(
                            "SELECT * FROM core_approvals WHERE approval_id=?",
                            (approval["approval_id"],),
                        ).fetchone()
                        conn.execute(
                            "UPDATE core_approval_set_revisions SET "
                            "approval_set_revision=approval_set_revision+1 "
                            "WHERE runtime_domain_id=?",
                            (domain_id,),
                        )
                        set_revision = int(conn.execute(
                            "SELECT approval_set_revision FROM core_approval_set_revisions "
                            "WHERE runtime_domain_id=?",
                            (domain_id,),
                        ).fetchone()[0])
                        conn.execute(
                            "UPDATE core_adoption_domains SET approval_set_revision=? "
                            "WHERE runtime_domain_id=?",
                            (set_revision, domain_id),
                        )
                        conn.execute(
                            "INSERT INTO core_approval_versions "
                            "(runtime_domain_id,approval_set_revision,approval_id,approval_revision,"
                            "execution_id,state,choices_json,public_detail,resolved_choice,reason,recorded_at) "
                            "VALUES (?,?,?,?,?,'invalidated',?,?,NULL,'terminal',?)",
                            (
                                domain_id,
                                set_revision,
                                invalidated["approval_id"],
                                invalidated["approval_revision"],
                                execution_id,
                                invalidated["choices_json"],
                                invalidated["public_detail"],
                                state["terminal_at"],
                            ),
                        )
            if state["terminal_state"] is not None and event.get(
                "execution_attempt_id"
            ):
                conn.execute(
                    """UPDATE core_execution_attempts
                       SET active=0, phase='terminal', terminal_state=?, terminal_at=?
                       WHERE execution_id=? AND execution_attempt_id=? AND active=1""",
                    (
                        state["terminal_state"],
                        state["terminal_at"],
                        execution_id,
                        event["execution_attempt_id"],
                    ),
                )
            if inject_failure:
                raise RuntimeError("injected Core ledger failure")
            return {"status": "applied", "sequence": sequence}

        return self._execute_write(_do)

    def core_allocate_attempt(
        self,
        execution_id: str,
        attempt: Dict[str, Any],
        event: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Allocate one active fenced attempt for an execution."""

        def _do(conn):
            execution = conn.execute(
                "SELECT * FROM core_executions WHERE execution_id=?", (execution_id,)
            ).fetchone()
            if execution is None:
                return {"status": "not_found"}
            existing = conn.execute(
                "SELECT * FROM core_execution_attempts WHERE execution_attempt_id=?",
                (attempt["execution_attempt_id"],),
            ).fetchone()
            if existing is not None:
                exact = all(existing[key] == attempt[key] for key in (
                    "execution_id", "runtime_epoch", "owner_generation",
                    "agent_generation", "lane", "worker_id"
                ))
                return {"status": "duplicate" if exact else "conflict", "row": dict(existing)}
            active = conn.execute(
                "SELECT execution_attempt_id FROM core_execution_attempts "
                "WHERE execution_id=? AND active=1",
                (execution_id,),
            ).fetchone()
            if active is not None:
                return {"status": "active_exists"}
            ordinal = execution["next_attempt_ordinal"]
            values = {**attempt, "attempt_ordinal": ordinal}
            conn.execute(
                """INSERT INTO core_execution_attempts (
                       execution_attempt_id, execution_id, attempt_ordinal,
                       runtime_epoch, owner_generation, agent_generation,
                       lane, worker_id, phase, active, created_at
                   ) VALUES (
                       :execution_attempt_id, :execution_id, :attempt_ordinal,
                       :runtime_epoch, :owner_generation, :agent_generation,
                       :lane, :worker_id, :phase, 1, :created_at
                   )""",
                values,
            )
            sequence = execution["next_event_sequence"]
            conn.execute(
                "UPDATE core_executions SET current_attempt_id=?, "
                "next_attempt_ordinal=?, next_event_sequence=?, updated_at=?, "
                "state_revision=state_revision+1 WHERE execution_id=?",
                (
                    attempt["execution_attempt_id"],
                    ordinal + 1,
                    sequence + 1,
                    attempt["created_at"],
                    execution_id,
                ),
            )
            conn.execute(
                """INSERT INTO core_execution_events (
                       execution_id, sequence, event_id, event_kind,
                       execution_attempt_id, payload_json, payload_fingerprint,
                       important, created_at
                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    execution_id,
                    sequence,
                    event["event_id"],
                    event["event_kind"],
                    event["execution_attempt_id"],
                    event["payload_json"],
                    event["payload_fingerprint"],
                    event["important"],
                    event["created_at"],
                ),
            )
            row = conn.execute(
                "SELECT * FROM core_execution_attempts WHERE execution_attempt_id=?",
                (attempt["execution_attempt_id"],),
            ).fetchone()
            return {"status": "inserted", "row": dict(row)}

        return self._execute_write(_do)

    def core_mark_completion_enqueued(
        self,
        execution_id: str,
        *,
        terminal_revision: int,
        completion_event_id: str,
        enqueued_at: float,
    ) -> str:
        def _do(conn):
            row = conn.execute(
                "SELECT terminal_state, terminal_revision, completion_event_id "
                "FROM core_executions WHERE execution_id=?",
                (execution_id,),
            ).fetchone()
            if row is None:
                return "not_found"
            if row["terminal_state"] is None or row["terminal_revision"] != terminal_revision:
                return "conflict"
            if row["completion_event_id"] is not None:
                return "duplicate" if row["completion_event_id"] == completion_event_id else "conflict"
            conn.execute(
                "UPDATE core_executions SET completion_event_id=?, "
                "completion_enqueued_at=?, updated_at=? WHERE execution_id=?",
                (completion_event_id, enqueued_at, enqueued_at, execution_id),
            )
            return "applied"

        return str(self._execute_write(_do))

    def core_list_terminal_without_completion(self, limit: int = 100) -> List[Dict[str, Any]]:
        capped = max(1, min(int(limit), 1000))
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM core_executions WHERE terminal_state IS NOT NULL "
                "AND completion_enqueued_at IS NULL ORDER BY terminal_at, execution_id LIMIT ?",
                (capped,),
            ).fetchall()
        return [dict(row) for row in rows]

    # ── Shared durable background completion ledger ──

    def enqueue_completion_event(self, event: Dict[str, Any]) -> bool:
        event_id = str(event.get("completion_event_id") or "")
        fingerprint = str(event.get("immutable_fingerprint") or "")
        if not event_id or not fingerprint:
            return False
        now = time.time()

        def _do(conn):
            existing = conn.execute(
                "SELECT immutable_fingerprint FROM completion_events WHERE completion_event_id=?",
                (event_id,),
            ).fetchone()
            if existing is not None:
                return existing["immutable_fingerprint"] == fingerprint
            try:
                conn.execute(
                    """INSERT INTO completion_events (
                           completion_event_id, work_type, work_id,
                           producer_kind, work_class, owner_scope, event_kind,
                           definition_id, occurrence_id, delivery_mode,
                           delivery_targets_json, terminal_revision,
                           origin_session_id, origin_session_generation, spawn_turn_id,
                           goal_id, epoch_id, terminal_state, outcome_reference_json,
                           immutable_fingerprint, created_at, updated_at, delivery_state
                       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending')""",
                    (
                        event_id, event["work_type"], event["work_id"],
                        event["producer_kind"], event["work_class"],
                        event["owner_scope"], event["event_kind"],
                        event.get("definition_id"), event.get("occurrence_id"),
                        event["delivery_mode"], event["delivery_targets_json"],
                        event["terminal_revision"], event["origin_session_id"],
                        event["origin_session_generation"], event["spawn_turn_id"],
                        event.get("goal_id"), event.get("epoch_id"),
                        event["terminal_state"], event["outcome_reference_json"],
                        fingerprint, event["created_at"], now,
                    ),
                )
                barrier = conn.execute(
                    "SELECT 1 FROM terminal_executions WHERE session_id=? "
                    "AND resume_barrier_state IN ('manual_required','acknowledged') "
                    "LIMIT 1",
                    (event["origin_session_id"],),
                ).fetchone()
                if barrier is not None:
                    conn.execute(
                        """UPDATE completion_events SET
                               delivery_state='disposed', disposed_at=?, updated_at=?,
                               user_visible_disposition='suppressed',
                               last_error_category='terminal_manual_barrier'
                           WHERE completion_event_id=?""",
                        (now, now, event_id),
                    )
            except (KeyError, sqlite3.IntegrityError, TypeError, ValueError):
                return False
            return True

        return bool(self._execute_write(_do))

    def get_completion_event(self, completion_event_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM completion_events WHERE completion_event_id=?",
                (completion_event_id,),
            ).fetchone()
        return dict(row) if row is not None else None

    def list_pending_completion_events(
        self, *, now: Optional[float] = None, limit: int = 100
    ) -> List[Dict[str, Any]]:
        """List replayable session-inbox events without claiming them."""
        current = float(time.time() if now is None else now)
        capped = max(1, min(int(limit), 1000))
        with self._lock:
            cursor = self._conn.execute(
                """SELECT * FROM completion_events
                   WHERE delivery_mode = 'session_inbox'
                     AND (delivery_state = 'pending'
                          OR (delivery_state = 'claimed'
                              AND COALESCE(claim_expires_at, 0) <= ?))
                   ORDER BY created_at ASC, completion_event_id ASC
                   LIMIT ?""",
                (current, capped),
            )
            return [dict(row) for row in cursor.fetchall()]

    def claim_completion_event(
        self,
        *,
        completion_event_id: str,
        origin_session_id: str,
        origin_session_generation: str,
        claimant_id: str,
        claim_id: str,
        lease_seconds: float = 30.0,
        now: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """Claim one exact session-inbox event, including expired-lease replay."""
        current = float(time.time() if now is None else now)
        lease_until = current + max(float(lease_seconds), 1.0)

        def _do(conn):
            self._terminal_guard_session_mutation(
                conn,
                session_id=origin_session_id,
                operation="claim_completion_event",
            )
            changed = conn.execute(
                """UPDATE completion_events
                   SET delivery_state = 'claimed',
                       claim_id = ?, claimant_id = ?, claimed_at = ?,
                       claim_expires_at = ?,
                       delivery_attempts = delivery_attempts + 1,
                       updated_at = ?, last_error_category = NULL
                   WHERE completion_event_id = ?
                     AND delivery_mode = 'session_inbox'
                     AND origin_session_id = ?
                     AND origin_session_generation = ?
                     AND (delivery_state = 'pending'
                          OR (delivery_state = 'claimed'
                              AND COALESCE(claim_expires_at, 0) <= ?))""",
                (
                    claim_id,
                    claimant_id,
                    current,
                    lease_until,
                    current,
                    completion_event_id,
                    origin_session_id,
                    origin_session_generation,
                    current,
                ),
            ).rowcount
            if changed != 1:
                return None
            row = conn.execute(
                "SELECT * FROM completion_events WHERE completion_event_id = ?",
                (completion_event_id,),
            ).fetchone()
            return dict(row) if row else None

        return self._execute_write(_do)

    def claim_next_completion_event(
        self, *, origin_session_id: str, origin_session_generation: str,
        claimant_id: str, claim_id: str, lease_seconds: float,
        now: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        fields = (origin_session_id, origin_session_generation, claimant_id, claim_id)
        if any(not isinstance(value, str) or not value.strip() for value in fields):
            return None
        try:
            lease = float(lease_seconds)
        except (TypeError, ValueError):
            return None
        if lease <= 0:
            return None
        when = float(time.time() if now is None else now)

        def _do(conn):
            self._terminal_guard_session_mutation(
                conn,
                session_id=origin_session_id,
                operation="claim_next_completion_event",
            )
            conn.execute(
                """UPDATE completion_events
                   SET delivery_state='pending', claim_id=NULL, claimant_id=NULL,
                       claimed_at=NULL, claim_expires_at=NULL, updated_at=?
                   WHERE delivery_state='claimed' AND claim_expires_at <= ?""",
                (when, when),
            )
            row = conn.execute(
                """SELECT completion_event_id FROM completion_events
                   WHERE origin_session_id=? AND origin_session_generation=?
                     AND delivery_state='pending'
                   ORDER BY created_at ASC, completion_event_id ASC LIMIT 1""",
                (origin_session_id, origin_session_generation),
            ).fetchone()
            if row is None:
                return None
            event_id = row["completion_event_id"]
            changed = conn.execute(
                """UPDATE completion_events
                   SET delivery_state='claimed', claim_id=?, claimant_id=?,
                       claimed_at=?, claim_expires_at=?, updated_at=?,
                       delivery_attempts=delivery_attempts+1
                   WHERE completion_event_id=? AND delivery_state='pending'""",
                (claim_id, claimant_id, when, when + lease, when, event_id),
            ).rowcount
            if changed != 1:
                return None
            claimed = conn.execute(
                "SELECT * FROM completion_events WHERE completion_event_id=?",
                (event_id,),
            ).fetchone()
            return dict(claimed) if claimed is not None else None

        return self._execute_write(_do)

    def record_completion_disposition(
        self, completion_event_id: str, claim_id: str, *,
        disposition: str, message_id: Optional[str],
        now: Optional[float] = None,
    ) -> bool:
        when = float(time.time() if now is None else now)

        def _do(conn):
            row = conn.execute(
                """SELECT delivery_state, claim_id, user_visible_disposition, message_id
                   FROM completion_events WHERE completion_event_id=?""",
                (completion_event_id,),
            ).fetchone()
            if row is None or row["claim_id"] != claim_id:
                return False
            if row["delivery_state"] in {"disposed", "acknowledged"}:
                return row["user_visible_disposition"] == disposition and row["message_id"] == message_id
            if row["delivery_state"] != "claimed":
                return False
            return conn.execute(
                """UPDATE completion_events
                   SET delivery_state='disposed', user_visible_disposition=?,
                       message_id=?, disposed_at=?, updated_at=?
                   WHERE completion_event_id=? AND delivery_state='claimed' AND claim_id=?""",
                (disposition, message_id, when, when, completion_event_id, claim_id),
            ).rowcount == 1

        return bool(self._execute_write(_do))

    def acknowledge_completion_event(
        self, completion_event_id: str, claim_id: str,
        *, now: Optional[float] = None,
    ) -> bool:
        when = float(time.time() if now is None else now)

        def _do(conn):
            row = conn.execute(
                "SELECT delivery_state, claim_id FROM completion_events WHERE completion_event_id=?",
                (completion_event_id,),
            ).fetchone()
            if row is None or row["claim_id"] != claim_id:
                return False
            if row["delivery_state"] == "acknowledged":
                return True
            if row["delivery_state"] != "disposed":
                return False
            return conn.execute(
                """UPDATE completion_events
                   SET delivery_state='acknowledged', acknowledged_at=?, updated_at=?
                   WHERE completion_event_id=? AND delivery_state='disposed' AND claim_id=?""",
                (when, when, completion_event_id, claim_id),
            ).rowcount == 1

        return bool(self._execute_write(_do))

    def record_completion_cleanup_state(
        self, completion_event_id: str, cleanup_state: str, *,
        error_category: Optional[str] = None, now: Optional[float] = None,
    ) -> bool:
        """Record cleanup separately without mutating the logical outcome."""
        allowed = {"requested", "succeeded", "timed_out", "failed", "orphaned"}
        if cleanup_state not in allowed:
            return False
        when = float(time.time() if now is None else now)

        def _do(conn):
            row = conn.execute(
                "SELECT cleanup_state FROM completion_events WHERE completion_event_id=?",
                (completion_event_id,),
            ).fetchone()
            if row is None:
                return False
            current = row["cleanup_state"]
            if current in {"succeeded", "timed_out", "failed", "orphaned"}:
                return current == cleanup_state
            if current not in {None, "requested"}:
                return False
            return conn.execute(
                """UPDATE completion_events
                   SET cleanup_state=?, cleanup_updated_at=?, cleanup_error_category=?,
                       updated_at=? WHERE completion_event_id=?""",
                (cleanup_state, when, error_category, when, completion_event_id),
            ).rowcount == 1

        return bool(self._execute_write(_do))

    # ── Meta key/value (for scheduler bookkeeping) ──

    def get_meta(self, key: str) -> Optional[str]:
        """Read a value from the state_meta key/value store."""
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM state_meta WHERE key = ?", (key,)
            ).fetchone()
        if row is None:
            return None
        return row["value"] if isinstance(row, sqlite3.Row) else row[0]

    def set_meta(self, key: str, value: str) -> None:
        """Write a value to the state_meta key/value store."""
        def _do(conn):
            conn.execute(
                "INSERT INTO state_meta (key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value),
            )
        self._execute_write(_do)

    def apply_telegram_topic_migration(self) -> None:
        """Create Telegram DM topic-mode tables on explicit /topic opt-in.

        This migration is deliberately not part of automatic SessionDB startup
        reconciliation. Operators must be able to upgrade Hermes, keep the old
        Telegram bot behavior running, and only mutate topic-mode state when the
        user executes /topic to opt into the feature.

        Schema versions:
          v1 — initial shape (no ON DELETE CASCADE on session_id FK)
          v2 — session_id FK gets ON DELETE CASCADE so session pruning
               automatically clears bindings.
        """
        def _do(conn):
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS telegram_dm_topic_mode (
                    chat_id TEXT PRIMARY KEY,
                    user_id TEXT NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    activated_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    has_topics_enabled INTEGER,
                    allows_users_to_create_topics INTEGER,
                    capability_checked_at REAL,
                    intro_message_id TEXT,
                    pinned_message_id TEXT
                );

                CREATE TABLE IF NOT EXISTS telegram_dm_topic_bindings (
                    chat_id TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    session_key TEXT NOT NULL,
                    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
                    managed_mode TEXT NOT NULL DEFAULT 'auto',
                    linked_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    PRIMARY KEY (chat_id, thread_id)
                );

                CREATE UNIQUE INDEX IF NOT EXISTS idx_telegram_dm_topic_bindings_session
                ON telegram_dm_topic_bindings(session_id);

                CREATE INDEX IF NOT EXISTS idx_telegram_dm_topic_bindings_user
                ON telegram_dm_topic_bindings(user_id, chat_id);
                """
            )

            # v1 → v2: rebuild telegram_dm_topic_bindings if its session_id FK
            # lacks ON DELETE CASCADE. SQLite can't ALTER a foreign key, so we
            # rebuild the table. Only runs once per DB (version gate).
            current = conn.execute(
                "SELECT value FROM state_meta WHERE key = ?",
                ("telegram_dm_topic_schema_version",),
            ).fetchone()
            current_version = int(current[0]) if current and str(current[0]).isdigit() else 0
            if current_version < 2:
                fk_rows = conn.execute(
                    "PRAGMA foreign_key_list('telegram_dm_topic_bindings')"
                ).fetchall()
                needs_rebuild = any(
                    row[2] == "sessions" and (row[6] or "") != "CASCADE"
                    for row in fk_rows
                )
                if needs_rebuild:
                    conn.executescript(
                        """
                        CREATE TABLE telegram_dm_topic_bindings_new (
                            chat_id TEXT NOT NULL,
                            thread_id TEXT NOT NULL,
                            user_id TEXT NOT NULL,
                            session_key TEXT NOT NULL,
                            session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
                            managed_mode TEXT NOT NULL DEFAULT 'auto',
                            linked_at REAL NOT NULL,
                            updated_at REAL NOT NULL,
                            PRIMARY KEY (chat_id, thread_id)
                        );
                        INSERT INTO telegram_dm_topic_bindings_new
                            SELECT chat_id, thread_id, user_id, session_key,
                                   session_id, managed_mode, linked_at, updated_at
                            FROM telegram_dm_topic_bindings;
                        DROP TABLE telegram_dm_topic_bindings;
                        ALTER TABLE telegram_dm_topic_bindings_new
                            RENAME TO telegram_dm_topic_bindings;
                        CREATE UNIQUE INDEX idx_telegram_dm_topic_bindings_session
                            ON telegram_dm_topic_bindings(session_id);
                        CREATE INDEX idx_telegram_dm_topic_bindings_user
                            ON telegram_dm_topic_bindings(user_id, chat_id);
                        """
                    )

            conn.execute(
                "INSERT INTO state_meta (key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                ("telegram_dm_topic_schema_version", "2"),
            )
        self._execute_write(_do)

    def enable_telegram_topic_mode(
        self,
        *,
        chat_id: str,
        user_id: str,
        has_topics_enabled: Optional[bool] = None,
        allows_users_to_create_topics: Optional[bool] = None,
    ) -> None:
        """Enable Telegram DM topic mode for one private chat/user.

        This method intentionally owns the explicit topic migration. Ordinary
        SessionDB startup must not create these side tables.
        """
        self.apply_telegram_topic_migration()
        now = time.time()

        def _to_int(value: Optional[bool]) -> Optional[int]:
            if value is None:
                return None
            return 1 if value else 0

        def _do(conn):
            conn.execute(
                """
                INSERT INTO telegram_dm_topic_mode (
                    chat_id, user_id, enabled, activated_at, updated_at,
                    has_topics_enabled, allows_users_to_create_topics,
                    capability_checked_at
                ) VALUES (?, ?, 1, ?, ?, ?, ?, ?)
                ON CONFLICT(chat_id) DO UPDATE SET
                    user_id = excluded.user_id,
                    enabled = 1,
                    updated_at = excluded.updated_at,
                    has_topics_enabled = excluded.has_topics_enabled,
                    allows_users_to_create_topics = excluded.allows_users_to_create_topics,
                    capability_checked_at = excluded.capability_checked_at
                """,
                (
                    str(chat_id),
                    str(user_id),
                    now,
                    now,
                    _to_int(has_topics_enabled),
                    _to_int(allows_users_to_create_topics),
                    now,
                ),
            )
        self._execute_write(_do)

    def disable_telegram_topic_mode(
        self,
        *,
        chat_id: str,
        clear_bindings: bool = True,
    ) -> None:
        """Disable Telegram DM topic mode for one private chat.

        When ``clear_bindings`` is True (default) the (chat_id, thread_id)
        bindings for this chat are also cleared so re-enabling later
        starts from a clean slate. Set to False if the operator wants to
        preserve bindings for a later re-enable.

        Never creates the topic-mode tables from scratch; if they don't
        exist there is nothing to disable and the call is a no-op.
        """
        def _do(conn):
            try:
                conn.execute(
                    "UPDATE telegram_dm_topic_mode SET enabled = 0, updated_at = ? "
                    "WHERE chat_id = ?",
                    (time.time(), str(chat_id)),
                )
                if clear_bindings:
                    conn.execute(
                        "DELETE FROM telegram_dm_topic_bindings WHERE chat_id = ?",
                        (str(chat_id),),
                    )
            except sqlite3.OperationalError:
                # Tables don't exist yet — nothing to disable.
                return
        self._execute_write(_do)

    def is_telegram_topic_mode_enabled(self, *, chat_id: str, user_id: str) -> bool:
        """Return whether Telegram DM topic mode is enabled for this chat/user."""
        with self._lock:
            try:
                row = self._conn.execute(
                    """
                    SELECT enabled FROM telegram_dm_topic_mode
                    WHERE chat_id = ? AND user_id = ?
                    """,
                    (str(chat_id), str(user_id)),
                ).fetchone()
            except sqlite3.OperationalError:
                return False
        if row is None:
            return False
        enabled = row["enabled"] if isinstance(row, sqlite3.Row) else row[0]
        return bool(enabled)

    def get_telegram_topic_binding(
        self,
        *,
        chat_id: str,
        thread_id: str,
    ) -> Optional[Dict[str, Any]]:
        """Return the session binding for a Telegram DM topic, if present."""
        with self._lock:
            try:
                row = self._conn.execute(
                    """
                    SELECT * FROM telegram_dm_topic_bindings
                    WHERE chat_id = ? AND thread_id = ?
                    """,
                    (str(chat_id), str(thread_id)),
                ).fetchone()
            except sqlite3.OperationalError:
                return None
        return dict(row) if row else None

    def list_telegram_topic_bindings_for_chat(
        self,
        *,
        chat_id: str,
    ) -> List[Dict[str, Any]]:
        """All Telegram DM topic bindings for one chat, newest first.

        Read-only; returns [] if the bindings table doesn't exist yet
        (does not trigger the topic-mode migration).
        """
        with self._lock:
            try:
                rows = self._conn.execute(
                    "SELECT * FROM telegram_dm_topic_bindings "
                    "WHERE chat_id = ? ORDER BY updated_at DESC",
                    (str(chat_id),),
                ).fetchall()
            except sqlite3.OperationalError:
                return []
        return [dict(row) for row in rows]

    def get_telegram_topic_binding_by_session(
        self,
        *,
        session_id: str,
    ) -> Optional[Dict[str, Any]]:
        """Return the Telegram DM topic binding for a given session_id, if present.

        Uses the UNIQUE INDEX on telegram_dm_topic_bindings(session_id) for an
        efficient reverse lookup. Returns None when the session has no binding or
        the table does not exist yet.
        """
        with self._lock:
            try:
                row = self._conn.execute(
                    """
                    SELECT * FROM telegram_dm_topic_bindings
                    WHERE session_id = ?
                    """,
                    (str(session_id),),
                ).fetchone()
            except sqlite3.OperationalError:
                return None
        return dict(row) if row else None

    def delete_telegram_topic_binding(
        self,
        *,
        chat_id: str,
        thread_id: str,
    ) -> int:
        """Remove the binding row for a single (chat, thread) pair.

        Called when the Telegram Bot API confirms a topic was deleted
        externally (``Thread not found`` after the same-thread retry
        already failed).  Without this prune, the stale row keeps
        living in ``telegram_dm_topic_bindings`` and the
        recovery logic in ``gateway.run._recover_telegram_topic_thread_id``
        cheerfully redirects future inbound messages to the deleted
        topic, causing tool progress, approvals, and replies to land
        in the wrong place.  Issue #31501.

        When this prune removes the chat's *last* remaining binding,
        the chat's row in ``telegram_dm_topic_mode`` is also flipped to
        ``enabled = 0`` in the same transaction.  Otherwise the chat
        would be left in topic mode with zero lanes — and
        ``gateway.run._recover_telegram_topic_thread_id`` keeps treating
        the chat as topic-enabled, lobby messages keep hunting for a
        binding that no longer exists, and a user who disabled topics in
        the Telegram client (rather than via ``/topic off``) stays stuck
        until the next send happens to fail. Clearing the flag makes
        recovery fully stand down once the dead topics are gone.

        Returns the number of binding rows deleted (0 when the binding
        was already absent or the topic-mode tables haven't been
        migrated yet — both are silent no-ops; we never raise from
        a cleanup hot path).
        """
        chat_id = str(chat_id)
        thread_id = str(thread_id)
        deleted = {"count": 0}

        def _do(conn):
            try:
                cursor = conn.execute(
                    """
                    DELETE FROM telegram_dm_topic_bindings
                    WHERE chat_id = ? AND thread_id = ?
                    """,
                    (chat_id, thread_id),
                )
                deleted["count"] = cursor.rowcount or 0
            except sqlite3.OperationalError:
                # Tables don't exist yet — nothing to prune.
                deleted["count"] = 0
                return
            if not deleted["count"]:
                return
            # If that was the chat's last binding, disable topic mode for
            # the chat so recovery stops steering lobby messages at a now
            # empty lane set. Same transaction → no read-after-prune race.
            try:
                remaining = conn.execute(
                    """
                    SELECT 1 FROM telegram_dm_topic_bindings
                    WHERE chat_id = ? LIMIT 1
                    """,
                    (chat_id,),
                ).fetchone()
                if remaining is None:
                    conn.execute(
                        "UPDATE telegram_dm_topic_mode "
                        "SET enabled = 0, updated_at = ? WHERE chat_id = ?",
                        (time.time(), chat_id),
                    )
            except sqlite3.OperationalError:
                # telegram_dm_topic_mode absent — binding prune still stands.
                pass

        self._execute_write(_do)
        return deleted["count"]

    def bind_telegram_topic(
        self,
        *,
        chat_id: str,
        thread_id: str,
        user_id: str,
        session_key: str,
        session_id: str,
        managed_mode: str = "auto",
    ) -> None:
        """Bind one Telegram DM topic thread to one Hermes session.

        A Hermes session may only be linked to one Telegram topic in MVP.
        Rebinding the same topic to the same session is idempotent; trying to
        link the same session to a different topic raises ValueError.
        """
        self.apply_telegram_topic_migration()
        now = time.time()
        chat_id = str(chat_id)
        thread_id = str(thread_id)
        user_id = str(user_id)
        session_key = str(session_key)
        session_id = str(session_id)

        def _do(conn):
            existing_session = conn.execute(
                """
                SELECT chat_id, thread_id FROM telegram_dm_topic_bindings
                WHERE session_id = ?
                """,
                (session_id,),
            ).fetchone()
            if existing_session is not None:
                linked_chat = existing_session["chat_id"] if isinstance(existing_session, sqlite3.Row) else existing_session[0]
                linked_thread = existing_session["thread_id"] if isinstance(existing_session, sqlite3.Row) else existing_session[1]
                if str(linked_chat) != chat_id or str(linked_thread) != thread_id:
                    raise ValueError("session is already linked to another Telegram topic")

            conn.execute(
                """
                INSERT INTO telegram_dm_topic_bindings (
                    chat_id, thread_id, user_id, session_key, session_id,
                    managed_mode, linked_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(chat_id, thread_id) DO UPDATE SET
                    user_id = excluded.user_id,
                    session_key = excluded.session_key,
                    session_id = excluded.session_id,
                    managed_mode = excluded.managed_mode,
                    updated_at = excluded.updated_at
                """,
                (
                    chat_id,
                    thread_id,
                    user_id,
                    session_key,
                    session_id,
                    managed_mode,
                    now,
                    now,
                ),
            )
        self._execute_write(_do)

    def is_telegram_session_linked_to_topic(self, *, session_id: str) -> bool:
        """Return True if a Hermes session is already bound to any Telegram DM topic.

        Read-only: does NOT trigger the telegram-topic migration. If the
        topic-mode tables have not been created yet (i.e. nobody has run
        ``/topic`` in this profile), the session is by definition unbound
        and we return False.
        """
        with self._lock:
            try:
                row = self._conn.execute(
                    """
                    SELECT 1 FROM telegram_dm_topic_bindings
                    WHERE session_id = ?
                    LIMIT 1
                    """,
                    (str(session_id),),
                ).fetchone()
            except sqlite3.OperationalError:
                return False
        return row is not None

    def list_unlinked_telegram_sessions_for_user(
        self,
        *,
        chat_id: str,
        user_id: str,
        limit: int = 10,
    ) -> List[Dict[str, Any]]:
        """List previous Telegram sessions for this user that are not bound to a topic.

        Read-only: does NOT trigger the telegram-topic migration. If the
        topic-mode tables are absent, fall back to a simpler query that
        just returns this user's Telegram sessions — there can't be any
        bindings yet.
        """
        with self._lock:
            try:
                rows = self._conn.execute(
                    """
                    SELECT s.*,
                        COALESCE(
                            (SELECT SUBSTR(REPLACE(REPLACE(m.content, X'0A', ' '), X'0D', ' '), 1, 63)
                             FROM messages m
                             WHERE m.session_id = s.id AND m.role = 'user' AND m.content IS NOT NULL
                             ORDER BY m.timestamp, m.id LIMIT 1),
                            ''
                        ) AS _preview_raw,
                        COALESCE(
                            (SELECT MAX(m2.timestamp) FROM messages m2 WHERE m2.session_id = s.id),
                            s.started_at
                        ) AS last_active
                    FROM sessions s
                    WHERE s.source = 'telegram'
                      AND s.user_id = ?
                      AND NOT EXISTS (
                          SELECT 1 FROM telegram_dm_topic_bindings b
                          WHERE b.session_id = s.id
                      )
                    ORDER BY last_active DESC, s.started_at DESC
                    LIMIT ?
                    """,
                    (str(user_id), int(limit)),
                ).fetchall()
            except sqlite3.OperationalError:
                # telegram_dm_topic_bindings doesn't exist yet — no bindings
                # means every telegram session for this user is "unlinked".
                rows = self._conn.execute(
                    """
                    SELECT s.*,
                        COALESCE(
                            (SELECT SUBSTR(REPLACE(REPLACE(m.content, X'0A', ' '), X'0D', ' '), 1, 63)
                             FROM messages m
                             WHERE m.session_id = s.id AND m.role = 'user' AND m.content IS NOT NULL
                             ORDER BY m.timestamp, m.id LIMIT 1),
                            ''
                        ) AS _preview_raw,
                        COALESCE(
                            (SELECT MAX(m2.timestamp) FROM messages m2 WHERE m2.session_id = s.id),
                            s.started_at
                        ) AS last_active
                    FROM sessions s
                    WHERE s.source = 'telegram'
                      AND s.user_id = ?
                    ORDER BY last_active DESC, s.started_at DESC
                    LIMIT ?
                    """,
                    (str(user_id), int(limit)),
                ).fetchall()

        sessions: List[Dict[str, Any]] = []
        for row in rows:
            session = dict(row)
            raw = str(session.pop("_preview_raw", "") or "").strip()
            session["preview"] = raw[:60] + ("..." if len(raw) > 60 else "") if raw else ""
            sessions.append(session)
        return sessions

    # ── Space reclamation ──

    # FTS5 virtual tables whose b-tree segments we merge on optimize. The
    # trigram table is created lazily / may be disabled, so we probe before
    # touching it (see optimize_fts).
    _FTS_TABLES = ("messages_fts", "messages_fts_trigram")

    def _fts_table_exists(self, name: str) -> bool:
        """True if an FTS5 virtual table is queryable in this DB."""
        try:
            self._conn.execute(f"SELECT 1 FROM {name} LIMIT 0")
            return True
        except sqlite3.OperationalError:
            return False

    def optimize_fts(self) -> int:
        """Merge fragmented FTS5 b-tree segments into one per index.

        FTS5 indexes grow as a series of incremental segments — one per
        ``INSERT`` batch driven by the message triggers. Over tens of
        thousands of messages these segments accumulate, which both bloats
        the ``*_data`` shadow tables and slows ``MATCH`` queries that must
        scan every segment. The special ``'optimize'`` command rewrites each
        index as a single merged segment.

        This is purely a maintenance operation — it changes neither search
        results nor ``snippet()`` output, only on-disk layout and query
        speed. It is complementary to VACUUM: ``optimize`` compacts the FTS
        index internally, then VACUUM returns the freed pages to the OS.

        Skips any FTS table that does not exist (e.g. the trigram index when
        disabled via ``HERMES_DISABLE_FTS_TRIGRAM`` or not yet created), so
        it is safe to call unconditionally.

        Returns the number of FTS indexes that were optimized.
        """
        optimized = 0
        with self._lock:
            for tbl in self._FTS_TABLES:
                if not self._fts_table_exists(tbl):
                    continue
                try:
                    # The column name in the INSERT must match the table name
                    # for FTS5 special commands.
                    self._conn.execute(
                        f"INSERT INTO {tbl}({tbl}) VALUES('optimize')"
                    )
                    optimized += 1
                except sqlite3.OperationalError as exc:
                    logger.warning(
                        "FTS optimize failed for %s: %s", tbl, exc
                    )
        return optimized

    def vacuum(self) -> int:
        """Run VACUUM to reclaim disk space after large deletes.

        SQLite does not shrink the database file when rows are deleted —
        freed pages just get reused on the next insert. After a prune that
        removed hundreds of sessions, the file stays bloated unless we
        explicitly VACUUM.

        VACUUM rewrites the entire DB, so it's expensive (seconds per
        100MB) and cannot run inside a transaction. It also acquires an
        exclusive lock, so callers must ensure no other writers are
        active. Safe to call at startup before the gateway/CLI starts
        serving traffic.

        FTS5 segments are merged first via :meth:`optimize_fts` so the
        subsequent VACUUM reclaims the pages freed by the merge. This is a
        layout-only optimization — search results are unchanged.

        Returns the number of FTS indexes that were optimized (0 if the
        merge step failed or no FTS tables exist).
        """
        # Merge FTS5 segments before VACUUM so the freed pages are returned
        # to the OS in the same pass. optimize_fts() manages its own lock.
        optimized = 0
        try:
            optimized = self.optimize_fts()
        except Exception as exc:
            logger.warning("FTS optimize before VACUUM failed: %s", exc)
        # VACUUM cannot be executed inside a transaction.
        with self._lock:
            # Best-effort WAL checkpoint first, then VACUUM.
            try:
                self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except Exception:
                pass
            self._conn.execute("VACUUM")
        return optimized

    def maybe_auto_prune_and_vacuum(
        self,
        retention_days: int = 90,
        min_interval_hours: int = 24,
        vacuum: bool = True,
        sessions_dir: Optional[Path] = None,
    ) -> Dict[str, Any]:
        """Idempotent auto-maintenance: prune old sessions + optional VACUUM.

        Records the last run timestamp in state_meta so subsequent calls
        within ``min_interval_hours`` no-op. Designed to be called once at
        startup from long-lived entrypoints (CLI, gateway, cron scheduler).

        When *sessions_dir* is provided, on-disk transcript files
        (``.json`` / ``.jsonl`` / ``request_dump_*``) for pruned sessions
        are removed as part of the same sweep (issue #3015).

        Never raises. On any failure, logs a warning and returns a dict
        with ``"error"`` set.

        Returns a dict with keys:
          - ``"skipped"`` (bool) — true if within min_interval_hours of last run
          - ``"pruned"`` (int)   — number of sessions deleted
          - ``"vacuumed"`` (bool) — true if VACUUM ran
          - ``"error"`` (str, optional) — present only on failure
        """
        result: Dict[str, Any] = {"skipped": False, "pruned": 0, "vacuumed": False}
        try:
            # Skip if another process/call did maintenance recently.
            last_raw = self.get_meta("last_auto_prune")
            now = time.time()
            if last_raw:
                try:
                    last_ts = float(last_raw)
                    if now - last_ts < min_interval_hours * 3600:
                        result["skipped"] = True
                        return result
                except (TypeError, ValueError):
                    pass  # corrupt meta; treat as no prior run

            pruned = self.prune_sessions(
                older_than_days=retention_days,
                sessions_dir=sessions_dir,
            )
            result["pruned"] = pruned

            # Only VACUUM if we actually freed rows — VACUUM on a tight DB
            # is wasted I/O. Threshold keeps small DBs from paying the cost.
            if vacuum and pruned > 0:
                try:
                    self.vacuum()
                    result["vacuumed"] = True
                except Exception as exc:
                    logger.warning("state.db VACUUM failed: %s", exc)

            # Record the attempt even if pruned == 0, so we don't retry
            # every startup within the min_interval_hours window.
            self.set_meta("last_auto_prune", str(now))

            if pruned > 0:
                logger.info(
                    "state.db auto-maintenance: pruned %d session(s) older than %d days%s",
                    pruned,
                    retention_days,
                    " + VACUUM" if result["vacuumed"] else "",
                )
        except Exception as exc:
            # Maintenance must never block startup. Log and return error marker.
            logger.warning("state.db auto-maintenance failed: %s", exc)
            result["error"] = str(exc)

        return result

    # ── Handoff (cross-platform session transfer) ──────────────────────────
    #
    # State machine:
    #   None       — no handoff in flight
    #   "pending"  — CLI requested handoff, gateway hasn't picked it up yet
    #   "running"  — gateway is processing (session switch + synthetic turn)
    #   "completed"— gateway successfully delivered the synthetic turn
    #   "failed"   — gateway hit an error; reason in handoff_error
    #
    # The CLI writes "pending" then poll-waits for terminal state. The gateway
    # watcher transitions pending→running→{completed,failed}.

    def request_handoff(self, session_id: str, platform: str) -> bool:
        """Mark a session as pending handoff to the given platform.

        Returns True if the row was found and not already in flight; False if
        the session is already in a non-terminal handoff state.
        """
        def _do(conn):
            cur = conn.execute(
                "UPDATE sessions "
                "SET handoff_state = 'pending', "
                "    handoff_platform = ?, "
                "    handoff_error = NULL "
                "WHERE id = ? AND (handoff_state IS NULL "
                "                  OR handoff_state IN ('completed', 'failed'))",
                (platform, session_id),
            )
            return cur.rowcount > 0
        return self._execute_write(_do)

    def get_handoff_state(self, session_id: str) -> Optional[Dict[str, Any]]:
        """Read the current handoff state for a session.

        Returns ``{"state", "platform", "error"}`` or None if the session has
        no handoff record.
        """
        try:
            cur = self._conn.execute(
                "SELECT handoff_state, handoff_platform, handoff_error "
                "FROM sessions WHERE id = ?",
                (session_id,),
            )
            row = cur.fetchone()
            if not row:
                return None
            return {
                "state": row["handoff_state"],
                "platform": row["handoff_platform"],
                "error": row["handoff_error"],
            }
        except Exception:
            return None

    def list_pending_handoffs(self) -> List[Dict[str, Any]]:
        """Return all sessions in handoff_state='pending', oldest first.

        Used by the gateway's handoff watcher.
        """
        try:
            cur = self._conn.execute(
                "SELECT * FROM sessions "
                "WHERE handoff_state = 'pending' "
                "ORDER BY started_at ASC"
            )
            return [dict(r) for r in cur.fetchall()]
        except Exception:
            return []

    def claim_handoff(self, session_id: str) -> bool:
        """Atomically transition pending → running. Returns True if claimed."""
        def _do(conn):
            cur = conn.execute(
                "UPDATE sessions SET handoff_state = 'running' "
                "WHERE id = ? AND handoff_state = 'pending'",
                (session_id,),
            )
            return cur.rowcount > 0
        return self._execute_write(_do)

    def complete_handoff(self, session_id: str) -> None:
        """Mark a handoff as completed."""
        def _do(conn):
            conn.execute(
                "UPDATE sessions SET handoff_state = 'completed', "
                "handoff_error = NULL WHERE id = ?",
                (session_id,),
            )
        self._execute_write(_do)

    def fail_handoff(self, session_id: str, error: str) -> None:
        """Mark a handoff as failed and record the reason."""
        def _do(conn):
            conn.execute(
                "UPDATE sessions SET handoff_state = 'failed', "
                "handoff_error = ? WHERE id = ?",
                (error[:500], session_id),
            )
        self._execute_write(_do)


class AsyncSessionDB:
    """Async door onto SessionDB: offloads each call via asyncio.to_thread so a blocking SQLite call never freezes the event loop. Generic forwarder — the audit confirms no method returns a live cursor/generator."""

    def __init__(self, db: "SessionDB") -> None:
        self._db = db

    def __getattr__(self, name: str):
        attr = getattr(self._db, name)
        if not callable(attr):
            return attr

        async def _offloaded(*args, **kwargs):
            return await asyncio.to_thread(attr, *args, **kwargs)

        return _offloaded
