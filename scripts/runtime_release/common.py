"""Immutable Hermes runtime release helpers."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

POINTER_FILENAME = "current-release.json"
MANIFEST_FILENAME = "manifest.json"
SOURCE_DIRNAME = "hermes-agent"
REQUIRED_PATHS = (
    "hermes_cli/main.py",
    "gateway/run.py",
    "tui_gateway/server.py",
    "tools/delegate_tool.py",
    "tools/async_delegation.py",
    "hermes_state.py",
    "pyproject.toml",
)
FILE_MANIFEST_SCHEMA = "hermes.git-archive-files/v1"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def default_hermes_home(env: Mapping[str, str] | None = None) -> Path:
    values = os.environ if env is None else env
    configured = str(values.get("HERMES_HOME", "") or "").strip()
    if configured:
        return Path(configured)
    localappdata = str(values.get("LOCALAPPDATA", "") or "").strip()
    base = Path(localappdata) if localappdata else Path.home() / "AppData" / "Local"
    return base / "hermes"


def releases_root(hermes_home: Path) -> Path:
    return Path(hermes_home).resolve() / "releases"


def pointer_path(hermes_home: Path) -> Path:
    return Path(hermes_home).resolve() / POINTER_FILENAME


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _is_reparse_point(path: Path) -> bool:
    attributes = getattr(path.lstat(), "st_file_attributes", 0)
    reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
    return bool(attributes & reparse_flag)


def normalized_file_manifest(root: Path) -> list[dict[str, Any]]:
    """Hash every regular Git-archive payload file in canonical path order."""

    base = Path(root).resolve()
    entries: list[dict[str, Any]] = []
    casefolded: dict[str, str] = {}
    for candidate in sorted(base.rglob("*"), key=lambda item: item.as_posix().encode("utf-8")):
        if candidate.is_symlink() or _is_reparse_point(candidate):
            raise ValueError(f"Release payload contains a link/reparse point: {candidate}")
        if candidate.is_dir():
            continue
        if not candidate.is_file():
            raise ValueError(f"Release payload contains a non-regular file: {candidate}")
        relative = candidate.relative_to(base).as_posix()
        if not relative or relative.startswith("/") or ".." in Path(relative).parts:
            raise ValueError(f"Release payload path is not normalized: {relative!r}")
        folded = relative.casefold()
        prior = casefolded.get(folded)
        if prior is not None and prior != relative:
            raise ValueError(f"Release payload has a case collision: {prior!r}, {relative!r}")
        casefolded[folded] = relative
        entries.append(
            {
                "path": relative,
                "size": candidate.stat().st_size,
                "sha256": sha256_file(candidate),
            }
        )
    entries.sort(key=lambda item: item["path"].encode("utf-8"))
    return entries


def aggregate_file_manifest(entries: list[dict[str, Any]]) -> str:
    canonical = json.dumps(
        entries, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def atomic_json_write(path: Path, payload: Mapping[str, Any]) -> None:
    """Commit a small JSON control file with one same-directory os.replace."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{target.name}.", suffix=".tmp", dir=target.parent
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            json.dump(dict(payload), handle, ensure_ascii=False, sort_keys=True, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        replace_error: PermissionError | None = None
        for attempt in range(10):
            try:
                os.replace(temporary, target)
                replace_error = None
                break
            except PermissionError as exc:
                replace_error = exc
                if attempt == 9:
                    raise
                time.sleep(0.01)
        if replace_error is not None:  # pragma: no cover - loop either replaces or raises
            raise replace_error
    finally:
        temporary.unlink(missing_ok=True)


def read_json(path: Path) -> dict[str, Any]:
    target = Path(path)
    last_error: OSError | None = None
    for attempt in range(10):
        try:
            payload = json.loads(target.read_text(encoding="utf-8"))
            if not isinstance(payload, dict):
                raise ValueError(f"Expected a JSON object in {target}")
            return payload
        except (FileNotFoundError, PermissionError) as exc:
            last_error = exc
            if attempt == 9:
                raise
            time.sleep(0.01)
    raise RuntimeError(f"Could not read JSON pointer {target}: {last_error}")


def git_output(source_root: Path, *args: str) -> str:
    completed = subprocess.run(
        ["git", "-C", str(source_root), *args],
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    return completed.stdout.strip()


def source_identity(source_root: Path, ref: str = "HEAD") -> tuple[str, str]:
    commit = git_output(source_root, "rev-parse", ref)
    tree = git_output(source_root, "rev-parse", f"{ref}^{{tree}}")
    return commit, tree


def ensure_clean_source(source_root: Path) -> None:
    status = git_output(source_root, "status", "--porcelain", "--untracked-files=all")
    if status:
        raise RuntimeError("Release source must be a clean Git worktree")


def build_manifest(source_root: Path, *, commit: str, tree: str) -> dict[str, Any]:
    files = normalized_file_manifest(source_root)
    by_path = {item["path"]: item for item in files}
    missing = set(REQUIRED_PATHS) - set(by_path)
    if missing:
        raise ValueError(f"Required release files are missing: {sorted(missing)}")
    hashes = {relative: by_path[relative]["sha256"] for relative in REQUIRED_PATHS}
    return {
        "schema_version": 1,
        "release_id": commit[:12],
        "source_commit": commit,
        "source_tree": tree,
        "created_at": utc_now(),
        "verified": True,
        "immutable_policy": "release directories are never edited in place",
        "required_hashes": hashes,
        "file_manifest_schema": FILE_MANIFEST_SCHEMA,
        "files": files,
        "payload_aggregate_digest": aggregate_file_manifest(files),
    }


def verify_release(
    release_dir: Path, *, require_directory_name: bool = True
) -> dict[str, Any]:
    release = Path(release_dir).resolve()
    manifest = read_json(release / MANIFEST_FILENAME)
    if manifest.get("schema_version") != 1 or manifest.get("verified") is not True:
        raise ValueError(f"Release manifest is not verified: {release}")
    release_id = str(manifest.get("release_id") or "")
    if not release_id or (require_directory_name and release.name != release_id):
        raise ValueError(f"Release directory/id mismatch: {release}")
    source_root = release / SOURCE_DIRNAME
    hashes = manifest.get("required_hashes")
    if not isinstance(hashes, dict) or set(hashes) != set(REQUIRED_PATHS):
        raise ValueError(f"Required hash manifest is incomplete: {release}")
    for relative, expected in hashes.items():
        path = source_root / relative
        if not path.is_file():
            raise ValueError(f"Required release file is missing: {path}")
        actual = sha256_file(path)
        if actual != expected:
            raise ValueError(f"Release hash mismatch for {relative}: {actual} != {expected}")
    if manifest.get("file_manifest_schema") != FILE_MANIFEST_SCHEMA:
        raise ValueError(f"Full release file manifest is missing: {release}")
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise ValueError(f"Full release file manifest is empty: {release}")
    expected_paths: list[str] = []
    expected_rows: dict[str, dict[str, Any]] = {}
    for item in files:
        if (
            not isinstance(item, dict)
            or set(item) != {"path", "size", "sha256"}
            or not isinstance(item.get("path"), str)
            or type(item.get("size")) is not int
            or item["size"] < 0
            or not isinstance(item.get("sha256"), str)
            or len(item["sha256"]) != 64
        ):
            raise ValueError(f"Invalid full release file row: {item!r}")
        relative = item["path"]
        if relative in expected_rows:
            raise ValueError(f"Duplicate release path: {relative}")
        expected_paths.append(relative)
        expected_rows[relative] = item
    if expected_paths != sorted(expected_paths, key=lambda value: value.encode("utf-8")):
        raise ValueError("Release file manifest is not canonically sorted")
    actual_files = normalized_file_manifest(source_root)
    actual_rows = {item["path"]: item for item in actual_files}
    if set(actual_rows) != set(expected_rows):
        raise ValueError(
            "Release file set mismatch: "
            f"expected={sorted(expected_rows)} actual={sorted(actual_rows)}"
        )
    for relative, expected in expected_rows.items():
        actual = actual_rows[relative]
        if actual != expected:
            raise ValueError(f"Release hash mismatch for {relative}: {actual} != {expected}")
    aggregate = aggregate_file_manifest(files)
    if manifest.get("payload_aggregate_digest") != aggregate:
        raise ValueError("Release payload aggregate digest mismatch")
    return manifest


def release_dir_for(hermes_home: Path, release_id: str) -> Path:
    candidate = (releases_root(hermes_home) / release_id).resolve()
    root = releases_root(hermes_home).resolve()
    try:
        candidate.relative_to(root)
    except ValueError as exc:
        raise ValueError(f"Release id escapes release root: {release_id!r}") from exc
    if candidate.parent != root:
        raise ValueError(f"Release id must be one path component: {release_id!r}")
    return candidate


def read_active_pointer(hermes_home: Path) -> dict[str, Any] | None:
    path = pointer_path(hermes_home)
    if not path.exists():
        return None
    return read_json(path)


def resolve_active_release(hermes_home: Path) -> Path:
    pointer = read_active_pointer(hermes_home)
    if not pointer:
        raise FileNotFoundError(f"No active release pointer at {pointer_path(hermes_home)}")
    release_id = str(pointer.get("release_id") or "")
    release_dir = release_dir_for(hermes_home, release_id)
    verify_release(release_dir)
    return release_dir / SOURCE_DIRNAME
