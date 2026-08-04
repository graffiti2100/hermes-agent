from __future__ import annotations

import json
import subprocess
import threading
from pathlib import Path

import pytest

from scripts.runtime_release.build_release import build_release

from scripts.runtime_release.common import (
    FILE_MANIFEST_SCHEMA,
    MANIFEST_FILENAME,
    REQUIRED_PATHS,
    SOURCE_DIRNAME,
    atomic_json_write,
    read_active_pointer,
    resolve_active_release,
    sha256_file,
    verify_release,
)
from scripts.runtime_release.switch_release import switch_release


def _fake_release(home: Path, release_id: str) -> Path:
    release = home / "releases" / release_id
    source = release / SOURCE_DIRNAME
    for relative in REQUIRED_PATHS:
        path = source / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"{release_id}:{relative}\n", encoding="utf-8")
    files = [
        {
            "path": relative,
            "size": (source / relative).stat().st_size,
            "sha256": sha256_file(source / relative),
        }
        for relative in sorted(REQUIRED_PATHS, key=lambda value: value.encode("utf-8"))
    ]
    from scripts.runtime_release.common import aggregate_file_manifest

    manifest = {
        "schema_version": 1,
        "release_id": release_id,
        "source_commit": release_id,
        "source_tree": f"tree-{release_id}",
        "created_at": "2026-07-27T00:00:00+00:00",
        "verified": True,
        "immutable_policy": "test",
        "required_hashes": {
            relative: sha256_file(source / relative) for relative in REQUIRED_PATHS
        },
        "file_manifest_schema": FILE_MANIFEST_SCHEMA,
        "files": files,
        "payload_aggregate_digest": aggregate_file_manifest(files),
    }
    atomic_json_write(release / MANIFEST_FILENAME, manifest)
    return release


def _git_source(root: Path) -> Path:
    source = root / "source"
    source.mkdir()
    subprocess.run(["git", "init"], cwd=source, check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "runtime-release@example.invalid"],
        cwd=source,
        check=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Runtime Release Test"],
        cwd=source,
        check=True,
    )
    for relative in REQUIRED_PATHS:
        path = source / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"committed:{relative}\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=source, check=True)
    subprocess.run(
        ["git", "commit", "-m", "test source"],
        cwd=source,
        check=True,
        capture_output=True,
    )
    return source


def test_build_release_archives_exact_clean_commit(tmp_path):
    source = _git_source(tmp_path)
    home = tmp_path / "home"

    release = build_release(source, home)

    manifest = verify_release(release)
    commit = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=source,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    assert manifest["source_commit"] == commit
    assert release.name == commit[:12]
    assert not (release / SOURCE_DIRNAME / ".git").exists()
    assert (release / SOURCE_DIRNAME / "tools/delegate_tool.py").read_text(
        encoding="utf-8"
    ) == "committed:tools/delegate_tool.py\n"
    assert manifest["file_manifest_schema"] == "hermes.git-archive-files/v1"
    assert manifest["files"] == sorted(
        manifest["files"], key=lambda item: item["path"].encode("utf-8")
    )
    assert {item["path"] for item in manifest["files"]} == set(REQUIRED_PATHS)
    assert len(manifest["payload_aggregate_digest"]) == 64


def test_full_release_manifest_rejects_extra_and_nonrequired_mutation(tmp_path):
    source = _git_source(tmp_path)
    extra = source / "agent" / "runtime_extra.py"
    extra.parent.mkdir()
    extra.write_text("VALUE = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=source, check=True)
    subprocess.run(
        ["git", "commit", "-m", "add extra source"],
        cwd=source,
        check=True,
        capture_output=True,
    )
    release = build_release(source, tmp_path / "home")
    manifest = verify_release(release)
    assert "agent/runtime_extra.py" in {item["path"] for item in manifest["files"]}

    (release / SOURCE_DIRNAME / "agent" / "runtime_extra.py").write_text(
        "VALUE = 2\n", encoding="utf-8"
    )
    with pytest.raises(ValueError, match="hash mismatch"):
        verify_release(release)


def test_full_release_manifest_rejects_unmanifested_extra_file(tmp_path):
    source = _git_source(tmp_path)
    release = build_release(source, tmp_path / "home")
    (release / SOURCE_DIRNAME / "unexpected.py").write_text("extra\n", encoding="utf-8")
    with pytest.raises(ValueError, match="file set mismatch"):
        verify_release(release)


def test_build_release_rejects_dirty_source(tmp_path):
    source = _git_source(tmp_path)
    (source / "tools/delegate_tool.py").write_text("dirty\n", encoding="utf-8")

    with pytest.raises(RuntimeError, match="clean Git worktree"):
        build_release(source, tmp_path / "home")


def test_switch_refuses_unverified_release_without_changing_pointer(tmp_path):
    release_a = _fake_release(tmp_path, "aaaaaaaaaaaa")
    switch_release(tmp_path, release_a.name)
    release_b = _fake_release(tmp_path, "bbbbbbbbbbbb")
    manifest_path = release_b / MANIFEST_FILENAME
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["verified"] = False
    atomic_json_write(manifest_path, manifest)

    with pytest.raises(ValueError, match="not verified"):
        switch_release(tmp_path, release_b.name, expected_current=release_a.name)

    assert read_active_pointer(tmp_path)["release_id"] == release_a.name
    assert resolve_active_release(tmp_path) == release_a / SOURCE_DIRNAME


def test_switch_and_rollback_are_compare_and_swap_operations(tmp_path):
    release_a = _fake_release(tmp_path, "aaaaaaaaaaaa")
    release_b = _fake_release(tmp_path, "bbbbbbbbbbbb")

    first = switch_release(tmp_path, release_a.name)
    assert first["previous_release_id"] is None
    second = switch_release(tmp_path, release_b.name, expected_current=release_a.name)
    assert second["previous_release_id"] == release_a.name
    assert resolve_active_release(tmp_path) == release_b / SOURCE_DIRNAME

    with pytest.raises(RuntimeError, match="changed concurrently"):
        switch_release(tmp_path, release_a.name, expected_current="wrong-release")

    rollback = switch_release(tmp_path, release_a.name, expected_current=release_b.name)
    assert rollback["previous_release_id"] == release_b.name
    assert resolve_active_release(tmp_path) == release_a / SOURCE_DIRNAME


def test_atomic_pointer_readers_never_observe_partial_json(tmp_path):
    release_a = _fake_release(tmp_path, "aaaaaaaaaaaa")
    release_b = _fake_release(tmp_path, "bbbbbbbbbbbb")
    switch_release(tmp_path, release_a.name)
    errors: list[BaseException] = []
    observed: set[str] = set()
    stop = threading.Event()

    def reader() -> None:
        while not stop.is_set():
            try:
                payload = read_active_pointer(tmp_path)
                assert payload is not None
                observed.add(str(payload["release_id"]))
            except BaseException as exc:  # pragma: no cover - assertion evidence
                errors.append(exc)
                stop.set()

    thread = threading.Thread(target=reader)
    thread.start()
    try:
        for index in range(100):
            switch_release(
                tmp_path,
                release_b.name if index % 2 == 0 else release_a.name,
            )
    finally:
        stop.set()
        thread.join(timeout=5)

    assert not errors
    assert observed <= {release_a.name, release_b.name}
    assert observed


def test_release_id_cannot_escape_release_root(tmp_path):
    _fake_release(tmp_path, "aaaaaaaaaaaa")
    with pytest.raises(ValueError, match="escapes release root|one path component"):
        switch_release(tmp_path, "../outside")


def test_verify_detects_post_build_mutation(tmp_path):
    release = _fake_release(tmp_path, "aaaaaaaaaaaa")
    verify_release(release)
    (release / SOURCE_DIRNAME / "tools/delegate_tool.py").write_text(
        "mutated\n", encoding="utf-8"
    )
    with pytest.raises(ValueError, match="hash mismatch"):
        verify_release(release)
