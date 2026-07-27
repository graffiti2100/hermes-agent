"""Build a complete immutable Hermes source release from a clean Git ref."""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path

from scripts.runtime_release.common import (
    MANIFEST_FILENAME,
    SOURCE_DIRNAME,
    atomic_json_write,
    build_manifest,
    default_hermes_home,
    ensure_clean_source,
    release_dir_for,
    releases_root,
    source_identity,
    verify_release,
)


def _safe_extract(archive: Path, destination: Path) -> None:
    destination_resolved = destination.resolve()
    with tarfile.open(archive, "r:") as handle:
        for member in handle.getmembers():
            member_path = (destination / member.name).resolve()
            try:
                member_path.relative_to(destination_resolved)
            except ValueError as exc:
                raise ValueError(f"Unsafe archive member: {member.name}") from exc
        if "filter" in tarfile.TarFile.extractall.__code__.co_varnames:
            handle.extractall(destination, filter="data")
        else:  # pragma: no cover - Python < 3.12 compatibility
            handle.extractall(destination)


def build_release(source_root: Path, hermes_home: Path, ref: str = "HEAD") -> Path:
    source_root = Path(source_root).resolve()
    hermes_home = Path(hermes_home).resolve()
    ensure_clean_source(source_root)
    commit, tree = source_identity(source_root, ref)
    release_id = commit[:12]
    final_dir = release_dir_for(hermes_home, release_id)
    if final_dir.exists():
        manifest = verify_release(final_dir)
        if manifest.get("source_commit") != commit or manifest.get("source_tree") != tree:
            raise RuntimeError(f"Existing release identity mismatch: {final_dir}")
        return final_dir

    root = releases_root(hermes_home)
    root.mkdir(parents=True, exist_ok=True)
    # Keep the staging basename short: the repository contains deeply nested
    # documentation paths that otherwise cross Windows MAX_PATH even though
    # the final immutable release path itself is valid.
    temporary = Path(tempfile.mkdtemp(prefix=f".{release_id}.tmp-", dir=root))
    source_destination = temporary / SOURCE_DIRNAME
    archive = temporary / "source.tar"
    try:
        source_destination.mkdir(parents=True)
        subprocess.run(
            [
                "git",
                "-C",
                str(source_root),
                "archive",
                "--format=tar",
                f"--output={archive}",
                ref,
            ],
            check=True,
        )
        _safe_extract(archive, source_destination)
        archive.unlink()
        manifest = build_manifest(source_destination, commit=commit, tree=tree)
        atomic_json_write(temporary / MANIFEST_FILENAME, manifest)
        verify_release(temporary, require_directory_name=False)
        os.replace(temporary, final_dir)
        verify_release(final_dir)
        return final_dir
    except Exception:
        shutil.rmtree(temporary, ignore_errors=True)
        raise


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, default=Path.cwd())
    parser.add_argument("--hermes-home", type=Path, default=default_hermes_home())
    parser.add_argument("--ref", default="HEAD")
    args = parser.parse_args()
    release = build_release(args.source, args.hermes_home, args.ref)
    print(release)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
