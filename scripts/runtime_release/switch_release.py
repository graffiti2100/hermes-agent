"""Atomically switch the active Hermes runtime release pointer."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from scripts.runtime_release.common import (
    atomic_json_write,
    default_hermes_home,
    pointer_path,
    read_active_pointer,
    release_dir_for,
    utc_now,
    verify_release,
)


def switch_release(
    hermes_home: Path,
    release_id: str,
    *,
    expected_current: str | None = None,
) -> dict[str, str | None]:
    hermes_home = Path(hermes_home).resolve()
    target = release_dir_for(hermes_home, release_id)
    verify_release(target)
    current = read_active_pointer(hermes_home)
    current_id = str(current.get("release_id") or "") if current else None
    if expected_current is not None and current_id != expected_current:
        raise RuntimeError(
            f"Active release changed concurrently: expected {expected_current!r}, "
            f"found {current_id!r}"
        )
    payload: dict[str, str | None] = {
        "schema_version": "1",
        "release_id": release_id,
        "previous_release_id": current_id,
        "switched_at": utc_now(),
    }
    atomic_json_write(pointer_path(hermes_home), payload)
    return payload


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("release_id")
    parser.add_argument("--hermes-home", type=Path, default=default_hermes_home())
    parser.add_argument("--expected-current")
    args = parser.parse_args()
    result = switch_release(
        args.hermes_home,
        args.release_id,
        expected_current=args.expected_current,
    )
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
