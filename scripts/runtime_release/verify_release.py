"""Verify an immutable Hermes runtime release."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from scripts.runtime_release.common import verify_release


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("release_dir", type=Path)
    args = parser.parse_args()
    manifest = verify_release(args.release_dir)
    print(json.dumps(manifest, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
