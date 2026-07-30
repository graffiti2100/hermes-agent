"""Manual skill pinning and snapshot utilities.

The autonomous Curator lifecycle and recoverable skill archive contract are
retired. This compatibility namespace keeps only explicit, non-autonomous
utilities that do not create ``skills/.archive`` entries.
"""

from __future__ import annotations

import argparse
import sys


def _cmd_pin(args) -> int:
    from tools import skill_usage

    if not skill_usage.is_agent_created(args.skill):
        print(
            f"curator: '{args.skill}' is bundled or hub-installed — cannot pin "
            "(only locally owned skills can be pinned)"
        )
        return 1
    skill_usage.set_pinned(args.skill, True)
    print(f"curator: pinned '{args.skill}' against deletion")
    return 0


def _cmd_unpin(args) -> int:
    from tools import skill_usage

    if not skill_usage.is_agent_created(args.skill):
        print(
            f"curator: '{args.skill}' is bundled or hub-installed — "
            "there is nothing to unpin"
        )
        return 1
    skill_usage.set_pinned(args.skill, False)
    print(f"curator: unpinned '{args.skill}'")
    return 0


def _cmd_backup(args) -> int:
    """Take an explicit snapshot of the skills tree."""
    from agent import curator_backup

    if not curator_backup.is_enabled():
        print(
            "curator: backups are disabled via config "
            "(`curator.backup.enabled: false`); re-enable to snapshot"
        )
        return 1
    reason = getattr(args, "reason", None) or "manual"
    snap = curator_backup.snapshot_skills(reason=reason)
    if snap is None:
        print("curator: snapshot failed — check logs")
        return 1
    print(f"curator: snapshot created at ~/.hermes/skills/.curator_backups/{snap.name}")
    return 0


def _cmd_rollback(args) -> int:
    """Restore the skills tree from an explicit snapshot."""
    from agent import curator_backup

    if getattr(args, "list", False):
        print(curator_backup.summarize_backups())
        return 0

    backup_id = getattr(args, "backup_id", None)
    target_path = curator_backup._resolve_backup(backup_id)
    if target_path is None:
        rows = curator_backup.list_backups()
        if not rows:
            print(
                "curator: no snapshots exist yet. Take one with "
                "`hermes curator backup`."
            )
        else:
            print(
                f"curator: no snapshot matching "
                f"{'id ' + repr(backup_id) if backup_id else 'your query'}."
            )
            print("Available:")
            print(curator_backup.summarize_backups())
        return 1

    manifest = curator_backup._read_manifest(target_path)
    print(f"Rollback target: {target_path.name}")
    if manifest:
        print(f"  reason:      {manifest.get('reason', '?')}")
        print(f"  created_at:  {manifest.get('created_at', '?')}")
        print(f"  skill files: {manifest.get('skill_files', '?')}")
        cron = manifest.get("cron_jobs") or {}
        if isinstance(cron, dict):
            if cron.get("backed_up"):
                print(
                    f"  cron jobs:   {cron.get('jobs_count', 0)} "
                    "(will be restored for skill-link fields only)"
                )
            else:
                print(f"  cron jobs:   not in snapshot ({cron.get('reason', 'not captured')})")

    print(
        "\nThis will replace the current ~/.hermes/skills/ tree (a safety "
        "snapshot of the current state is taken first so this is undoable). "
        "Cron jobs that still exist will have their skills/skill fields "
        "restored from the snapshot; all other cron fields are left alone."
    )

    if not getattr(args, "yes", False):
        try:
            answer = input("Proceed? [y/N] ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            print("\ncancelled")
            return 1
        if answer not in {"y", "yes"}:
            print("cancelled")
            return 1

    ok, message, _ = curator_backup.rollback(backup_id=target_path.name)
    if ok:
        print(f"curator: {message}")
        return 0
    print(f"curator: rollback failed — {message}")
    return 1


def register_cli(parent: argparse.ArgumentParser) -> None:
    """Attach the remaining explicit utilities to ``hermes curator``."""
    parent.set_defaults(func=lambda _: (parent.print_help(), 0)[1])
    subs = parent.add_subparsers(dest="curator_command")

    pin = subs.add_parser("pin", help="Protect a local skill from deletion")
    pin.add_argument("skill", help="Skill name")
    pin.set_defaults(func=_cmd_pin)

    unpin = subs.add_parser("unpin", help="Remove deletion protection")
    unpin.add_argument("skill", help="Skill name")
    unpin.set_defaults(func=_cmd_unpin)

    backup = subs.add_parser(
        "backup",
        help="Take a manual tar.gz snapshot of ~/.hermes/skills/",
    )
    backup.add_argument(
        "--reason",
        default=None,
        help="Free-text label stored in manifest.json (default: 'manual')",
    )
    backup.set_defaults(func=_cmd_backup)

    rollback = subs.add_parser(
        "rollback",
        help="Restore ~/.hermes/skills/ from a snapshot (defaults to newest)",
    )
    rollback.add_argument(
        "--list",
        action="store_true",
        help="List available snapshots and exit without restoring",
    )
    rollback.add_argument(
        "--id",
        dest="backup_id",
        default=None,
        help="Snapshot id to restore (see `--list`); default: newest",
    )
    rollback.add_argument(
        "-y",
        "--yes",
        action="store_true",
        help="Skip confirmation",
    )
    rollback.set_defaults(func=_cmd_rollback)


def cli_main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="hermes curator")
    register_cli(parser)
    args = parser.parse_args(argv)
    handler = getattr(args, "func", None)
    if handler is None:
        parser.print_help()
        return 0
    return int(handler(args) or 0)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(cli_main())
