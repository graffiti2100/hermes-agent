"""Behavior contracts for retiring the autonomous skill Curator."""

from __future__ import annotations

import argparse
import importlib.util

from hermes_cli import commands
from hermes_cli import curator as curator_cli


RETIRED_MUTATION_COMMANDS = {
    "status",
    "run",
    "pause",
    "resume",
    "archive",
    "prune",
    "restore",
    "list-archived",
}


def _registered_subcommands() -> set[str]:
    parser = argparse.ArgumentParser(prog="hermes curator")
    curator_cli.register_cli(parser)
    action = next(
        action
        for action in parser._actions
        if isinstance(action, argparse._SubParsersAction)
    )
    return set(action.choices)


def test_only_non_autonomous_curator_utilities_remain_registered():
    registered = _registered_subcommands()

    assert registered == {"pin", "unpin", "backup", "rollback"}
    assert not (registered & RETIRED_MUTATION_COMMANDS)


def test_command_catalog_does_not_advertise_retired_curator_verbs():
    curator = next(command for command in commands.COMMAND_REGISTRY if command.name == "curator")

    assert curator.subcommands == ("pin", "unpin", "backup", "rollback")
    assert not (set(curator.subcommands) & RETIRED_MUTATION_COMMANDS)


def test_autonomous_curator_runtime_is_not_shipped():
    assert importlib.util.find_spec("agent.curator") is None
