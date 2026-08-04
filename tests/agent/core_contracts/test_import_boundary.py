import ast
import importlib
import logging
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import threading

import pytest


PACKAGE_ROOT = Path("agent/core_contracts")
PUBLIC_CLIENT_ROOT = Path("agent/core_client_public")
ALLOWED_STDLIB_IMPORTS = {
    "collections",
    "dataclasses",
    "enum",
    "hashlib",
    "json",
    "re",
    "typing",
    "uuid",
}
CONTRACT_MODULES = (
    "agent.core_contracts.errors",
    "agent.core_contracts.identity",
    "agent.core_contracts.profile",
    "agent.core_contracts.capability",
    "agent.core_contracts.execution",
    "agent.core_contracts.extensions",
    "agent.core_contracts.manifest",
    "agent.core_contracts",
)


def test_contract_package_imports_only_allowlisted_stdlib_and_siblings():
    violations = []
    for path in sorted(PACKAGE_ROOT.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    root = alias.name.split(".", 1)[0]
                    if root not in ALLOWED_STDLIB_IMPORTS:
                        violations.append(f"{path}:{node.lineno}: import {alias.name}")
            elif isinstance(node, ast.ImportFrom):
                if node.level:
                    continue
                root = (node.module or "").split(".", 1)[0]
                if root not in ALLOWED_STDLIB_IMPORTS:
                    violations.append(
                        f"{path}:{node.lineno}: from {node.module} import ..."
                    )
    assert violations == []


def test_only_core_runtime_may_reference_contracts_or_runtime():
    violations = []
    runtime_root = Path("agent/core_runtime")
    excluded_roots = {".git", ".venv", "docs", "tests"}
    for path in Path(".").rglob("*.py"):
        if any(part in excluded_roots for part in path.parts):
            continue
        if path.is_relative_to(PACKAGE_ROOT):
            continue
        text = path.read_text(encoding="utf-8")
        references_contracts = (
            "agent.core_contracts" in text
            or "from agent import core_contracts" in text
        )
        references_runtime = (
            "agent.core_runtime" in text or "from agent import core_runtime" in text
        )
        sanctioned_client = path.is_relative_to(PUBLIC_CLIENT_ROOT)
        if references_contracts and not (
            path.is_relative_to(runtime_root) or sanctioned_client
        ):
            violations.append(f"{path}: references agent.core_contracts")
        if references_runtime and not path.is_relative_to(runtime_root):
            violations.append(f"{path}: references agent.core_runtime")
    assert violations == []


def test_public_client_package_never_imports_runtime_repository_or_service():
    violations = []
    for path in sorted(PUBLIC_CLIENT_ROOT.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [node.module or ""]
            else:
                continue
            for name in names:
                if name.startswith("agent.core_runtime") or name == "hermes_state":
                    violations.append(f"{path}:{node.lineno}: {name}")
    assert violations == []


def test_imports_have_no_home_io_process_thread_db_environment_or_log_side_effect(
    tmp_path, monkeypatch
):
    hermes_home = tmp_path / "hermes-home"
    hermes_home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))
    environment_before = dict(os.environ)
    threads_before = {thread.ident for thread in threading.enumerate()}
    root_handlers_before = tuple(logging.getLogger().handlers)

    def forbidden(*args, **kwargs):
        raise AssertionError("contract import attempted a forbidden side effect")

    monkeypatch.setattr(subprocess, "Popen", forbidden)
    monkeypatch.setattr(sqlite3, "connect", forbidden)
    for module_name in CONTRACT_MODULES:
        sys.modules.pop(module_name, None)
    for module_name in CONTRACT_MODULES:
        importlib.import_module(module_name)

    assert list(hermes_home.iterdir()) == []
    assert dict(os.environ) == environment_before
    assert {thread.ident for thread in threading.enumerate()} == threads_before
    assert tuple(logging.getLogger().handlers) == root_handlers_before


def test_package_exports_are_explicit_and_exclude_internal_helpers():
    package = importlib.import_module("agent.core_contracts")

    assert isinstance(package.__all__, tuple)
    assert len(package.__all__) == len(set(package.__all__))
    assert all(not name.startswith("_") for name in package.__all__)
    assert "canonical_json_bytes" in package.__all__
    assert "decide_manifest_admission" in package.__all__
    assert "decide_extension_admission" in package.__all__
    assert "_validate_manifest_data" not in package.__all__
    assert all(hasattr(package, name) for name in package.__all__)


def test_validator_owned_policy_registries_are_immutable_tuples():
    manifest = importlib.import_module("agent.core_contracts.manifest")

    assert isinstance(manifest._EXECUTION_POLICIES, tuple)
    assert isinstance(manifest._EXTENSION_POLICIES, tuple)
    assert isinstance(manifest._READ_POLICIES, tuple)
    assert isinstance(manifest._ALL_POLICIES, tuple)


def test_serialization_rejects_live_callable_and_mutable_object():
    identity = importlib.import_module("agent.core_contracts.identity")

    with pytest.raises(identity.ContractError):
        identity.canonical_json_bytes(lambda: None)
    with pytest.raises(identity.ContractError):
        identity.canonical_json_bytes({"repository": object()})
