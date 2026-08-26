"""Immutable-release terminal environment guard regression tests."""

from __future__ import annotations

import shlex
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from tools.environments.local import (
    LocalEnvironment,
    _apply_immutable_release_env_guard,
)
from tools.process_registry import ProcessRegistry


def _release_source(tmp_path):
    hermes_home = tmp_path / "hermes-home"
    source = hermes_home / "releases" / "0123456789ab" / "hermes-agent"
    source.mkdir(parents=True)
    return hermes_home, source


def _guard_env(hermes_home, **extra):
    return {"HERMES_HOME": str(hermes_home), **extra}


@pytest.mark.parametrize("nested_parts", [(), ("tools", "environments")])
def test_exact_release_root_and_nested_cwd_are_guarded(tmp_path, nested_parts):
    hermes_home, source = _release_source(tmp_path)
    cwd = source.joinpath(*nested_parts)
    cwd.mkdir(parents=True, exist_ok=True)
    env = _guard_env(hermes_home)

    _apply_immutable_release_env_guard(env, cwd)

    assert env["PYTHONDONTWRITEBYTECODE"] == "1"
    assert env["PYTEST_ADDOPTS"] == "-p no:cacheprovider"


@pytest.mark.parametrize(
    "relative_cwd",
    [
        ("worktrees", "feature", "hermes-agent"),
        ("releases", "not-12-hex", "hermes-agent"),
        ("releases", "0123456789AB", "hermes-agent"),
        ("releases-backup", "0123456789ab", "hermes-agent"),
    ],
)
def test_non_release_layouts_are_not_modified(tmp_path, relative_cwd):
    hermes_home = tmp_path / "hermes-home"
    cwd = hermes_home.joinpath(*relative_cwd)
    cwd.mkdir(parents=True)
    env = _guard_env(
        hermes_home,
        PYTHONDONTWRITEBYTECODE="0",
        PYTEST_ADDOPTS="-q",
    )

    _apply_immutable_release_env_guard(env, cwd)

    assert env["PYTHONDONTWRITEBYTECODE"] == "0"
    assert env["PYTEST_ADDOPTS"] == "-q"


def test_missing_hermes_home_fails_closed_to_ordinary_behavior(tmp_path):
    env = {"PYTHONDONTWRITEBYTECODE": "0", "PYTEST_ADDOPTS": "-q"}

    _apply_immutable_release_env_guard(env, tmp_path)

    assert env == {"PYTHONDONTWRITEBYTECODE": "0", "PYTEST_ADDOPTS": "-q"}


def test_guard_forces_bytecode_off_and_preserves_pytest_options(tmp_path):
    hermes_home, source = _release_source(tmp_path)
    env = _guard_env(
        hermes_home,
        PYTHONDONTWRITEBYTECODE="0",
        PYTEST_ADDOPTS="--maxfail=1 -q",
    )

    _apply_immutable_release_env_guard(env, source)

    assert env["PYTHONDONTWRITEBYTECODE"] == "1"
    assert env["PYTEST_ADDOPTS"].startswith("--maxfail=1 -q")
    assert env["PYTEST_ADDOPTS"].endswith("-p no:cacheprovider")


@pytest.mark.parametrize(
    "existing",
    [
        "-q -p no:cacheprovider",
        "-q -pno:cacheprovider",
    ],
)
def test_guard_does_not_duplicate_existing_cacheprovider_disable(tmp_path, existing):
    hermes_home, source = _release_source(tmp_path)
    env = _guard_env(hermes_home, PYTEST_ADDOPTS=existing)

    _apply_immutable_release_env_guard(env, source)

    assert env["PYTEST_ADDOPTS"] == existing


def _capture_foreground_env(cwd, child_env):
    captured = {}
    proc = MagicMock(pid=987654)

    def fake_popen(*args, **kwargs):
        captured.update(kwargs)
        return proc

    with (
        patch.object(LocalEnvironment, "init_session", return_value=None),
        patch("tools.environments.local._find_bash", return_value="/bin/bash"),
        patch("tools.environments.local.subprocess.Popen", side_effect=fake_popen),
        patch(
            "tools.environments.local.os.getpgid",
            side_effect=ProcessLookupError,
            create=True,
        ),
    ):
        local_env = LocalEnvironment(cwd=str(cwd), env=child_env)
        local_env._run_bash("true")

    return captured["env"]


def _capture_background_env(cwd, child_env):
    captured = {}
    proc = MagicMock(pid=987654)
    fake_thread = MagicMock()

    def fake_popen(*args, **kwargs):
        captured.update(kwargs)
        return proc

    registry = ProcessRegistry()
    with (
        patch("tools.process_registry._find_shell", return_value="/bin/bash"),
        patch("tools.process_registry.subprocess.Popen", side_effect=fake_popen),
        patch("tools.process_registry.threading.Thread", return_value=fake_thread),
        patch.object(registry, "_safe_host_start_time", return_value=None),
        patch.object(registry, "_write_checkpoint"),
    ):
        registry.spawn_local("true", cwd=str(cwd), env_vars=child_env)

    return captured["env"]


def _capture_pty_env(cwd, child_env):
    captured = {}
    fake_thread = MagicMock()

    class FakePtyProcess:
        pid = 987654

        @classmethod
        def spawn(cls, *args, **kwargs):
            captured.update(kwargs)
            return cls()

    registry = ProcessRegistry()
    fake_pty_module = SimpleNamespace(PtyProcess=FakePtyProcess)
    with (
        patch("tools.process_registry._IS_WINDOWS", False),
        patch("tools.process_registry._find_shell", return_value="/bin/bash"),
        patch.dict(sys.modules, {"ptyprocess": fake_pty_module}),
        patch("tools.process_registry.threading.Thread", return_value=fake_thread),
        patch.object(registry, "_safe_host_start_time", return_value=None),
        patch.object(registry, "_write_checkpoint"),
    ):
        registry.spawn_local("true", cwd=str(cwd), env_vars=child_env, use_pty=True)

    return captured["env"]


@pytest.mark.parametrize(
    "capture_env",
    [_capture_foreground_env, _capture_background_env, _capture_pty_env],
)
def test_all_local_spawn_paths_guard_immutable_release(
    tmp_path, monkeypatch, capture_env
):
    hermes_home, source = _release_source(tmp_path)
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))

    env = capture_env(
        source,
        {"PYTHONDONTWRITEBYTECODE": "0", "PYTEST_ADDOPTS": "-q"},
    )

    assert env["PYTHONDONTWRITEBYTECODE"] == "1"
    assert env["PYTEST_ADDOPTS"].startswith("-q")
    assert env["PYTEST_ADDOPTS"].endswith("-p no:cacheprovider")


@pytest.mark.parametrize(
    "capture_env",
    [_capture_foreground_env, _capture_background_env, _capture_pty_env],
)
def test_all_local_spawn_paths_leave_normal_worktree_unchanged(
    tmp_path, monkeypatch, capture_env
):
    hermes_home = tmp_path / "hermes-home"
    worktree = tmp_path / "ordinary-worktree"
    worktree.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))

    env = capture_env(
        worktree,
        {"PYTHONDONTWRITEBYTECODE": "0", "PYTEST_ADDOPTS": "-q"},
    )

    assert env["PYTHONDONTWRITEBYTECODE"] == "0"
    assert env["PYTEST_ADDOPTS"] == "-q"


def _shell_python() -> str:
    executable = sys.executable.replace("\\", "/")
    return shlex.quote(executable)


def test_fake_release_real_spawn_blocks_python_and_pytest_caches(tmp_path, monkeypatch):
    hermes_home, source = _release_source(tmp_path)
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))
    (source / "probe_module.py").write_text("VALUE = 42\n", encoding="utf-8")
    (source / "test_probe.py").write_text(
        "from probe_module import VALUE\n\ndef test_value():\n    assert VALUE == 42\n",
        encoding="utf-8",
    )

    release_env = LocalEnvironment(
        cwd=str(source),
        timeout=30,
        env={"PYTHONDONTWRITEBYTECODE": "0", "PYTEST_ADDOPTS": ""},
    )
    import_result = release_env.execute(
        f"{_shell_python()} -c {shlex.quote('import probe_module')}"
    )
    pytest_result = release_env.execute(f"{_shell_python()} -m pytest -q test_probe.py")

    assert import_result["returncode"] == 0, import_result["output"]
    assert pytest_result["returncode"] == 0, pytest_result["output"]
    assert not list(source.rglob("*.pyc"))
    assert not list(source.rglob("__pycache__"))
    assert not (source / ".pytest_cache").exists()

    worktree = tmp_path / "ordinary-worktree"
    worktree.mkdir()
    normal_env = LocalEnvironment(
        cwd=str(worktree),
        timeout=30,
        env={"PYTHONDONTWRITEBYTECODE": "0", "PYTEST_ADDOPTS": "-q"},
    )
    normal_result = normal_env.execute(
        f"{_shell_python()} -c "
        + shlex.quote(
            "import os; "
            "print('BYTECODE=' + os.environ.get('PYTHONDONTWRITEBYTECODE', '<unset>')); "
            "print('ADDOPTS=' + os.environ.get('PYTEST_ADDOPTS', '<unset>'))"
        )
    )

    assert normal_result["returncode"] == 0, normal_result["output"]
    assert "BYTECODE=0" in normal_result["output"]
    assert "ADDOPTS=-q" in normal_result["output"]
