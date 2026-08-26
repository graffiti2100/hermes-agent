"""Behavioral checks for the canonical test runner's env boundary."""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import stat
import subprocess

import pytest


def test_run_tests_sh_passes_pytest_addopts_through_env_i(tmp_path):
    bash = shutil.which("bash")
    if bash is None:
        pytest.skip("bash is required to exercise scripts/run_tests.sh")

    source_runner = Path(__file__).resolve().parents[1] / "scripts" / "run_tests.sh"
    repo = tmp_path / "repo"
    scripts = repo / "scripts"
    venv_bin = repo / ".venv" / "bin"
    scripts.mkdir(parents=True)
    venv_bin.mkdir(parents=True)

    runner = scripts / "run_tests.sh"
    shutil.copy2(source_runner, runner)
    (scripts / "run_tests_parallel.py").write_text("", encoding="utf-8")
    (venv_bin / "activate").write_text("", encoding="utf-8")

    fake_python = venv_bin / "python"
    fake_python.write_text(
        "#!/usr/bin/env bash\n"
        "printf 'CAPTURED_PYTEST_ADDOPTS=%s\\n' \"${PYTEST_ADDOPTS-<unset>}\"\n",
        encoding="utf-8",
    )
    fake_python.chmod(fake_python.stat().st_mode | stat.S_IXUSR)

    expected = "--maxfail=1 -p no:cacheprovider"
    child_env = os.environ.copy()
    child_env["PYTEST_ADDOPTS"] = expected
    proc = subprocess.run(
        [bash, str(runner)],
        cwd=repo,
        env=child_env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=30,
        check=False,
    )

    assert proc.returncode == 0, proc.stdout
    assert f"CAPTURED_PYTEST_ADDOPTS={expected}" in proc.stdout
