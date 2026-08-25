"""Windows foreground output-drain contracts using harmless Python children."""

from __future__ import annotations

import json
import os
import shlex
import sys
import time
from pathlib import Path

import psutil
import pytest

import tools.terminal_tool as terminal_module
from tools.environments.local import LocalEnvironment

pytestmark = pytest.mark.skipif(os.name != "nt", reason="Windows pipe behavior")


def test_windows_pipe_probe_classifies_closed_and_query_error(monkeypatch):
    from tools.environments import base

    monkeypatch.setattr(base.msvcrt, "get_osfhandle", lambda fd: 123)
    monkeypatch.setattr(base, "_peek_named_pipe", lambda *args: 0)

    monkeypatch.setattr(base.ctypes, "get_last_error", lambda: 109)
    assert base._windows_pipe_probe(7) == ("closed", 0, 109)

    monkeypatch.setattr(base.ctypes, "get_last_error", lambda: 5)
    assert base._windows_pipe_probe(7) == ("error", 0, 5)


def _python_command(code: str, *args: str) -> str:
    executable = sys.executable.replace("\\", "/")
    parts = [executable, "-c", code, *args]
    return " ".join(shlex.quote(part) for part in parts)


_PARENT_WITH_IDENTITY_CODE = """import json,msvcrt,os,pathlib,psutil,subprocess,sys,time
os.set_handle_inheritable(msvcrt.get_osfhandle(sys.stdout.fileno()), True)
extra = sys.argv[3:]
p = subprocess.Popen(
    [sys.executable, '-c', sys.argv[2], *extra],
    stdout=sys.stdout,
    stderr=sys.stderr,
    close_fds=False,
)
identity = {'pid': p.pid, 'create_time': psutil.Process(p.pid).create_time()}
pathlib.Path(sys.argv[1]).write_text(json.dumps(identity), encoding='ascii')
if extra:
    ready = pathlib.Path(extra[0])
    for _ in range(300):
        if ready.exists():
            break
        time.sleep(0.01)
print('root-done', flush=True)
"""


def _read_process_identity(path: Path) -> tuple[int, float] | None:
    try:
        payload = json.loads(path.read_text(encoding="ascii"))
        return int(payload["pid"]), float(payload["create_time"])
    except (FileNotFoundError, ValueError, KeyError, TypeError, json.JSONDecodeError):
        return None


def _kill_exact_process(identity: tuple[int, float] | None) -> None:
    if identity is None:
        return
    pid, expected_create_time = identity
    try:
        process = psutil.Process(pid)
        if abs(process.create_time() - expected_create_time) > 0.001:
            return
        process.kill()
        process.wait(timeout=3)
    except (psutil.NoSuchProcess, psutil.TimeoutExpired):
        pass


def test_root_exit_does_not_wait_for_descendant_stdout(tmp_path):
    pid_file = tmp_path / "child.pid"
    child_code = "import time; time.sleep(3)"
    command = _python_command(_PARENT_WITH_IDENTITY_CODE, str(pid_file), child_code)
    env = LocalEnvironment(cwd=str(tmp_path))
    started = time.monotonic()
    try:
        result = env.execute(command, timeout=10)
        elapsed = time.monotonic() - started
    finally:
        _kill_exact_process(_read_process_identity(pid_file))
        env.cleanup()

    assert result["returncode"] == 0
    assert "root-done" in result["output"]
    assert elapsed < 1.5, f"waited {elapsed:.3f}s for descendant-held stdout"
    assert result["output_truncated"] is True
    assert result["truncation_reason"] == "inherited_writer_after_root_exit"


def test_tail_output_inside_grace_is_preserved(tmp_path):
    pid_file = tmp_path / "tail-child.pid"
    ready_file = tmp_path / "tail-child.ready"
    child_code = (
        "import pathlib,sys,time; "
        "pathlib.Path(sys.argv[1]).write_text('ready',encoding='ascii'); "
        "time.sleep(0.1); print('tail-done',flush=True)"
    )
    command = _python_command(
        _PARENT_WITH_IDENTITY_CODE,
        str(pid_file),
        child_code,
        str(ready_file),
    )
    env = LocalEnvironment(cwd=str(tmp_path))
    try:
        result = env.execute(command, timeout=10)
    finally:
        _kill_exact_process(_read_process_identity(pid_file))
        env.cleanup()

    assert result["returncode"] == 0
    assert "root-done" in result["output"]
    assert "tail-done" in result["output"]
    assert result.get("output_truncated") is not True
    assert "truncation_reason" not in result


def test_split_utf8_bytes_are_decoded_incrementally(tmp_path):
    code = (
        "import os,sys,time; "
        "fd=sys.stdout.fileno(); "
        "os.write(fd,b'\\xe4\\xb8'); "
        "time.sleep(0.05); "
        "os.write(fd,b'\\xad\\n')"
    )
    env = LocalEnvironment(cwd=str(tmp_path))
    try:
        result = env.execute(_python_command(code), timeout=10)
    finally:
        env.cleanup()

    assert result["returncode"] == 0
    assert "中" in result["output"]
    assert "�" not in result["output"]


def test_continuous_descendant_output_does_not_extend_absolute_grace(tmp_path):
    pid_file = tmp_path / "writer-child.pid"
    child_code = (
        "import sys,time; "
        "[(sys.stdout.write('x'),sys.stdout.flush(),time.sleep(0.02)) "
        "for _ in range(150)]"
    )
    env = LocalEnvironment(cwd=str(tmp_path))
    started = time.monotonic()
    try:
        result = env.execute(
            _python_command(_PARENT_WITH_IDENTITY_CODE, str(pid_file), child_code),
            timeout=10,
        )
        elapsed = time.monotonic() - started
    finally:
        _kill_exact_process(_read_process_identity(pid_file))
        env.cleanup()

    assert result["returncode"] == 0
    assert elapsed < 1.5, f"continuous writer extended drain to {elapsed:.3f}s"
    assert result["output_truncated"] is True
    assert result["truncation_reason"] == "inherited_writer_after_root_exit"


def test_terminal_json_preserves_truncation_metadata(tmp_path):
    pid_file = tmp_path / "terminal-child.pid"
    child_code = "import time; time.sleep(1.5)"
    try:
        serialized = terminal_module.terminal_tool(
            _python_command(_PARENT_WITH_IDENTITY_CODE, str(pid_file), child_code),
            timeout=10,
            workdir=str(tmp_path),
        )
    finally:
        _kill_exact_process(_read_process_identity(pid_file))

    result = json.loads(serialized)
    assert result["exit_code"] == 0
    assert result["output_truncated"] is True
    assert result["truncation_reason"] == "inherited_writer_after_root_exit"
