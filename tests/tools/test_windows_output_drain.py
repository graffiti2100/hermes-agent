"""Windows foreground output-drain contracts using harmless Python children."""

from __future__ import annotations

import json
import os
import shlex
import sys
import threading
import time
from pathlib import Path

import psutil
import pytest

import tools.terminal_tool as terminal_module
from tools.environments.local import LocalEnvironment
from tools.interrupt import set_interrupt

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


def _wait_for_identity(path: Path, timeout: float = 5.0) -> tuple[int, float] | None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        identity = _read_process_identity(path)
        if identity is not None:
            return identity
        time.sleep(0.02)
    return None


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
    # Includes LocalEnvironment session initialization plus the 300 ms
    # post-root idle grace; keep scheduling tolerance separate from the
    # backend's fixed one-second absolute cap.
    assert elapsed < 2.0, f"waited {elapsed:.3f}s for descendant-held stdout"
    assert result["output_truncated"] is True
    assert result["truncation_reason"] == "post_exit_idle_grace_expired"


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


def test_each_tail_read_resets_idle_grace(tmp_path):
    pid_file = tmp_path / "reset-tail-child.pid"
    ready_file = tmp_path / "reset-tail-child.ready"
    child_code = (
        "import pathlib,sys,time; "
        "pathlib.Path(sys.argv[1]).write_text('ready',encoding='ascii'); "
        "time.sleep(0.22); print('tail-one',flush=True); "
        "time.sleep(0.22); print('tail-two',flush=True)"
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
    assert "tail-one" in result["output"]
    assert "tail-two" in result["output"]
    assert result.get("output_truncated") is not True


def test_process_outcome_is_structured_for_normal_exit(tmp_path):
    env = LocalEnvironment(cwd=str(tmp_path))
    try:
        result = env.execute(_python_command("print('done')"), timeout=10)
    finally:
        env.cleanup()

    assert result["returncode"] == 0
    assert result["process_status"] == "completed"
    assert result["root_exit_observed"] is True
    assert result["cleanup_confirmed"] is True
    assert result["pipe_closed"] is True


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


def test_cwd_marker_and_root_output_remain_correct(tmp_path):
    child_dir = tmp_path / "child-dir"
    child_dir.mkdir()
    env = LocalEnvironment(cwd=str(tmp_path))
    try:
        result = env.execute("cd child-dir; printf 'root-output\\n'", timeout=10)
    finally:
        env.cleanup()

    assert result["returncode"] == 0
    assert result["output"].strip() == "root-output"
    assert Path(env.cwd).resolve() == child_dir.resolve()


def test_continuous_descendant_output_does_not_extend_absolute_grace(tmp_path):
    pid_file = tmp_path / "writer-child.pid"
    ready_file = tmp_path / "writer-child.ready"
    child_code = (
        "import pathlib,sys,time; "
        "pathlib.Path(sys.argv[1]).write_text('ready',encoding='ascii'); "
        "[(sys.stdout.write('x'),sys.stdout.flush(),time.sleep(0.02)) "
        "for _ in range(150)]"
    )
    env = LocalEnvironment(cwd=str(tmp_path))
    started = time.monotonic()
    try:
        result = env.execute(
            _python_command(
                _PARENT_WITH_IDENTITY_CODE,
                str(pid_file),
                child_code,
                str(ready_file),
            ),
            timeout=10,
        )
        elapsed = time.monotonic() - started
    finally:
        _kill_exact_process(_read_process_identity(pid_file))
        env.cleanup()

    assert result["returncode"] == 0
    assert elapsed < 3.0, f"continuous writer extended drain to {elapsed:.3f}s"
    assert result["output_truncated"] is True
    assert result["truncation_reason"] == "post_exit_absolute_cap_expired"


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
    assert result["truncation_reason"] == "post_exit_idle_grace_expired"


def test_timeout_124_is_bounded_and_reports_cleanup_unconfirmed(tmp_path):
    pid_file = tmp_path / "timeout-root.pid"
    code = (
        "import json,os,pathlib,psutil,sys,time; "
        "pathlib.Path(sys.argv[1]).write_text(json.dumps({'pid':os.getpid(),"
        "'create_time':psutil.Process().create_time()}),encoding='ascii'); "
        "print('before-timeout',flush=True); time.sleep(30)"
    )
    env = LocalEnvironment(cwd=str(tmp_path))
    started = time.monotonic()
    try:
        result = env.execute(_python_command(code, str(pid_file)), timeout=1)
        elapsed = time.monotonic() - started
        identity = _wait_for_identity(pid_file)
    finally:
        _kill_exact_process(_read_process_identity(pid_file))
        env.cleanup()

    assert result["returncode"] == 124
    assert "before-timeout" in result["output"]
    assert result["process_status"] == "timed_out"
    assert result["cleanup_confirmed"] is False
    assert elapsed < 5.0
    if identity is not None:
        assert not psutil.pid_exists(identity[0])


def test_interrupt_130_is_bounded_and_reports_cleanup_unconfirmed(tmp_path):
    pid_file = tmp_path / "interrupt-root.pid"
    code = (
        "import json,os,pathlib,psutil,sys,time; "
        "pathlib.Path(sys.argv[1]).write_text(json.dumps({'pid':os.getpid(),"
        "'create_time':psutil.Process().create_time()}),encoding='ascii'); "
        "print('before-interrupt',flush=True); time.sleep(30)"
    )
    env = LocalEnvironment(cwd=str(tmp_path))
    result_holder: dict[str, object] = {}

    def run_command():
        result_holder["result"] = env.execute(
            _python_command(code, str(pid_file)),
            timeout=30,
        )

    worker = threading.Thread(target=run_command, daemon=True)
    worker.start()
    identity = _wait_for_identity(pid_file)
    started = time.monotonic()
    try:
        assert identity is not None
        set_interrupt(True, worker.ident)
        worker.join(timeout=5)
    finally:
        if worker.ident is not None:
            set_interrupt(False, worker.ident)
        _kill_exact_process(identity)
        env.cleanup()

    assert not worker.is_alive()
    result = result_holder["result"]
    assert isinstance(result, dict)
    assert result["returncode"] == 130
    assert "before-interrupt" in result["output"]
    assert result["process_status"] == "interrupted"
    assert result["cleanup_confirmed"] is False
    assert time.monotonic() - started < 5.0
    assert not psutil.pid_exists(identity[0])


def test_repeated_quick_commands_do_not_leak_threads_or_handles(tmp_path):
    process = psutil.Process()
    baseline_threads = threading.active_count()
    baseline_handles = process.num_handles()
    env = LocalEnvironment(cwd=str(tmp_path))
    try:
        for index in range(100):
            result = env.execute(_python_command(f"print({index})"), timeout=10)
            assert result["returncode"] == 0
    finally:
        env.cleanup()

    time.sleep(0.2)
    assert threading.active_count() <= baseline_threads + 1
    assert process.num_handles() <= baseline_handles + 4
