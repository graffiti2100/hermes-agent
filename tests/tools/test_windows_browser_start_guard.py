"""Windows regression tests for foreground ``cmd /c start`` browser launches."""

import json
from unittest.mock import patch

import pytest


@pytest.mark.parametrize(
    "command",
    [
        (
            'cmd.exe /c start "" '
            '"C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe" '
            '"https://chatgpt.com"'
        ),
        'CMD /C START "" msedge.exe https://example.com',
        '"C:\\Windows\\System32\\cmd.exe" /c start "" brave.exe',
        'C:\\Windows\\System32\\cmd.exe /c start "" firefox.exe',
    ],
)
def test_detects_foreground_windows_browser_start(command):
    from tools.terminal_tool import _foreground_windows_browser_start_guidance

    with patch("tools.terminal_tool.platform.system", return_value="Windows"):
        guidance = _foreground_windows_browser_start_guidance(
            command,
            env_type="local",
            background=False,
        )

    assert guidance is not None
    assert "cmd" in guidance.lower()
    assert "browser" in guidance.lower()


@pytest.mark.parametrize(
    ("command", "env_type", "background", "system"),
    [
        ("cmd.exe /c echo hello", "local", False, "Windows"),
        ('cmd.exe /c start "" notepad.exe', "local", False, "Windows"),
        ('echo cmd.exe /c start "" chrome.exe', "local", False, "Windows"),
        ('cmd.exe /c start "" chrome.exe', "local", True, "Windows"),
        ('cmd.exe /c start "" chrome.exe', "docker", False, "Windows"),
        ('cmd.exe /c start "" chrome.exe', "local", False, "Linux"),
    ],
)
def test_does_not_block_unrelated_or_out_of_scope_commands(
    command,
    env_type,
    background,
    system,
):
    from tools.terminal_tool import _foreground_windows_browser_start_guidance

    with patch("tools.terminal_tool.platform.system", return_value=system):
        guidance = _foreground_windows_browser_start_guidance(
            command,
            env_type=env_type,
            background=background,
        )

    assert guidance is None


def test_terminal_tool_blocks_before_environment_creation():
    from tools.terminal_tool import terminal_tool

    config = {
        "env_type": "local",
        "timeout": 180,
        "cwd": "C:/tmp",
        "host_cwd": None,
        "modal_mode": "auto",
        "docker_image": "",
        "singularity_image": "",
        "modal_image": "",
        "daytona_image": "",
    }
    command = (
        'cmd.exe /c start "" '
        '"C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe" '
        '"https://chatgpt.com"'
    )

    with patch("tools.terminal_tool.platform.system", return_value="Windows"), \
         patch("tools.terminal_tool._get_env_config", return_value=config), \
         patch("tools.terminal_tool._create_environment") as create_environment:
        result = json.loads(terminal_tool(command=command))

    assert result["status"] == "blocked"
    assert result["exit_code"] == -1
    assert "browser" in result["error"].lower()
    create_environment.assert_not_called()
