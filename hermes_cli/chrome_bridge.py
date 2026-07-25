"""Helpers for attaching Hermes to already-open Chrome via an extension bridge.

This is intentionally separate from the normal remote-debugging-port flow.
A Chrome instance that was launched normally cannot be retrofitted with an
external DevTools WebSocket, but a user-installed extension with the
``debugger`` permission can attach to tabs in that already-open profile.  The
extension talks to this local native-messaging host, which exposes a small
localhost HTTP bridge for Hermes's raw ``browser_cdp`` tool.
"""

from __future__ import annotations

import json
import os
import platform
import shutil
import sys
from pathlib import Path
from typing import Any, Dict

from hermes_constants import get_hermes_home

BRIDGE_HOST_NAME = "com.nousresearch.hermes_chrome"
BRIDGE_EXTENSION_ID = "lfniliaphpcinaigbfjbedcacmfkennk"
BRIDGE_PORT = 9234
BRIDGE_URL = f"http://127.0.0.1:{BRIDGE_PORT}"


def bridge_state_dir() -> Path:
    return get_hermes_home() / "chrome-bridge"


def extension_dir() -> Path:
    return Path(__file__).resolve().parent / "chrome_bridge_extension"


def _host_launcher_path() -> Path:
    suffix = ".cmd" if platform.system() == "Windows" else ""
    return bridge_state_dir() / f"hermes-chrome-bridge-host{suffix}"


def _native_manifest_path(browser: str = "chrome") -> Path:
    system = platform.system()
    if system == "Windows":
        return bridge_state_dir() / f"{BRIDGE_HOST_NAME}.json"
    if system == "Darwin":
        if browser == "edge":
            base = Path.home() / "Library/Application Support/Microsoft Edge/NativeMessagingHosts"
        else:
            base = Path.home() / "Library/Application Support/Google/Chrome/NativeMessagingHosts"
        return base / f"{BRIDGE_HOST_NAME}.json"
    if browser == "chromium":
        base = Path.home() / ".config/chromium/NativeMessagingHosts"
    else:
        base = Path.home() / ".config/google-chrome/NativeMessagingHosts"
    return base / f"{BRIDGE_HOST_NAME}.json"


def _write_launcher(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    py = sys.executable
    if platform.system() == "Windows":
        path.write_text(f'@echo off\r\n"{py}" -m hermes_cli.chrome_bridge_host\r\n', encoding="utf-8")
    else:
        path.write_text(f'#!/bin/sh\nexec "{py}" -m hermes_cli.chrome_bridge_host\n', encoding="utf-8")
        path.chmod(0o755)


def install_native_host(browser: str = "chrome") -> Dict[str, Any]:
    """Install/register the native messaging host for the Chrome extension.

    Returns paths/instructions.  On Windows Chrome discovers user-level native
    hosts via HKCU registry, so we write both the manifest and the registry key.
    """
    browser = (browser or "chrome").lower()
    launcher = _host_launcher_path()
    _write_launcher(launcher)

    manifest_path = _native_manifest_path(browser)
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest = {
        "name": BRIDGE_HOST_NAME,
        "description": "Hermes Chrome extension bridge native host",
        "path": str(launcher),
        "type": "stdio",
        # Extension ID is fixed by chrome_bridge_extension/manifest.json's
        # public key so the native host can be pre-registered before the user
        # loads the unpacked extension.
        "allowed_origins": [f"chrome-extension://{BRIDGE_EXTENSION_ID}/"],
    }
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    registry_key = None
    if platform.system() == "Windows":
        import winreg

        if browser == "edge":
            reg_path = rf"Software\Microsoft\Edge\NativeMessagingHosts\{BRIDGE_HOST_NAME}"
        else:
            reg_path = rf"Software\Google\Chrome\NativeMessagingHosts\{BRIDGE_HOST_NAME}"
        key = winreg.CreateKey(winreg.HKEY_CURRENT_USER, reg_path)
        try:
            winreg.SetValueEx(key, None, 0, winreg.REG_SZ, str(manifest_path))
        finally:
            winreg.CloseKey(key)
        registry_key = "HKCU\\" + reg_path

    return {
        "host_name": BRIDGE_HOST_NAME,
        "extension_id": BRIDGE_EXTENSION_ID,
        "bridge_url": BRIDGE_URL,
        "extension_dir": str(extension_dir()),
        "launcher_path": str(launcher),
        "manifest_path": str(manifest_path),
        "registry_key": registry_key,
        "note": (
            "Load the extension directory in Chrome, then click the Hermes "
            "extension once so it starts the native host. After that use "
            f"/browser attach-chrome to route browser_cdp through {BRIDGE_URL}."
        ),
    }


def is_bridge_ready(timeout: float = 1.0) -> bool:
    import urllib.request

    try:
        with urllib.request.urlopen(f"{BRIDGE_URL}/health", timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            return 200 <= getattr(resp, "status", 200) < 300 and payload.get("ok") is True
    except Exception:
        return False
