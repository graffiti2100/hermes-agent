import json
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]
EXTENSION_DIR = REPO_ROOT / "hermes_cli" / "chrome_bridge_extension"


def test_chrome_bridge_extension_has_native_host_reconnect_alarm():
    manifest = json.loads((EXTENSION_DIR / "manifest.json").read_text(encoding="utf-8"))
    worker = (EXTENSION_DIR / "service_worker.js").read_text(encoding="utf-8")

    assert "alarms" in manifest["permissions"]
    assert "chrome.alarms.create('hermes-native-host-reconnect'" in worker
    assert "chrome.alarms.onAlarm.addListener" in worker
    assert "alarm.name === 'hermes-native-host-reconnect' && !port" in worker
    assert "chrome.runtime.onInstalled.addListener" in worker
    assert "chrome.runtime.onStartup.addListener" in worker
