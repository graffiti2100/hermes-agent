from __future__ import annotations

import json

from tools import browser_chrome_bridge
from tools import browser_dialog_tool
from tools import browser_tool


def test_bridge_snapshot_uses_active_existing_tab(monkeypatch):
    monkeypatch.setenv("BROWSER_CDP_BRIDGE", "chrome-extension")
    monkeypatch.setenv("BROWSER_CDP_URL", "http://127.0.0.1:9234")
    monkeypatch.delenv("BROWSER_CDP_TARGET_ID", raising=False)
    monkeypatch.setattr(browser_chrome_bridge, "is_bridge_mode", lambda: True)
    monkeypatch.setattr(
        browser_chrome_bridge,
        "_tabs",
        lambda: [
            {"id": 11, "title": "Background", "url": "https://bg.test", "active": False},
            {"id": 22, "title": "Active", "url": "https://active.test", "active": True},
        ],
    )
    calls = []

    def fake_eval(expression, target_id, timeout=30.0):
        calls.append((expression, target_id))
        return {"title": "Active", "url": "https://active.test", "snapshot": "Page: Active\n[@e1] button: Go", "element_count": 1}

    monkeypatch.setattr(browser_chrome_bridge, "_json_eval", fake_eval)
    monkeypatch.setattr(browser_chrome_bridge, "pending_dialogs", lambda task_id: [])

    result = json.loads(browser_tool.browser_snapshot(task_id="t1"))

    assert result["success"] is True
    assert result["bridge"] == "hermes-chrome-extension"
    assert result["url"] == "https://active.test"
    assert result["target_id"] == "22"
    assert result["selected_tab"]["targetId"] == "22"
    assert "@e1" in result["snapshot"]
    assert calls[0][1] == "22"


def test_bridge_selected_tab_overrides_active_tab(monkeypatch):
    monkeypatch.setenv("BROWSER_CDP_TARGET_ID", "11")
    monkeypatch.setattr(
        browser_chrome_bridge,
        "_tabs",
        lambda: [
            {"id": 11, "title": "Pinned", "url": "https://pinned.test", "active": False},
            {"id": 22, "title": "Active", "url": "https://active.test", "active": True},
        ],
    )

    assert browser_chrome_bridge._select_target("task") == "11"
    info = browser_chrome_bridge.list_tabs()
    assert info["selected_target_id"] == "11"
    assert info["active_target_id"] == "22"


def test_bridge_select_tab_validates_live_tab(monkeypatch):
    monkeypatch.setattr(browser_chrome_bridge, "_tabs", lambda: [{"id": 33, "title": "Target", "url": "https://target.test", "active": False}])

    selected = browser_chrome_bridge.select_tab("33")

    assert selected["targetId"] == "33"
    assert browser_chrome_bridge._select_target("task") == "33"


def test_bridge_navigate_does_not_create_or_launch_new_browser(monkeypatch):
    monkeypatch.setattr(browser_chrome_bridge, "is_bridge_mode", lambda: True)
    monkeypatch.setattr(browser_tool, "_is_chrome_extension_bridge_mode", lambda: True)
    monkeypatch.setattr(browser_tool, "check_website_access", lambda url: None)
    monkeypatch.setattr(browser_tool, "_is_local_backend", lambda: True)
    monkeypatch.setattr(browser_tool, "_is_always_blocked_url", lambda url: False)
    monkeypatch.setattr(browser_tool, "_normalize_url_for_request", lambda url: url)
    monkeypatch.setattr(browser_chrome_bridge, "_select_target", lambda task_id: "22")
    cdp_calls = []

    def fake_cdp(method, params=None, target_id=None, timeout=30.0):
        cdp_calls.append((method, params, target_id))
        return {}

    def fake_eval(expression, target_id, timeout=30.0):
        if expression == "document.readyState":
            return "complete"
        return {"title": "Done", "url": "https://example.com", "snapshot": "Page: Done", "element_count": 0}

    def fail_run_browser_command(*args, **kwargs):
        raise AssertionError("agent-browser should not launch when Chrome extension bridge is active")

    monkeypatch.setattr(browser_chrome_bridge, "_cdp", fake_cdp)
    monkeypatch.setattr(browser_chrome_bridge, "_json_eval", fake_eval)
    monkeypatch.setattr(browser_chrome_bridge, "selected_tab", lambda: {"targetId": "22", "title": "Done", "url": "https://example.com"})
    monkeypatch.setattr(browser_chrome_bridge, "pending_dialogs", lambda task_id: [])
    monkeypatch.setattr(browser_tool, "_run_browser_command", fail_run_browser_command)

    result = json.loads(browser_tool.browser_navigate("https://example.com", task_id="t2"))

    assert result["success"] is True
    assert result["bridge"] == "hermes-chrome-extension"
    assert cdp_calls == [("Page.navigate", {"url": "https://example.com"}, "22")]


def test_bridge_click_uses_snapshot_ref_without_agent_browser(monkeypatch):
    monkeypatch.setattr(browser_tool, "_is_chrome_extension_bridge_mode", lambda: True)
    monkeypatch.setattr(browser_chrome_bridge, "_select_target", lambda task_id: "22")
    expressions = []

    def fake_eval(expression, target_id, timeout=30.0):
        expressions.append((expression, target_id))
        return True

    def fail_run_browser_command(*args, **kwargs):
        raise AssertionError("agent-browser should not run for bridge click")

    monkeypatch.setattr(browser_chrome_bridge, "_json_eval", fake_eval)
    monkeypatch.setattr(browser_tool, "_run_browser_command", fail_run_browser_command)

    result = json.loads(browser_tool.browser_click("@e3", task_id="t3"))

    assert result["success"] is True
    assert result["clicked"] == "@e3"
    assert result["bridge"] == "hermes-chrome-extension"
    assert "__hermesBridgeRefs || [])[2]" in expressions[0][0]
    assert expressions[0][1] == "22"


def test_bridge_snapshot_includes_pending_dialogs(monkeypatch):
    monkeypatch.setenv("BROWSER_CDP_TARGET_ID", "22")
    monkeypatch.setattr(browser_chrome_bridge, "_tabs", lambda: [{"id": 22, "title": "Active", "url": "https://active.test", "active": True}])
    monkeypatch.setattr(browser_chrome_bridge, "_json_eval", lambda expression, target_id, timeout=30.0: {"title": "Active", "url": "https://active.test", "snapshot": "Page", "element_count": 0})
    monkeypatch.setattr(browser_chrome_bridge, "pending_dialogs", lambda task_id: [{"id": "22:1", "type": "alert", "message": "Hi"}])

    result = json.loads(browser_chrome_bridge.snapshot(False, "task"))

    assert result["pending_dialogs"] == [{"id": "22:1", "type": "alert", "message": "Hi"}]


def test_browser_dialog_routes_to_extension_bridge(monkeypatch):
    monkeypatch.setattr(browser_chrome_bridge, "is_bridge_mode", lambda: True)
    monkeypatch.setattr(browser_chrome_bridge, "_select_target", lambda task_id: "22")
    calls = []

    def fake_post(path, payload, timeout=30.0):
        calls.append((path, payload))
        return {"dialog": {"id": "22:1", "message": "Hi"}}

    monkeypatch.setattr(browser_chrome_bridge, "_post", fake_post)

    result = json.loads(browser_dialog_tool.browser_dialog("accept", dialog_id="22:1", task_id="task"))

    assert result["success"] is True
    assert result["bridge"] == "hermes-chrome-extension"
    assert calls == [("/dialog", {"target_id": "22", "op": "respond", "action": "accept", "prompt_text": "", "dialog_id": "22:1"})]
