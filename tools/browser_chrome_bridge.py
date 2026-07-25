"""High-level browser-tool routing for already-open Chrome extension bridge."""
from __future__ import annotations

import base64
import json
import logging
import os
import re
import time
import urllib.request
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)
_REF_STORE: dict[str, dict[str, Any]] = {}
_TARGET_ENV = "BROWSER_CDP_TARGET_ID"



def bridge_endpoint() -> str:
    endpoint = os.environ.get("BROWSER_CDP_URL", "").strip().rstrip("/")
    if os.environ.get("BROWSER_CDP_BRIDGE") != "chrome-extension":
        return ""
    if not endpoint.startswith(("http://", "https://")):
        return ""
    return endpoint


def is_bridge_mode() -> bool:
    endpoint = bridge_endpoint()
    if not endpoint:
        return False
    try:
        with urllib.request.urlopen(endpoint + "/health", timeout=1.0) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        return payload.get("ok") is True and payload.get("bridge") == "hermes-chrome-extension"
    except Exception:
        return False


def _post(path: str, payload: dict[str, Any], timeout: float = 30.0) -> dict[str, Any]:
    endpoint = bridge_endpoint()
    if not endpoint:
        raise RuntimeError("Hermes Chrome extension bridge is not active. Run /browser attach-chrome first.")
    req = urllib.request.Request(endpoint + path, data=json.dumps(payload).encode("utf-8"), method="POST", headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    if "error" in body:
        raise RuntimeError(str(body["error"]))
    return body.get("result") or body


def _get(path: str, timeout: float = 10.0) -> Any:
    endpoint = bridge_endpoint()
    if not endpoint:
        raise RuntimeError("Hermes Chrome extension bridge is not active. Run /browser attach-chrome first.")
    with urllib.request.urlopen(endpoint + path, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _cdp(method: str, params: Optional[dict[str, Any]] = None, target_id: Optional[str] = None, timeout: float = 30.0) -> dict[str, Any]:
    return _post("/cdp", {"method": method, "params": params or {}, "target_id": target_id, "timeout": timeout}, timeout=timeout)


def _tabs() -> list[dict[str, Any]]:
    payload = _get("/tabs", timeout=5.0)
    tabs = payload.get("tabs", []) if isinstance(payload, dict) else []
    return tabs if isinstance(tabs, list) else []


def _tab_id(tab: dict[str, Any]) -> str:
    return str(tab.get("id"))


def _tab_summary(tab: dict[str, Any]) -> dict[str, Any]:
    return {
        "targetId": _tab_id(tab),
        "tabId": _tab_id(tab),
        "title": tab.get("title") or "",
        "url": tab.get("url") or "",
        "active": bool(tab.get("active")),
        "windowId": tab.get("windowId"),
    }


def list_tabs() -> dict[str, Any]:
    tabs = [_tab_summary(t) for t in _tabs() if t.get("id") is not None]
    selected = os.environ.get(_TARGET_ENV, "").strip()
    if selected and not any(t["targetId"] == selected for t in tabs):
        selected = ""
    active = next((t["targetId"] for t in tabs if t.get("active")), "")
    return {"tabs": tabs, "selected_target_id": selected, "active_target_id": active}


def select_tab(target_id: str) -> dict[str, Any]:
    tid = str(target_id).strip()
    tabs = list_tabs()["tabs"]
    match = next((t for t in tabs if t["targetId"] == tid or t["tabId"] == tid), None)
    if match is None:
        raise ValueError(f"No open Chrome tab has target/tab id {tid!r}")
    os.environ[_TARGET_ENV] = match["targetId"]
    return match


def selected_tab() -> dict[str, Any] | None:
    selected = os.environ.get(_TARGET_ENV, "").strip()
    tabs = list_tabs()["tabs"]
    if selected:
        return next((t for t in tabs if t["targetId"] == selected), None)
    return next((t for t in tabs if t.get("active")), None)


def _select_target(task_id: str, prefer_active: bool = True) -> str:
    tabs = _tabs()
    live_ids = {str(t.get("id")) for t in tabs if t.get("id") is not None}
    env_target = os.environ.get(_TARGET_ENV, "").strip()
    if env_target and env_target in live_ids:
        _REF_STORE.setdefault(task_id, {})["target_id"] = env_target
        return env_target
    stored = _REF_STORE.get(task_id, {}).get("target_id")
    if stored and stored in live_ids:
        return str(stored)
    if prefer_active:
        for tab in tabs:
            if tab.get("active") and tab.get("id") is not None:
                tid = str(tab["id"])
                _REF_STORE.setdefault(task_id, {})["target_id"] = tid
                return tid
    for tab in tabs:
        url = str(tab.get("url") or "")
        if tab.get("id") is not None and not url.startswith("chrome://"):
            tid = str(tab["id"])
            _REF_STORE.setdefault(task_id, {})["target_id"] = tid
            return tid
    target_id = str(_cdp("Target.createTarget", {"url": "about:blank"}, timeout=10.0).get("targetId"))
    _REF_STORE.setdefault(task_id, {})["target_id"] = target_id
    return target_id


def _json_eval(expression: str, target_id: str, timeout: float = 30.0) -> Any:
    result = _cdp("Runtime.evaluate", {"expression": expression, "awaitPromise": True, "returnByValue": True}, target_id=target_id, timeout=timeout)
    if result.get("exceptionDetails"):
        details = result["exceptionDetails"]
        raise RuntimeError(details.get("text") or json.dumps(details, ensure_ascii=False))
    remote = result.get("result") or {}
    if "value" in remote:
        return remote.get("value")
    if "description" in remote:
        return remote.get("description")
    return None


_SNAPSHOT_JS = r"""
(() => {
  const isVisible = (el) => {
    const style = getComputedStyle(el);
    const rect = el.getBoundingClientRect();
    return style && style.visibility !== 'hidden' && style.display !== 'none' && rect.width > 0 && rect.height > 0;
  };
  const labelOf = (el) => {
    const aria = el.getAttribute('aria-label') || el.getAttribute('title') || el.getAttribute('placeholder') || '';
    const text = (el.innerText || el.value || el.alt || '').replace(/\s+/g, ' ').trim();
    return (aria || text || el.name || el.id || el.tagName.toLowerCase()).slice(0, 180);
  };
  const roleOf = (el) => {
    if (el.getAttribute('role')) return el.getAttribute('role');
    const tag = el.tagName.toLowerCase();
    if (tag === 'a') return 'link';
    if (tag === 'button') return 'button';
    if (tag === 'input') return el.type ? `input:${el.type}` : 'input';
    if (tag === 'textarea') return 'textarea';
    if (tag === 'select') return 'select';
    if (el.isContentEditable) return 'editable';
    return tag;
  };
  const interactiveSelector = 'a,button,input,textarea,select,[role="button"],[role="link"],[onclick],[contenteditable="true"],summary,[tabindex]:not([tabindex="-1"])';
  const interactive = [...document.querySelectorAll(interactiveSelector)].filter(isVisible).slice(0, 250);
  window.__hermesBridgeRefs = interactive;
  const lines = [];
  lines.push(`Page: ${document.title || ''}`);
  lines.push(`URL: ${location.href}`);
  const headings = [...document.querySelectorAll('h1,h2,h3')].filter(isVisible).slice(0, 30).map(h => `${h.tagName.toLowerCase()} ${h.innerText.replace(/\s+/g, ' ').trim()}`).filter(Boolean);
  if (headings.length) lines.push('\nHeadings:\n' + headings.join('\n'));
  const bodyText = (document.body ? document.body.innerText : '').replace(/\n{3,}/g, '\n\n').trim();
  if (bodyText) lines.push('\nText:\n' + bodyText.slice(0, 6000));
  if (interactive.length) {
    lines.push('\nInteractive elements:');
    interactive.forEach((el, idx) => {
      const ref = `@e${idx + 1}`;
      const disabled = el.disabled || el.getAttribute('aria-disabled') === 'true' ? ' disabled' : '';
      lines.push(`[${ref}] ${roleOf(el)}${disabled}: ${labelOf(el)}`);
    });
  }
  return {title: document.title || '', url: location.href, snapshot: lines.join('\n'), element_count: interactive.length};
})()
"""


def pending_dialogs(task_id: str) -> list[dict[str, Any]]:
    try:
        target_id = _select_target(task_id)
        payload = _post("/dialog", {"target_id": target_id, "op": "list"}, timeout=10.0)
        dialogs = payload.get("pending_dialogs", [])
        return dialogs if isinstance(dialogs, list) else []
    except Exception:
        return []


def respond_to_dialog(action: str, prompt_text: str | None = None, dialog_id: str | None = None, task_id: str = "default") -> str:
    try:
        target_id = _select_target(task_id)
        payload = _post("/dialog", {
            "target_id": target_id,
            "op": "respond",
            "action": action,
            "prompt_text": prompt_text or "",
            "dialog_id": dialog_id,
        }, timeout=10.0)
        return json.dumps({"success": True, "action": action, "dialog": payload.get("dialog", {}), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)
    except Exception as exc:
        return json.dumps({"success": False, "error": str(exc), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)


def navigate(url: str, task_id: str) -> str:
    try:
        target_id = _select_target(task_id)
        _cdp("Page.navigate", {"url": url}, target_id=target_id, timeout=30.0)
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                state = _json_eval("document.readyState", target_id, timeout=2.0)
                if state in {"interactive", "complete"}:
                    break
            except Exception:
                pass
            time.sleep(0.25)
        _REF_STORE.setdefault(task_id, {})["target_id"] = target_id
        snap = json.loads(snapshot(False, task_id))
        return json.dumps({"success": True, "url": snap.get("url", url), "title": snap.get("title", ""), "snapshot": snap.get("snapshot", ""), "element_count": snap.get("element_count", 0), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)
    except Exception as exc:
        return json.dumps({"success": False, "error": str(exc), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)


def snapshot(full: bool, task_id: str) -> str:
    try:
        target_id = _select_target(task_id)
        data = _json_eval(_SNAPSHOT_JS, target_id, timeout=30.0)
        if not isinstance(data, dict):
            raise RuntimeError("Snapshot script returned no data")
        _REF_STORE.setdefault(task_id, {})["target_id"] = target_id
        text = str(data.get("snapshot") or "")
        if not full and len(text) > 8000:
            text = text[:7900] + "\n\n[... snapshot truncated, call browser_snapshot(full=true) for complete bridge snapshot]"
        return json.dumps({"success": True, "snapshot": text, "element_count": int(data.get("element_count") or 0), "title": data.get("title", ""), "url": data.get("url", ""), "target_id": target_id, "selected_tab": selected_tab(), "pending_dialogs": pending_dialogs(task_id), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)
    except Exception as exc:
        return json.dumps({"success": False, "error": str(exc), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)


def _ref_index(ref: str) -> int:
    m = re.match(r"^@?e(\d+)$", str(ref).strip())
    if not m:
        raise ValueError(f"Invalid ref {ref!r}; expected @eN")
    idx = int(m.group(1)) - 1
    if idx < 0:
        raise ValueError(f"Invalid ref {ref!r}")
    return idx


def click(ref: str, task_id: str) -> str:
    try:
        idx = _ref_index(ref)
        target_id = _select_target(task_id)
        expr = f"""(() => {{ const el = (window.__hermesBridgeRefs || [])[{idx}]; if (!el) throw new Error('Reference not found; refresh browser_snapshot first'); el.scrollIntoView({{block:'center', inline:'center'}}); el.click(); return true; }})()"""
        _json_eval(expr, target_id)
        return json.dumps({"success": True, "clicked": ref if str(ref).startswith('@') else '@'+str(ref), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)
    except Exception as exc:
        return json.dumps({"success": False, "error": str(exc), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)


def type_text(ref: str, text: str, task_id: str) -> str:
    try:
        idx = _ref_index(ref)
        target_id = _select_target(task_id)
        expr = """((value) => { const el = (window.__hermesBridgeRefs || [])[IDX]; if (!el) throw new Error('Reference not found; refresh browser_snapshot first'); el.scrollIntoView({block:'center', inline:'center'}); el.focus(); if ('value' in el) { el.value = ''; el.dispatchEvent(new Event('input', {bubbles:true})); el.value = value; el.dispatchEvent(new Event('input', {bubbles:true})); el.dispatchEvent(new Event('change', {bubbles:true})); } else { el.textContent = value; el.dispatchEvent(new InputEvent('input', {bubbles:true, inputType:'insertText', data:value})); } return true; })(VALUE)""".replace('IDX', str(idx)).replace('VALUE', json.dumps(text))
        _json_eval(expr, target_id)
        return json.dumps({"success": True, "typed": text, "element": ref if str(ref).startswith('@') else '@'+str(ref), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)
    except Exception as exc:
        return json.dumps({"success": False, "error": str(exc), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)


def scroll(direction: str, task_id: str) -> str:
    if direction not in {"up", "down"}:
        return json.dumps({"success": False, "error": f"Invalid direction '{direction}'. Use 'up' or 'down'."}, ensure_ascii=False)
    try:
        target_id = _select_target(task_id)
        delta = -500 if direction == "up" else 500
        _json_eval(f"window.scrollBy(0, {delta}); true", target_id)
        return json.dumps({"success": True, "scrolled": direction, "bridge": "hermes-chrome-extension"}, ensure_ascii=False)
    except Exception as exc:
        return json.dumps({"success": False, "error": str(exc), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)


def back(task_id: str) -> str:
    try:
        target_id = _select_target(task_id)
        _json_eval("history.back(); true", target_id)
        return json.dumps({"success": True, "bridge": "hermes-chrome-extension"}, ensure_ascii=False)
    except Exception as exc:
        return json.dumps({"success": False, "error": str(exc), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)


def press(key: str, task_id: str) -> str:
    try:
        target_id = _select_target(task_id)
        expr = """((key) => { const el = document.activeElement || document.body; for (const type of ['keydown','keyup']) el.dispatchEvent(new KeyboardEvent(type, {key, bubbles:true, cancelable:true})); return true; })(KEY)""".replace('KEY', json.dumps(key))
        _json_eval(expr, target_id)
        return json.dumps({"success": True, "pressed": key, "bridge": "hermes-chrome-extension"}, ensure_ascii=False)
    except Exception as exc:
        return json.dumps({"success": False, "error": str(exc), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)


def evaluate(expression: str, task_id: str) -> str:
    try:
        target_id = _select_target(task_id)
        parsed = _json_eval(expression, target_id)
        return json.dumps({"success": True, "result": parsed, "result_type": type(parsed).__name__, "method": "chrome_extension_bridge", "bridge": "hermes-chrome-extension"}, ensure_ascii=False, default=str)
    except Exception as exc:
        return json.dumps({"success": False, "error": str(exc), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)


def console(clear: bool, task_id: str) -> str:
    try:
        target_id = _select_target(task_id)
        payload = _post("/console", {"target_id": target_id, "clear": clear}, timeout=10.0)
        messages = payload.get("messages", [])
        errors = payload.get("errors", [])
        return json.dumps({"success": True, "console_messages": messages, "js_errors": errors, "total_messages": len(messages), "total_errors": len(errors), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)
    except Exception as exc:
        return json.dumps({"success": False, "error": str(exc), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)


def get_images(task_id: str) -> str:
    expr = """JSON.stringify([...document.images].map(img => ({src: img.src, alt: img.alt || '', width: img.naturalWidth, height: img.naturalHeight})).filter(img => img.src && !img.src.startsWith('data:')))"""
    raw = json.loads(evaluate(expr, task_id))
    if not raw.get("success"):
        return json.dumps(raw, ensure_ascii=False)
    val = raw.get("result")
    try:
        images = json.loads(val) if isinstance(val, str) else (val or [])
    except Exception:
        images = []
    return json.dumps({"success": True, "images": images, "count": len(images), "bridge": "hermes-chrome-extension"}, ensure_ascii=False)


def screenshot(path: Path, annotate: bool, task_id: str) -> dict[str, Any]:
    try:
        target_id = _select_target(task_id)
        data = _cdp("Page.captureScreenshot", {"format": "png", "captureBeyondViewport": True}, target_id=target_id, timeout=30.0).get("data")
        if not data:
            raise RuntimeError("Page.captureScreenshot returned no data")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(base64.b64decode(data))
        return {"success": True, "data": {"path": str(path), "annotations": [] if annotate else None}, "bridge": "hermes-chrome-extension"}
    except Exception as exc:
        return {"success": False, "error": str(exc), "bridge": "hermes-chrome-extension"}
