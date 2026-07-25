"""Native-messaging host + localhost bridge for already-open Chrome tabs.

Chrome launches this process through native messaging.  The process keeps the
extension port open and exposes a localhost HTTP API that Hermes can use for
raw CDP calls via the extension's ``chrome.debugger`` permission.
"""

from __future__ import annotations

import json
import queue
import struct
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict

from hermes_cli.chrome_bridge import BRIDGE_PORT

_pending: dict[str, queue.Queue] = {}
_pending_lock = threading.Lock()
_next_id = 1
_stdin_closed = threading.Event()
_write_lock = threading.Lock()


def _read_native_message() -> Dict[str, Any] | None:
    raw_len = sys.stdin.buffer.read(4)
    if not raw_len:
        return None
    size = struct.unpack("<I", raw_len)[0]
    raw = sys.stdin.buffer.read(size)
    if not raw:
        return None
    return json.loads(raw.decode("utf-8"))


def _write_native_message(payload: Dict[str, Any]) -> None:
    data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    with _write_lock:
        sys.stdout.buffer.write(struct.pack("<I", len(data)))
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.flush()


def _native_reader() -> None:
    while True:
        try:
            msg = _read_native_message()
        except Exception:
            msg = None
        if msg is None:
            _stdin_closed.set()
            return
        req_id = str(msg.get("id") or "")
        if req_id:
            with _pending_lock:
                q = _pending.get(req_id)
            if q:
                q.put(msg)


def _request_extension(op: str, payload: Dict[str, Any] | None = None, timeout: float = 30.0) -> Dict[str, Any]:
    global _next_id
    if _stdin_closed.is_set():
        raise RuntimeError("Chrome extension native port is closed")
    with _pending_lock:
        req_id = str(_next_id)
        _next_id += 1
        q: queue.Queue = queue.Queue(maxsize=1)
        _pending[req_id] = q
    try:
        _write_native_message({"id": req_id, "op": op, "payload": payload or {}})
        try:
            resp = q.get(timeout=timeout)
        except queue.Empty as exc:
            raise TimeoutError(f"Timed out waiting for Chrome extension op={op}") from exc
        if not resp.get("ok"):
            raise RuntimeError(str(resp.get("error") or "Chrome extension request failed"))
        return resp.get("result") or {}
    finally:
        with _pending_lock:
            _pending.pop(req_id, None)


def _tabs_to_targets(tabs: list[Dict[str, Any]]) -> list[Dict[str, Any]]:
    targets = []
    for tab in tabs:
        tab_id = str(tab.get("id"))
        targets.append({
            "targetId": tab_id,
            "type": "page",
            "title": tab.get("title") or "",
            "url": tab.get("url") or "",
            "attached": False,
            "canAccessOpener": False,
            "browserContextId": "default",
            # Non-standard metadata used by Hermes's high-level bridge router.
            "active": bool(tab.get("active")),
            "windowId": tab.get("windowId"),
        })
    return targets


def _handle_cdp(body: Dict[str, Any]) -> Dict[str, Any]:
    method = str(body.get("method") or "")
    params = body.get("params") or {}
    target_id = body.get("target_id")
    timeout = float(body.get("timeout") or 30.0)
    if not method:
        raise ValueError("method is required")
    if not isinstance(params, dict):
        raise ValueError("params must be an object")

    if method == "Target.getTargets":
        tabs = _request_extension("listTabs", timeout=timeout).get("tabs", [])
        return {"targetInfos": _tabs_to_targets(tabs)}
    if method == "Target.createTarget":
        result = _request_extension("createTab", {"url": params.get("url") or "about:blank"}, timeout=timeout)
        return {"targetId": str(result.get("tabId"))}
    if method == "Target.attachToTarget":
        tid = str(params.get("targetId") or target_id or "")
        if not tid:
            raise ValueError("targetId is required")
        _request_extension("attach", {"tabId": int(tid)}, timeout=timeout)
        return {"sessionId": f"tab:{tid}"}
    if method == "Browser.getVersion":
        return {"product": "Hermes Chrome Extension Bridge", "protocolVersion": "1.3"}

    session_id = str(body.get("session_id") or "")
    if session_id.startswith("tab:") and not target_id:
        target_id = session_id.split(":", 1)[1]
    if not target_id:
        raise ValueError("target_id is required for page-level CDP methods through the Chrome extension bridge")
    return _request_extension("cdp", {
        "tabId": int(str(target_id)),
        "method": method,
        "params": params,
    }, timeout=timeout)


class Handler(BaseHTTPRequestHandler):
    server_version = "HermesChromeBridge/0.1"

    def _send(self, status: int, payload: Dict[str, Any]) -> None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A003
        return

    def do_GET(self) -> None:  # noqa: N802
        try:
            if self.path.startswith("/health"):
                return self._send(200, {"ok": True, "bridge": "hermes-chrome-extension"})
            if self.path.startswith("/tabs"):
                tabs = _request_extension("listTabs", timeout=5.0).get("tabs", [])
                return self._send(200, {"tabs": tabs})
            if self.path.startswith("/json/version"):
                return self._send(200, {"Browser": "Hermes Chrome Extension Bridge", "Protocol-Version": "1.3"})
            if self.path.startswith("/json"):
                tabs = _request_extension("listTabs", timeout=5.0).get("tabs", [])
                return self._send(200, _tabs_to_targets(tabs))
            return self._send(404, {"error": "not found"})
        except Exception as exc:
            return self._send(500, {"error": str(exc)})

    def do_POST(self) -> None:  # noqa: N802
        try:
            length = int(self.headers.get("Content-Length") or "0")
            body = json.loads(self.rfile.read(length).decode("utf-8") or "{}")
            if self.path.startswith("/cdp"):
                return self._send(200, {"result": _handle_cdp(body)})
            if self.path.startswith("/console"):
                target_id = body.get("target_id")
                if not target_id:
                    raise ValueError("target_id is required")
                clear = bool(body.get("clear"))
                return self._send(200, {"result": _request_extension("console", {"tabId": int(str(target_id)), "clear": clear}, timeout=10.0)})
            if self.path.startswith("/dialog"):
                target_id = body.get("target_id")
                if not target_id:
                    raise ValueError("target_id is required")
                op = str(body.get("op") or "list")
                payload = {"tabId": int(str(target_id)), "dialogOp": op}
                if op == "respond":
                    payload.update({
                        "action": body.get("action") or "accept",
                        "promptText": body.get("prompt_text") or "",
                        "dialogId": body.get("dialog_id"),
                    })
                return self._send(200, {"result": _request_extension("dialog", payload, timeout=10.0)})
            return self._send(404, {"error": "not found"})
        except Exception as exc:
            return self._send(500, {"error": str(exc)})


def main() -> None:
    threading.Thread(target=_native_reader, daemon=True).start()
    server = ThreadingHTTPServer(("127.0.0.1", BRIDGE_PORT), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    # Keep native host alive while Chrome holds the port open.
    while not _stdin_closed.is_set():
        time.sleep(0.25)
    server.shutdown()


if __name__ == "__main__":
    main()
