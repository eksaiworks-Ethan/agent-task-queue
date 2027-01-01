"""OpenCode HTTP API client + SSE event watcher.

Covers the endpoints used by Agent Task Queue:
    POST   /session                              create session
    POST   /session/{id}/prompt_async            send a prompt (non-blocking)
    GET    /session/status                       idle/busy/retry per session
    GET    /session/{id}/message                 message history (for `run.bat logs`)
    POST   /session/{id}/permissions/{pid}       reply once/always/reject
    POST   /session/{id}/abort                   abort current processing
    GET    /global/event                         SSE event stream
"""

import json
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Optional


class OCError(RuntimeError):
    pass


class OCClient:
    def __init__(self, base_url: str, username: str = "", password: str = "",
                 directory: Optional[str] = None, timeout: float = 120.0):
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.directory = directory
        self.timeout = timeout

    # ------------------------------------------------------------------ core
    def _request(self, method: str, path: str, body: Any = None,
                 timeout: Optional[float] = None) -> Any:
        url = self.base_url + path
        if self.directory:
            sep = "&" if "?" in path else "?"
            path = f"{path}{sep}directory={urllib.parse.quote(self.directory, safe='')}"
            url = self.base_url + path
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(url, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        if self.username:
            import base64
            token = base64.b64encode(
                f"{self.username}:{self.password}".encode()).decode()
            req.add_header("Authorization", f"Basic {token}")
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                raw = resp.read()
                if not raw:
                    return None
                return json.loads(raw)
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "replace")[:300]
            raise OCError(f"HTTP {e.code} {method} {path}: {detail}") from e
        except urllib.error.URLError as e:
            raise OCError(f"connection error {method} {path}: {e}") from e

    # --------------------------------------------------------------- API
    def healthy(self) -> bool:
        try:
            self._request("GET", "/session", timeout=5)
            return True
        except OCError:
            return False

    def create_session(self, title: str = "Agent Task Queue task") -> str:
        res = self._request("POST", "/session", {"title": title})
        return res["id"]

    def send_prompt(self, session_id: str, text: str,
                    model: Optional[dict] = None, agent: Optional[str] = None) -> None:
        body: dict = {"parts": [{"type": "text", "text": text}]}
        if model:
            body["model"] = model
        if agent:
            body["agent"] = agent
        self._request("POST", f"/session/{session_id}/prompt_async", body)

    def session_status(self, session_id: str) -> Optional[str]:
        res = self._request("GET", "/session/status", timeout=10)
        if not isinstance(res, dict):
            return None
        entry = res.get(session_id)
        if isinstance(entry, dict):
            return entry.get("type")
        # Sessions absent from the busy map are idle.
        return "idle"

    def list_messages(self, session_id: str, limit: int = 50) -> list[dict]:
        res = self._request("GET", f"/session/{session_id}/message", timeout=15)
        if not isinstance(res, list):
            return []
        return res[-limit:]

    def respond_permission(self, session_id: str, permission_id: str,
                           response: str = "once") -> None:
        assert response in ("once", "always", "reject")
        self._request("POST",
                      f"/session/{session_id}/permissions/{permission_id}",
                      {"response": response})

    def list_permissions(self) -> list[dict]:
        res = self._request("GET", "/permission", timeout=10)
        return res if isinstance(res, list) else []

    def abort(self, session_id: str) -> None:
        try:
            self._request("POST", f"/session/{session_id}/abort", timeout=15)
        except OCError:
            pass


# --------------------------------------------------------------------- SSE
def _titled(perm: dict) -> dict:
    """Give a permission request a human readable title."""
    if perm.get("title"):
        return perm
    patterns = ", ".join(str(x) for x in perm.get("patterns") or [])
    return {**perm, "title": f"{perm.get('permission', '?')}: {patterns}"[:200]}


class SessionStates:
    """Shared, thread-safe view of session liveness maintained by the watcher.

    state[session_id] = {
        "status": "idle"|"busy"|"retry"|None,
        "pending": {permission_id: {...}},
        "error": str|None,
        "updated": float,
    }
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._states: dict[str, dict] = {}

    def get(self, session_id: str) -> dict:
        with self._lock:
            return self._states.get(session_id, {})

    def status(self, session_id: str) -> Optional[str]:
        return self.get(session_id).get("status")

    def pending(self, session_id: str) -> dict:
        return dict(self.get(session_id).get("pending", {}))

    def error(self, session_id: str) -> Optional[str]:
        return self.get(session_id).get("error")

    def set_status(self, session_id: str, status: Optional[str]) -> None:
        with self._lock:
            st = self._states.setdefault(session_id, {"pending": {}, "error": None})
            st["status"] = status
            st["updated"] = time.time()

    def set_error(self, session_id: str, error: Optional[str]) -> None:
        with self._lock:
            st = self._states.setdefault(session_id, {"pending": {}, "status": None})
            st["error"] = error
            st["updated"] = time.time()

    def add_permission(self, session_id: str, perm: dict) -> None:
        with self._lock:
            st = self._states.setdefault(session_id, {"pending": {}, "status": None})
            st["pending"][perm.get("id", "?")] = perm
            st["updated"] = time.time()

    def sync_permissions(self, session_id: str, perms: list) -> None:
        with self._lock:
            st = self._states.setdefault(session_id, {"pending": {}, "status": None})
            st["pending"] = {p.get("id", "?"): p for p in perms}

    def remove_permission(self, session_id: str, permission_id: str) -> None:
        with self._lock:
            st = self._states.setdefault(session_id, {"pending": {}})
            st["pending"].pop(permission_id, None)
            st["updated"] = time.time()

    def snapshot(self) -> dict:
        with self._lock:
            return json.loads(json.dumps(self._states, default=str))


class EventWatcher(threading.Thread):
    """Subscribes to GET /global/event (SSE) and feeds SessionStates.

    Also reconciles session busy/idle via REST every few seconds so a missed
    SSE event cannot wedge a runner forever (permission state itself is only
    observable via SSE; a gap there surfaces as a runner step timeout).
    """

    def __init__(self, client: OCClient, states: SessionStates,
                 log=print, reconcile_seconds: float = 2.0,
                 read_timeout: float = 35.0):
        super().__init__(daemon=True, name="queue-event-watcher")
        self.client = client
        self.states = states
        self.log = log
        self.reconcile_seconds = reconcile_seconds
        # must exceed the server heartbeat interval (10s)
        self.read_timeout = read_timeout
        self._stop = threading.Event()
        self._watch: set[str] = set()
        self._watch_lock = threading.Lock()
        self.connected = threading.Event()

    def watch(self, session_id: str) -> None:
        with self._watch_lock:
            self._watch.add(session_id)

    def stop(self) -> None:
        self._stop.set()

    def run(self):
        backoff = 1.0
        while not self._stop.is_set():
            try:
                self._consume()
                backoff = 1.0
            except Exception as e:  # noqa: BLE001 - reconnect on any error
                if self._stop.is_set():
                    break
                self.log(f"[watcher] SSE error: {e}; reconnect in {backoff:.0f}s")
                self.connected.clear()
                self._stop.wait(backoff)
                backoff = min(backoff * 2, 30)
        self.connected.clear()

    def _consume(self):
        url = self.client.base_url + "/global/event"
        req = urllib.request.Request(url)
        req.add_header("Accept", "text/event-stream")
        if self.client.username:
            import base64
            token = base64.b64encode(
                f"{self.client.username}:{self.client.password}".encode()).decode()
            req.add_header("Authorization", f"Basic {token}")
        last_reconcile = 0.0
        with urllib.request.urlopen(req, timeout=self.read_timeout) as resp:
            self.connected.set()
            while not self._stop.is_set():
                # whole lines: decoding single bytes breaks non-ASCII text
                raw = resp.readline()
                if not raw:
                    raise OCError("SSE stream closed by server")
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                if line.startswith("data:"):
                    self._handle_event(line[5:].strip())
                now = time.time()
                if now - last_reconcile >= self.reconcile_seconds:
                    last_reconcile = now
                    self._reconcile()

    def _handle_event(self, raw: str) -> None:
        if not raw:
            return
        try:
            ev = json.loads(raw)
        except json.JSONDecodeError:
            return
        # /global/event wraps the event: {directory, project, payload}
        if isinstance(ev.get("payload"), dict):
            ev = ev["payload"]
        etype = ev.get("type", "")
        props = ev.get("properties", {}) or {}
        sid = props.get("sessionID")
        if etype in ("permission.asked", "permission.updated") and sid:
            self.states.add_permission(sid, _titled(props))
        elif etype == "permission.replied" and sid:
            self.states.remove_permission(
                sid, props.get("requestID") or props.get("permissionID", ""))
        elif etype == "session.status" and sid:
            st = props.get("status", {}) or {}
            self.states.set_status(sid, st.get("type"))
        elif etype == "session.idle" and sid:
            self.states.set_status(sid, "idle")
        elif etype == "session.error" and sid:
            err = props.get("error")
            self.states.set_error(sid, json.dumps(err, default=str)[:500] if err else "session error")

    def _reconcile(self):
        with self._watch_lock:
            ids = list(self._watch)
        try:
            pending = self.client.list_permissions() if ids else None
        except (OCError, ValueError, OSError):
            pending = None  # endpoint unavailable: rely on events
        for sid in ids:
            if pending is not None:
                self.states.sync_permissions(
                    sid, [_titled(p) for p in pending if p.get("sessionID") == sid])
            try:
                st = self.client.session_status(sid)
            except OCError:
                continue
            if st is not None:
                cur = self.states.get(sid)
                if cur.get("status") != st:
                    self.states.set_status(sid, st)