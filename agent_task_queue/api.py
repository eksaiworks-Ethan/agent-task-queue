"""Task intake HTTP API (for remote clients).

Endpoints (JSON, Bearer-token auth on everything except /health):

  GET  /health                       -> {"ok": true}
  POST /tasks                        {"prompt", "title"?, "expect_file"?}
                                     -> 201 {"id", "status", "queue": {...}}
  GET  /tasks[?all=1]                -> {"tasks": [...]}
  GET  /tasks/<id>                   -> task
  POST /tasks/<id>/cancel            -> task
  POST /tasks/<id>/approve           {"always": false}  -> task   (permission reply)
  POST /tasks/<id>/reject            -> task

Auth: header `Authorization: Bearer <token>`. The token comes from the
TASK_API_TOKEN environment variable (.env) or, if unset, is generated once into
data/api_token (0600). It is never accepted in the URL and never logged.

The server binds to api.bind_host (default 127.0.0.1). Expose it beyond the
machine only through an authenticated, encrypted path (e.g. Tailscale Serve).
"""

import hmac
import json
import os
import secrets
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Callable, Optional

from .store import Store, Task


def load_api_token(data_dir: Path) -> str:
    tok = os.environ.get("TASK_API_TOKEN", "").strip()
    if tok:
        return tok
    p = data_dir / "api_token"
    if p.exists():
        return p.read_text().strip()
    tok = secrets.token_urlsafe(32)
    p.write_text(tok)
    try:
        p.chmod(0o600)
    except OSError:
        pass
    return tok


def task_to_dict(t: Task) -> dict:
    return {
        "id": t.id, "title": t.title, "status": t.status, "role": t.role,
        "phase": t.phase, "session_id": t.session_id, "error": t.error,
        "permission_title": t.permission_title,
        "waiting_approval": t.status == "WAITING_APPROVAL",
        "expect_file": t.expect_file,
        "created_at": t.created_at, "started_at": t.started_at,
        "finished_at": t.finished_at,
    }


class TaskAPIServer:
    def __init__(self, store: Store, token: str, host: str, port: int,
                 get_client: Callable[[], object], max_prompt_chars: int = 20000,
                 log=print):
        self.store = store
        self.token = token
        self.host = host
        self.port = port
        self.get_client = get_client
        self.max_prompt_chars = max_prompt_chars
        self.log = log
        self._http: Optional[ThreadingHTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    def start(self):
        api = self

        class Handler(BaseHTTPRequestHandler):
            server_version = "queue-api"

            def _send(self, code: int, obj: dict):
                body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _authed(self) -> bool:
                h = self.headers.get("Authorization", "")
                if not h.startswith("Bearer "):
                    return False
                return hmac.compare_digest(h[7:].strip().encode(), api.token.encode())

            def _json_body(self) -> Optional[dict]:
                try:
                    n = int(self.headers.get("Content-Length", "0"))
                except ValueError:
                    return None
                if n <= 0:
                    return {}
                if n > api.max_prompt_chars * 4 + 4096:
                    return None
                try:
                    d = json.loads(self.rfile.read(n).decode("utf-8"))
                except (ValueError, UnicodeDecodeError):
                    return None
                return d if isinstance(d, dict) else None

            def _route(self, method: str):
                u = urllib.parse.urlparse(self.path)
                parts = [p for p in u.path.split("/") if p]
                qs = urllib.parse.parse_qs(u.query)
                if method == "GET" and parts == ["health"]:
                    return self._send(200, {"ok": True})
                if not self._authed():
                    return self._send(401, {"error": "unauthorized"})
                try:
                    return self._dispatch(method, parts, qs)
                except Exception as e:  # noqa: BLE001
                    api.log(f"[api] error: {type(e).__name__}: {e}")
                    return self._send(500, {"error": "internal error"})

            def _dispatch(self, method, parts, qs):
                st = api.store
                if parts == ["tasks"] and method == "POST":
                    d = self._json_body()
                    if d is None:
                        return self._send(400, {"error": "invalid JSON body"})
                    prompt = d.get("prompt")
                    if not isinstance(prompt, str) or not prompt.strip():
                        return self._send(400, {"error": "prompt (non-empty string) required"})
                    if len(prompt) > api.max_prompt_chars:
                        return self._send(413, {"error": f"prompt exceeds {api.max_prompt_chars} chars"})
                    title = d.get("title")
                    if not isinstance(title, str) or not title.strip():
                        title = prompt[:60] + ("..." if len(prompt) > 60 else "")
                    ef = d.get("expect_file")
                    if ef is not None and not isinstance(ef, str):
                        return self._send(400, {"error": "expect_file must be a string"})
                    t = st.add_task(title[:200], prompt, expect_file=ef or None,
                                    force_ask=False)
                    api.log(f"[api] task #{t.id} added ({t.status}) title={t.title[:40]!r}")
                    out = task_to_dict(t)
                    out["queue"] = st.queue_stats()
                    return self._send(201, out)
                if parts == ["tasks"] and method == "GET":
                    allv = qs.get("all", ["0"])[0] in ("1", "true")
                    return self._send(200, {"tasks": [task_to_dict(t)
                                                      for t in st.all_tasks(include_terminal=allv)]})
                if len(parts) >= 2 and parts[0] == "tasks" and parts[1].isdigit():
                    tid = int(parts[1])
                    t = st.get(tid)
                    if t is None:
                        return self._send(404, {"error": "task not found"})
                    if len(parts) == 2 and method == "GET":
                        return self._send(200, task_to_dict(t))
                    if len(parts) == 3 and method == "POST":
                        act = parts[2]
                        if act == "cancel":
                            t2 = st.cancel(tid)
                            return self._send(200, task_to_dict(t2 or t))
                        if act in ("approve", "reject"):
                            if not t.permission_id:
                                return self._send(409, {"error": "no pending permission"})
                            d = self._json_body() or {}
                            resp = "reject" if act == "reject" else (
                                "always" if d.get("always") else "once")
                            api.get_client().respond_permission(
                                t.session_id, t.permission_id, resp)
                            api.log(f"[api] task #{tid} permission replied '{resp}'")
                            return self._send(200, task_to_dict(st.get(tid) or t))
                return self._send(404, {"error": "not found"})

            def do_GET(self):  # noqa: N802
                self._route("GET")

            def do_POST(self):  # noqa: N802
                self._route("POST")

            def log_message(self, fmt, *args):  # never log request lines
                pass

        self._http = ThreadingHTTPServer((self.host, self.port), Handler)
        self._thread = threading.Thread(target=self._http.serve_forever,
                                        daemon=True, name="queue-task-api")
        self._thread.start()
        self.log(f"[api] task intake listening on {self.host}:{self.port}")

    def stop(self):
        if self._http:
            self._http.shutdown()
            self._http.server_close()
