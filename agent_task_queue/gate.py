"""Inference-slot gate.

The single-slot local LLM server may only serve ONE opencode session at a
time. The gate decides, for any given session, whether it may issue LLM
inference right now:

  * PRIMARY session (or a bound TUI session)  -> always allowed
  * BACKGROUND session                        -> allowed only while the
    primary is NOT actively runnable, i.e. only while:
      - the primary task is WAITING_APPROVAL, or
      - there is no primary task and no bound TUI session, or
      - the bound TUI session is itself waiting for approval
        (or idle, when scheduler.allow_bg_when_tui_idle is on)
    and the session is the oldest RUNNING_BG task (one BG at a time).

The gate is exposed over a tiny HTTP API so the opencode plugin
(plugins/task-queue-gate.js) can ask before EVERY LLM call ("chat.params" hook),
which yields sub-turn preemption: when the primary resumes, a background
session stops issuing inference at its next LLM-call boundary.
"""

import json
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional

from .store import Store


class GatePolicy:
    def __init__(self, store: Store, states, settings: dict):
        self.store = store
        self.states = states
        self.settings = settings

    # ---------------------------------------------------------------- logic
    def bg_allowed(self) -> tuple[bool, str]:
        """May ANY background session infer right now?"""
        sched = self.settings.get("scheduler", {})
        primary = self.store.active_primary()
        if primary is not None:
            if primary.status == "WAITING_APPROVAL":
                return True, "primary-waiting-approval"
            return False, "primary-active"
        bound = self.store.bound_session()
        if bound:
            st = self.states.get(bound)
            if st.get("pending"):
                return True, "bound-tui-waiting-approval"
            status = st.get("status")
            if status == "busy":
                return False, "bound-tui-busy"
            if status == "idle" and sched.get("allow_bg_when_tui_idle"):
                return True, "bound-tui-idle-allowed"
            return False, "bound-tui-idle-blocked"
        return True, "no-primary"

    def evaluate(self, session_id: Optional[str]) -> tuple[bool, str]:
        """Return (allow, reason) for one session."""
        if not session_id:
            return False, "no-session"
        primary = self.store.active_primary()
        if primary and primary.session_id == session_id:
            return True, "is-primary"
        bound = self.store.bound_session()
        if bound and bound == session_id:
            return True, "is-bound-tui"
        task = self._task_for_session(session_id)
        if task is None:
            # Unknown session (e.g. user TUI not bound): do not gate it.
            return True, "ungated-session"
        if task.role == "PRIMARY":
            return True, "is-primary"
        ok, reason = self.bg_allowed()
        if not ok:
            return False, reason
        runner = self.store.runnable_bg()
        if runner is None:
            # No BG task is actively running; nothing to arbitrate.
            return True, reason
        if runner.session_id != session_id:
            return False, "not-oldest-runnable-bg"
        return True, "bg-slot"

    def _task_for_session(self, session_id: str):
        for t in self.store.all_tasks(include_terminal=True):
            if t.session_id == session_id:
                return t
        return None

    def policy_for(self, session_id: str) -> dict:
        task = self._task_for_session(session_id)
        allow, reason = self.evaluate(session_id)
        gate_cfg = self.settings.get("gate", {})
        return {
            "gated": task is not None,
            "allow": bool(allow),
            "reason": reason,
            "force_ask": bool(task.force_ask) if task else False,
            "poll_ms": gate_cfg.get("plugin_poll_ms", 300),
            "timeout_s": gate_cfg.get("plugin_timeout_seconds", 1800),
        }


class GateHTTPServer:
    """Tiny localhost HTTP endpoint queried by the opencode plugin."""

    def __init__(self, policy: GatePolicy, port: int, token: str, log=print,
                 host: str = "127.0.0.1"):
        self.policy = policy
        self.host = host
        self.port = port
        self.token = token
        self.log = log
        self._http: Optional[ThreadingHTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    def start(self):
        gate = self

        class Handler(BaseHTTPRequestHandler):
            def _send(self, code: int, obj: dict):
                body = json.dumps(obj).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):  # noqa: N802
                parsed = urllib.parse.urlparse(self.path)
                qs = urllib.parse.parse_qs(parsed.query)
                if parsed.path == "/health":
                    return self._send(200, {"ok": True})
                if parsed.path != "/policy":
                    return self._send(404, {"error": "not found"})
                if qs.get("token", [""])[0] != gate.token:
                    return self._send(403, {"error": "bad token"})
                sid = qs.get("sessionID", [""])[0]
                try:
                    return self._send(200, gate.policy.policy_for(sid))
                except Exception as e:  # noqa: BLE001
                    gate.log(f"[gate] policy error: {e}")
                    return self._send(500, {"error": str(e)})

            def log_message(self, fmt, *args):  # silence default logging
                pass

        self._http = ThreadingHTTPServer((self.host, self.port), Handler)
        self._thread = threading.Thread(target=self._http.serve_forever,
                                        daemon=True, name="task-queue-gate-http")
        self._thread.start()
        self.log(f"[gate] HTTP listening on {self.host}:{self.port}")

    def stop(self):
        if self._http:
            self._http.shutdown()
            self._http.server_close()