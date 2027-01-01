"""Mock GAS Web App and mock Agent Task Queue task API servers for bridge tests."""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class _GasHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        n = int(self.headers.get("Content-Length", "0"))
        try:
            payload = json.loads(self.rfile.read(n) or b"{}")
        except ValueError:
            payload = {}
        srv = self.server
        srv.calls.append(payload)
        action = payload.get("action")
        if action == "fetch_next":
            task = srv.queue.pop(0) if srv.queue else None
            result = {"success": True, "task": task}
        elif action in ("complete", "fail"):
            result = srv.take_reject(action)
        else:
            result = {"success": False, "error": f"unknown action {action!r}"}
        body = json.dumps(result, ensure_ascii=False).encode("utf-8")
        srv.last_result = body
        if srv.redirect:
            self.send_response(302)
            self.send_header("Location", "/done")
            self.send_header("Content-Length", "0")
            self.end_headers()
        else:
            self._send_json(200, body)

    def do_GET(self):
        if self.path == "/done":
            self._send_json(200, self.server.last_result)
        else:
            self._send_json(404, b'{"error": "not found"}')

    def _send_json(self, code, body):
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class MockGas(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), _GasHandler)
        self.queue = []
        self.calls = []
        self.redirect = True
        self.rejects = []
        self.last_result = b"{}"
        self._thread = threading.Thread(target=self.serve_forever, daemon=True)

    def reject(self, action: str, error: str, times: int = 1):
        """Make the next `times` complete/fail calls return success=false."""
        self.rejects.append({"action": action, "error": error, "times": times})

    def take_reject(self, action: str):
        for r in self.rejects:
            if r["times"] > 0 and r["action"] in (action, "*"):
                r["times"] -= 1
                return {"success": False, "error": r["error"]}
        return {"success": True}

    def start(self):
        self._thread.start()

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server_address[1]}/exec"

    def actions(self):
        return [c.get("action") for c in self.calls]

    def find(self, action):
        return [c for c in self.calls if c.get("action") == action]


class _QueueHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _send(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authed(self):
        return self.headers.get("Authorization", "") == "Bearer " + self.server.token

    def do_GET(self):
        path = self.path.split("?")[0]
        if path == "/health":
            return self._send(200, {"ok": True})
        if not self._authed():
            return self._send(401, {"error": "unauthorized"})
        srv = self.server
        if path == "/tasks":
            return self._send(200, {"tasks": [dict(t) for t in srv.tasks.values()]})
        parts = [p for p in path.split("/") if p]
        if len(parts) == 2 and parts[0] == "tasks" and parts[1].isdigit():
            t = srv.tasks.get(int(parts[1]))
            if t is None:
                return self._send(404, {"error": "task not found"})
            return self._send(200, dict(t))
        return self._send(404, {"error": "not found"})

    def do_POST(self):
        if not self._authed():
            return self._send(401, {"error": "unauthorized"})
        n = int(self.headers.get("Content-Length", "0"))
        try:
            d = json.loads(self.rfile.read(n) or b"{}")
        except ValueError:
            return self._send(400, {"error": "invalid JSON"})
        srv = self.server
        prompt = d.get("prompt")
        if not isinstance(prompt, str) or not prompt.strip():
            return self._send(400, {"error": "prompt required"})
        tid = srv.next_id
        srv.next_id += 1
        t = {
            "id": tid, "title": d.get("title", ""), "status": srv.initial_status,
            "error": None, "expect_file": d.get("expect_file"),
            "role": "PRIMARY", "phase": "RUNNING",
            "created_at": 0.0, "started_at": None, "finished_at": None,
        }
        srv.tasks[tid] = t
        srv.prompts[tid] = prompt
        if srv.on_add is not None:
            srv.on_add(tid, t)
        return self._send(201, dict(t))


class MockQueue(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, token="test-queue-token"):
        super().__init__(("127.0.0.1", 0), _QueueHandler)
        self.token = token
        self.tasks = {}
        self.prompts = {}
        self.next_id = 1
        self.initial_status = "QUEUED"
        # Optional callable(tid, task) invoked right after a task is created,
        # to simulate work that finishes before the bridge polls again.
        self.on_add = None
        self._thread = threading.Thread(target=self.serve_forever, daemon=True)

    def start(self):
        self._thread.start()

    @property
    def base_url(self):
        return f"http://127.0.0.1:{self.server_address[1]}"

    def set_status(self, tid, status, error=None):
        self.tasks[tid]["status"] = status
        if error is not None:
            self.tasks[tid]["error"] = error
