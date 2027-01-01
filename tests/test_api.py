"""Tests for the task intake HTTP API (agent_task_queue/api.py). No LLM / opencode needed.

Run:  python3 tests/test_api.py
"""

import json
import socket
import sys
import tempfile
import unittest
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from agent_task_queue.api import TaskAPIServer, load_api_token  # noqa: E402
from agent_task_queue.store import Store  # noqa: E402

TOKEN = "unit-test-token-not-real"


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class FakeClient:
    def __init__(self):
        self.calls = []

    def respond_permission(self, sid, pid, resp):
        self.calls.append((sid, pid, resp))


class APITest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.tmp.name) / "t.db")
        self.client = FakeClient()
        self.port = free_port()
        self.api = TaskAPIServer(self.store, TOKEN, "127.0.0.1", self.port,
                                 get_client=lambda: self.client,
                                 max_prompt_chars=100, log=lambda *_: None)
        self.api.start()

    def tearDown(self):
        self.api.stop()
        self.store.close()
        self.tmp.cleanup()

    def req(self, method, path, body=None, token=TOKEN, raw=None):
        url = f"http://127.0.0.1:{self.port}{path}"
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        r = urllib.request.Request(url, data=data, method=method)
        if data is not None:
            r.add_header("Content-Type", "application/json")
        if token:
            r.add_header("Authorization", f"Bearer {token}")
        try:
            with urllib.request.urlopen(r, timeout=5) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or b"{}")

    def test_health_needs_no_auth(self):
        self.assertEqual(self.req("GET", "/health", token=None)[0], 200)

    def test_auth_required(self):
        self.assertEqual(self.req("GET", "/tasks", token=None)[0], 401)
        self.assertEqual(self.req("GET", "/tasks", token="wrong")[0], 401)
        self.assertEqual(self.req("POST", "/tasks", {"prompt": "x"}, token="wrong")[0], 401)
        self.assertEqual(len(self.store.all_tasks()), 0)

    def test_add_primary_then_queued_fifo(self):
        c1, t1 = self.req("POST", "/tasks", {"prompt": "first", "title": "A"})
        c2, t2 = self.req("POST", "/tasks", {"prompt": "second"})
        self.assertEqual((c1, t1["status"]), (201, "PRIMARY"))
        self.assertEqual((c2, t2["status"]), (201, "QUEUED"))
        self.assertEqual(t2["title"], "second")
        c, lst = self.req("GET", "/tasks")
        self.assertEqual([t["id"] for t in lst["tasks"]], [t1["id"], t2["id"]])
        c, one = self.req("GET", f"/tasks/{t2['id']}")
        self.assertEqual(one["status"], "QUEUED")

    def test_validation(self):
        self.assertEqual(self.req("POST", "/tasks", {"prompt": ""})[0], 400)
        self.assertEqual(self.req("POST", "/tasks", {"title": "x"})[0], 400)
        self.assertEqual(self.req("POST", "/tasks", raw=b"not json")[0], 400)
        self.assertEqual(self.req("POST", "/tasks", {"prompt": "x" * 101})[0], 413)
        self.assertEqual(self.req("GET", "/tasks/999")[0], 404)
        self.assertEqual(len(self.store.all_tasks()), 0)

    def test_cancel(self):
        _, t = self.req("POST", "/tasks", {"prompt": "p"})
        c, out = self.req("POST", f"/tasks/{t['id']}/cancel")
        self.assertEqual((c, out["status"]), (200, "CANCELLED"))

    def test_approve_reject(self):
        _, t = self.req("POST", "/tasks", {"prompt": "p"})
        self.assertEqual(self.req("POST", f"/tasks/{t['id']}/approve")[0], 409)
        self.store._exec("UPDATE tasks SET session_id='s1', permission_id='perm1', "
                         "status='WAITING_APPROVAL' WHERE id=?", (t["id"],))
        self.assertEqual(self.req("POST", f"/tasks/{t['id']}/approve")[0], 200)
        self.assertEqual(self.req("POST", f"/tasks/{t['id']}/approve", {"always": True})[0], 200)
        self.assertEqual(self.req("POST", f"/tasks/{t['id']}/reject")[0], 200)
        self.assertEqual([c[2] for c in self.client.calls], ["once", "always", "reject"])

    def test_token_generated_and_env_override(self):
        d = Path(self.tmp.name)
        import os
        os.environ.pop("TASK_API_TOKEN", None)
        t1 = load_api_token(d)
        self.assertGreaterEqual(len(t1), 32)
        self.assertEqual(load_api_token(d), t1)
        os.environ["TASK_API_TOKEN"] = "from-env"
        try:
            self.assertEqual(load_api_token(d), "from-env")
        finally:
            os.environ.pop("TASK_API_TOKEN")


if __name__ == "__main__":
    unittest.main(verbosity=2)
