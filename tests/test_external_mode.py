"""Tests for server.mode=external (attach to an already-running opencode server).

A local fake HTTP server stands in for `opencode web` (Basic auth + /global/health).
Verifies: attach works, no process is spawned, the password is never written to
disk, missing credentials / wrong password / missing base_url fail clearly.

Run:  python3 tests/test_external_mode.py
"""

import base64
import json
import os
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from agent_task_queue.config import DEFAULT_SETTINGS, _deep_merge  # noqa: E402
from agent_task_queue.server_mgr import ServerManager  # noqa: E402

USER, PW = "opencode", "test-pass-not-a-real-secret"


class FakeOC(BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802
        want = "Basic " + base64.b64encode(f"{USER}:{PW}".encode()).decode()
        if self.headers.get("Authorization") != want:
            self.send_response(401)
            self.end_headers()
            return
        body = json.dumps({"healthy": True, "version": "1.18.23"}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


class ExternalModeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.httpd = ThreadingHTTPServer(("127.0.0.1", 0), FakeOC)
        cls.port = cls.httpd.server_address[1]
        threading.Thread(target=cls.httpd.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()

    def _mgr(self, tmp, **server):
        s = _deep_merge(DEFAULT_SETTINGS, {"server": {
            "mode": "external", "base_url": f"http://127.0.0.1:{self.port}",
            "ready_timeout_seconds": 2, **server}})
        return ServerManager(s, Path(tmp), log=lambda *_: None)

    def test_attach_ok_no_spawn_no_password_on_disk(self):
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.dict(os.environ, {"OPENCODE_SERVER_USERNAME": USER,
                                             "OPENCODE_SERVER_PASSWORD": PW}), \
                mock.patch("subprocess.Popen") as popen:
            m = self._mgr(tmp)
            info = m.ensure_running()
            self.assertTrue(info["external"])
            self.assertEqual(info["base_url"], f"http://127.0.0.1:{self.port}")
            popen.assert_not_called()
            for f in Path(tmp).iterdir():
                self.assertNotIn(PW, f.read_text())
            self.assertFalse(m.stop())  # external: never stops the server

    def test_wrong_password_fails(self):
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.dict(os.environ, {"OPENCODE_SERVER_USERNAME": USER,
                                             "OPENCODE_SERVER_PASSWORD": "wrong"}):
            with self.assertRaises(RuntimeError):
                self._mgr(tmp, ready_timeout_seconds=1).ensure_running()

    def test_missing_credentials_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = {k: v for k, v in os.environ.items()
                   if not k.startswith("OPENCODE_SERVER_")}
            with mock.patch.dict(os.environ, env, clear=True):
                with self.assertRaisesRegex(RuntimeError, "OPENCODE_SERVER_PASSWORD"):
                    self._mgr(tmp).ensure_running()

    def test_missing_base_url_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(RuntimeError, "base_url"):
                self._mgr(tmp, base_url="").ensure_running()


if __name__ == "__main__":
    unittest.main(verbosity=2)
