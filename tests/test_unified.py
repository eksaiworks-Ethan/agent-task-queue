"""Tests for the merged daemon: in-process intake and permission detection."""
import io
import json
import os
import sys
import tempfile
import time
import unittest
from unittest import mock
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))

from mocks import MockGas  # noqa: E402


class LocalSettingsTest(unittest.TestCase):
    def test_local_file_overrides_settings(self):
        import bridge
        from agent_task_queue.config import load_settings
        with tempfile.TemporaryDirectory() as d:
            base = Path(d) / "settings.json"
            base.write_text(json.dumps({"task": {"agent": "a", "path_map": {}}}))
            (Path(d) / "settings.local.json").write_text(
                json.dumps({"task": {"path_map": {"/w": "/x"}}}))
            # load_settings() would put the real .env into os.environ and point
            # later tests at the real GAS, so keep it from reading .env.
            with mock.patch("agent_task_queue.config.load_env"):
                loaded = (load_settings(base), bridge.load_settings(base))
            for s in loaded:
                self.assertEqual(s["task"]["agent"], "a")
                self.assertEqual(s["task"]["path_map"], {"/w": "/x"})
import bridge  # noqa: E402
from agent_task_queue.intake import Intake, LocalQueue  # noqa: E402
from agent_task_queue.oc_client import EventWatcher, OCError, SessionStates  # noqa: E402
from agent_task_queue.store import Store  # noqa: E402


class FakeClient:
    def __init__(self, pending=()):
        self.pending = list(pending)

    def session_status(self, sid):
        return None

    def list_permissions(self):
        return self.pending


def wrapped(etype, **props):
    return json.dumps({"directory": "/workspace",
                       "payload": {"type": etype, "properties": props}})


class Permission(unittest.TestCase):
    def test_wrapped_asked_and_replied(self):
        states = SessionStates()
        w = EventWatcher(FakeClient(), states, log=lambda m: None)
        w._handle_event(wrapped("permission.asked", id="per_1", sessionID="s",
                                permission="bash", patterns=["echo x"]))
        self.assertEqual(states.pending("s")["per_1"]["title"], "bash: echo x")
        w._handle_event(wrapped("permission.replied", sessionID="s", requestID="per_1"))
        self.assertEqual(states.pending("s"), {})

    def test_reconcile_recovers_missed_request(self):
        states = SessionStates()
        client = FakeClient([{"id": "per_2", "sessionID": "s", "permission": "bash"}])
        w = EventWatcher(client, states, log=lambda m: None)
        w.watch("s")
        w._reconcile()
        self.assertIn("per_2", states.pending("s"))
        client.pending = []
        w._reconcile()
        self.assertEqual(states.pending("s"), {})

    def test_read_timeout_exceeds_heartbeat(self):
        w = EventWatcher(FakeClient(), SessionStates())
        self.assertGreater(w.read_timeout, 10)


class Encoding(unittest.TestCase):
    def test_japanese_text_in_event_stream(self):
        body = ("data: " + json.dumps({"payload": {"type": "permission.asked",
                "properties": {"id": "p", "sessionID": "s", "permission": "bash",
                               "patterns": ["echo 承認テスト"]}}},
                ensure_ascii=False) + "\n\n").encode("utf-8")
        states = SessionStates()
        client = FakeClient()
        client.base_url, client.username = "http://x", None
        w = EventWatcher(client, states, log=lambda m: None)
        with mock.patch("urllib.request.urlopen",
                        return_value=io.BytesIO(body)):
            with self.assertRaises(OCError):
                w._consume()
        self.assertEqual(states.pending("s")["p"]["title"], "bash: echo 承認テスト")


class Merged(unittest.TestCase):
    def test_gas_task_goes_into_queue_and_is_reported(self):
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            gas = MockGas()
            gas.start()
            store = Store(tmp / "queue.db")
            (tmp / "settings.json").write_text(json.dumps({
                "bridge": {"enabled": True, "poll_seconds": 0.1,
                           "fetch_interval_seconds": 0},
                "agent": {"task_root": "gas_tasks",
                          "workspace_local_dir": str(tmp / "ws")}}))
            (tmp / ".env").write_text(f"GAS_WEBAPP_URL={gas.url}\nGAS_API_TOKEN=t\n")
            gas.queue.append({"id": "g1", "serial_no": "1", "title": "x"})
            # real environment variables win over .env: point them at the mock
            env = mock.patch.dict(os.environ, {"GAS_WEBAPP_URL": gas.url,
                                               "GAS_API_TOKEN": "t"})
            env.start()
            self.addCleanup(env.stop)
            intake = Intake(store, tmp / "settings.json", tmp / ".env", tmp / "data",
                            log=lambda m: None)
            intake.start()
            try:
                def wait(cond):
                    end = time.time() + 15
                    while not cond():
                        self.assertLess(time.time(), end, "timeout")
                        time.sleep(0.05)
                wait(lambda: store.all_tasks())
                t = store.all_tasks()[0]
                self.assertEqual(t.status, "PRIMARY")
                self.assertIn("[gas:g1]", t.title)
                (tmp / "ws" / "gas_tasks" / "1_x" / "summary.md").write_text("# DONE\n")
                store.set_status(t.id, "COMPLETED")
                wait(lambda: gas.find("complete"))
            finally:
                intake.stop()
                gas.shutdown()
                store.close()




class PlanB(unittest.TestCase):
    """Fetch the next GAS task while every tracked task waits for approval."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        tmp = Path(self.dir.name)
        self.gas = MockGas()
        self.gas.start()
        self.queue = Store(tmp / "queue.db")
        self.records = bridge.Store(tmp / "bridge.db")
        self.tmp = tmp
        self.bridge = bridge.Bridge(
            bridge.deep_merge(bridge.DEFAULT_SETTINGS, {
                "bridge": {"fetch_interval_seconds": 0},
                "agent": {"task_root": "gas_tasks",
                          "workspace_local_dir": str(tmp / "ws")}}),
            bridge.GasClient(self.gas.url, "t"),
            LocalQueue(self.queue, log=lambda m: None), self.records, tmp / "data")
        for i in (1, 2, 3, 4):
            self.gas.queue.append({"id": f"g{i}", "serial_no": str(i), "title": "x"})

    def tearDown(self):
        self.gas.shutdown()
        self.records.close()
        self.queue.close()
        self.dir.cleanup()

    def tick(self):
        self.bridge.tick(force_fetch=True)
        return len(self.queue.all_tasks(include_terminal=True))

    def wait_approval(self, tid):
        self.queue.set_status(tid, "WAITING_APPROVAL")

    def test_fetches_next_only_while_all_wait_up_to_limit(self):
        self.assertEqual(self.tick(), 1)
        self.assertEqual(self.tick(), 1)          # running: no fetch
        first = self.queue.all_tasks()[0].id
        self.wait_approval(first)
        self.assertEqual(self.tick(), 2)          # waiting: fetch the next
        self.assertEqual(self.tick(), 2)          # it is queued / running
        second = self.queue.all_tasks()[1].id
        self.wait_approval(second)
        self.assertEqual(self.tick(), 2)          # max_waiting = 2 reached

    def test_max_waiting_zero_keeps_old_behaviour(self):
        self.bridge.max_waiting = 0
        self.tick()
        self.wait_approval(self.queue.all_tasks()[0].id)
        self.assertEqual(self.tick(), 1)

    def test_api_task_goes_before_gas(self):
        self.tick()
        self.wait_approval(self.queue.all_tasks()[0].id)
        self.queue.add_task("api", "p", force_ask=False)
        self.assertEqual(self.tick(), 2)

    def test_open_task_fetched_again_is_not_duplicated(self):
        self.tick()
        self.wait_approval(self.queue.all_tasks()[0].id)
        self.gas.queue.insert(0, {"id": "g1", "serial_no": "1", "title": "x"})
        self.assertEqual(self.tick(), 1)


if __name__ == "__main__":
    unittest.main()
