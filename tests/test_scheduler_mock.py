"""Deterministic mock tests for the Agent Task Queue scheduler.

These tests exercise the REAL Store / Scheduler / RunnerManager / GatePolicy
code against a MockOC (fake opencode API) and a scripted SessionStates dict,
so the three required behaviors are verified without any LLM inference:

  1. while the PRIMARY waits for approval, the first background task advances
  2. when the approval is resolved, control returns to the PRIMARY and the
     background task is gated off (pauses at its next boundary)
  3. when the PRIMARY completes, the background task is promoted to PRIMARY
     (FIFO), and the next QUEUED task follows

Run:  python3 tests/test_scheduler_mock.py
"""

import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from agent_task_queue.config import DEFAULT_SETTINGS, _deep_merge  # noqa: E402
from agent_task_queue.gate import GatePolicy  # noqa: E402
from agent_task_queue.oc_client import SessionStates  # noqa: E402
from agent_task_queue.runner import RunnerManager  # noqa: E402
from agent_task_queue.scheduler import Scheduler  # noqa: E402
from agent_task_queue.store import Store  # noqa: E402


def quiet(*_a, **_k):
    pass


class MockOC:
    """Fake opencode API client recording prompts/aborts."""

    def __init__(self, states: SessionStates):
        self.states = states
        self.prompts: list[tuple[str, str]] = []
        self.aborted: list[str] = []
        self.sessions: dict[str, str] = {}
        self._n = 0

    def create_session(self, title: str = "") -> str:
        self._n += 1
        sid = f"ses_mock_{self._n}"
        self.sessions[sid] = title
        self.states.set_status(sid, "idle")
        return sid

    def send_prompt(self, sid, text, model=None, agent=None):
        self.states.set_status(sid, "busy")
        self.prompts.append((sid, text))

    def session_status(self, sid):
        return self.states.status(sid)

    def abort(self, sid):
        self.aborted.append(sid)
        self.states.set_status(sid, "idle")

    def respond_permission(self, sid, pid, response="once"):
        pass

    def prompts_for(self, sid):
        return [t for s, t in self.prompts if s == sid]


class NullNotifier:
    def __init__(self):
        self.messages: list[tuple] = []

    def notify(self, title, message, level="info"):
        self.messages.append((title, message, level))


class Harness:
    def __init__(self, tmp: Path, **overrides):
        settings = _deep_merge(DEFAULT_SETTINGS, overrides)
        settings["task"]["poll_seconds"] = 0.02
        settings["scheduler"]["tick_seconds"] = 0.02
        self.settings = settings
        self.store = Store(tmp / "queue.db")
        self.states = SessionStates()
        self.oc = MockOC(self.states)
        self.gate = GatePolicy(self.store, self.states, settings)
        self.notifier = NullNotifier()
        self.runners = RunnerManager(self.store, self.oc, self.states, self.gate,
                                     self.notifier, settings, watcher=None,
                                     log=quiet)
        self.scheduler = Scheduler(self.store, self.gate, self.runners,
                                   settings, log=quiet)

    def tick(self):
        self.scheduler.tick()

    def wait_until(self, cond, timeout=5.0, msg="condition"):
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.tick()
            if cond():
                return True
            time.sleep(0.01)
        raise AssertionError(f"timeout waiting for {msg}")

    def add(self, title, prompt=None, **kw):
        return self.store.add_task(title, prompt or f"do {title}", **kw)


class TestSchedulerMock(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.h = Harness(Path(self._tmp.name))

    def tearDown(self):
        self.h.runners.stop_all()
        self.h.store.close()
        self._tmp.cleanup()

    # ------------------------------------------------------------ basics
    def test_01_add_assigns_primary_then_fifo(self):
        h = self.h
        p = h.add("P")
        b1 = h.add("B1")
        b2 = h.add("B2")
        self.assertEqual(p.status, "PRIMARY")
        self.assertEqual(p.role, "PRIMARY")
        self.assertEqual(b1.status, "QUEUED")
        self.assertEqual(b2.status, "QUEUED")
        self.assertEqual(b1.id < b2.id, True)

    def test_02_primary_approval_starts_first_bg(self):
        """REQUIRED BEHAVIOR 1: while PRIMARY waits for approval, BG#1 runs."""
        h = self.h
        p, b1, b2 = h.add("P"), h.add("B1"), h.add("B2")
        h.tick()
        h.wait_until(lambda: len(h.oc.prompts) == 1, msg="primary prompt sent")
        self.assertEqual(h.store.get(p.id).status, "PRIMARY")
        # BG must NOT run while primary is actively running
        self.assertEqual(h.store.get(b1.id).status, "QUEUED")
        self.assertEqual(h.oc.prompts_for(h.store.get(b1.id).session_id or ""), [])

        # primary hits a tool permission -> WAITING_APPROVAL
        psid = h.store.get(p.id).session_id
        h.states.add_permission(psid, {"id": "perm_p", "title": "bash: rm -rf x"})
        h.wait_until(lambda: h.store.get(p.id).status == "WAITING_APPROVAL",
                     msg="primary WAITING_APPROVAL")
        # notify happened
        self.assertTrue(any("Approval required" in m[0] for m in h.notifier.messages))

        h.tick()
        h.wait_until(lambda: h.store.get(b1.id).status == "RUNNING_BG",
                     msg="B1 RUNNING_BG")
        h.wait_until(lambda: len(h.oc.prompts) == 2, msg="B1 prompt sent")
        # B1 is the one inferencing; B2 still queued
        self.assertEqual(h.store.get(b2.id).status, "QUEUED")
        self.assertEqual(len(h.oc.prompts), 2)
        # gate: B1 allowed, its session is the runnable one
        b1sid = h.store.get(b1.id).session_id
        self.assertEqual(h.gate.evaluate(b1sid), (True, "bg-slot"))
        self.assertEqual(h.gate.evaluate(psid), (True, "is-primary"))

    def test_03_approval_returns_control_then_promotion(self):
        """REQUIRED BEHAVIORS 2 + 3."""
        h = self.h
        p, b1, b2 = h.add("P"), h.add("B1"), h.add("B2")
        h.tick()
        h.wait_until(lambda: len(h.oc.prompts) == 1, msg="primary prompt")
        psid = h.store.get(p.id).session_id
        h.states.add_permission(psid, {"id": "perm_p", "title": "bash x"})
        h.wait_until(lambda: h.store.get(p.id).status == "WAITING_APPROVAL")
        h.tick()
        h.wait_until(lambda: len(h.oc.prompts) == 2, msg="B1 prompt (BG running)")
        b1sid = h.store.get(b1.id).session_id

        # --- user approves the primary's permission
        h.states.remove_permission(psid, "perm_p")
        h.wait_until(lambda: h.store.get(p.id).status == "PRIMARY",
                     msg="primary resumed")
        # gate now closed for BG (coarse level); no new prompts may be issued
        allow, reason = h.gate.evaluate(b1sid)
        self.assertFalse(allow)
        self.assertEqual(reason, "primary-active")
        n_prompts = len(h.oc.prompts)
        time.sleep(0.2)
        h.tick()
        self.assertEqual(len(h.oc.prompts), n_prompts,
                         "BG must not start new work while PRIMARY active")

        # --- primary completes
        h.states.set_status(psid, "idle")
        h.wait_until(lambda: h.store.get(p.id).status == "COMPLETED",
                     msg="primary COMPLETED")
        h.tick()
        # BG#1 promoted to PRIMARY (it was the active RUNNING_BG task)
        h.wait_until(lambda: h.store.get(b1.id).role == "PRIMARY"
                     and h.store.get(b1.id).status == "PRIMARY",
                     msg="B1 promoted to PRIMARY")
        self.assertEqual(h.gate.evaluate(b1sid), (True, "is-primary"))
        # B2 still QUEUED
        self.assertEqual(h.store.get(b2.id).status, "QUEUED")

        # --- B1 completes -> B2 promoted (FIFO)
        h.states.set_status(b1sid, "idle")
        h.wait_until(lambda: h.store.get(b1.id).status == "COMPLETED",
                     msg="B1 COMPLETED")
        h.tick()
        h.wait_until(lambda: h.store.get(b2.id).status == "PRIMARY",
                     msg="B2 promoted to PRIMARY")
        h.wait_until(lambda: len(h.oc.prompts) == 3, msg="B2 prompt sent")

    def test_04_bg_approval_skips_to_next(self):
        """R4: RUNNING_BG waiting for approval -> next QUEUED takes the slot."""
        h = self.h
        p, b1, b2 = h.add("P"), h.add("B1"), h.add("B2")
        h.tick()
        h.wait_until(lambda: len(h.oc.prompts) == 1)
        psid = h.store.get(p.id).session_id
        h.states.add_permission(psid, {"id": "perm_p", "title": "x"})
        h.wait_until(lambda: h.store.get(p.id).status == "WAITING_APPROVAL")
        h.tick()
        h.wait_until(lambda: len(h.oc.prompts) == 2, msg="B1 running")
        b1sid = h.store.get(b1.id).session_id

        # B1 itself hits a permission -> WAITING_APPROVAL
        h.states.add_permission(b1sid, {"id": "perm_b1", "title": "bash y"})
        h.wait_until(lambda: h.store.get(b1.id).status == "WAITING_APPROVAL",
                     msg="B1 WAITING_APPROVAL")
        h.tick()
        # chain empty of runnable -> skip to B2
        h.wait_until(lambda: h.store.get(b2.id).status == "RUNNING_BG",
                     msg="B2 RUNNING_BG (skip)")
        h.wait_until(lambda: len(h.oc.prompts) == 3, msg="B2 prompt")
        b2sid = h.store.get(b2.id).session_id
        self.assertEqual(h.gate.evaluate(b2sid), (True, "bg-slot"))
        self.assertFalse(h.gate.evaluate(b1sid)[0])

        # approve B1 -> it becomes the oldest RUNNING_BG again and gets the slot
        h.states.remove_permission(b1sid, "perm_b1")
        h.wait_until(lambda: h.store.get(b1.id).status == "RUNNING_BG",
                     msg="B1 resumed")
        self.assertEqual(h.gate.evaluate(b1sid), (True, "bg-slot"))
        self.assertEqual(h.gate.evaluate(b2sid), (False, "not-oldest-runnable-bg"))

    def test_05_cancel_primary_promotes_next(self):
        h = self.h
        p, b1 = h.add("P"), h.add("B1")
        h.tick()
        h.wait_until(lambda: len(h.oc.prompts) == 1)
        psid = h.store.get(p.id).session_id
        h.store.cancel(p.id)
        h.tick()
        h.wait_until(lambda: h.store.get(p.id).status == "CANCELLED")
        h.wait_until(lambda: h.store.get(b1.id).status == "PRIMARY",
                      msg="B1 promoted after cancel")
        h.wait_until(lambda: len(h.oc.prompts) == 2, msg="B1 prompt")
        h.wait_until(lambda: psid in h.oc.aborted,
                      msg="cancelled primary's session aborted")

    def test_06_gate_matrix(self):
        h = self.h
        p = h.add("P")
        b1 = h.add("B1")
        h.store.set_session(b1.id, "ses_b1")
        # unknown session -> ungated
        self.assertEqual(h.gate.evaluate("ses_unknown"), (True, "ungated-session"))
        # primary active -> BG gated off
        h.tick()
        h.wait_until(lambda: h.store.get(p.id).session_id is not None)
        h.store.set_session(p.id, "ses_p")
        # force states: B1 running_bg
        h.store.start_bg(b1.id)
        allow, reason = h.gate.evaluate("ses_b1")
        self.assertFalse(allow)
        self.assertEqual(reason, "primary-active")
        # primary waiting -> BG allowed
        h.store.set_status(p.id, "WAITING_APPROVAL")
        self.assertEqual(h.gate.evaluate("ses_b1"), (True, "bg-slot"))
        # second BG -> not oldest
        b2 = h.add("B2")
        h.store.set_session(b2.id, "ses_b2")
        h.store.start_bg(b2.id)
        self.assertEqual(h.gate.evaluate("ses_b2"), (False, "not-oldest-runnable-bg"))
        # no primary at all -> allowed
        h.store.set_status(p.id, "COMPLETED")
        h.store.set_status(b1.id, "COMPLETED")
        h.store.set_status(b2.id, "COMPLETED")
        self.assertEqual(h.gate.evaluate("ses_b1"), (True, "no-primary"))
        # bound TUI busy -> gated; pending -> allowed
        h.store.set_bound_session("ses_tui")
        h.states.set_status("ses_tui", "busy")
        self.assertEqual(h.gate.evaluate("ses_b1"), (False, "bound-tui-busy"))
        h.states.add_permission("ses_tui", {"id": "p", "title": "t"})
        self.assertEqual(h.gate.evaluate("ses_b1"), (True, "bound-tui-waiting-approval"))

    def test_07_promote_priority_interrupt(self):
        h = self.h
        p, b1, b2 = h.add("P"), h.add("B1"), h.add("B2")
        h.tick()
        h.wait_until(lambda: len(h.oc.prompts) == 1)
        res = h.store.interrupt_to_primary(b2.id)
        self.assertIsNotNone(res)
        self.assertEqual(h.store.get(b2.id).role, "PRIMARY")
        self.assertEqual(h.store.get(b2.id).status, "PRIMARY")
        old = h.store.get(p.id)
        self.assertEqual(old.role, "BG")
        self.assertEqual(old.status, "RUNNING_BG")

    def test_08_expect_file_verification(self):
        h = self.h
        tmpfile = Path(self._tmp.name) / "result.txt"
        t = h.add("P", expect_file=str(tmpfile))
        h.tick()
        h.wait_until(lambda: len(h.oc.prompts) == 1)
        sid = h.store.get(t.id).session_id
        h.states.set_status(sid, "idle")
        h.wait_until(lambda: h.store.get(t.id).status == "FAILED",
                     msg="missing expect_file -> FAILED")
        self.assertIn("MISSING", h.store.get(t.id).error)
        # retry with the file present
        tmpfile.write_text("done")
        h.store.retry(t.id)
        h.tick()
        h.wait_until(lambda: len(h.oc.prompts) == 2, msg="continuation prompt")
        self.assertIn("continuation", h.oc.prompts[-1][1].lower())
        h.states.set_status(sid, "idle")
        h.wait_until(lambda: h.store.get(t.id).status == "COMPLETED",
                     msg="expect_file OK -> COMPLETED")

    def test_09_daemon_restart_reattach_idle_completes(self):
        """phase=RUNNING + session already idle (daemon was restarted)."""
        h = self.h
        t = h.add("P")
        h.tick()
        h.wait_until(lambda: len(h.oc.prompts) == 1)
        sid = h.store.get(t.id).session_id
        # simulate: turn finished while daemon was down
        h.store.set_status(t.id, "PRIMARY", phase="RUNNING")
        # kill the old runner and spawn a fresh one (reattach path)
        h.runners.stop_all()
        time.sleep(0.1)
        h2 = Harness(Path(self._tmp.name))
        self.addCleanup(h2.runners.stop_all)
        self.addCleanup(h2.store.close)
        # the (mock) server reports the session as idle for the finished turn
        h2.states.set_status(sid, "idle")
        h2.tick()
        h2.wait_until(lambda: h2.store.get(t.id).status == "COMPLETED",
                      msg="reattached runner completes finished turn")


if __name__ == "__main__":
    unittest.main(verbosity=2)