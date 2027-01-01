"""Task runners: drive one opencode session per task, turn by turn.

A runner thread owns the lifecycle of a single task:

    NEW -> (create session, send prompt) -> RUNNING
        -> permission.updated  -> WAITING_APPROVAL (notify; wait for reply)
        -> permission.replied  -> back to PRIMARY / RUNNING_BG
        -> session.idle        -> completion check -> COMPLETED / FAILED
        -> session.error       -> FAILED
        -> step timeout        -> abort + FAILED
        -> task CANCELLED      -> abort + exit

Background runners additionally respect the gate before STARTING a turn
(the task-queue-gate plugin enforces it per LLM call *within* a turn).
"""

import threading
import time
from pathlib import Path
from typing import Optional

from .gate import GatePolicy
from .oc_client import OCClient, SessionStates, _titled
from .store import Store, Task

CONTINUATION_PROMPT = (
    "Agent Task Queue continuation: a previous turn of this task was interrupted or paused. "
    "Continue the work and complete the original task below. If everything is "
    "already complete, reply with exactly: DONE\n\n[Original task]\n{prompt}"
)


class RunnerManager:
    def __init__(self, store: Store, oc: OCClient, states: SessionStates,
                 gate: GatePolicy, notifier, settings: dict, watcher=None,
                 log=print):
        self.store = store
        self.oc = oc
        self.states = states
        self.gate = gate
        self.notifier = notifier
        self.settings = settings
        self.watcher = watcher
        self.log = log
        self._threads: dict[int, threading.Thread] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()

    def ensure(self, task: Task) -> None:
        with self._lock:
            th = self._threads.get(task.id)
            if th is not None and th.is_alive():
                return
            th = threading.Thread(target=self._safe_run, args=(task.id,),
                                  daemon=True, name=f"queue-runner-{task.id}")
            self._threads[task.id] = th
            th.start()
        self.log(f"[runner] started runner for task #{task.id} ({task.title[:40]})")

    def stop_all(self) -> None:
        self._stop.set()

    def _safe_run(self, task_id: int) -> None:
        try:
            self._run(task_id)
        except Exception as e:  # noqa: BLE001
            self.log(f"[runner] task #{task_id} crashed: {e}")
            try:
                self.store.set_status(task_id, "FAILED", error=f"runner crash: {e}")
            except Exception:  # noqa: BLE001
                pass

    # ------------------------------------------------------------------ run
    def _run(self, task_id: int) -> None:
        poll = float(self.settings["task"].get("poll_seconds", 0.25))
        while not self._stop.is_set():
            t = self.store.get(task_id)
            if t is None or t.terminal:
                return
            if t.status == "CANCELLED":
                self._abort_session(t)
                return
            if t.status not in ("PRIMARY", "RUNNING_BG", "WAITING_APPROVAL"):
                return  # QUEUED etc.: scheduler will re-spawn when active
            if t.phase == "FINISHED":
                return
            if (t.role == "BG" and t.status == "RUNNING_BG"
                    and t.phase == "NEW" and t.session_id):
                allow, reason = self.gate.evaluate(t.session_id)
                if not allow:
                    self.log(f"[runner] task #{task_id} paused (gate: {reason})")
                    time.sleep(poll)
                    continue
            self._drive_turn(t, poll)
            t2 = self.store.get(task_id)
            if t2 is None or t2.terminal or t2.phase == "FINISHED":
                return

    def _drive_turn(self, t: Task, poll: float) -> None:
        # Refresh the snapshot: the task may have been cancelled / promoted /
        # terminated while this runner was descheduled.
        t = self.store.get(t.id) or t
        # 1. ensure session
        session_id = t.session_id
        if not session_id:
            session_id = self.oc.create_session(title=f"Task #{t.id} {t.title}"[:80])
            self.store.set_session(t.id, session_id)
            t.session_id = session_id
            self.log(f"[runner] task #{t.id} session {session_id}")
        # also after a restart, so requests of an existing session are seen
        if self.watcher:
            self.watcher.watch(session_id)
        if t.phase == "WAITING_PERM" and not self.states.pending(session_id):
            try:
                self.states.sync_permissions(session_id, [
                    _titled(p) for p in self.oc.list_permissions()
                    if p.get("sessionID") == session_id])
            except Exception:  # noqa: BLE001 - the watcher will retry
                pass

        # 2. re-attach: a previous daemon run may have left the turn finished
        if t.phase == "RUNNING":
            try:
                st = self.oc.session_status(session_id)
            except Exception:  # noqa: BLE001
                st = None
            if st == "idle":
                self._finish(t, session_id)
                return

        # 3. send prompt when needed
        prompt_sent_at = None  # watchdog reference; set below when we send
        if t.phase == "NEW":
            if t.role == "BG":
                allow, reason = self.gate.evaluate(session_id)
                if not allow:
                    time.sleep(poll)  # wait until the gate opens (primary resumed)
                    return
            text = (CONTINUATION_PROMPT.format(prompt=t.prompt)
                    if t.started_at is not None else t.prompt)
            self.states.set_status(session_id, "busy")  # optimistic; server will be busy
            prompt_sent_at = time.time()
            self.oc.send_prompt(session_id, text, model=self._model_spec(),
                                agent=self.settings["task"].get("agent"))
            # The task may have been cancelled while the prompt was in flight:
            # re-check before writing state, or we would resurrect a dead task.
            fresh = self.store.get(t.id)
            if fresh is None or fresh.terminal or fresh.status == "CANCELLED":
                self._abort_session(fresh or t)
                return
            self.store.set_status(t.id, fresh.status, phase="RUNNING")
            self.store.mark_started(t.id)
            t.phase = "RUNNING"
            self.log(f"[runner] task #{t.id} prompt sent ({len(text)} chars)")

        # 4. wait for turn end / permission / error / cancel
        timeout_s = float(self.settings["task"].get("step_timeout_seconds", 1800))
        deadline = time.time() + timeout_s
        last_liveness_check = 0.0
        while not self._stop.is_set():
            t = self.store.get(t.id)
            if t is None:
                return
            if t.status == "CANCELLED":
                self._abort_session(t)
                return
            if t.terminal:
                return

            pending = self.states.pending(session_id)
            status = self.states.status(session_id)
            err = self.states.error(session_id)

            if pending and t.phase != "WAITING_PERM":
                perm = next(iter(pending.values()))
                self.store.set_status(
                    t.id, "WAITING_APPROVAL", phase="WAITING_PERM",
                    permission_id=perm.get("id"),
                    permission_title=str(perm.get("title", ""))[:200])
                self.notifier.notify(
                    f"Approval required (task #{t.id})",
                    f"{t.title}\npermission: {perm.get('title', '?')}\n"
                    f"approve: run.bat approve {t.id} [--once|--always] | "
                    f"reject: run.bat reject {t.id}",
                    level="warn")
                self.log(f"[runner] task #{t.id} WAITING_APPROVAL "
                         f"({perm.get('title', '?')})")
            elif not pending and t.phase == "WAITING_PERM":
                restored = "PRIMARY" if t.role == "PRIMARY" else "RUNNING_BG"
                self.store.set_status(t.id, restored, phase="RUNNING",
                                      clear_permission=True)
                self.notifier.notify(
                    f"Approval resolved (task #{t.id})",
                    f"{t.title} -> {restored}", level="info")
                self.log(f"[runner] task #{t.id} resumed -> {restored}")
                deadline = time.time() + timeout_s

            if err:
                self.store.set_status(t.id, "FAILED", error=f"session error: {err}")
                self.notifier.notify(f"Task #{t.id} FAILED",
                                     f"{t.title}\n{err}", level="error")
                return

            # Watchdog: prompt_async can die server-side (e.g. unknown model,
            # bad provider config) WITHOUT emitting any SSE event. Then the
            # session stays "busy" locally forever. Detect: server says idle,
            # we think busy, and nothing ever answered -> fail fast.
            now = time.time()
            if (prompt_sent_at and now - prompt_sent_at > 15
                    and now - last_liveness_check > 5):
                last_liveness_check = now
                try:
                    real = self.oc.session_status(session_id)
                except Exception:  # noqa: BLE001
                    real = None
                if real == "idle":
                    if not self._answered_since(session_id, prompt_sent_at):
                        msg = ("no response from server: prompt_async failed. "
                               "Check the model id in settings.json against "
                               "opencode.json provider models, and "
                               "data/opencode-serve.log for details.")
                        self.store.set_status(t.id, "FAILED", error=msg)
                        self.notifier.notify(f"Task #{t.id} FAILED",
                                             f"{t.title}\n{msg}", level="error")
                        self.log(f"[runner] task #{t.id} FAILED: no response")
                        return
                    self.states.set_status(session_id, "idle")

            if status == "idle":
                # Premature-idle guard: right after send_prompt the server may
                # not have marked the session busy yet, so REST reconciliation
                # can report "idle" before the turn even started. Within a
                # grace window, only trust idle if an assistant answer exists
                # (the no-response watchdog above handles the dead-prompt case
                # after ~15s, before this window expires).
                if prompt_sent_at and time.time() - prompt_sent_at < 20:
                    if not self._answered_since(session_id, prompt_sent_at):
                        time.sleep(poll)
                        continue
                self._finish(t, session_id)
                return

            # time spent waiting for a human does not count
            if t.phase != "WAITING_PERM" and time.time() > deadline:
                self._abort_session(t)
                self.store.set_status(
                    t.id, "FAILED", error=f"step timeout ({timeout_s:.0f}s)")
                self.notifier.notify(f"Task #{t.id} FAILED",
                                     f"{t.title}\nstep timeout", level="error")
                return

            time.sleep(poll)

    def _answered_since(self, session_id: str, sent_at: float) -> bool:
        """True if an assistant message was created at/after sent_at (seconds).

        Timestamp-aware so stale assistant messages from previous turns
        (continuation prompts) do not count as an answer."""
        try:
            msgs = self.oc.list_messages(session_id, limit=5)
        except Exception:  # noqa: BLE001
            return True  # cannot verify: do not block the runner
        for m in reversed(msgs):
            info = m.get("info", {})
            if info.get("role") == "assistant":
                tm = info.get("time") or {}
                created = tm.get("created") or tm.get("completed") or 0
                return bool(created) and created >= sent_at * 1000
        return False

    def _map_path(self, path: str) -> str:
        """Translate a path as seen by the opencode server (e.g. a Docker path
        /workspace/...) into the path Agent Task Queue sees, via task.path_map."""
        for remote, local in (self.settings["task"].get("path_map") or {}).items():
            r = remote.rstrip("/")
            if path == r or path.startswith(r + "/"):
                return local.rstrip("/") + path[len(r):]
        return path

    def _finish(self, t: Task, session_id: str) -> None:
        fresh = self.store.get(t.id)
        if fresh is None or fresh.terminal:
            return  # cancelled/failed meanwhile; do not overwrite
        t = fresh
        note = ""
        ok = True
        if t.expect_file:
            p = Path(self._map_path(t.expect_file))
            if p.exists():
                note = f"expect_file OK: {p}"
            else:
                ok = False
                note = f"expect_file MISSING: {p}"
        if ok:
            self.store.set_status(t.id, "COMPLETED", phase="FINISHED")
            self.notifier.notify(f"Task #{t.id} COMPLETED",
                                 f"{t.title} {note}".strip(), level="info")
            self.log(f"[runner] task #{t.id} COMPLETED {note}")
        else:
            self.store.set_status(t.id, "FAILED", phase="FINISHED", error=note)
            self.notifier.notify(f"Task #{t.id} FAILED",
                                 f"{t.title}\n{note}", level="error")
            self.log(f"[runner] task #{t.id} FAILED {note}")

    def _abort_session(self, t: Task) -> None:
        if t.session_id:
            self.log(f"[runner] aborting session {t.session_id} (task #{t.id})")
            self.oc.abort(t.session_id)
            self.states.set_status(t.session_id, "idle")

    def _model_spec(self) -> Optional[dict]:
        m = self.settings["task"].get("model", "")
        if "/" in m:
            provider, _, model = m.partition("/")
            return {"providerID": provider, "modelID": model}
        return None