"""AppSheet intake running inside the Agent Task Queue daemon.

Reuses bridge.Bridge unchanged, but hands it the queue directly (LocalQueue)
instead of going through the HTTP task API.
"""

import os
import threading
from pathlib import Path

import bridge

from .api import task_to_dict
from .config import PKG_ROOT


class LocalQueue:
    """The part of bridge.QueueClient that Bridge uses, backed by the Store."""

    def __init__(self, store, log=print):
        self.store = store
        self.log = log

    def health(self) -> bool:
        return True

    def add_task(self, prompt: str, title: str, expect_file: str) -> dict:
        t = self.store.add_task(title[:200], prompt, expect_file=expect_file or None,
                                force_ask=False)
        self.log(f"[intake] task #{t.id} added ({t.status}) title={t.title[:40]!r}")
        return task_to_dict(t)

    def get_task(self, task_id: int):
        t = self.store.get(task_id)
        return None if t is None else task_to_dict(t)

    def list_tasks(self) -> list:
        return [task_to_dict(t) for t in self.store.all_tasks(include_terminal=True)]


def _other_daemon(settings: dict, root: Path):
    """pid file of another queue consumer that is still running, or None."""
    for rel in settings["bridge"].get("conflict_pid_files", []):
        try:
            pid = int((root / rel).read_text().strip())
        except (OSError, ValueError):
            continue
        if pid != os.getpid() and bridge.pid_alive(pid):
            return f"{rel} (pid {pid})"
    return None


class Intake(threading.Thread):
    def __init__(self, store, settings_path: Path, env_path: Path, data_dir: Path,
                 log=print):
        super().__init__(daemon=True, name="queue-intake")
        self.log = log
        self.data_dir = Path(data_dir)
        self.settings = bridge.load_settings(settings_path)
        env = bridge.load_env_file(env_path)
        url = bridge.secret(env, "GAS_WEBAPP_URL")
        token = bridge.secret(env, "GAS_API_TOKEN")
        if not url or not token:
            raise SystemExit("GAS_WEBAPP_URL / GAS_API_TOKEN missing (set them in .env)")
        other = _other_daemon(self.settings, settings_path.parent)
        if other:
            raise SystemExit(f"another queue consumer is running: {other}. Stop it first.")
        self.gas = bridge.GasClient(
            url, token, float(self.settings["gas"].get("timeout_seconds", 60)))
        self.task_queue = LocalQueue(store, log)
        self._halt = threading.Event()

    def run(self) -> None:
        (self.data_dir / "summaries").mkdir(parents=True, exist_ok=True)
        bridge.setup_logging(self.data_dir, self.settings.get("log_level", "INFO"),
                             console=False)
        # sqlite connections belong to the thread that created them
        records = bridge.Store(self.data_dir / "bridge.db")
        try:
            b = bridge.Bridge(self.settings, self.gas, self.task_queue, records, self.data_dir)
            self.log("[intake] AppSheet intake started (log: data/bridge.log)")
            while not self._halt.is_set():
                try:
                    b.tick()
                except Exception:  # noqa: BLE001
                    bridge.LOG.exception("tick error")
                self._halt.wait(b.poll_seconds)
        except (Exception, SystemExit) as e:  # noqa: BLE001
            self.log(f"[intake] stopped by error: {e}")
        finally:
            records.close()

    def stop(self) -> None:
        self._halt.set()
        if self.is_alive():
            self.join(timeout=15)


def make_intake(store, settings: dict, data_dir: Path, log=print):
    """Return a not-yet-started Intake, or None when bridge.enabled is off."""
    if not settings.get("bridge", {}).get("enabled", False):
        return None
    path = Path(os.environ.get("TASK_QUEUE_SETTINGS") or PKG_ROOT / "settings.json")
    return Intake(store, path, PKG_ROOT / ".env", data_dir, log)
