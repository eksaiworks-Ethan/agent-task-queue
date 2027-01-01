"""SQLite-backed task queue store (WAL mode = cross-process locking).

States (requirement enum):
    PRIMARY           active highest-priority task, running
    WAITING_APPROVAL  task paused on a tool permission request
    QUEUED            waiting in background FIFO queue
    RUNNING_BG        active background task (runs only while PRIMARY blocked)
    COMPLETED         finished successfully
    FAILED            finished with error (retryable)
    CANCELLED         cancelled by user

`role` records the assignment (PRIMARY slot vs background) so that a task in
WAITING_APPROVAL keeps its place in the promotion order.
`phase` is an internal runner marker: NEW / RUNNING / WAITING_PERM / FINISHED.
"""

import sqlite3
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

TERMINAL = ("COMPLETED", "FAILED", "CANCELLED")
ACTIVE = ("PRIMARY", "WAITING_APPROVAL", "QUEUED", "RUNNING_BG")

SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    title         TEXT NOT NULL,
    prompt        TEXT NOT NULL,
    role          TEXT NOT NULL DEFAULT 'BG',
    status        TEXT NOT NULL DEFAULT 'QUEUED',
    phase         TEXT NOT NULL DEFAULT 'NEW',
    session_id    TEXT,
    permission_id TEXT,
    permission_title TEXT,
    expect_file   TEXT,
    force_ask     INTEGER NOT NULL DEFAULT 0,
    error         TEXT,
    created_at    REAL NOT NULL,
    updated_at    REAL NOT NULL,
    started_at    REAL,
    finished_at   REAL
);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


@dataclass
class Task:
    id: int
    title: str
    prompt: str
    role: str
    status: str
    phase: str
    session_id: Optional[str]
    permission_id: Optional[str]
    permission_title: Optional[str]
    expect_file: Optional[str]
    force_ask: bool
    error: Optional[str]
    created_at: float
    updated_at: float
    started_at: Optional[float]
    finished_at: Optional[float]

    @property
    def terminal(self) -> bool:
        return self.status in TERMINAL

    @property
    def needs_runner(self) -> bool:
        return (
            not self.terminal
            and self.status in ("PRIMARY", "RUNNING_BG", "WAITING_APPROVAL")
            and self.phase in ("NEW", "RUNNING", "WAITING_PERM")
        )


def _row_to_task(row: sqlite3.Row) -> Task:
    d = dict(row)
    d["force_ask"] = bool(d["force_ask"])
    return Task(**d)


class Store:
    def __init__(self, db_path: Path | str):
        self.db_path = str(db_path)
        # Runner threads access the store from worker threads, so the
        # connection must be usable cross-thread; a lock serializes access.
        self._con = sqlite3.connect(self.db_path, timeout=30,
                                    check_same_thread=False)
        self._lock = threading.RLock()
        self._con.row_factory = sqlite3.Row
        self._con.execute("PRAGMA journal_mode=WAL")
        self._con.execute("PRAGMA synchronous=NORMAL")
        self._con.executescript(SCHEMA)
        self._con.commit()

    def close(self):
        with self._lock:
            self._con.close()

    def _exec(self, sql: str, args: tuple =()):
        with self._lock, self._con:
            return self._con.execute(sql, args)

    # ---------------------------------------------------------------- tasks
    def add_task(self, title: str, prompt: str, expect_file: str | None = None,
                 force_ask: bool = False) -> Task:
        """Insert a task. If the PRIMARY slot is free it becomes PRIMARY
        immediately, otherwise it joins the QUEUED tail (FIFO)."""
        now = time.time()
        with self._lock, self._con:
            cur = self._con.execute(
                "INSERT INTO tasks (title, prompt, role, status, phase, expect_file,"
                " force_ask, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (title, prompt, "BG", "QUEUED", "NEW", expect_file,
                 1 if force_ask else 0, now, now),
            )
            tid = cur.lastrowid
            if self.active_primary() is None:
                self._con.execute(
                    "UPDATE tasks SET role='PRIMARY', status='PRIMARY',"
                    " updated_at=? WHERE id=?", (now, tid))
            row = self._con.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()
        return _row_to_task(row)

    def get(self, task_id: int) -> Optional[Task]:
        with self._lock:
            row = self._con.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            return _row_to_task(row) if row else None

    def all_tasks(self, include_terminal: bool = True) -> list[Task]:
        with self._lock:
            sql = "SELECT * FROM tasks"
            if not include_terminal:
                sql += " WHERE status NOT IN (?, ?, ?)"
            sql += " ORDER BY id"
            rows = self._con.execute(sql, () if include_terminal else TERMINAL).fetchall()
            return [_row_to_task(r) for r in rows]

    def active_primary(self) -> Optional[Task]:
        with self._lock:
            row = self._con.execute(
                "SELECT * FROM tasks WHERE role='PRIMARY' AND status IN (?, ?)"
                " ORDER BY id LIMIT 1", ("PRIMARY", "WAITING_APPROVAL")).fetchone()
            return _row_to_task(row) if row else None

    def oldest_queued(self) -> Optional[Task]:
        with self._lock:
            row = self._con.execute(
                "SELECT * FROM tasks WHERE status='QUEUED' ORDER BY id LIMIT 1").fetchone()
            return _row_to_task(row) if row else None

    def active_bg_chain(self) -> list[Task]:
        with self._lock:
            rows = self._con.execute(
                "SELECT * FROM tasks WHERE role='BG' AND status IN (?, ?) ORDER BY id",
                ("RUNNING_BG", "WAITING_APPROVAL")).fetchall()
            return [_row_to_task(r) for r in rows]

    def runnable_bg(self) -> Optional[Task]:
        """Oldest RUNNING_BG task (the one allowed to infer when gate opens)."""
        with self._lock:
            row = self._con.execute(
                "SELECT * FROM tasks WHERE role='BG' AND status='RUNNING_BG'"
                " ORDER BY id LIMIT 1").fetchone()
            return _row_to_task(row) if row else None

    def tasks_needing_runner(self) -> list[Task]:
        with self._lock:
            rows = self._con.execute("SELECT * FROM tasks ORDER BY id").fetchall()
            return [_row_to_task(r) for r in rows if _row_to_task(r).needs_runner]

    # ------------------------------------------------------------ mutation
    def set_status(self, task_id: int, status: str, *, error: str | None = None,
                   phase: str | None = None, permission_id: str | None = None,
                   permission_title: str | None = None,
                   clear_permission: bool = False) -> None:
        sets, args = ["status=?", "updated_at=?"], [status, time.time()]
        if phase is not None:
            sets.append("phase=?"); args.append(phase)
        if error is not None:
            sets.append("error=?"); args.append(error)
        if permission_id is not None:
            sets.append("permission_id=?"); args.append(permission_id)
        if permission_title is not None:
            sets.append("permission_title=?"); args.append(permission_title)
        if clear_permission:
            sets.append("permission_id=NULL"); sets.append("permission_title=NULL")
        if status in TERMINAL:
            sets.append("finished_at=?"); args.append(time.time())
        args.append(task_id)
        self._exec(f"UPDATE tasks SET {', '.join(sets)} WHERE id=?", tuple(args))

    def set_session(self, task_id: int, session_id: str) -> None:
        self._exec("UPDATE tasks SET session_id=?, updated_at=? WHERE id=?",
                   (session_id, time.time(), task_id))

    def mark_started(self, task_id: int) -> None:
        self._exec("UPDATE tasks SET started_at=COALESCE(started_at, ?),"
                   " updated_at=? WHERE id=?", (time.time(), time.time(), task_id))

    def start_bg(self, task_id: int) -> None:
        """QUEUED -> RUNNING_BG (background slot acquired)."""
        self._exec("UPDATE tasks SET role='BG', status='RUNNING_BG', updated_at=?"
                   " WHERE id=? AND status='QUEUED'", (time.time(), task_id))

    def promote_next_primary(self) -> Optional[Task]:
        """Promote the next task into the free PRIMARY slot.

        Order: the oldest active RUNNING_BG task first (it is already in
        progress), then the oldest QUEUED task (FIFO head)."""
        now = time.time()
        with self._lock, self._con:
            row = self._con.execute(
                "SELECT * FROM tasks WHERE role='BG' AND status='RUNNING_BG'"
                " ORDER BY id LIMIT 1").fetchone()
            if row is None:
                row = self._con.execute(
                    "SELECT * FROM tasks WHERE status='QUEUED' ORDER BY id LIMIT 1").fetchone()
            if row is None:
                return None
            self._con.execute(
                "UPDATE tasks SET role='PRIMARY', status='PRIMARY', updated_at=?"
                " WHERE id=?", (now, row["id"]))
            row = self._con.execute("SELECT * FROM tasks WHERE id=?",
                                    (row["id"],)).fetchone()
        return _row_to_task(row)

    def demote_primary(self, task_id: int) -> None:
        """Priority interrupt: move current primary back into the BG chain."""
        self._exec(
            "UPDATE tasks SET role='BG',"
            " status=CASE WHEN status='WAITING_APPROVAL' THEN 'WAITING_APPROVAL'"
            " ELSE 'RUNNING_BG' END, updated_at=? WHERE id=? AND role='PRIMARY'",
            (time.time(), task_id))

    def interrupt_to_primary(self, task_id: int) -> Optional[Task]:
        """promote: make given task the PRIMARY, demote the old one."""
        now = time.time()
        with self._lock, self._con:
            old = self.active_primary()
            if old is not None and old.id != task_id:
                self.demote_primary(old.id)
            row = self._con.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            if row is None or row["status"] in TERMINAL:
                return None
            self._con.execute(
                "UPDATE tasks SET role='PRIMARY', status='PRIMARY', updated_at=?"
                " WHERE id=?", (now, task_id))
            row = self._con.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        return _row_to_task(row)

    def retry(self, task_id: int) -> Optional[Task]:
        """FAILED -> QUEUED (keeps session for continuation)."""
        t = self.get(task_id)
        if t is None or t.status != "FAILED":
            return None
        self._exec("UPDATE tasks SET status='QUEUED', phase='NEW', error=NULL,"
                   " finished_at=NULL, updated_at=? WHERE id=?", (time.time(), task_id))
        return self.get(task_id)

    def cancel(self, task_id: int) -> Optional[Task]:
        t = self.get(task_id)
        if t is None or t.terminal:
            return t
        self.set_status(task_id, "CANCELLED", error="cancelled by user")
        return self.get(task_id)

    # ----------------------------------------------------------------- meta
    def set_meta(self, key: str, value: str) -> None:
        self._exec("INSERT INTO meta (key, value) VALUES (?, ?)"
                   " ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                   (key, value))

    def get_meta(self, key: str) -> Optional[str]:
        with self._lock:
            row = self._con.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
            return row["value"] if row else None

    def bound_session(self) -> Optional[str]:
        return self.get_meta("bound_primary_session")

    def set_bound_session(self, session_id: Optional[str]) -> None:
        if session_id is None:
            with self._lock, self._con:
                self._con.execute("DELETE FROM meta WHERE key='bound_primary_session'")
        else:
            self.set_meta("bound_primary_session", session_id)

    # ------------------------------------------------------------- display
    def counts(self) -> dict[str, int]:
        with self._lock:
            rows = self._con.execute(
                "SELECT status, COUNT(*) AS n FROM tasks GROUP BY status").fetchall()
            return {r["status"]: r["n"] for r in rows}

    def queue_stats(self) -> dict:
        c = self.counts()
        total_active = sum(c.get(s, 0) for s in ACTIVE if s != "QUEUED")
        return {
            "counts": c,
            "active": total_active,
            "queued": c.get("QUEUED", 0),
            "done": c.get("COMPLETED", 0) + c.get("FAILED", 0) + c.get("CANCELLED", 0),
        }