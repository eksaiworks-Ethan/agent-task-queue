#!/usr/bin/env python3
"""AppSheet <-> Agent Task Queue bridge.

Fetches tasks from the Google Apps Script (AppSheet) queue, adds them to the
task queue, reads the summary file written by the agent and reports the
result back to GAS (complete / fail). Stdlib only.

Normally this runs inside the Agent Task Queue daemon (see agent_task_queue/intake.py):
start it with "run.bat daemon start". With bridge.enabled on, the standalone
"run", "start" and "once" commands are refused.

CLI:
  bridge.py status   show records and connectivity
  bridge.py check    validate settings / env / connectivity
  bridge.py stop     stop a standalone bridge daemon
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
LOG = logging.getLogger("bridge")

TERMINAL_FAIL = ("FAILED", "CANCELLED")

# A GAS rejection whose message contains one of these markers means the task
# row no longer exists. Retrying can never succeed, so the record is dropped
# instead of being retried forever (which would block the fetch gate).
GONE_MARKERS = ("not found", "no such", "找不到", "見つかりません")
# Outcome codes returned by _gas_complete() / _gas_fail().
OK, GONE, RETRY = "ok", "gone", "retry"


DEFAULT_SETTINGS = {
    "gas": {"timeout_seconds": 60},
    "task_queue": {"base_url": "http://127.0.0.1:47832", "timeout_seconds": 15},
    "bridge": {
        "poll_seconds": 10,
        "max_concurrent": 1,
        "fetch_interval_seconds": 30,
        "submit_grace_seconds": 120,
        "next_status_on_complete": "in_review",
        "max_reruns": 3,
        "max_report_attempts": 5,
        "max_report_chars": 4000,
        "max_prompt_chars": 18000,
        "once_wait_seconds": 0,
        "once_poll_seconds": 15,
    },
    # While every tracked task waits for approval, keep fetching until this
    # many tasks are waiting. 0 = wait for the approval before fetching more.
    "scheduler": {"max_waiting": 2},
    "agent": {
        "workspace_dir": "/workspace",
        # Folder (relative to the workspace) that gets one sub folder per task.
        # "" disables per-task folders.
        "task_root": "",
        # The workspace as this process sees it. "" = parent of this folder.
        "workspace_local_dir": "",
    },
    "data_dir": "data",
    "log_level": "INFO",
}

FIELD_ALIASES = {
    "serial_no": ("serial_no", "serialNo", "serial"),
    "workspace": ("workspace",),
    "id": ("id", "task_id", "taskId", "ID", "Id"),
    "title": ("title", "Title", "name", "task", "task_name"),
    "purpose": ("purpose", "Purpose"),
    "goal": ("goal", "Goal", "objective"),
    "approach": ("approach", "Approach", "method", "how"),
    "references": ("references", "reference", "refs", "Reference", "url", "urls", "links"),
    "target_repo_path": ("target_repo_path", "target_repo", "target_path",
                         "repo_path", "repo", "directory", "dir", "workdir"),
    "review_comment": ("review_comment", "reviewComment", "review_comments",
                       "review_feedback", "feedback", "comment", "comments",
                       "差し戻し理由", "差し戻しコメント"),
}

PREV_SUMMARY_ALIASES = ("result_summary", "resultSummary", "result",
                        "summary", "last_result")

# Sheet columns used only by AppSheet itself; never passed to the agent.
APPSHEET_ONLY_FIELDS = ("preset_id",)

PROMPT_TEMPLATE = """You are running ONE task from the AppSheet task queue, submitted automatically by the Agent Task Queue bridge.

RULES (these override the AppSheet auto-processing rules in AGENTS.md):
- Do NOT call the fetch_next_task, complete_task or fail_task MCP tools. The bridge reports results to AppSheet by itself.
- Work only on the single task described below. Do not pick up other tasks.
- When you finish, you MUST write a summary Markdown file at exactly this path:
  {summary_path}
  * Success: the first line must be "# DONE", then describe what you did, files created/changed, and points a human should review.
  * Failure: the first line must be exactly "FAILED: <short reason>", then details of what went wrong and what you tried.
- If you are blocked or cannot finish, still write that file with a "FAILED:" first line.
{folder_rules}
--- TASK ---
ID: {gas_id}
Title: {title}
Purpose: {purpose}
Goal: {goal}
Approach: {approach}
References: {references}
Target repo path: {target_repo_path}
{extras}{rerun_block}--- END TASK ---

If Target repo path is set, work inside it (relative to {workspace_dir} when it is a relative path). Otherwise work in {default_dir}.
Write the summary file even on failure, then stop."""


def deep_merge(base: dict, override: dict) -> dict:
    out = dict(base)
    for k, v in (override or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = deep_merge(out[k], v)
        else:
            out[k] = v
    return out


def load_settings(path: Path) -> dict:
    """Defaults < settings.json < settings.local.json (machine specific)."""
    merged = json.loads(json.dumps(DEFAULT_SETTINGS))
    for p in (path, path.with_name(path.stem + ".local.json")):
        if p.exists():
            with open(p, encoding="utf-8") as f:
                merged = deep_merge(merged, json.load(f))
    return merged


def load_env_file(path: Path) -> dict:
    env = {}
    if not path.exists():
        return env
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def secret(file_env: dict, name: str) -> str:
    return os.environ.get(name) or file_env.get(name) or ""


class GasError(Exception):
    pass


class QueueError(Exception):
    pass


class GasClient:
    def __init__(self, url: str, token: str, timeout: float = 60):
        self.url = url
        self.token = token
        self.timeout = timeout

    def _post(self, payload: dict) -> dict:
        payload = dict(payload)
        payload["token"] = self.token
        req = urllib.request.Request(
            self.url,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                body = r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            detail = ""
            try:
                detail = e.read().decode("utf-8", "replace")[:200]
            except Exception:
                pass
            raise GasError(f"HTTP {e.code}: {detail}") from e
        except Exception as e:
            raise GasError(f"{type(e).__name__}: {e}") from e
        try:
            return json.loads(body)
        except ValueError as e:
            raise GasError(f"non-JSON response: {body[:200]!r}") from e

    def fetch_next(self) -> dict:
        return self._post({"action": "fetch_next"})

    def complete(self, task_id: str, summary: str, next_status: str,
                 target_repo_path: str = "") -> dict:
        payload = {"action": "complete", "task_id": task_id,
                   "result_summary": summary, "next_status": next_status}
        if target_repo_path:
            payload["target_repo_path"] = target_repo_path
        return self._post(payload)

    def fail(self, task_id: str, error_log: str, target_repo_path: str = "") -> dict:
        payload = {"action": "fail", "task_id": task_id, "error_log": error_log}
        if target_repo_path:
            payload["target_repo_path"] = target_repo_path
        return self._post(payload)


class QueueClient:
    def __init__(self, base_url: str, token: str, timeout: float = 15):
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout

    def _request(self, method: str, path: str, body=None):
        url = self.base_url + path
        headers = {"Authorization": "Bearer " + self.token}
        data = None
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                raw = r.read().decode("utf-8", "replace")
                return r.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as e:
            raw = ""
            try:
                raw = e.read().decode("utf-8", "replace")
            except Exception:
                pass
            try:
                return e.code, json.loads(raw)
            except ValueError:
                return e.code, {"error": raw[:200]}
        except Exception as e:
            raise QueueError(f"{type(e).__name__}: {e}") from e

    def health(self) -> bool:
        try:
            code, obj = self._request("GET", "/health")
            return code == 200 and bool(obj and obj.get("ok"))
        except Exception:
            return False

    def add_task(self, prompt: str, title: str, expect_file: str) -> dict:
        code, obj = self._request("POST", "/tasks",
                                  {"prompt": prompt, "title": title, "expect_file": expect_file})
        if code != 201 or not isinstance(obj, dict) or obj.get("id") is None:
            raise QueueError(f"HTTP {code}: {obj}")
        return obj

    def get_task(self, task_id: int):
        code, obj = self._request("GET", f"/tasks/{task_id}")
        if code == 404:
            return None
        if code != 200 or not isinstance(obj, dict):
            raise QueueError(f"HTTP {code}: {obj}")
        return obj

    def list_tasks(self) -> list:
        code, obj = self._request("GET", "/tasks?all=1")
        if code != 200 or not isinstance(obj, dict):
            raise QueueError(f"HTTP {code}: {obj}")
        return obj.get("tasks") or []


class Store:
    def __init__(self, db_path: Path):
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(db_path), timeout=30)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute(
            """CREATE TABLE IF NOT EXISTS records (
                 gas_task_id  TEXT PRIMARY KEY,
                 title        TEXT,
                 state        TEXT NOT NULL,
                 queue_task_id  INTEGER,
                 summary_path TEXT,
                 error        TEXT,
                 created_at   REAL NOT NULL,
                 updated_at   REAL NOT NULL,
                 rerun_count  INTEGER NOT NULL DEFAULT 0,
                 report_attempts INTEGER NOT NULL DEFAULT 0
               )""")
        for ddl in (
            "ALTER TABLE records ADD COLUMN rerun_count "
            "INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE records ADD COLUMN report_attempts "
            "INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE records ADD COLUMN workspace TEXT",
        ):
            try:
                self.conn.execute(ddl)
            except sqlite3.OperationalError:
                pass
        self.conn.commit()

    def add(self, gas_task_id: str, title: str, state: str, summary_path: str,
            rerun_count: int = 0, workspace: str | None = None):
        now = time.time()
        self.conn.execute(
            "INSERT OR REPLACE INTO records "
            "(gas_task_id,title,state,queue_task_id,summary_path,error,"
            "created_at,updated_at,rerun_count,workspace) "
            "VALUES (?,?,?,?,?,?,?,?,?,?)",
            (gas_task_id, title, state, None, summary_path, None, now, now,
             rerun_count, workspace))
        self.conn.commit()

    def get(self, gas_task_id: str):
        return self.conn.execute(
            "SELECT * FROM records WHERE gas_task_id=?",
            (gas_task_id,)).fetchone()

    def add_report_attempt(self, gas_task_id: str) -> int:
        self.conn.execute(
            "UPDATE records SET report_attempts=report_attempts+1, updated_at=? "
            "WHERE gas_task_id=?", (time.time(), gas_task_id))
        self.conn.commit()
        row = self.conn.execute(
            "SELECT report_attempts FROM records WHERE gas_task_id=?",
            (gas_task_id,)).fetchone()
        return int(row["report_attempts"]) if row else 0

    def update(self, gas_task_id: str, **fields):
        if not fields:
            return
        sets = ", ".join(f"{k}=?" for k in fields)
        self.conn.execute(
            f"UPDATE records SET {sets}, updated_at=? WHERE gas_task_id=?",
            (*fields.values(), time.time(), gas_task_id))
        self.conn.commit()

    def by_state(self, state: str):
        return self.conn.execute(
            "SELECT * FROM records WHERE state=? ORDER BY created_at", (state,)).fetchall()

    def running_count(self) -> int:
        return self.conn.execute(
            "SELECT COUNT(*) AS c FROM records WHERE state='RUNNING'").fetchone()["c"]

    def all(self):
        return self.conn.execute("SELECT * FROM records ORDER BY created_at").fetchall()

    def close(self):
        self.conn.close()


def is_gone_error(err) -> bool:
    """True when a GAS rejection means the task row no longer exists."""
    s = str(err or "").lower()
    return any(m in s for m in GONE_MARKERS)


def brief(obj, limit: int = 400, max_str: int = 80) -> str:
    """Compact, log-safe rendering of a response body.

    Long strings (e.g. an echoed result_summary) are trimmed so a GAS reply
    can never flood the log, and the whole rendering is capped at `limit`.
    """
    def trim(v):
        if isinstance(v, str):
            return v if len(v) <= max_str else f"{v[:max_str]}...(+{len(v) - max_str})"
        if isinstance(v, dict):
            return {k: trim(x) for k, x in v.items()}
        if isinstance(v, (list, tuple)):
            return [trim(x) for x in list(v)[:10]]
        return v

    try:
        s = json.dumps(trim(obj), ensure_ascii=False, sort_keys=True)
    except (TypeError, ValueError):
        s = repr(obj)
    return s if len(s) <= limit else f"{s[:limit]}...(truncated)"


def folder_name(serial: str, title: str, max_len: int = 80) -> str:
    """"<serial_no>_<title>", made safe for a Windows folder name."""
    name = f"{serial}_{title}"
    name = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", name)
    return name[:max_len].rstrip(" .") or "task"


def display_path(path: str) -> str:
    """/mnt/c/x/y (WSL) -> C:\\x\\y, so the sheet shows a Windows path."""
    m = re.match(r"^/mnt/([a-z])/(.*)$", str(path))
    if not m:
        return str(path)
    return f"{m.group(1).upper()}:\\" + m.group(2).replace("/", "\\")


def extract_task_fields(task: dict):
    found, used = {}, set()
    for canon, aliases in FIELD_ALIASES.items():
        hit = None
        for a in aliases:
            if a in task:
                used.add(a)
                if hit is None and task[a] not in (None, "", [], {}):
                    hit = task[a]
        if hit is not None:
            found[canon] = hit
    extras = {k: v for k, v in task.items()
              if k not in used and k not in APPSHEET_ONLY_FIELDS
              and v not in (None, "", [], {})}
    return found, extras


def _fmt(value) -> str:
    if value is None:
        return "(none)"
    if isinstance(value, (list, tuple)):
        return "\n".join(f"- {v}" for v in value) if value else "(none)"
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False)
    return str(value)


def _clip(text, limit: int = 2000) -> str:
    t = str(text or "").strip()
    if not t:
        return ""
    return t if len(t) <= limit else t[:limit] + " ...[clipped]"


def _extract_prev_summary(task: dict) -> str:
    for alias in PREV_SUMMARY_ALIASES:
        v = task.get(alias)
        if v not in (None, "", [], {}):
            return str(v)
    return ""


def build_prompt(gas_id: str, fields: dict, extras: dict, summary_agent_path: str,
                 workspace_dir: str, max_chars: int, rerun: bool = False,
                 prev_summary: str = "", review_comment: str = "",
                 task_dir: str = "", target_dir: str = "") -> str:
    extras_text = ""
    if extras:
        extras_text = "Additional fields:\n" + "\n".join(
            f"- {k}: {_fmt(v)}" for k, v in extras.items()) + "\n"
    rerun_text = ""
    if rerun:
        parts = [
            "--- RERUN (send-back / 差し戻し再実行) ---",
            "This task was previously submitted, reported as done, and sent back",
            "by a human reviewer. It is NOT complete. Redo the work and apply",
            "the feedback below.",
            "",
            "Previous result_summary (from the earlier run; its '# DONE' line",
            "refers to that old run and does NOT mean this task is finished):",
            _clip(prev_summary) or "(none)",
            "",
        ]
        if review_comment:
            parts += [
                "Review feedback / 差し戻し理由 (HIGHEST PRIORITY):",
                _clip(review_comment),
                "",
            ]
        parts += [
            "Write a fresh summary file at the path given above, overwriting",
            "anything already there.",
            "--- END RERUN ---",
        ]
        rerun_text = "\n".join(parts) + "\n"
    prompt = PROMPT_TEMPLATE.format(
        summary_path=summary_agent_path,
        gas_id=gas_id,
        title=_fmt(fields.get("title")),
        purpose=_fmt(fields.get("purpose")),
        goal=_fmt(fields.get("goal")),
        approach=_fmt(fields.get("approach")),
        references=_fmt(fields.get("references")),
        target_repo_path=_fmt(target_dir or fields.get("target_repo_path")),
        extras=extras_text,
        rerun_block=rerun_text,
        workspace_dir=workspace_dir,
        default_dir=target_dir or task_dir or workspace_dir,
        folder_rules=(
            f"- Task folder: {task_dir}\n"
            "  Save every new file you produce for this task inside the task folder "
            "(this overrides the NNNN_description folder rule in AGENTS.md). Do not "
            "create files directly in the workspace root or in the bridge's data "
            "folder.\n" if task_dir else
            f"- Target folder: {target_dir}\n"
            "  Do the work there and create every new file inside it (this "
            "overrides the NNNN_description folder rule in AGENTS.md). The summary "
            "file above is the only file to write outside it.\n" if target_dir else ""))
    if len(prompt) > max_chars:
        prompt = prompt[:max_chars - 60] + "\n... [prompt truncated by bridge]"
    return prompt


class Bridge:
    def __init__(self, settings: dict, gas: GasClient, task_queue: QueueClient,
                 store: Store, data_dir: Path):
        self.settings = settings
        self.gas = gas
        self.task_queue = task_queue
        self.store = store
        self.data_dir = Path(data_dir)
        b = settings.get("bridge", {})
        self.poll_seconds = float(b.get("poll_seconds", 10))
        self.max_concurrent = int(b.get("max_concurrent", 1))
        self.max_waiting = int(settings.get("scheduler", {}).get("max_waiting", 2))
        self.fetch_interval = float(b.get("fetch_interval_seconds", 30))
        self.grace = float(b.get("submit_grace_seconds", 120))
        self.next_status = str(b.get("next_status_on_complete", "in_review"))
        self.max_reruns = int(b.get("max_reruns", 3))
        self.max_report_attempts = int(b.get("max_report_attempts", 5))
        self.max_report = int(b.get("max_report_chars", 4000))
        self.max_prompt = int(b.get("max_prompt_chars", 18000))
        self.once_wait_seconds = float(b.get("once_wait_seconds", 0))
        self.once_poll_seconds = max(1.0, float(b.get("once_poll_seconds", 15)))
        self.workspace_dir = str(settings.get("agent", {}).get("workspace_dir", "/workspace"))
        agent_cfg = settings.get("agent", {})
        root = str(agent_cfg.get("task_root") or "").replace("\\", "/").strip("/ ")
        if ".." in root.split("/") or ":" in root:
            raise SystemExit("agent.task_root must be a folder path relative to "
                             "the workspace (e.g. \"gas_tasks\")")
        self.task_root = root
        self.workspace_local = Path(agent_cfg.get("workspace_local_dir")
                                    or BASE_DIR.parent)
        self.last_fetch_attempt = 0.0
        self._approval_warned = set()
        # gas_ids submitted by the current tick; used to re-poll them once so a
        # task that finished immediately is not left waiting for the next run.
        self.submitted = set()

    def summary_paths(self, gas_id: str):
        safe = re.sub(r"[^A-Za-z0-9_.-]", "_", str(gas_id))[:80] or "task"
        fname = safe + ".md"
        local = self.data_dir / "summaries" / fname
        agent = f"{self.workspace_dir}/{BASE_DIR.name}/data/summaries/{fname}"
        return local, agent

    def task_folder(self, existing, gas_id: str, serial: str, title: str):
        """(local path, agent path) of this task's folder. A rerun keeps the
        folder of its first run, even if the title was edited since."""
        name = None
        if existing is not None and existing["workspace"]:
            name = Path(existing["workspace"]).name
        name = name or folder_name(serial or gas_id, title)
        return (self.workspace_local / self.task_root / name,
                f"{self.workspace_dir}/{self.task_root}/{name}")

    def resolve_target(self, value: str):
        """(local path, agent path) for a target_repo_path value from the sheet.

        Accepts a Windows path, a WSL path, an agent path (/workspace/...) or a
        path relative to the workspace. Raises ValueError when it points outside
        the workspace, which is all the agent can reach.
        """
        raw = str(value).strip().strip('"').replace("\\", "/").rstrip("/")
        rel = None
        roots = (self.workspace_dir, str(self.workspace_local),
                 display_path(str(self.workspace_local)))
        for root in roots:
            r = root.replace("\\", "/").rstrip("/")
            # Windows paths are case-insensitive
            fold = str.lower if re.match(r"^[A-Za-z]:", r) else str
            if fold(raw).startswith(fold(r) + "/"):
                rel = raw[len(r) + 1:]
                break
        if rel is None and not (raw.startswith("/") or re.match(r"^[A-Za-z]:", raw)):
            rel = raw
        parts = [p for p in (rel or "").split("/") if p not in ("", ".")]
        if not parts or ".." in parts:
            raise ValueError(f"target_repo_path must be a folder inside the workspace: {value}")
        rel = "/".join(parts)
        return self.workspace_local / rel, f"{self.workspace_dir}/{rel}"

    def _task_path_of(self, gas_id: str) -> str:
        rec = self.store.get(gas_id)
        return display_path(rec["workspace"]) if rec and rec["workspace"] else ""

    def tick(self, force_fetch: bool = False):
        self.submitted.clear()
        self.recover()
        self.poll_running()
        if not self.can_fetch():
            return
        if not force_fetch and time.time() - self.last_fetch_attempt < self.fetch_interval:
            return
        self.fetch_and_submit()

    def can_fetch(self) -> bool:
        """True when a newly fetched task could start right away.

        Tasks waiting for approval do not occupy a max_concurrent slot (the
        Agent Task Queue scheduler runs the next task in the meantime), but their number is
        limited by scheduler.max_waiting.
        """
        try:
            tasks = self.task_queue.list_tasks()
        except QueueError as e:
            # count every open record as active; a failed submit is reported
            LOG.warning("Agent Task Queue unreachable: %s", e)
            tasks = []
        status = {t.get("id"): str(t.get("status") or "").upper() for t in tasks}
        waiting = sum(1 for s in status.values() if s == "WAITING_APPROVAL")
        if waiting and waiting >= self.max_waiting:
            LOG.info("%d task(s) waiting for approval (max_waiting=%d), "
                     "skipping fetch", waiting, self.max_waiting)
            return False
        active = sum(1 for r in self.store.by_state("RUNNING")
                     if status.get(r["queue_task_id"]) != "WAITING_APPROVAL")
        if active >= self.max_concurrent:
            LOG.info("at max concurrent (%d), skipping fetch", self.max_concurrent)
            return False
        # A task added through the API goes first; never leave a fetched task
        # sitting in the queue as in_progress.
        if any(s in ("QUEUED", "PRIMARY", "RUNNING_BG") for s in status.values()) \
                and active == 0:
            LOG.info("Agent Task Queue is busy with another task, skipping fetch")
            return False
        return True

    def recover(self):
        for rec in self.store.by_state("SUBMITTING"):
            age = time.time() - rec["created_at"]
            if age < self.grace:
                continue
            try:
                tasks = self.task_queue.list_tasks()
            except QueueError as e:
                LOG.warning("recovery: Agent Task Queue unreachable (%s); will retry", e)
                continue
            marker = f"[gas:{rec['gas_task_id']}]"
            match = next((t for t in tasks
                          if marker in str(t.get("title") or "")), None)
            if match and match.get("id") is not None:
                self.store.update(rec["gas_task_id"], state="RUNNING",
                                  queue_task_id=int(match["id"]))
                LOG.info("recovered %s -> Task #%s", rec["gas_task_id"], match["id"])
            else:
                LOG.warning("recovery: %s missing in Agent Task Queue (age %.0fs); reporting fail",
                            rec["gas_task_id"], age)
                self._settle_report(
                    rec["gas_task_id"],
                    self._gas_fail(rec["gas_task_id"],
                                   "bridge restart: Agent Task Queue submission lost"),
                    "DROPPED")

    def poll_running(self, only: set | None = None):
        recs = self.store.by_state("RUNNING")
        if only is not None:
            recs = [r for r in recs if r["gas_task_id"] in only]
        for rec in recs:
            self._poll_one(rec)
        if recs:
            LOG.info("poll: %d task(s) tracked", len(recs))

    def _poll_one(self, rec):
        gas_id = rec["gas_task_id"]
        queue_id = rec["queue_task_id"]
        if queue_id is None:
            return
        try:
            t = self.task_queue.get_task(int(queue_id))
        except QueueError as e:
            LOG.warning("poll %s: Agent Task Queue error: %s", gas_id, e)
            return
        if t is None:
            self._settle_report(
                gas_id,
                self._gas_fail(gas_id, f"Agent Task Queue task {queue_id} no longer exists"),
                "DROPPED")
            return
        status = str(t.get("status") or "").upper()
        if status == "COMPLETED":
            summary = self._read_summary(rec)
            if summary is None:
                self._settle_report(
                    gas_id,
                    self._gas_fail(gas_id,
                                   "agent reported COMPLETED but summary file is missing"),
                    "DROPPED")
            elif summary.lstrip().upper().startswith("FAILED"):
                self._settle_report(
                    gas_id, self._gas_fail(gas_id, summary),
                    "REPORTED", error=summary)
            else:
                self._settle_report(gas_id, self._gas_complete(gas_id, summary),
                                    "REPORTED")
        elif status in TERMINAL_FAIL:
            reason = str(t.get("error") or f"Agent Task Queue status {status}")
            self._settle_report(gas_id, self._gas_fail(gas_id, reason),
                                "REPORTED", error=reason)
        elif status == "WAITING_APPROVAL":
            if gas_id not in self._approval_warned:
                self._approval_warned.add(gas_id)
                LOG.warning("task %s (Task #%s) is WAITING_APPROVAL: "
                            "approve it in Agent Task Queue ('run.bat approve %s') to continue",
                            gas_id, queue_id, queue_id)
        else:
            LOG.info("task %s (Task #%s) status=%s", gas_id, queue_id, status or "?")

    def _settle_report(self, gas_id: str, outcome: str, on_ok_state: str,
                       error: str | None = None):
        """Turn a GAS complete/fail outcome into a record state change.

        ok    -> move the record to on_ok_state (REPORTED / DROPPED)
        gone  -> the GAS row no longer exists, so there is nothing left to
                 report and retrying can never succeed. Drop the record so it
                 stops occupying the max_concurrent slot and blocking fetches.
        retry -> keep RUNNING and count the attempt; once max_report_attempts
                 is reached the record is dropped as a last-resort escape
                 hatch so one poisoned record can never wedge the bridge.
        """
        if outcome in (OK, GONE):
            if outcome == GONE:
                LOG.warning("task %s: GAS row no longer exists; record dropped "
                            "(result will NOT reach AppSheet)", gas_id)
            self.store.update(
                gas_id,
                state="DROPPED" if outcome == GONE else on_ok_state,
                **({"error": str(error)[:500]} if error else {}))
            return
        n = self.store.add_report_attempt(gas_id)
        if self.max_report_attempts > 0 and n >= self.max_report_attempts:
            LOG.error("task %s: still unreported after %d attempts "
                      "(max_report_attempts=%d); record dropped",
                      gas_id, n, self.max_report_attempts)
            self.store.update(gas_id, state="DROPPED",
                              error=f"giving up after {n} report attempts"[:500])

    def _archive_summary(self, local: Path):
        if not local.exists():
            return
        adir = local.parent / "archive"
        adir.mkdir(parents=True, exist_ok=True)
        stamp = time.strftime("%Y%m%d%H%M%S")
        dest = adir / f"{local.stem}_{stamp}.md"
        i = 1
        while dest.exists():
            dest = adir / f"{local.stem}_{stamp}_{i}.md"
            i += 1
        try:
            local.rename(dest)
            LOG.info("archived previous summary -> %s", dest)
        except OSError as e:
            LOG.warning("could not archive summary %s: %s", local, e)

    def _read_summary(self, rec):
        p = Path(rec["summary_path"])
        if not p.exists():
            return None
        return p.read_text(encoding="utf-8", errors="replace").strip()

    def _classify(self, gas_id: str, action: str, res: dict) -> str:
        # Always record what GAS actually answered. "reported COMPLETE" alone
        # only proves the call was accepted, not what GAS wrote to the sheet.
        LOG.info("GAS %s response for %s: %s", action, gas_id, brief(res))
        if res.get("success") is not False:
            return OK
        err = res.get("error")
        if is_gone_error(err):
            LOG.error("GAS %s rejected for %s: %s (task row is gone)",
                      action, gas_id, err)
            return GONE
        LOG.error("GAS %s rejected for %s: %s (retry next tick)",
                  action, gas_id, err)
        return RETRY

    def _gas_complete(self, gas_id: str, summary: str) -> str:
        try:
            res = self.gas.complete(gas_id, summary[:self.max_report], self.next_status,
                                    self._task_path_of(gas_id))
        except GasError as e:
            LOG.error("GAS complete failed for %s: %s (retry next tick)", gas_id, e)
            return RETRY
        outcome = self._classify(gas_id, "complete", res)
        if outcome == OK:
            LOG.info("reported COMPLETE for %s (next_status=%s)",
                     gas_id, self.next_status)
        return outcome

    def _gas_fail(self, gas_id: str, reason: str) -> str:
        try:
            res = self.gas.fail(gas_id, reason[:self.max_report],
                                self._task_path_of(gas_id))
        except GasError as e:
            LOG.error("GAS fail failed for %s: %s (retry next tick)", gas_id, e)
            return RETRY
        outcome = self._classify(gas_id, "fail", res)
        if outcome == OK:
            LOG.info("reported FAIL for %s: %s", gas_id, reason[:200])
        return outcome

    def fetch_and_submit(self):
        try:
            res = self.gas.fetch_next()
        except GasError as e:
            LOG.error("GAS fetch_next error: %s", e)
            return
        self.last_fetch_attempt = time.time()
        if not res.get("success"):
            LOG.error("GAS fetch_next rejected: %s", res.get("error"))
            return
        task = res.get("task")
        if not isinstance(task, dict) or not task:
            LOG.info("queue empty (idle)")
            return
        self._dump_raw(task)
        fields, extras = extract_task_fields(task)
        gas_id = fields.get("id")
        if gas_id is None or str(gas_id).strip() == "":
            LOG.error("fetched task has no usable id; raw JSON saved to "
                      "last_fetch.json; manual handling required: %s",
                      json.dumps(task, ensure_ascii=False)[:400])
            return
        gas_id = str(gas_id)
        title = str(fields.get("title") or gas_id)
        local_summary, agent_summary = self.summary_paths(gas_id)
        existing = self.store.get(gas_id)
        if existing is not None and existing["state"] == "RUNNING":
            LOG.warning("task %s was fetched again while Task #%s is still open; "
                        "keeping the open run", gas_id, existing["queue_task_id"])
            return
        rerun_count = int(existing["rerun_count"]) + 1 if existing else 0
        if self.max_reruns >= 0 and rerun_count > self.max_reruns:
            reason = (f"send-back limit exceeded: rerun_count={rerun_count} "
                      f"> max_reruns={self.max_reruns}")
            LOG.error("task %s: %s; reporting fail to GAS", gas_id, reason)
            outcome = self._gas_fail(gas_id, reason)
            if outcome == RETRY:
                LOG.warning("task %s: send-back limit not reported to GAS; "
                            "recording DROPPED locally", gas_id)
            if existing is None:
                self.store.add(gas_id, title[:200], "DROPPED",
                               str(local_summary), rerun_count)
            else:
                self.store.update(gas_id, state="DROPPED",
                                  rerun_count=rerun_count, error=reason[:500])
            return
        workspace, task_dir, target_dir = None, "", ""
        if self.task_root:
            given = str(fields.get("target_repo_path") or "").strip()
            try:
                folder = None
                if given:
                    local, target_dir = self.resolve_target(given)
                    # A folder under task_root is one this bridge made earlier
                    # (written back to the sheet), so treat it as the task folder.
                    if local.parent == self.workspace_local / self.task_root:
                        folder, task_dir, target_dir = local, target_dir, ""
                else:
                    folder, task_dir = self.task_folder(
                        existing, gas_id,
                        str(fields.get("serial_no") or "").strip(), title)
                if folder is not None:
                    folder.mkdir(parents=True, exist_ok=True)
            except (OSError, ValueError) as e:
                LOG.error("task %s: cannot use work folder: %s", gas_id, e)
                outcome = self._gas_fail(gas_id, f"bridge: cannot use work folder: {e}")
                self.store.add(gas_id, title[:200], "DROPPED", str(local_summary),
                               rerun_count)
                if outcome == RETRY:
                    LOG.warning("task %s: folder error not reported to GAS", gas_id)
                return
            if folder is not None:
                workspace = str(folder)
                if not any(r["workspace"] == workspace and r["gas_task_id"] != gas_id
                           for r in self.store.by_state("RUNNING")):
                    local_summary = folder / "summary.md"
                    agent_summary = f"{task_dir}/summary.md"
                LOG.info("task %s: folder %s", gas_id, display_path(workspace))
        self._archive_summary(local_summary)
        self.store.add(gas_id, title[:200], "SUBMITTING", str(local_summary),
                       rerun_count, workspace)
        review_comment = str(fields.get("review_comment") or "").strip()
        is_rerun = existing is not None or bool(review_comment)
        prompt = build_prompt(gas_id, fields, extras, agent_summary,
                              self.workspace_dir, self.max_prompt,
                              rerun=is_rerun,
                              prev_summary=_extract_prev_summary(task),
                              review_comment=review_comment,
                              task_dir=task_dir, target_dir=target_dir)
        try:
            t = self.task_queue.add_task(prompt, f"[gas:{gas_id}] {title}"[:200], agent_summary)
        except QueueError as e:
            LOG.error("Agent Task Queue submit failed for %s: %s", gas_id, e)
            outcome = self._gas_fail(gas_id, f"bridge: Agent Task Queue submission failed: {e}")
            if outcome == RETRY:
                self.store.update(gas_id, error=str(e)[:500])
            else:
                self.store.update(gas_id, state="DROPPED", error=str(e)[:500])
            return
        self.store.update(gas_id, state="RUNNING", queue_task_id=int(t["id"]))
        self.submitted.add(gas_id)
        LOG.info("submitted GAS %s ('%s') -> Task #%s [%s]",
                 gas_id, title[:60], t["id"], t.get("status"))

    def _dump_raw(self, task):
        try:
            (self.data_dir / "last_fetch.json").write_text(
                json.dumps(task, ensure_ascii=False, indent=2), encoding="utf-8")
        except OSError as e:
            LOG.warning("could not write last_fetch.json: %s", e)


def resolve_data_dir(args, settings: dict | None = None) -> Path:
    if getattr(args, "data_dir", None):
        p = Path(args.data_dir)
        return p if p.is_absolute() else (BASE_DIR / p)
    s = settings if settings is not None else load_settings(Path(args.settings))
    dd = Path(s.get("data_dir", "data"))
    return dd if dd.is_absolute() else BASE_DIR / dd


def setup_logging(data_dir: Path, level: str, console: bool):
    data_dir.mkdir(parents=True, exist_ok=True)
    LOG.setLevel(getattr(logging, str(level).upper(), logging.INFO))
    LOG.handlers.clear()
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    fh = logging.FileHandler(data_dir / "bridge.log", encoding="utf-8")
    fh.setFormatter(fmt)
    LOG.addHandler(fh)
    if console:
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        LOG.addHandler(sh)
    LOG.propagate = False


def build(args):
    settings = load_settings(Path(args.settings))
    file_env = load_env_file(Path(args.env))
    gas_url = secret(file_env, "GAS_WEBAPP_URL")
    gas_token = secret(file_env, "GAS_API_TOKEN")
    queue_token = secret(file_env, "TASK_API_TOKEN")
    if not gas_url or not gas_token:
        raise SystemExit("GAS_WEBAPP_URL / GAS_API_TOKEN missing (set them in .env)")
    if not queue_token:
        raise SystemExit("TASK_API_TOKEN missing (set it in .env)")
    data_dir = resolve_data_dir(args, settings)
    (data_dir / "summaries").mkdir(parents=True, exist_ok=True)
    gas = GasClient(gas_url, gas_token,
                    float(settings.get("gas", {}).get("timeout_seconds", 60)))
    queue_cfg = settings.get("task_queue", {})
    task_queue = QueueClient(str(queue_cfg.get("base_url", "http://127.0.0.1:47832")), queue_token,
                    float(queue_cfg.get("timeout_seconds", 15)))
    store = Store(data_dir / "bridge.db")
    bridge = Bridge(settings, gas, task_queue, store, data_dir)
    return bridge, store, task_queue, data_dir, settings


def pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
        state = stat.rsplit(")", 1)[1].split()[0]
        if state == "Z":
            return False
    except (OSError, IndexError):
        pass
    return True


def once_wait_seconds(args, settings: dict) -> float:
    """How long `once` should keep polling for RUNNING tasks (0 = do not wait)."""
    v = getattr(args, "wait", None)
    if v is not None:
        return max(0.0, float(v))
    return max(0.0, float(settings.get("bridge", {}).get("once_wait_seconds", 0)))


def wait_for_idle(bridge, store, wait_s: float) -> bool:
    """Poll RUNNING tasks until none are left or the deadline passes.

    Prints progress so a long wait is visible (AGENTS.md: show progress for
    tasks that need a long wait).
    """
    deadline = time.time() + wait_s
    poll = bridge.once_poll_seconds
    n = 0
    while True:
        running = store.running_count()
        if running == 0:
            print("all tracked tasks have been reported; nothing left to wait for")
            return True
        remaining = deadline - time.time()
        if remaining <= 0:
            print(f"wait: timeout after {wait_s:.0f}s, "
                  f"{store.running_count()} task(s) still RUNNING")
            return False
        n += 1
        print(f"wait [{n}]: {running} task(s) still RUNNING, "
              f"{remaining:.0f}s left (next poll in {poll:.0f}s)")
        sys.stdout.flush()
        time.sleep(min(poll, max(remaining, 0.5)))
        bridge.poll_running()


def cmd_once(args) -> int:
    bridge, store, _queue, data_dir, settings = build(args)
    setup_logging(data_dir, settings.get("log_level", "INFO"), console=True)
    bridge.tick(force_fetch=True)
    # A task submitted by this very tick may already have finished in Agent Task Queue, so
    # re-poll just those records instead of leaving them for the next run.
    # Only the newly submitted ones are re-polled: re-polling everything would
    # double-count report attempts for records that were already being tracked.
    if bridge.submitted:
        bridge.poll_running(only=bridge.submitted)
    wait_s = once_wait_seconds(args, settings)
    if wait_s > 0:
        wait_for_idle(bridge, store, wait_s)
    rows = store.all()
    running = [r for r in rows if r["state"] == "RUNNING"]
    print(f"records: {len(rows)} total / {len(running)} running")
    for r in running:
        print(f"  [RUNNING] gas={r['gas_task_id']} task_queue={r['queue_task_id']} "
              f"{str(r['title'])[:60]}")
    if running:
        print("")
        print("NOTE: the task(s) above are still RUNNING in Agent Task Queue. Their result has")
        print("      NOT been reported to AppSheet yet, so the sheet status stays")
        print("      in_progress. Do one of the following:")
        print("        .\\run.bat once --wait 1800   (block until they finish)")
        print("        .\\run.bat once               (re-run later)")
        print("        .\\run.bat start              (background daemon)")
    store.close()
    return 0


def cmd_run(args) -> int:
    data_dir = resolve_data_dir(args)
    setup_logging(data_dir,
                  load_settings(Path(args.settings)).get("log_level", "INFO"),
                  console=False)
    try:
        bridge, store, _queue, data_dir, _settings = build(args)
    except SystemExit as e:
        LOG.error("startup failed: %s", e)
        return 1
    except Exception:
        LOG.exception("startup failed")
        return 1
    pidf = data_dir / "bridge.pid"
    if pidf.exists():
        try:
            old = int(pidf.read_text().strip())
            if pid_alive(old):
                print(f"already running (pid {old})")
                return 1
        except ValueError:
            pass
    pidf.write_text(str(os.getpid()))
    stop = threading.Event()

    def _term(signum, frame):
        stop.set()

    signal.signal(signal.SIGTERM, _term)
    signal.signal(signal.SIGINT, _term)
    LOG.info("bridge daemon started (pid %d, poll %.0fs, max_concurrent %d)",
             os.getpid(), bridge.poll_seconds, bridge.max_concurrent)
    try:
        while not stop.is_set():
            try:
                bridge.tick()
            except Exception:
                LOG.exception("tick error")
            deadline = time.time() + bridge.poll_seconds
            while time.time() < deadline and not stop.is_set():
                time.sleep(0.5)
    finally:
        try:
            pidf.unlink()
        except OSError:
            pass
        store.close()
        LOG.info("bridge daemon stopped")
    return 0


def cmd_start(args) -> int:
    data_dir = resolve_data_dir(args)
    pidf = data_dir / "bridge.pid"
    if pidf.exists():
        try:
            old = int(pidf.read_text().strip())
            if pid_alive(old):
                print(f"already running (pid {old})")
                return 0
        except ValueError:
            pass
    cmd = [sys.executable, str(BASE_DIR / "bridge.py"), "run",
           "--settings", str(Path(args.settings)), "--env", str(Path(args.env))]
    if args.data_dir:
        cmd += ["--data-dir", args.data_dir]
    proc = subprocess.Popen(cmd, cwd=str(BASE_DIR),
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            start_new_session=True)
    time.sleep(1.5)
    if proc.poll() is not None:
        print("start failed; see data/bridge.log")
        return 1
    print(f"bridge started (pid {proc.pid})")
    return 0


def cmd_stop(args) -> int:
    data_dir = resolve_data_dir(args)
    pidf = data_dir / "bridge.pid"
    if not pidf.exists():
        print("not running (no pid file)")
        return 0
    try:
        pid = int(pidf.read_text().strip())
    except ValueError:
        pid = -1
    if not pid_alive(pid):
        print("not running (stale pid file); removing")
        pidf.unlink(missing_ok=True)
        return 0
    os.kill(pid, signal.SIGTERM)
    for _ in range(30):
        if not pid_alive(pid):
            break
        time.sleep(0.5)
    if pid_alive(pid):
        print(f"pid {pid} did not stop in time")
        return 1
    print(f"stopped (pid {pid})")
    return 0


def cmd_status(args) -> int:
    settings = load_settings(Path(args.settings))
    data_dir = resolve_data_dir(args, settings)
    _bridge, store, task_queue, _dd, _st = build(args)
    pidf = data_dir / "bridge.pid"
    daemon = "STOPPED"
    if pidf.exists():
        try:
            pid = int(pidf.read_text().strip())
            daemon = f"RUNNING (pid {pid})" if pid_alive(pid) else "STOPPED (stale pid)"
        except ValueError:
            pass
    base_url = str(settings.get("task_queue", {}).get("base_url", ""))
    healthy = task_queue.health()
    print(f"daemon : {daemon}")
    print(f"task_queue    : {'OK' if healthy else 'UNREACHABLE'} ({base_url})")
    rows = store.all()
    counts = {}
    for r in rows:
        counts[r["state"]] = counts.get(r["state"], 0) + 1
    print(f"records: {len(rows)} total  " +
          "  ".join(f"{k}={v}" for k, v in sorted(counts.items())))
    for r in rows:
        keys = r.keys()
        extra = ""
        if ("rerun_count" in keys and r["rerun_count"]) or \
           ("report_attempts" in keys and r["report_attempts"]):
            extra = (f"  rerun={r['rerun_count'] if 'rerun_count' in keys else 0}"
                     f" attempts={r['report_attempts'] if 'report_attempts' in keys else 0}")
        print(f"  {r['gas_task_id']:>20}  {r['state']:<10} "
              f"task_queue={r['queue_task_id']}  {str(r['title'])[:50]}{extra}")
    store.close()
    return 0


def cmd_check(args) -> int:
    settings_path = Path(args.settings)
    env_path = Path(args.env)
    ok = True
    print(f"[{'OK' if settings_path.exists() else 'FAIL'}] settings: {settings_path}")
    settings = load_settings(settings_path)
    file_env = load_env_file(env_path)
    print(f"[{'OK' if env_path.exists() else 'FAIL'}] env file: {env_path}")
    gas_url = secret(file_env, "GAS_WEBAPP_URL")
    gas_token = secret(file_env, "GAS_API_TOKEN")
    queue_token = secret(file_env, "TASK_API_TOKEN")
    print(f"[{'OK' if gas_url else 'FAIL'}] GAS_WEBAPP_URL "
          f"{'set' if gas_url else 'MISSING'}")
    print(f"[{'OK' if gas_token else 'FAIL'}] GAS_API_TOKEN "
          f"{'set' if gas_token else 'MISSING'}")
    print(f"[{'OK' if queue_token else 'FAIL'}] TASK_API_TOKEN "
          f"{'set' if queue_token else 'MISSING'}")
    data_dir = resolve_data_dir(args, settings)
    try:
        data_dir.mkdir(parents=True, exist_ok=True)
        (data_dir / "summaries").mkdir(parents=True, exist_ok=True)
        print(f"[OK] data dir writable: {data_dir}")
    except OSError as e:
        ok = False
        print(f"[FAIL] data dir: {e}")
    if queue_token:
        task_queue = QueueClient(str(settings.get("task_queue", {}).get("base_url", "")), queue_token,
                        float(settings.get("task_queue", {}).get("timeout_seconds", 15)))
        healthy = task_queue.health()
        ok = ok and healthy
        print(f"[{'OK' if healthy else 'FAIL'}] Agent Task Queue /health "
              f"({settings.get('task_queue', {}).get('base_url', '')})")
    else:
        ok = False
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


HELPINGS = {
    "run": "foreground daemon loop",
    "start": "start daemon in background",
    "stop": "stop background daemon",
    "status": "show records and connectivity",
    "once": "run a single tick",
    "check": "validate settings / env / connectivity",
}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="bridge", description="AppSheet <-> Agent Task Queue bridge")
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--settings", default=str(BASE_DIR / "settings.json"))
    common.add_argument("--env", default=str(BASE_DIR / ".env"))
    common.add_argument("--data-dir", default=None,
                        help="override data directory (default: settings data_dir)")
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name, hlp in HELPINGS.items():
        p = sub.add_parser(name, parents=[common], help=hlp)
        if name == "once":
            p.add_argument("--wait", type=float, default=None, metavar="SECONDS",
                           help="after the tick, keep polling until no task is "
                                "RUNNING (default: settings bridge.once_wait_seconds, "
                                "0 = do not wait)")
    args = parser.parse_args(argv)
    if (args.cmd in ("run", "start", "once")
            and load_settings(Path(args.settings))["bridge"].get("enabled")):
        print("AppSheet intake runs inside the Agent Task Queue daemon here. "
              "Use: run.bat daemon start")
        return 1
    handlers = {"run": cmd_run, "start": cmd_start, "stop": cmd_stop,
                "status": cmd_status, "once": cmd_once, "check": cmd_check}
    return handlers[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
