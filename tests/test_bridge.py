"""End-to-end tests for bridge.py using mock GAS and mock Agent Task Queue servers."""

import json
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
PARENT = HERE.parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(PARENT))

from mocks import MockGas, MockQueue  # noqa: E402
import bridge as bridge_mod  # noqa: E402

BRIDGE = str(PARENT / "bridge.py")

TASK = {
    "id": "t1",
    "title": "Test task",
    "purpose": "test purpose",
    "goal": "test goal",
    "approach": "do it",
    "references": ["http://example.com/ref"],
    "target_repo_path": "/workspace/repo-x",
}


def make_env(tmp: Path, gas_url: str, token: str = "test-queue-token") -> Path:
    p = tmp / ".env"
    p.write_text(
        f"GAS_WEBAPP_URL={gas_url}\nGAS_API_TOKEN=gtok\nTASK_API_TOKEN={token}\n")
    return p


def make_settings(tmp: Path, queue_base_url: str) -> Path:
    s = json.loads(json.dumps(bridge_mod.DEFAULT_SETTINGS))
    s["gas"]["timeout_seconds"] = 10
    s["task_queue"]["timeout_seconds"] = 5
    s["task_queue"]["base_url"] = queue_base_url
    s["bridge"].update({
        "poll_seconds": 1,
        "max_concurrent": 1,
        "fetch_interval_seconds": 0,
        "submit_grace_seconds": 0,
    })
    p = tmp / "settings.json"
    p.write_text(json.dumps(s))
    return p


def run_once(tmp: Path, settings: Path, env: Path, expect_rc: int = 0, extra=None):
    r = subprocess.run(
        [sys.executable, BRIDGE, "once"] + list(extra or []) +
        ["--settings", str(settings), "--env", str(env),
         "--data-dir", str(tmp / "data")],
        capture_output=True, text=True, timeout=120)
    if expect_rc is not None and r.returncode != expect_rc:
        raise AssertionError(
            f"bridge once rc={r.returncode}\nstdout:\n{r.stdout}\nstderr:\n{r.stderr}")
    return r


def db_records(tmp: Path):
    conn = sqlite3.connect(str(tmp / "data" / "bridge.db"))
    conn.row_factory = sqlite3.Row
    rows = [dict(r) for r in conn.execute("SELECT * FROM records")]
    conn.close()
    return rows


def one_record(tmp: Path):
    rows = db_records(tmp)
    assert len(rows) == 1, f"expected 1 record, got {len(rows)}"
    return rows[0]


def gas_find(gas: MockGas, action: str):
    hits = gas.find(action)
    assert hits, f"no {action} call recorded; calls={gas.actions()}"
    return hits[-1]


def write_summary(tmp: Path, text: str):
    d = tmp / "data" / "summaries"
    d.mkdir(parents=True, exist_ok=True)
    (d / "t1.md").write_text(text)


def scenario_idle():
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            r = run_once(tmp, st, env)
            out = r.stdout + r.stderr
            assert "idle" in out, f"expected idle log, got:\n{out}"
            assert db_records(tmp) == []
            assert gas.actions() == ["fetch_next"]
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_success():
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            gas.queue.append(dict(TASK))
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            run_once(tmp, st, env)
            rec = one_record(tmp)
            assert rec["state"] == "RUNNING", rec
            assert rec["queue_task_id"] == 1, rec
            assert task_queue.tasks[1]["title"].startswith("[gas:t1]"), task_queue.tasks[1]
            prompt = task_queue.prompts[1]
            assert "Do NOT call the fetch_next_task" in prompt
            assert f"/workspace/{PARENT.name}/data/summaries/t1.md" in prompt
            assert task_queue.tasks[1]["expect_file"].endswith("summaries/t1.md")

            task_queue.set_status(1, "COMPLETED")
            write_summary(tmp, "# DONE\nall good\nfile: a.txt")
            run_once(tmp, st, env)
            c = gas_find(gas, "complete")
            assert c["task_id"] == "t1"
            assert c["result_summary"].startswith("# DONE")
            assert c["next_status"] == "in_review"
            rec = one_record(tmp)
            assert rec["state"] == "REPORTED", rec
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_failed_summary():
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            gas.queue.append(dict(TASK))
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            run_once(tmp, st, env)
            task_queue.set_status(1, "COMPLETED")
            write_summary(tmp, "FAILED: blocked, credentials missing\ntried X and Y")
            run_once(tmp, st, env)
            f = gas_find(gas, "fail")
            assert f["task_id"] == "t1"
            assert f["error_log"].startswith("FAILED: blocked")
            assert not gas.find("complete")
            rec = one_record(tmp)
            assert rec["state"] == "REPORTED", rec
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_queue_failed():
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            gas.queue.append(dict(TASK))
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            run_once(tmp, st, env)
            task_queue.set_status(1, "FAILED", error="runner crash: boom")
            run_once(tmp, st, env)
            f = gas_find(gas, "fail")
            assert "runner crash: boom" in f["error_log"]
            assert not gas.find("complete")
            assert one_record(tmp)["state"] == "REPORTED"
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_submit_fail():
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas = MockGas()
        gas.start()
        task_queue = MockQueue()
        task_queue.start()
        dead_port = task_queue.server_address[1]
        task_queue.shutdown()
        task_queue.server_close()
        try:
            gas.queue.append(dict(TASK))
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, f"http://127.0.0.1:{dead_port}")
            r = run_once(tmp, st, env)
            f = gas_find(gas, "fail")
            assert "Agent Task Queue submission failed" in f["error_log"], f
            rec = one_record(tmp)
            assert rec["state"] == "DROPPED", rec
        finally:
            gas.shutdown()


def scenario_recovery():
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            store = bridge_mod.Store(tmp / "data" / "bridge.db")
            store.add("t1", "Test task", "SUBMITTING",
                      str(tmp / "data" / "summaries" / "t1.md"))
            store.close()
            task_queue.tasks[9] = {
                "id": 9, "title": "[gas:t1] Test task", "status": "COMPLETED",
                "error": None, "expect_file": None, "role": "PRIMARY",
                "phase": "FINISHED", "created_at": 0.0,
                "started_at": None, "finished_at": 1.0,
            }
            write_summary(tmp, "# DONE\nrecovered run")
            run_once(tmp, st, env)
            c = gas_find(gas, "complete")
            assert c["task_id"] == "t1"
            assert "recovered run" in c["result_summary"]
            rec = one_record(tmp)
            assert rec["state"] == "REPORTED" and rec["queue_task_id"] == 9, rec
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_waiting_approval():
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            gas.queue.append(dict(TASK))
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            run_once(tmp, st, env)
            task_queue.set_status(1, "WAITING_APPROVAL")
            run_once(tmp, st, env)
            assert not gas.find("complete") and not gas.find("fail")
            rec = one_record(tmp)
            assert rec["state"] == "RUNNING", rec
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_no_id():
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            gas.queue.append({"title": "no id here", "goal": "g"})
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            r = run_once(tmp, st, env)
            out = r.stdout + r.stderr
            assert "no usable id" in out, out
            assert db_records(tmp) == []
            raw = json.loads((tmp / "data" / "last_fetch.json").read_text())
            assert raw["title"] == "no id here"
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_rerun():
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            gas.queue.append(dict(TASK))
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            run_once(tmp, st, env)
            task_queue.set_status(1, "COMPLETED")
            write_summary(tmp, "# DONE\nfirst attempt\n")
            run_once(tmp, st, env)
            assert gas_find(gas, "complete")["task_id"] == "t1"
            assert one_record(tmp)["state"] == "REPORTED"

            rerun_task = dict(TASK)
            rerun_task["review_comment"] = "【差し戻し修正】テストケースが抜けているため追加してください"
            rerun_task["result_summary"] = "# DONE\nfirst attempt\n"
            gas.queue.append(rerun_task)
            run_once(tmp, st, env)
            rec = one_record(tmp)
            assert rec["state"] == "RUNNING", rec
            assert rec["rerun_count"] == 1, rec
            assert rec["queue_task_id"] == 2, rec
            assert not (tmp / "data" / "summaries" / "t1.md").exists(), \
                "stale summary must be archived, not left in place"
            archived = list((tmp / "data" / "summaries" / "archive").glob("t1_*.md"))
            assert len(archived) == 1, archived
            assert "first attempt" in archived[0].read_text()
            prompt = task_queue.prompts[2]
            assert "RERUN" in prompt, prompt
            assert "差し戻し修正" in prompt
            assert "first attempt" in prompt

            task_queue.set_status(2, "COMPLETED")
            write_summary(tmp, "# DONE\nsecond attempt with tests\n")
            run_once(tmp, st, env)
            c = gas_find(gas, "complete")
            assert "second attempt" in c["result_summary"], c
            rec = one_record(tmp)
            assert rec["state"] == "REPORTED" and rec["rerun_count"] == 1, rec
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_max_reruns():
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            s = json.loads(st.read_text())
            s["bridge"]["max_reruns"] = 1
            st.write_text(json.dumps(s))
            gas.queue.append(dict(TASK))
            run_once(tmp, st, env)
            task_queue.set_status(1, "COMPLETED")
            write_summary(tmp, "# DONE\nv1\n")
            run_once(tmp, st, env)
            t = dict(TASK)
            t["review_comment"] = "fix A"
            gas.queue.append(t)
            run_once(tmp, st, env)
            assert one_record(tmp)["rerun_count"] == 1
            task_queue.set_status(2, "COMPLETED")
            write_summary(tmp, "# DONE\nv2\n")
            run_once(tmp, st, env)
            t2 = dict(TASK)
            t2["review_comment"] = "fix B"
            gas.queue.append(t2)
            run_once(tmp, st, env)
            f = gas_find(gas, "fail")
            assert "send-back limit exceeded" in f["error_log"], f
            rec = one_record(tmp)
            assert rec["state"] == "DROPPED" and rec["rerun_count"] == 2, rec
            assert max(task_queue.tasks) == 2, "no Agent Task Queue task may be submitted past limit"
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_gone_complete():
    """GAS row deleted -> record must be DROPPED, not stuck in RUNNING."""
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            gas.queue.append(dict(TASK))
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            run_once(tmp, st, env)
            task_queue.set_status(1, "COMPLETED")
            write_summary(tmp, "# DONE\nwork done\n")
            gas.reject("complete", "Task not found: t1")
            r = run_once(tmp, st, env)
            out = r.stdout + r.stderr
            assert "record dropped" in out, out
            rec = one_record(tmp)
            assert rec["state"] == "DROPPED", rec

            # the fetch gate must be open again: a follow-up task is accepted
            gas.queue.append(dict(TASK, id="t2"))
            run_once(tmp, st, env)
            rows = db_records(tmp)
            assert len(rows) == 2, rows
            assert rows[1]["gas_task_id"] == "t2", rows[1]
            assert rows[1]["state"] == "RUNNING", rows[1]
            assert rows[1]["queue_task_id"] == 2, rows[1]
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_gone_fail():
    """Same permanent rejection on the fail path."""
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            gas.queue.append(dict(TASK))
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            run_once(tmp, st, env)
            task_queue.set_status(1, "FAILED", error="boom")
            gas.reject("fail", "Task not found: t1")
            r = run_once(tmp, st, env)
            assert "record dropped" in (r.stdout + r.stderr)
            rec = one_record(tmp)
            assert rec["state"] == "DROPPED", rec
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_transient_recovers():
    """A temporary rejection must be retried, not dropped."""
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            gas.queue.append(dict(TASK))
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            run_once(tmp, st, env)
            task_queue.set_status(1, "COMPLETED")
            write_summary(tmp, "# DONE\nwork done\n")
            gas.reject("complete", "Internal Server Error", times=1)
            run_once(tmp, st, env)
            rec = one_record(tmp)
            assert rec["state"] == "RUNNING", rec
            assert rec["report_attempts"] == 1, rec
            run_once(tmp, st, env)
            assert gas_find(gas, "complete")["task_id"] == "t1"
            rec = one_record(tmp)
            assert rec["state"] == "REPORTED", rec
            assert rec["report_attempts"] == 1, rec
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_report_retry_limit():
    """Escape hatch: a record that can never be reported must not wedge the bridge."""
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            s = json.loads(st.read_text())
            s["bridge"]["max_report_attempts"] = 2
            st.write_text(json.dumps(s))
            gas.queue.append(dict(TASK))
            run_once(tmp, st, env)
            task_queue.set_status(1, "COMPLETED")
            write_summary(tmp, "# DONE\nwork done\n")
            gas.reject("complete", "Internal Server Error", times=10)
            run_once(tmp, st, env)
            rec = one_record(tmp)
            assert rec["state"] == "RUNNING", rec
            assert rec["report_attempts"] == 1, rec
            r = run_once(tmp, st, env)
            out = r.stdout + r.stderr
            assert "still unreported after 2 attempts" in out, out
            rec = one_record(tmp)
            assert rec["state"] == "DROPPED", rec
            assert rec["report_attempts"] == 2, rec
            assert "giving up after 2 report attempts" in (rec["error"] or ""), rec
            # gate reopened
            gas.queue.append(dict(TASK, id="t2"))
            run_once(tmp, st, env)
            assert len(db_records(tmp)) == 2
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_instant_complete():
    """A task that finishes in Agent Task Queue right away must be reported in the same run.

    Regression guard for the "status stays in_progress" incident: tick() polls
    before it submits, so without a post-submit re-poll a task that completed
    within the same run would be left in RUNNING until the next invocation.
    """
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            task_queue.initial_status = "COMPLETED"
            task_queue.on_add = lambda tid, t: write_summary(tmp, "# DONE\ninstant work\n")
            gas.queue.append(dict(TASK))
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            run_once(tmp, st, env)
            rec = one_record(tmp)
            assert rec["state"] == "REPORTED", rec
            assert rec["report_attempts"] == 0, rec
            assert gas_find(gas, "complete")["task_id"] == "t1"
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_gas_response_logged():
    """The GAS response body must be visible so a report can be verified."""
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            gas.queue.append(dict(TASK))
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            run_once(tmp, st, env)
            task_queue.set_status(1, "COMPLETED")
            write_summary(tmp, "# DONE\nwork done\n")
            r = run_once(tmp, st, env)
            out = r.stdout + r.stderr
            log = (tmp / "data" / "bridge.log").read_text(encoding="utf-8")
            assert "GAS complete response for t1:" in log, log
            assert '"success": true' in log, log
            assert "reported COMPLETE for t1" in out, out
            # long echoed strings must be trimmed, never dumped raw
            assert len(bridge_mod.brief({"result_summary": "x" * 5000})) <= 420
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_once_warns_when_running():
    """`once` must state explicitly that a RUNNING task is not yet reported."""
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            gas.queue.append(dict(TASK))
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            run_once(tmp, st, env)
            r = run_once(tmp, st, env)
            out = r.stdout
            assert "[RUNNING] gas=t1" in out, out
            assert "NOT been reported to AppSheet" in out, out
            assert "run.bat start" in out, out
            assert one_record(tmp)["state"] == "RUNNING"
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_once_wait_flag():
    """`once --wait N` blocks until nothing is RUNNING, with progress output."""
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            task_queue.initial_status = "COMPLETED"
            task_queue.on_add = lambda tid, t: write_summary(tmp, "# DONE\ninstant\n")
            gas.queue.append(dict(TASK))
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            r = run_once(tmp, st, env, extra=["--wait", "5"])
            assert r.returncode == 0, r.stdout + r.stderr
            assert one_record(tmp)["state"] == "REPORTED"
            assert "0 running" in r.stdout, r.stdout
            assert "still RUNNING in Agent Task Queue" not in r.stdout, r.stdout
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_task_folder():
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        gas, task_queue = MockGas(), MockQueue()
        gas.start(); task_queue.start()
        try:
            env = make_env(tmp, gas.url)
            st = make_settings(tmp, task_queue.base_url)
            cfg = json.loads(st.read_text())
            cfg["agent"]["task_root"] = "gas_tasks"
            cfg["agent"]["workspace_local_dir"] = str(tmp / "ws")
            st.write_text(json.dumps(cfg))
            task = dict(TASK, serial_no="20261221001", title="小説/執筆?", target_repo_path="")
            gas.queue.append(dict(task))
            run_once(tmp, st, env)
            name = "20261221001_小説_執筆_"
            folder = tmp / "ws" / "gas_tasks" / name
            assert folder.is_dir(), list((tmp / "ws").rglob("*"))
            prompt = task_queue.prompts[1]
            assert f"Task folder: /workspace/gas_tasks/{name}\n" in prompt, prompt
            assert "- serial_no:" not in prompt
            assert task_queue.tasks[1]["expect_file"] == f"/workspace/gas_tasks/{name}/summary.md"

            (folder / "summary.md").write_text("# DONE\nfirst\n")
            task_queue.set_status(1, "COMPLETED")
            run_once(tmp, st, env)
            assert gas_find(gas, "complete")["target_repo_path"] == str(folder)

            # rerun with an edited title keeps the same folder
            gas.queue.append(dict(task, title="別の題名", review_comment="直して",
                                  target_repo_path=str(folder)))
            run_once(tmp, st, env)
            assert f"/workspace/gas_tasks/{name}/summary.md" == task_queue.tasks[2]["expect_file"]
            assert len(list((folder / "archive").glob("summary_*.md"))) == 1
            task_queue.set_status(2, "FAILED", error="boom")
            run_once(tmp, st, env)
            assert gas_find(gas, "fail")["target_repo_path"] == str(folder)

            # a folder named by a person is used as is and not written back
            gas.queue.append(dict(TASK, id="t2", target_repo_path="my-app"))
            run_once(tmp, st, env)
            assert "Target folder: /workspace/my-app\n" in task_queue.prompts[3]
            assert "Task folder:" not in task_queue.prompts[3]
            assert task_queue.tasks[3]["expect_file"].endswith("data/summaries/t2.md")
            (tmp / "data" / "summaries" / "t2.md").write_text("# DONE\n")
            task_queue.set_status(3, "COMPLETED")
            run_once(tmp, st, env)
            assert "target_repo_path" not in gas_find(gas, "complete")

            # outside the workspace: fail without submitting
            gas.queue.append(dict(TASK, id="t3", target_repo_path="D:\\other"))
            run_once(tmp, st, env)
            assert len(task_queue.prompts) == 3
            assert "inside the workspace" in gas_find(gas, "fail")["error_log"]

            b = bridge_mod.Bridge({"agent": {"workspace_local_dir": "/mnt/c/Users/x/ws"}},
                                  None, None, None, tmp)
            for v in ("C:\\users\\X\\ws\\a\\b", "/workspace/a/b",
                      "/mnt/c/Users/x/ws/a/b/", "a\\b"):
                assert b.resolve_target(v)[1] == "/workspace/a/b", v
            for v in ("../a", "/etc", "/workspace", "a/../../b"):
                try:
                    b.resolve_target(v)
                    raise AssertionError("accepted " + v)
                except ValueError:
                    pass

            assert bridge_mod.display_path("/mnt/c/Users/x/a") == "C:\\Users\\x\\a"
        finally:
            gas.shutdown(); task_queue.shutdown()


def scenario_appsheet_only_fields():
    fields, extras = bridge_mod.extract_task_fields(
        {"task_id": "a1", "title": "t", "preset_id": "P001", "due_date": "2027-01-01"})
    assert fields["title"] == "t"
    assert "preset_id" not in extras, extras
    assert extras == {"due_date": "2027-01-01"}, extras


SCENARIOS = [
    scenario_appsheet_only_fields,
    scenario_idle,
    scenario_success,
    scenario_failed_summary,
    scenario_queue_failed,
    scenario_submit_fail,
    scenario_recovery,
    scenario_waiting_approval,
    scenario_no_id,
    scenario_rerun,
    scenario_max_reruns,
    scenario_gone_complete,
    scenario_gone_fail,
    scenario_transient_recovers,
    scenario_report_retry_limit,
    scenario_instant_complete,
    scenario_gas_response_logged,
    scenario_once_warns_when_running,
    scenario_once_wait_flag,
    scenario_task_folder,
]


def main() -> int:
    failed = 0
    for s in SCENARIOS:
        try:
            s()
            print(f"PASS  {s.__name__}")
        except AssertionError as e:
            failed += 1
            print(f"FAIL  {s.__name__}: {e}")
        except Exception as e:
            failed += 1
            print(f"ERROR {s.__name__}: {type(e).__name__}: {e}")
    print(f"\n{len(SCENARIOS) - failed}/{len(SCENARIOS)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
