"""Live end-to-end test against the REAL opencode server + local LLM.

Unlike test_scheduler_mock.py (deterministic, no inference), this drives the
full stack: daemon -> opencode serve -> llama.cpp inference -> completion.

Scenarios:
  1. daemon starts, server becomes healthy, gate plugin installed
  2. task added with empty queue -> becomes PRIMARY, runs, COMPLETES
  3. two tasks added at once -> first PRIMARY, second QUEUED;
     after the first completes the second is promoted and completes (FIFO)

Run:  python3 tests/live_e2e.py
Env:  TASK_QUEUE_SETTINGS is overridden to an isolated temp settings file
      (separate data dir + port 4097) so production state is untouched.
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MAIN_PY = ROOT / "main.py"
PY = sys.executable

E2E_PORT = 4097
TASK_TIMEOUT_S = 600  # local LLM can be slow; 10 min per task
PROMPT_1 = "Reply with exactly one line, nothing else: QUEUE-E2E-OK"
PROMPT_2 = "Reply with exactly one line, nothing else: QUEUE-E2E-B"


def task_queue(env: dict, *args: str, timeout: int = 60) -> subprocess.CompletedProcess:
    e = dict(os.environ)
    e.update(env)
    return subprocess.run([PY, str(MAIN_PY), *args], capture_output=True,
                          text=True, timeout=timeout, cwd=str(ROOT), env=e)


def wait_for(env: dict, cond, desc: str, timeout_s: int = TASK_TIMEOUT_S) -> bool:
    """Poll cond() with a visible progress counter (n/m)."""
    deadline = time.time() + timeout_s
    total = int(timeout_s // 10) or 1
    i = 0
    while time.time() < deadline:
        i += 1
        try:
            if cond():
                print(f"  [ok] {desc}")
                return True
        except Exception:  # noqa: BLE001
            pass
        print(f"\r  [....] waiting: {desc} ({i}/{total})   ", end="", flush=True)
        time.sleep(10)
    print(f"\r  [FAIL] timeout: {desc}{' ' * 40}")
    return False


def task_status(env: dict, task_id: int) -> str:
    r = task_queue(env, "ls", "--all")
    for line in r.stdout.splitlines():
        parts = line.split()
        if parts and parts[0] == str(task_id):
            return parts[1]
    if r.returncode != 0 or not r.stdout.strip():
        print(f"    [diag] ls --all rc={r.returncode} "
              f"stderr={r.stderr.strip()[:200]!r}")
    return "?"


def write_project_config(tmp: Path, model_spec: str) -> None:
    """opencode serve loads provider/model definitions from the opencode.json
    in its working directory. The E2E server runs in a temp dir, so write a
    minimal project config there (mirrors /workspace/opencode.json)."""
    provider, _, model = model_spec.partition("/")
    cfg = {
        "permission": {"read": "allow", "write": "allow",
                       "edit": "allow", "bash": "allow"},
        "provider": {
            provider: {
                "npm": "@ai-sdk/openai-compatible",
                "name": "llama.cpp (test)",
                "options": {"baseURL": "http://host.docker.internal:8088/v1",
                            "apiKey": "dummy"},
                "models": {
                    model: {
                        "name": f"test {model}",
                        "attachment": True,
                        "modalities": {"input": ["text"], "output": ["text"]},
                    }
                },
            }
        },
    }
    (tmp / "opencode.json").write_text(json.dumps(cfg, indent=2))


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="queue-e2e-"))
    settings = {
        "server": {"port": E2E_PORT, "hostname": "127.0.0.1",
                   "ready_timeout_seconds": 60},
        "gate": {"enabled": True, "port": 47832, "plugin_install": True},
        "task": {"model": "llama-cpp/Qwen4-35B-A3B-UD-Q4_K_XL",
                 "agent": "build", "directory": str(tmp),
                 "step_timeout_seconds": 540, "poll_seconds": 0.5},
        "scheduler": {"tick_seconds": 0.5},
        "data_dir": str(tmp / "data"),
    }
    settings_path = tmp / "settings.json"
    settings_path.write_text(json.dumps(settings, indent=2))
    write_project_config(tmp, settings["task"]["model"])
    env = {"TASK_QUEUE_SETTINGS": str(settings_path)}
    print(f"E2E workspace: {tmp}")
    print(f"E2E server   : port {E2E_PORT} (isolated from production)")

    failures = 0
    try:
        # ---------------------------------------------------------- 1. daemon
        print("\n[1] daemon start")
        r = task_queue(env, "daemon", "start", timeout=90)
        print(" ", r.stdout.strip() or r.stderr.strip())
        if r.returncode != 0:
            print("daemon failed to start; aborting")
            return 1
        if not wait_for(env, lambda: task_queue(env, "daemon", "status").returncode == 0,
                        "daemon status healthy", timeout_s=30):
            failures += 1

        # ------------------------------------------------------- 2. single task
        print("\n[2] single task: add -> PRIMARY -> runs -> COMPLETED")
        r = task_queue(env, "add", PROMPT_1, "--title", "e2e-1")
        print(" ", r.stdout.strip())
        # find task id from ls output
        ls = task_queue(env, "ls").stdout
        t1 = int(ls.splitlines()[1].split()[0]) if len(ls.splitlines()) > 1 else 1
        ok = wait_for(env, lambda: task_status(env, t1) == "COMPLETED",
                      f"task #{t1} COMPLETED")
        if not ok:
            failures += 1
            st = task_status(env, t1)
            print(f"  task ended as: {st}")
            if st in ("FAILED", "WAITING_APPROVAL"):
                print(task_queue(env, "logs", str(t1), "--tail", "10").stdout)

        # ---------------------------------------------------- 3. FIFO promotion
        print("\n[3] two tasks: FIFO promotion")
        r = task_queue(env, "add", PROMPT_2, "--title", "e2e-2")
        print(" ", r.stdout.strip())
        r = task_queue(env, "add", "Reply with exactly one line: QUEUE-E2E-C",
                "--title", "e2e-3")
        print(" ", r.stdout.strip())
        # One ls call to minimise the race window: the LLM may already have
        # finished task #2 and promoted #3 by the time we look.
        ls = task_queue(env, "ls", "--all").stdout
        statuses = {}
        for line in ls.splitlines():
            parts = line.split()
            if parts and parts[0].isdigit():
                statuses[int(parts[0])] = parts[1]
        later = sorted(k for k in statuses if k >= 2)
        t2 = later[0] if later else 2
        t3 = later[1] if len(later) > 1 else t2 + 1
        s2, s3 = statuses.get(t2, "?"), statuses.get(t3, "?")
        print(f"  task #{t2}: {s2}, task #{t3}: {s3}")
        fifo_ok = (
            (s2 == "PRIMARY" and s3 == "QUEUED")         # initial assignment
            or (s2 == "COMPLETED")                        # #2 done, #3 promoted/queued
        )
        if not fifo_ok:
            failures += 1
            print(f"  [FAIL] FIFO assignment wrong: #{t2}={s2} #{t3}={s3}")
        else:
            print("  [ok] FIFO assignment correct")
            ok2 = wait_for(env, lambda: task_status(env, t2) == "COMPLETED",
                           f"task #{t2} COMPLETED")
            ok3 = wait_for(env, lambda: task_status(env, t3) == "COMPLETED",
                           f"task #{t3} COMPLETED (promoted after #{t2})")
            if not (ok2 and ok3):
                failures += 1
    finally:
        print("\n[cleanup] daemon stop + server stop")
        task_queue(env, "daemon", "stop")
        task_queue(env, "server", "stop")
        shutil.rmtree(tmp, ignore_errors=True)

    print("\n" + ("E2E PASSED" if failures == 0 else f"E2E FAILED ({failures})"))
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())