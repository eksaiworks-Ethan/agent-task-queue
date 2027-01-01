"""Agent Task Queue command-line interface + daemon entry point."""

import argparse
import os
import signal
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

from . import __version__
from .config import PKG_ROOT, data_dir, load_settings
from .gate import GateHTTPServer, GatePolicy
from .intake import make_intake
from .notify import Notifier
from .oc_client import OCClient, OCError, EventWatcher, SessionStates
from .runner import RunnerManager
from .scheduler import Scheduler
from .api import TaskAPIServer, load_api_token
from .server_mgr import ServerManager
from .store import Store, TERMINAL

# ------------------------------------------------------------------ helpers


def _open_log(ddir: Path):
    path = ddir / "queue.log"

    def log(msg: str) -> None:
        line = f"{datetime.now().strftime('%H:%M:%S')} {msg}"
        print(line, flush=True)
        try:
            with open(path, "a", encoding="utf-8") as f:
                f.write(line + "\n")
        except OSError:
            pass

    return log


def _load_store(settings: dict) -> Store:
    return Store(data_dir(settings) / "queue.db")


def _client_from_info(settings: dict) -> OCClient:
    info_path = data_dir(settings) / "server.json"
    if not info_path.exists():
        raise SystemExit("Agent Task Queue server info not found. Run: run.bat daemon start")
    import json
    info = json.loads(info_path.read_text())
    user, pw = info.get("username", ""), info.get("password", "")
    if info.get("external"):  # password is never stored for external servers
        user = os.environ.get("OPENCODE_SERVER_USERNAME", user)
        pw = os.environ.get("OPENCODE_SERVER_PASSWORD", "")
    return OCClient(info["base_url"], user, pw,
                    directory=settings["task"].get("directory"))


def _daemon_pid(settings: dict):
    p = data_dir(settings) / "daemon.pid"
    try:
        return int(p.read_text().strip())
    except (FileNotFoundError, ValueError):
        return None


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except (ProcessLookupError, PermissionError):
        return False


def _fmt_age(ts) -> str:
    if not ts:
        return "-"
    s = int(time.time() - float(ts))
    if s < 60:
        return f"{s}s"
    if s < 3600:
        return f"{s // 60}m{s % 60:02d}s"
    return f"{s // 3600}h{(s % 3600) // 60:02d}m"


def _short(sid) -> str:
    return (sid or "-")[:14]


# ------------------------------------------------------------------- daemon


def cmd_daemon_foreground(args) -> int:
    settings = load_settings()
    ddir = data_dir(settings)
    log = _open_log(ddir)
    log(f"=== Agent Task Queue daemon v{__version__} starting (pid {os.getpid()}) ===")

    pid_file = ddir / "daemon.pid"
    if _daemon_pid(settings) and _pid_alive(_daemon_pid(settings)):
        raise SystemExit(f"daemon already running (pid {_daemon_pid(settings)})")
    pid_file.write_text(str(os.getpid()))

    store = _load_store(settings)
    try:
        intake = make_intake(store, settings, ddir, log=log)
    except SystemExit as e:
        log(f"[daemon] startup failed: {e}")
        pid_file.unlink(missing_ok=True)
        raise
    notifier = Notifier(log=log)
    srv = ServerManager(settings, ddir, log=log)

    # 1. plugin first, so a freshly spawned server loads it
    plugin_changed = False
    gate_cfg = settings.get("gate", {})
    if (not srv.external and gate_cfg.get("enabled", True)
            and gate_cfg.get("plugin_install", True)):
        plugin_changed = srv.install_plugin(PKG_ROOT / "plugins" / "task-queue-gate.js")

    # 2. server (restart if plugin changed under a running managed server)
    info = srv.ensure_running()
    if plugin_changed and info.get("reused") and not srv.external:
        log("[daemon] gate plugin changed -> restarting server to load it")
        srv.stop()
        time.sleep(1.5)
        info = srv.ensure_running()

    oc = OCClient(info["base_url"], info.get("username", ""),
                  info.get("password", ""),
                  directory=settings["task"].get("directory"))
    states = SessionStates()
    watcher = EventWatcher(oc, states, log=log)
    watcher.start()

    gate_policy = GatePolicy(store, states, settings)
    gate_http = None
    if gate_cfg.get("enabled", True):
        gate_http = GateHTTPServer(gate_policy, int(gate_cfg.get("port", 47831)),
                                   srv.gate_token(), log=log,
                                   host=gate_cfg.get("bind_host", "127.0.0.1"))
        gate_http.start()

    api_cfg = settings.get("api", {})
    api_http = None
    if api_cfg.get("enabled", False):
        api_http = TaskAPIServer(store, load_api_token(ddir),
                                 api_cfg.get("bind_host", "127.0.0.1"),
                                 int(api_cfg.get("port", 47832)),
                                 get_client=lambda: oc,
                                 max_prompt_chars=int(api_cfg.get("max_prompt_chars", 20000)),
                                 log=log)
        api_http.start()

    runners = RunnerManager(store, oc, states, gate_policy, notifier, settings,
                            watcher=watcher, log=log)
    scheduler = Scheduler(store, gate_policy, runners, settings, log=log)

    stop = {"flag": False}

    def _sig(_s, _f):
        stop["flag"] = True

    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT, _sig)

    log(f"[daemon] ready. server={info['base_url']} "
        f"gate={'on:' + str(gate_cfg.get('port')) if gate_http else 'off'} "
        f"strict-plugin={'yes' if gate_cfg.get('enabled') else 'no'}")
    tick = float(settings["scheduler"].get("tick_seconds", 0.5))
    if intake:
        intake.start()
    try:
        while not stop["flag"]:
            try:
                scheduler.tick()
            except Exception as e:  # noqa: BLE001
                log(f"[daemon] tick error: {e}")
            time.sleep(tick)
    finally:
        log("[daemon] shutting down ...")
        if intake:
            intake.stop()
        runners.stop_all()
        watcher.stop()
        if gate_http:
            gate_http.stop()
        if api_http:
            api_http.stop()
        pid_file.unlink(missing_ok=True)
        log("=== Agent Task Queue daemon stopped (server left running; use `run.bat server stop`) ===")
    return 0


def cmd_daemon(args) -> int:
    if args.daemon_cmd == "start":
        settings = load_settings()
        ddir = data_dir(settings)
        existing = _daemon_pid(settings)
        if existing and _pid_alive(existing):
            print(f"daemon already running (pid {existing})")
            return 0
        main_py = PKG_ROOT / "main.py"
        logf = open(ddir / "daemon-start.log", "ab")
        print("starting Agent Task Queue daemon ...", end=" ", flush=True)
        subprocess.Popen(
            [sys.executable, str(main_py), "daemon", "--foreground"],
            stdout=logf, stderr=subprocess.STDOUT,
            start_new_session=True, cwd=str(PKG_ROOT))
        for i in range(60):  # wait up to 30s, progress n/m
            time.sleep(0.5)
            print(f"\rstarting Agent Task Queue daemon ... {i + 1}/60", end="", flush=True)
            pid = _daemon_pid(settings)
            if pid and _pid_alive(pid):
                print("\rdaemon started (pid %s). log: %s" % (pid, ddir / "queue.log"))
                return 0
        print("\ndaemon failed to start; see " + str(ddir / "daemon-start.log"))
        return 1
    if args.daemon_cmd == "stop":
        settings = load_settings()
        pid = _daemon_pid(settings)
        if not pid or not _pid_alive(pid):
            print("daemon is not running")
            return 0
        os.kill(pid, signal.SIGTERM)
        for _ in range(20):
            time.sleep(0.25)
            if not _pid_alive(pid):
                break
        print(f"daemon stopped (pid {pid})")
        return 0
    if args.daemon_cmd == "status":
        settings = load_settings()
        pid = _daemon_pid(settings)
        alive = bool(pid and _pid_alive(pid))
        print(f"daemon: {'running (pid %d)' % pid if alive else 'stopped'}")
        try:
            oc = _client_from_info(settings)
            print(f"server: {oc.base_url} healthy={oc.healthy()}")
        except SystemExit:
            print("server: no server.json yet")
        store = _load_store(settings)
        qs = store.queue_stats()
        print(f"queue : {qs}")
        return 0 if alive else 1
    if args.daemon_cmd == "--foreground":
        return cmd_daemon_foreground(args)
    raise SystemExit("usage: run.bat daemon {start|stop|status}")


def cmd_server(args) -> int:
    settings = load_settings()
    srv = ServerManager(settings, data_dir(settings), log=print)
    if args.server_cmd == "stop":
        ok = srv.stop()
        print("server stopped" if ok else "no managed server (serve.pid) found")
        return 0
    if args.server_cmd == "status":
        info_path = data_dir(settings) / "server.json"
        print(info_path.read_text() if info_path.exists() else "no server.json")
        return 0
    raise SystemExit("usage: run.bat server {stop|status}")


# ---------------------------------------------------------------- task cmds


def cmd_add(args) -> int:
    settings = load_settings()
    store = _load_store(settings)
    title = args.title or (args.prompt[:60] + ("..." if len(args.prompt) > 60 else ""))
    t = store.add_task(title, args.prompt, expect_file=args.expect_file,
                       force_ask=args.force_ask)
    qs = store.queue_stats()
    if t.status == "PRIMARY":
        print(f"added task #{t.id} -> PRIMARY (starting immediately)")
    else:
        queued = [x for x in store.all_tasks() if x.status == "QUEUED"]
        pos = next((i + 1 for i, x in enumerate(queued) if x.id == t.id), len(queued))
        print(f"added task #{t.id} -> QUEUED (FIFO position {pos}/{len(queued)})")
    print(f"queue: {qs['active']} active / {qs['queued']} queued / {qs['done']} done")
    return 0


def cmd_ls(args) -> int:
    settings = load_settings()
    store = _load_store(settings)
    tasks = store.all_tasks(include_terminal=args.all)
    if not tasks:
        print("(no tasks)")
        return 0
    print(f"{'ID':>3}  {'STATUS':<17} {'ROLE':<7} {'AGE':>6}  {'SESSION':<14} "
          f"{'TITLE':<40} ERROR")
    for t in tasks:
        print(f"{t.id:>3}  {t.status:<17} {t.role:<7} {_fmt_age(t.created_at):>6}  "
              f"{_short(t.session_id):<14} {t.title[:40]:<40} "
              f"{(t.error or '')[:30]}")
    return 0


def cmd_status(args) -> int:
    settings = load_settings()
    store = _load_store(settings)
    ddir = data_dir(settings)
    pid = _daemon_pid(settings)
    alive = bool(pid and _pid_alive(pid))
    print(f"Agent Task Queue v{__version__}   daemon: {'RUNNING (pid %d)' % pid if alive else 'STOPPED'}")
    try:
        info = __import__("json").loads((ddir / "server.json").read_text())
        print(f"server: {info['base_url']}")
    except (FileNotFoundError, ValueError):
        print("server: (none)")

    primary = store.active_primary()
    if primary:
        extra = ""
        if primary.status == "WAITING_APPROVAL":
            extra = f"  permission: {primary.permission_title or '?'}"
        print(f"PRIMARY : #{primary.id} [{primary.status}] {primary.title}"
              f"  (session {_short(primary.session_id)}, {_fmt_age(primary.started_at)}){extra}")
    else:
        bound = store.bound_session()
        print(f"PRIMARY : (none){'  bound TUI: ' + bound if bound else ''}")

    waiting = [t for t in store.all_tasks(include_terminal=False)
               if t.status == "WAITING_APPROVAL"]
    if waiting:
        print("APPROVALS:")
        for t in waiting:
            print(f"  - #{t.id} [{t.role}] {t.title}  ->  run.bat approve {t.id}")
    bg = store.runnable_bg()
    chain = store.active_bg_chain()
    if chain:
        gate = GatePolicy(store, _DummyStates(), settings)
        reasons = ", ".join(
            f"#{t.id}:{t.status}" + ("" if t.status != "RUNNING_BG" else
                                      f"(gate:{gate.evaluate(t.session_id)[1]})")
            for t in chain)
        print(f"BG      : {reasons}")
    queued = [t for t in store.all_tasks(include_terminal=False)
              if t.status == "QUEUED"]
    qs = store.queue_stats()
    print(f"QUEUE   : {qs['queued']} waiting (FIFO: "
          f"{', '.join('#%d' % t.id for t in queued[:5])}"
          f"{'...' if len(queued) > 5 else ''})")
    print(f"PROGRESS: completed {qs['done']} / total {qs['done'] + qs['active']}")
    return 0


class _DummyStates:
    def get(self, sid):
        return {}


def cmd_approve(args) -> int:
    settings = load_settings()
    store = _load_store(settings)
    t = store.get(args.id)
    if t is None:
        raise SystemExit(f"task #{args.id} not found")
    if not t.permission_id:
        raise SystemExit(f"task #{args.id} has no pending permission "
                         f"(status={t.status})")
    oc = _client_from_info(settings)
    oc.respond_permission(t.session_id, t.permission_id, args.response)
    print(f"task #{args.id}: permission replied '{args.response}' "
          f"(scheduler resumes automatically)")
    return 0


def cmd_reject(args) -> int:
    args.response = "reject"
    return cmd_approve(args)


def cmd_cancel(args) -> int:
    settings = load_settings()
    store = _load_store(settings)
    t = store.cancel(args.id)
    if t is None:
        raise SystemExit(f"task #{args.id} not found")
    print(f"task #{args.id} -> CANCELLED (session aborted by runner; "
          f"next task promotes automatically)")
    return 0


def cmd_promote(args) -> int:
    settings = load_settings()
    store = _load_store(settings)
    t = store.interrupt_to_primary(args.id)
    if t is None:
        raise SystemExit(f"cannot promote task #{args.id}")
    print(f"task #{args.id} -> PRIMARY (priority interrupt; old primary "
          f"demoted to background chain)")
    return 0


def cmd_retry(args) -> int:
    settings = load_settings()
    store = _load_store(settings)
    t = store.retry(args.id)
    if t is None:
        raise SystemExit(f"task #{args.id} is not FAILED")
    print(f"task #{args.id} -> QUEUED (will resume with continuation prompt)")
    return 0


def _render_messages(msgs: list[dict]) -> None:
    for m in msgs:
        info = m.get("info", m)
        role = info.get("role", "?")
        ts = datetime.fromtimestamp(
            (info.get("time", {}).get("created", 0) or 0) / 1000).strftime("%H:%M:%S")
        print(f"--- [{ts}] {role} ---")
        for p in m.get("parts", []) or []:
            pt = p.get("type")
            if pt == "text":
                txt = (p.get("text") or "").strip()
                if txt:
                    print(txt[:2000])
            elif pt == "tool":
                state = (p.get("state") or {}).get("status", "?")
                print(f"[tool {p.get('tool', '?')} : {state}] "
                      f"{str(p.get('title', ''))[:120]}")
            elif pt == "reasoning":
                pass
        if info.get("error"):
            print(f"[error] {str(info['error'])[:300]}")


def cmd_logs(args) -> int:
    settings = load_settings()
    store = _load_store(settings)
    t = store.get(args.id)
    if t is None or not t.session_id:
        raise SystemExit(f"task #{args.id} has no session yet")
    oc = _client_from_info(settings)
    try:
        msgs = oc.list_messages(t.session_id, limit=500)
        _render_messages(msgs[max(0, len(msgs) - args.tail):])
        if not args.follow:
            return 0
        print(f"(following task #{args.id} session {t.session_id}; Ctrl-C to stop)")
        last = len(msgs)
        while True:
            time.sleep(2)
            tt = store.get(args.id)
            msgs = oc.list_messages(t.session_id, limit=500)
            if len(msgs) > last:
                _render_messages(msgs[last:])
                last = len(msgs)
                print(f"[progress] {len(msgs)} messages so far")
            if tt and tt.terminal:
                print(f"[done] task #{args.id} {tt.status}")
                return 0
    except (OCError, KeyboardInterrupt) as e:
        print(f"\nstopped: {e}")
        return 0


def cmd_sessions(args) -> int:
    settings = load_settings()
    oc = _client_from_info(settings)
    res = oc._request("GET", "/session")
    for s in res:
        print(f"{s['id']:<28} {s.get('title', '')[:50]:<50} "
              f"agent={s.get('agent', '?')}")
    return 0


def cmd_primary(args) -> int:
    settings = load_settings()
    store = _load_store(settings)
    if args.primary_cmd == "show":
        print(store.bound_session() or "(no bound TUI session; mode A)")
        return 0
    if args.primary_cmd == "clear":
        store.set_bound_session(None)
        print("TUI binding cleared (mode A: Agent Task Queue-managed PRIMARY)")
        return 0
    if args.primary_cmd == "set":
        store.set_bound_session(args.session_id)
        print(f"bound TUI session {args.session_id} as PRIMARY (mode B: "
              f"Agent Task Queue tasks run as background fillers)")
        return 0
    raise SystemExit("usage: run.bat primary {show|set <sessionID>|clear}")


def cmd_events(args) -> int:
    settings = load_settings()
    logf = data_dir(settings) / "queue.log"
    if not logf.exists():
        raise SystemExit("no daemon log yet")
    with open(logf, "r", encoding="utf-8", errors="replace") as f:
        if not args.follow:
            for line in f.readlines()[-args.tail:]:
                print(line, end="")
            return 0
        f.seek(0, os.SEEK_END)
        try:
            while True:
                line = f.readline()
                if line:
                    print(line, end="", flush=True)
                else:
                    time.sleep(0.3)
        except KeyboardInterrupt:
            pass
    return 0


# ------------------------------------------------------------------- parser


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="agent-task-queue",
        description="Agent Task Queue - task queue for OpenCode agents "
                    "(primary-first scheduling for a single-slot LLM server)")
    p.add_argument("--version", action="version", version=__version__)
    sub = p.add_subparsers(dest="cmd", required=True)

    d = sub.add_parser("daemon", help="manage the Agent Task Queue daemon")
    d.add_argument("daemon_cmd", nargs="?", default="status")
    d.add_argument("--foreground", action="store_true")

    s = sub.add_parser("server", help="manage the shared opencode server")
    s.add_argument("server_cmd", nargs="?", default="status")

    a = sub.add_parser("add", help="add a task (PRIMARY if slot free, else FIFO QUEUED)")
    a.add_argument("prompt")
    a.add_argument("--title")
    a.add_argument("--expect-file", help="mark COMPLETED only if this file exists")
    a.add_argument("--force-ask", action="store_true",
                   help="force permission prompts (for testing the approval flow)")
    a.set_defaults(func=cmd_add)

    l = sub.add_parser("ls", help="list tasks")
    l.add_argument("--all", action="store_true", help="include terminal tasks")
    l.set_defaults(func=cmd_ls)

    st = sub.add_parser("status", help="dashboard")
    st.set_defaults(func=cmd_status)

    ap = sub.add_parser("approve", help="approve a waiting permission")
    ap.add_argument("id", type=int)
    ap.add_argument("--once", dest="response", action="store_const",
                    const="once", help="allow this one time (default)")
    ap.add_argument("--always", dest="response", action="store_const",
                    const="always", help="always allow this pattern")
    ap.set_defaults(response="once", func=cmd_approve)

    rj = sub.add_parser("reject", help="reject a waiting permission")
    rj.add_argument("id", type=int)
    rj.set_defaults(func=cmd_reject)

    c = sub.add_parser("cancel", help="cancel a task")
    c.add_argument("id", type=int)
    c.set_defaults(func=cmd_cancel)

    pr = sub.add_parser("promote", help="priority interrupt: make task the PRIMARY")
    pr.add_argument("id", type=int)
    pr.set_defaults(func=cmd_promote)

    rt = sub.add_parser("retry", help="retry a FAILED task")
    rt.add_argument("id", type=int)
    rt.set_defaults(func=cmd_retry)

    lg = sub.add_parser("logs", help="show a task session's messages")
    lg.add_argument("id", type=int)
    lg.add_argument("--follow", "-f", action="store_true")
    lg.add_argument("--tail", type=int, default=20)
    lg.set_defaults(func=cmd_logs)

    se = sub.add_parser("sessions", help="list opencode sessions on the shared server")
    se.set_defaults(func=cmd_sessions)

    pm = sub.add_parser("primary", help="bind/clear an external TUI session as PRIMARY")
    pm.add_argument("primary_cmd", nargs="?", default="show")
    pm.add_argument("session_id", nargs="?")
    pm.set_defaults(func=cmd_primary)

    ev = sub.add_parser("events", help="show/follow daemon log")
    ev.add_argument("--follow", "-f", action="store_true")
    ev.add_argument("--tail", type=int, default=50)
    ev.set_defaults(func=cmd_events)

    return p


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    if args.cmd == "daemon":
        if getattr(args, "foreground", False) or args.daemon_cmd == "--foreground":
            args.daemon_cmd = "--foreground"
        return cmd_daemon(args)
    if args.cmd == "server":
        return cmd_server(args)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())