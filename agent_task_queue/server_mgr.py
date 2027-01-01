"""Lifecycle management of the shared `opencode serve` instance.

Agent Task Queue runs one shared opencode server so that:
  * the orchestrator, background tasks and (optionally) the user's TUI
    (via `opencode attach`) all live on ONE instance, which is required for
    SSE permission-event detection, and
  * the gate plugin is loaded for every session.

Auth credentials come from OPENCODE_SERVER_USERNAME / OPENCODE_SERVER_PASSWORD
environment variables (generated once and persisted in data/server_auth.json
if not already set). Secrets never live in settings.json or source code.
"""

import json
import os
import secrets
import shutil
import signal
import subprocess
import time
from pathlib import Path
from typing import Optional

from .oc_client import OCClient

GLOBAL_PLUGIN_DIR = Path.home() / ".config" / "opencode" / "plugins"


class ServerManager:
    def __init__(self, settings: dict, data_dir: Path, log=print):
        self.settings = settings
        self.data_dir = data_dir
        self.log = log
        self.info_path = data_dir / "server.json"
        self.auth_path = data_dir / "server_auth.json"
        self.token_path = data_dir / "gate_token"

    # ---------------------------------------------------------------- tokens
    def gate_token(self) -> str:
        if self.token_path.exists():
            return self.token_path.read_text().strip()
        tok = secrets.token_hex(16)
        self.token_path.write_text(tok)
        self.token_path.chmod(0o600)
        return tok

    def credentials(self) -> tuple[str, str]:
        user = os.environ.get("OPENCODE_SERVER_USERNAME")
        pw = os.environ.get("OPENCODE_SERVER_PASSWORD")
        if user and pw:
            return user, pw
        if self.auth_path.exists():
            d = json.loads(self.auth_path.read_text())
            return d["username"], d["password"]
        user = "opencode"
        pw = secrets.token_hex(16)
        self.auth_path.write_text(json.dumps({"username": user, "password": pw}))
        self.auth_path.chmod(0o600)
        return user, pw

    # --------------------------------------------------------------- serve
    def _spawn_env(self) -> dict:
        env = dict(os.environ)
        user, pw = self.credentials()
        env["OPENCODE_SERVER_USERNAME"] = user
        env["OPENCODE_SERVER_PASSWORD"] = pw
        env["TASK_GATE_TOKEN"] = self.gate_token()
        gate_cfg = self.settings.get("gate", {})
        env["TASK_GATE_URL"] = f"http://127.0.0.1:{gate_cfg.get('port', 47831)}"
        return env

    @property
    def external(self) -> bool:
        return self.settings["server"].get("mode", "managed") == "external"

    def _ensure_external(self) -> dict:
        """Attach to an already-running opencode server (e.g. in Docker).

        Never spawns/stops it and never writes credentials to disk: the
        username/password must come from OPENCODE_SERVER_USERNAME /
        OPENCODE_SERVER_PASSWORD (real env or .env)."""
        srv = self.settings["server"]
        base_url = (srv.get("base_url") or "").rstrip("/")
        if not base_url:
            raise RuntimeError("server.mode=external requires server.base_url in settings.json")
        user = os.environ.get("OPENCODE_SERVER_USERNAME", "")
        pw = os.environ.get("OPENCODE_SERVER_PASSWORD", "")
        if not (user and pw):
            raise RuntimeError("server.mode=external requires OPENCODE_SERVER_USERNAME and "
                               "OPENCODE_SERVER_PASSWORD in .env (same as the target server)")
        deadline = time.time() + float(srv.get("ready_timeout_seconds", 60))
        while True:
            if self._healthy(base_url, user, pw):
                break
            if time.time() > deadline:
                raise RuntimeError(f"external opencode server not healthy at {base_url} "
                                   f"(unreachable or bad credentials)")
            time.sleep(1.0)
        self.log(f"[server] attached to external server at {base_url}")
        info = {"base_url": base_url, "username": user, "password": pw,
                "pid": None, "reused": True, "external": True}
        # do not persist the password for external servers
        self.info_path.write_text(json.dumps(
            {k: v for k, v in info.items() if k != "password"}, default=str))
        return info

    def ensure_running(self) -> dict:
        """Return connection info {base_url, username, password, pid}.

        Reuses a healthy server described by data/server.json, otherwise
        spawns `opencode serve` and waits for readiness."""
        if self.external:
            return self._ensure_external()
        srv = self.settings["server"]
        host = srv.get("hostname", "127.0.0.1")
        port = int(srv.get("port", 4096))
        base_url = f"http://{host}:{port}"
        user, pw = self.credentials()

        if self._healthy(base_url, user, pw):
            self.log(f"[server] reuse existing server at {base_url}")
            info = {"base_url": base_url, "username": user, "password": pw,
                    "pid": self._read_pid(), "reused": True}
            self.info_path.write_text(json.dumps(info, default=str))
            return info

        opencode = shutil.which("opencode")
        if not opencode:
            raise RuntimeError("opencode executable not found in PATH")

        # Run the server in the configured task directory so that opencode
        # picks up the project config there (opencode.json defines the models).
        workdir = self.settings.get("task", {}).get("directory") or os.getcwd()
        workdir = str(Path(workdir))
        Path(workdir).mkdir(parents=True, exist_ok=True)
        self.log(f"[server] starting opencode serve on {base_url} (cwd={workdir}) ...")
        proc = subprocess.Popen(
            [opencode, "serve", "--port", str(port), "--hostname", host],
            env=self._spawn_env(),
            cwd=workdir,
            stdout=open(self.data_dir / "opencode-serve.log", "ab"),
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        (self.data_dir / "serve.pid").write_text(str(proc.pid))

        deadline = time.time() + float(srv.get("ready_timeout_seconds", 60))
        while time.time() < deadline:
            if self._healthy(base_url, user, pw):
                self.log(f"[server] ready (pid {proc.pid})")
                info = {"base_url": base_url, "username": user, "password": pw,
                        "pid": proc.pid, "reused": False}
                self.info_path.write_text(json.dumps(info, default=str))
                return info
            if proc.poll() is not None:
                raise RuntimeError(
                    f"opencode serve exited early (code {proc.poll()}); "
                    f"see {self.data_dir / 'opencode-serve.log'}")
            time.sleep(0.5)
        raise RuntimeError(f"opencode serve not ready within "
                           f"{srv.get('ready_timeout_seconds', 60)}s")

    def _healthy(self, base_url: str, user: str, pw: str) -> bool:
        try:
            c = OCClient(base_url, user, pw, timeout=4)
            return c.healthy()
        except Exception:  # noqa: BLE001
            return False

    def _read_pid(self) -> Optional[int]:
        p = self.data_dir / "serve.pid"
        try:
            return int(p.read_text().strip())
        except (FileNotFoundError, ValueError):
            return None

    def stop(self) -> bool:
        if self.external:
            self.log("[server] external mode: Agent Task Queue does not manage the server; nothing stopped")
            return False
        pid = self._read_pid()
        if pid is None:
            return False
        try:
            os.kill(pid, signal.SIGTERM)
            self.log(f"[server] sent SIGTERM to serve pid {pid}")
            (self.data_dir / "serve.pid").unlink(missing_ok=True)
            return True
        except ProcessLookupError:
            (self.data_dir / "serve.pid").unlink(missing_ok=True)
            return False

    # --------------------------------------------------------------- plugin
    def install_plugin(self, plugin_src: Path) -> bool:
        """Copy task-queue-gate.js into ~/.config/opencode/plugins/ (auto-discovered).

        Returns True when the installed content changed (server restart then
        required to pick it up)."""
        if not plugin_src.exists():
            self.log(f"[plugin] source not found: {plugin_src}")
            return False
        GLOBAL_PLUGIN_DIR.mkdir(parents=True, exist_ok=True)
        dest = GLOBAL_PLUGIN_DIR / "task-queue-gate.js"
        new_content = plugin_src.read_text(encoding="utf-8")
        if dest.exists() and dest.read_text(encoding="utf-8") == new_content:
            return False
        if dest.exists():
            shutil.copy2(dest, dest.with_suffix(".js.bak"))
        dest.write_text(new_content, encoding="utf-8")
        self.log(f"[plugin] installed {dest}")
        return True

    def uninstall_plugin(self) -> bool:
        dest = GLOBAL_PLUGIN_DIR / "task-queue-gate.js"
        if dest.exists():
            dest.unlink()
            self.log(f"[plugin] removed {dest}")
            return True
        return False