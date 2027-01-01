"""Configuration loading: settings.json + .env (secrets).

Real environment variables take precedence over .env values.
Non-secret operational parameters live in settings.json.
"""

import json
import os
from pathlib import Path

PKG_ROOT = Path(__file__).resolve().parent.parent

DEFAULT_SETTINGS = {
    "server": {
        "mode": "managed",  # managed: Agent Task Queue spawns `opencode serve` / external: attach to a running server
        "base_url": "",     # external mode only, e.g. http://127.0.0.1:8080
        "port": 4096,
        "hostname": "127.0.0.1",
        "ready_timeout_seconds": 60,
    },
    "gate": {
        "enabled": True,
        "bind_host": "127.0.0.1",
        "port": 47831,
        "plugin_install": True,
        "plugin_poll_ms": 300,
        "plugin_timeout_seconds": 1800,
    },
    "api": {
        "enabled": False,          # task intake HTTP API
        "bind_host": "127.0.0.1",
        "port": 47832,
        "max_prompt_chars": 20000,
    },
    "task": {
        "model": "llama-cpp/Qwen4-35B-A3B-UD-Q4_K_XL",
        "agent": "build",
        "directory": "/workspace",
        "path_map": {},  # server-side path -> Agent Task Queue-side path (external/Docker), for --expect-file
        "step_timeout_seconds": 1800,
        "poll_seconds": 0.25,
    },
    "scheduler": {
        "tick_seconds": 0.5,
        "allow_bg_when_tui_idle": False,
        "bg_permission_skip": True,
    },
    "data_dir": "data",
    "log_level": "INFO",
}


def _deep_merge(base: dict, override: dict) -> dict:
    out = dict(base)
    for k, v in override.items():
        if k in out and isinstance(out[k], dict) and isinstance(v, dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out


def load_env(env_path: Path | None = None) -> None:
    """Load .env into os.environ (real env wins). No external deps."""
    path = env_path or (PKG_ROOT / ".env")
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = val


def load_settings(settings_path: Path | None = None) -> dict:
    load_env()
    env_path = os.environ.get("TASK_QUEUE_SETTINGS")
    path = settings_path or (Path(env_path) if env_path else PKG_ROOT / "settings.json")
    merged = DEFAULT_SETTINGS
    # settings.local.json (machine specific, not committed) overrides settings.json
    for p in (path, path.with_name(path.stem + ".local.json")):
        if p.exists():
            merged = _deep_merge(merged, json.loads(p.read_text(encoding="utf-8")))
    return _deep_merge(merged, {})


def data_dir(settings: dict) -> Path:
    d = Path(settings.get("data_dir", "data"))
    if not d.is_absolute():
        d = PKG_ROOT / d
    d.mkdir(parents=True, exist_ok=True)
    return d