"""Notifications: daemon log + optional Discord webhook.

DISCORD_WEBHOOK_URL is read from the environment / .env (never hardcoded).
When unset, notifications are log-only.
"""

import json
import os
import threading
import urllib.request


class Notifier:
    def __init__(self, log=print):
        self.log = log
        self.webhook_url = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()

    def notify(self, title: str, message: str, level: str = "info") -> None:
        line = f"[{level.upper():{5}}] {title}: {message}"
        self.log(line)
        if not self.webhook_url:
            return
        t = threading.Thread(target=self._post, args=(title, message, level),
                             daemon=True)
        t.start()

    def _post(self, title: str, message: str, level: str) -> None:
        color = {"info": 3447003, "warn": 15844367, "error": 15548997}.get(level, 3447003)
        prefix = {"info": "", "warn": ":warning: ", "error": ":x: "}.get(level, "")
        payload = {
            "username": "Agent Task Queue Orchestrator",
            "embeds": [{
                "title": f"{prefix}{title}"[:256],
                "description": message[:1024],
                "color": color,
            }],
        }
        try:
            req = urllib.request.Request(
                self.webhook_url,
                data=json.dumps(payload).encode(),
                headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=10):
                pass
        except Exception as e:  # noqa: BLE001 - notifications must never crash
            self.log(f"[notify] webhook failed: {e}")