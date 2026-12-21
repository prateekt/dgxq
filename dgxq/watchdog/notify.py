"""macOS notifications + optional webhook. Never blocks hard on failure."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import urllib.request
from typing import Any


def mac_notify(title: str, message: str) -> None:
    if sys.platform != "darwin":
        return
    title = title.replace('"', '\\"')[:80]
    message = message.replace('"', '\\"')[:200]
    script = f'display notification "{message}" with title "{title}"'
    try:
        subprocess.run(["osascript", "-e", script], capture_output=True, timeout=5)
    except Exception:
        pass


def webhook_notify(event: str, payload: dict[str, Any]) -> None:
    url = os.environ.get("DGXQ_WEBHOOK_URL") or os.environ.get("DGXQ_WATCHDOG_WEBHOOK_URL")
    if not url:
        return
    body = json.dumps({"source": "dgxq-watchdog", "event": event, **payload}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        urllib.request.urlopen(req, timeout=3)
    except Exception:
        pass


def alert(title: str, message: str, event: str = "alert", **extra: Any) -> None:
    mac_notify(title, message)
    webhook_notify(event, {"title": title, "message": message, **extra})
