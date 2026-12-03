"""Webhook alerts. When DGXQ_WEBHOOK_URL is set, every alert event is POSTed as JSON, from a background thread, so a slow
or broken receiver never slows the queue. Delivery failures are logged, not retried."""

from __future__ import annotations

import json
import os
import threading
import urllib.request

from .worker import log


def post(url: str, payload: dict, timeout: float = 5.0) -> bool:
    data = json.dumps(payload).encode()
    req = urllib.request.Request(url, data=data, method="POST", headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout):
            return True
    except Exception as exc:  # the receiver is someone else's service: never let it break the queue
        log(f"webhook delivery failed: {exc!r}")
        return False


def notifier(url: str | None = None):
    """A function to hand to Store.on_event. None when no URL is configured."""
    url = url or os.environ.get("DGXQ_WEBHOOK_URL")
    if not url:
        return None

    def notify(event: dict) -> None:
        if event.get("severity") == "alert":
            threading.Thread(target=post, args=(url, {"event": event}), daemon=True,
                             name="dgxq-webhook").start()

    return notify
