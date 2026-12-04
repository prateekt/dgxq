"""Webhook notifications. Set DGXQ_WEBHOOK_URL and these events are delivered from a background thread, so a slow or
broken receiver never slows the queue. Delivery failures are logged, not retried.

What is sent:
  - every alert-severity event (residue left, unload failed, lane stuck, scheduler error ...);
  - the end of any job submitted with --notify, whatever its outcome;
  - any other event kind named in DGXQ_WEBHOOK_KINDS (comma separated, `*` for everything), for example
    `queue_empty,hold_expiring`.

DGXQ_WEBHOOK_FORMAT picks the body: `json` (default: {"text": one line, "event": {...}}, which Slack and Mattermost
incoming webhooks accept) or `text` (the one line as the body, with Title and Priority headers, which ntfy accepts)."""

from __future__ import annotations

import json
import os
import threading
import urllib.request

from .worker import log

PRIORITY = {"alert": "high", "warn": "default", "info": "low"}


def summary(event: dict) -> str:
    return f"[dgxq {event.get('severity', 'info')}] {event.get('message', '')}"


def post(url: str, payload: dict, timeout: float = 5.0, fmt: str = "json") -> bool:
    event = payload.get("event") or {}
    if fmt == "text":
        data = summary(event).encode()
        headers = {"Content-Type": "text/plain; charset=utf-8", "Title": f"dgxq {event.get('kind', 'event')}",
                   "Priority": PRIORITY.get(event.get("severity"), "default")}
    else:
        data = json.dumps({"text": summary(event), **payload}).encode()
        headers = {"Content-Type": "application/json"}
    req = urllib.request.Request(url, data=data, method="POST", headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout):
            return True
    except Exception as exc:  # the receiver is someone else's service: never let it break the queue
        log(f"webhook delivery failed: {exc!r}")
        return False


def wanted(event: dict, kinds=()) -> bool:
    """Whether an event goes to the webhook."""
    if event.get("severity") == "alert":
        return True
    data = event.get("data") or {}
    if event.get("kind") == "job_finished" and data.get("notify"):
        return True
    return "*" in kinds or event.get("kind") in kinds


def notifier(url: str | None = None, kinds=None, fmt: str | None = None):
    """A function to hand to Store.on_event. None when no URL is configured."""
    url = url or os.environ.get("DGXQ_WEBHOOK_URL")
    if not url:
        return None
    if kinds is None:
        kinds = [k.strip() for k in os.environ.get("DGXQ_WEBHOOK_KINDS", "").split(",") if k.strip()]
    fmt = (fmt or os.environ.get("DGXQ_WEBHOOK_FORMAT") or "json").lower()

    def notify(event: dict) -> None:
        if wanted(event, kinds):
            threading.Thread(target=post, args=(url, {"event": event}), kwargs={"fmt": fmt}, daemon=True,
                             name="dgxq-webhook").start()

    return notify
