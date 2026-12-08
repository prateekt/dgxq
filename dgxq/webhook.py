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
import queue
import threading
import urllib.parse
import urllib.request

from .worker import log

PRIORITY = {"alert": "high", "warn": "default", "info": "low"}
MAX_WEBHOOK_QUEUE = 256


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_OPENER = urllib.request.build_opener(_NoRedirect)


def _clean_header(text: str) -> str:
    return str(text or "").replace("\r", " ").replace("\n", " ").strip()[:200]


def _valid_url(url: str) -> bool:
    parsed = urllib.parse.urlsplit(url or "")
    return parsed.scheme in ("http", "https") and bool(parsed.hostname)


def summary(event: dict) -> str:
    return f"[dgxq {event.get('severity', 'info')}] {event.get('message', '')}"


def _redact_url(url: str) -> str:
    """Host/path only — never log credentials or ntfy topics embedded in the URL."""
    try:
        parsed = urllib.parse.urlsplit(url or "")
        host = parsed.hostname or "?"
        scheme = parsed.scheme or "?"
        return f"{scheme}://{host}/…"
    except Exception:
        return "<redacted>"


def post(url: str, payload: dict, timeout: float = 5.0, fmt: str = "json") -> bool:
    if not _valid_url(url):
        log(f"webhook skipped: invalid url scheme for {_redact_url(url)}")
        return False
    event = payload.get("event") or {}
    if fmt == "text":
        data = summary(event).encode()
        headers = {"Content-Type": "text/plain; charset=utf-8",
                   "Title": _clean_header(f"dgxq {event.get('kind', 'event')}"),
                   "Priority": PRIORITY.get(event.get("severity"), "default")}
    else:
        data = json.dumps({"text": summary(event), **payload}).encode()
        headers = {"Content-Type": "application/json"}
    req = urllib.request.Request(url, data=data, method="POST", headers=headers)
    try:
        with _OPENER.open(req, timeout=timeout):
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
    if not url or not _valid_url(url):
        return None
    if kinds is None:
        kinds = [k.strip() for k in os.environ.get("DGXQ_WEBHOOK_KINDS", "").split(",") if k.strip()]
    fmt = (fmt or os.environ.get("DGXQ_WEBHOOK_FORMAT") or "json").lower()
    q: queue.Queue = queue.Queue(maxsize=MAX_WEBHOOK_QUEUE)
    started = threading.Event()
    start_lock = threading.Lock()

    def _sender() -> None:
        while True:
            event = q.get()
            try:
                post(url, {"event": event}, fmt=fmt)
            finally:
                q.task_done()

    def notify(event: dict) -> None:
        if not wanted(event, kinds):
            return
        if not started.is_set():
            with start_lock:
                if not started.is_set():
                    threading.Thread(target=_sender, daemon=True, name="dgxq-webhook").start()
                    started.set()
        try:
            q.put_nowait(event)
        except queue.Full:
            log("webhook queue full; dropping event")

    return notify
