"""Atomic watchdog_status.json + JSONL events."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

from .config import events_path, status_path


def read_status() -> dict[str, Any]:
    path = status_path()
    if not path.exists():
        return {"state": "unknown"}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"state": "unknown", "error": "corrupt status file"}


def write_status(data: dict[str, Any]) -> None:
    path = status_path()
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    data = dict(data)
    data["updated_at"] = time.time()
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def append_event(kind: str, summary: str, **extra: Any) -> None:
    path = events_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    row = {"ts": time.time(), "kind": kind, "summary": summary, **extra}
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(row) + "\n")


def merge_status(**fields: Any) -> dict[str, Any]:
    cur = read_status()
    cur.update(fields)
    write_status(cur)
    return cur
