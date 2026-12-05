"""Crash-safe JSON lines. An append is flushed and fsynced before it returns. A reader skips a torn last line,
so a kill -9 in the middle of a write never makes the file unreadable."""

from __future__ import annotations

import json
import os
import threading
from pathlib import Path

_locks_guard = threading.Lock()
_path_locks: dict[str, threading.Lock] = {}


def _lock_for(path: Path) -> threading.Lock:
    key = str(path.resolve())
    with _locks_guard:
        lock = _path_locks.get(key)
        if lock is None:
            lock = threading.Lock()
            _path_locks[key] = lock
        return lock


def append_jsonl(path, record: dict, sync: bool = True) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(record, sort_keys=True) + "\n"
    with _lock_for(path):
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
            if sync:
                os.fsync(handle.fileno())


def read_jsonl(path) -> list[dict]:
    path = Path(path)
    if not path.exists():
        return []
    rows = []
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        try:
            value = json.loads(raw)
        except ValueError:
            continue  # a torn or partial line from a crash: ignore it
        if isinstance(value, dict):
            rows.append(value)
    return rows
