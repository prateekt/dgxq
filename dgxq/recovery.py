"""Open the queue database, recovering it if it is corrupt.

A corrupt database is moved aside (queue.db.corrupt-<time>, with its -wal and -shm files) and the newest daily
backup is restored in its place. With no backup, a fresh database starts. Either way the event is recorded, so an
operator sees that history was lost and from when.
"""

from __future__ import annotations

import os
import shutil
import sqlite3
import time
from pathlib import Path

from .store import Store

_TRANSIENT_MARKERS = ("locked", "busy", "readonly", "read-only", "disk", "full", "i/o error", "unable to open")


def _is_transient(exc: sqlite3.DatabaseError) -> bool:
    """Transient operational errors (lock contention, disk full) are NOT corruption and must not wipe queue.db."""
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    msg = str(exc).lower()
    return any(marker in msg for marker in _TRANSIENT_MARKERS)


def _backup_healthy(path: Path) -> bool:
    try:
        conn = sqlite3.connect(str(path))
        try:
            return conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        finally:
            conn.close()
    except sqlite3.DatabaseError:
        return False


def open_store(home, clock=time.time) -> tuple[Store, dict]:
    home = Path(home)
    path = home / "queue.db"
    try:
        store = Store(path, clock=clock)
        healthy = store.integrity_ok()
    except sqlite3.DatabaseError as exc:
        if _is_transient(exc):
            raise
        store, healthy = None, False
    if healthy:
        return store, {"recovered": False}
    if store is not None:
        store.close()
    stamp = int(clock())
    suffix_tag = f"{stamp}"
    n = 1
    while Path(f"{path}.corrupt-{suffix_tag}").exists():
        suffix_tag = f"{stamp}-{n}"
        n += 1
    moved = []
    for suffix in ("", "-wal", "-shm"):
        source = Path(str(path) + suffix)
        if source.exists():
            target = Path(f"{path}.corrupt-{suffix_tag}{suffix}")
            source.rename(target)
            moved.append(str(target))
    backups = sorted((home / "backups").glob("queue-*.db")) if (home / "backups").is_dir() else []
    restored_from = None
    for candidate in reversed(backups):
        if not _backup_healthy(candidate):
            continue
        tmp = path.with_name(path.name + ".restore.tmp")
        try:
            shutil.copyfile(candidate, tmp)
            os.replace(tmp, path)
            restored_from = str(candidate)
            break
        except OSError:
            tmp.unlink(missing_ok=True)
    store = Store(path, clock=clock)
    detail = {"recovered": True, "moved_aside": moved, "restored_from": restored_from}
    store.add_event("alert", "db_recovered",
                    "queue database was corrupt: moved aside" + (f", restored from {Path(restored_from).name}"
                                                                 if restored_from else ", started empty"),
                    detail)
    return store, detail
