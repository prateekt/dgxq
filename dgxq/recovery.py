"""Open the queue database, recovering it if it is corrupt.

A corrupt database is moved aside (queue.db.corrupt-<time>, with its -wal and -shm files) and the newest daily
backup is restored in its place. With no backup, a fresh database starts. Either way the event is recorded, so an
operator sees that history was lost and from when.
"""

from __future__ import annotations

import shutil
import sqlite3
import time
from pathlib import Path

from .store import Store


def open_store(home, clock=time.time) -> tuple[Store, dict]:
    home = Path(home)
    path = home / "queue.db"
    try:
        store = Store(path, clock=clock)
        healthy = store.integrity_ok()
    except sqlite3.DatabaseError:
        store, healthy = None, False
    if healthy:
        return store, {"recovered": False}
    if store is not None:
        store.close()
    stamp = int(clock())
    moved = []
    for suffix in ("", "-wal", "-shm"):
        source = Path(str(path) + suffix)
        if source.exists():
            target = Path(f"{path}.corrupt-{stamp}{suffix}")
            source.rename(target)
            moved.append(str(target))
    backups = sorted((home / "backups").glob("queue-*.db")) if (home / "backups").is_dir() else []
    restored_from = None
    if backups:
        shutil.copyfile(backups[-1], path)
        restored_from = str(backups[-1])
    store = Store(path, clock=clock)
    detail = {"recovered": True, "moved_aside": moved, "restored_from": restored_from}
    store.add_event("alert", "db_recovered",
                    "queue database was corrupt: moved aside" + (f", restored from {Path(restored_from).name}"
                                                                 if restored_from else ", started empty"),
                    detail)
    return store, detail
