"""SQLite job store for dgxq."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path

TERMINAL = ("done", "failed", "cancelled", "lost")

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project TEXT,
    owner TEXT,
    label TEXT,
    priority INTEGER NOT NULL DEFAULT 0,
    argv TEXT NOT NULL,
    cwd TEXT,
    env TEXT,
    timeout REAL,
    timed INTEGER NOT NULL DEFAULT 0,
    model TEXT,
    ollama_url TEXT,
    state TEXT NOT NULL,
    reason TEXT,
    exit_code INTEGER,
    pid INTEGER,
    pid_start TEXT,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    queued_at REAL NOT NULL,
    started_at REAL,
    ended_at REAL,
    metrics TEXT
);
CREATE INDEX IF NOT EXISTS jobs_state ON jobs (state, priority, id);
"""


class Store:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._db = sqlite3.connect(str(self.path), check_same_thread=False, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.executescript(SCHEMA)

    # -- views ---------------------------------------------------------

    @staticmethod
    def view(row: sqlite3.Row | None) -> dict | None:
        if row is None:
            return None
        job = dict(row)
        job["argv"] = json.loads(job["argv"])
        job["env"] = json.loads(job["env"]) if job["env"] else {}
        job["metrics"] = json.loads(job["metrics"]) if job["metrics"] else {}
        job["timed"] = bool(job["timed"])
        job["cancel_requested"] = bool(job["cancel_requested"])
        now = time.time()
        job["queue_wait_s"] = round((job["started_at"] or now) - job["queued_at"], 3)
        if job["started_at"]:
            job["run_s"] = round((job["ended_at"] or now) - job["started_at"], 3)
        else:
            job["run_s"] = None
        return job

    # -- writes --------------------------------------------------------

    def submit(self, *, argv, project=None, owner=None, label=None, priority=0, cwd=None,
               env=None, timeout=None, timed=False, model=None, ollama_url=None) -> int:
        with self._lock:
            cur = self._db.execute(
                "INSERT INTO jobs (project, owner, label, priority, argv, cwd, env, timeout, timed,"
                " model, ollama_url, state, queued_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,'queued',?)",
                (project, owner, label, int(priority), json.dumps(list(argv)), cwd,
                 json.dumps(env or {}), timeout, 1 if timed else 0, model, ollama_url, time.time()),
            )
            return int(cur.lastrowid)

    def claim(self, job_id: int) -> bool:
        """Move a queued job to running. False if it was cancelled in the meantime."""
        with self._lock:
            cur = self._db.execute(
                "UPDATE jobs SET state='running', started_at=? WHERE id=? AND state='queued'",
                (time.time(), job_id),
            )
            return cur.rowcount == 1

    def set_pid(self, job_id: int, pid: int, pid_start: str | None) -> None:
        with self._lock:
            self._db.execute("UPDATE jobs SET pid=?, pid_start=? WHERE id=?", (pid, pid_start, job_id))

    def set_metrics(self, job_id: int, metrics: dict) -> None:
        with self._lock:
            self._db.execute("UPDATE jobs SET metrics=? WHERE id=?", (json.dumps(metrics), job_id))

    def finish(self, job_id: int, state: str, exit_code: int | None, reason: str | None = None) -> None:
        with self._lock:
            self._db.execute(
                "UPDATE jobs SET state=?, exit_code=?, reason=?, ended_at=? WHERE id=?",
                (state, exit_code, reason, time.time(), job_id),
            )

    def request_cancel(self, job_id: int) -> str | None:
        """Returns the resulting state, 'cancelling' for a running job, or None if unknown."""
        with self._lock:
            row = self._db.execute("SELECT state FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row is None:
                return None
            if row["state"] == "queued":
                self._db.execute(
                    "UPDATE jobs SET state='cancelled', reason='cancelled while queued', ended_at=?"
                    " WHERE id=? AND state='queued'",
                    (time.time(), job_id),
                )
                return "cancelled"
            if row["state"] == "running":
                self._db.execute("UPDATE jobs SET cancel_requested=1 WHERE id=?", (job_id,))
                return "cancelling"
            return row["state"]

    # -- reads ---------------------------------------------------------

    def get(self, job_id: int) -> dict | None:
        with self._lock:
            return self.view(self._db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone())

    def next_queued(self) -> dict | None:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM jobs WHERE state='queued' ORDER BY priority DESC, id ASC LIMIT 1"
            ).fetchone()
            return self.view(row)

    def running(self) -> list[dict]:
        with self._lock:
            rows = self._db.execute("SELECT * FROM jobs WHERE state='running' ORDER BY id").fetchall()
            return [self.view(r) for r in rows]

    def queued(self) -> list[dict]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM jobs WHERE state='queued' ORDER BY priority DESC, id ASC"
            ).fetchall()
            jobs = [self.view(r) for r in rows]
        for position, job in enumerate(jobs, start=1):
            job["position"] = position
        return jobs

    def recent(self, limit: int = 10, project: str | None = None) -> list[dict]:
        marks = ",".join("?" for _ in TERMINAL)
        sql = f"SELECT * FROM jobs WHERE state IN ({marks})"
        args: list = list(TERMINAL)
        if project:
            sql += " AND project=?"
            args.append(project)
        sql += " ORDER BY id DESC LIMIT ?"
        args.append(int(limit))
        with self._lock:
            return [self.view(r) for r in self._db.execute(sql, args).fetchall()]

    def is_cancel_requested(self, job_id: int) -> bool:
        with self._lock:
            row = self._db.execute("SELECT cancel_requested FROM jobs WHERE id=?", (job_id,)).fetchone()
            return bool(row and row["cancel_requested"])
