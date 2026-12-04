"""SQLite job store for dgxq.

Schema version is kept in PRAGMA user_version. Version 1 (the first release) is upgraded in place by
adding the new columns, so an existing queue.db keeps its history.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path

from . import fairness, progress, triage

DAY_S = 86400.0
TERMINAL = ("done", "failed", "cancelled", "lost")
SCHEMA_VERSION = 9

JOB_COLUMNS = {
    "project": "TEXT", "owner": "TEXT", "label": "TEXT", "priority": "INTEGER NOT NULL DEFAULT 0",
    "argv": "TEXT", "cwd": "TEXT", "env": "TEXT", "timeout": "REAL", "timed": "INTEGER NOT NULL DEFAULT 0",
    "model": "TEXT", "ollama_url": "TEXT", "state": "TEXT", "reason": "TEXT", "exit_code": "INTEGER",
    "pid": "INTEGER", "pid_start": "TEXT", "cancel_requested": "INTEGER NOT NULL DEFAULT 0",
    "queued_at": "REAL", "started_at": "REAL", "ended_at": "REAL", "metrics": "TEXT",
    # version 2
    "kind": "TEXT NOT NULL DEFAULT 'gpu'",
    "keep_warm": "REAL NOT NULL DEFAULT 0",
    "mem_floor_mb": "INTEGER",
    "stall_timeout": "REAL",
    "snapshot": "TEXT",
    "reason_tail": "TEXT",
    "after_ids": "TEXT",
    "idem_key": "TEXT",
    "resumable": "INTEGER NOT NULL DEFAULT 0",
    "attempts": "INTEGER NOT NULL DEFAULT 0",
    "max_attempts": "INTEGER NOT NULL DEFAULT 1",
    "front": "INTEGER NOT NULL DEFAULT 0",
    "max_wait": "REAL",
    "heartbeat_at": "REAL",
    "lease": "INTEGER NOT NULL DEFAULT 0",
    "needs_stack": "TEXT",
    "check_only": "INTEGER NOT NULL DEFAULT 0",
    "require_inputs": "TEXT",
    "expect_count": "INTEGER",
    "progress": "TEXT",
    "boot_id": "TEXT",
    "tag": "TEXT",
    "paused_s": "REAL NOT NULL DEFAULT 0",
    "job_dir": "TEXT",
    # version 3
    "run_started_at": "REAL",
    "allow_noisy": "INTEGER NOT NULL DEFAULT 0",
    "bench_wait": "REAL",
    # version 4
    "exit_file": "TEXT",
    # version 5: client lease in seconds (0 = none). `lease` above is an older boolean, kept for compatibility.
    "lease_s": "REAL NOT NULL DEFAULT 0",
    # version 6: tell the webhook when this job ends, whatever its outcome
    "notify": "INTEGER NOT NULL DEFAULT 0",
    # version 7: a managed checkout (repo, ref or pr) and the requirements file for its cached virtualenv
    "checkout": "TEXT",
    "requirements": "TEXT",
    # version 8: a compose stack the job needs up while it runs: {file, project, wait}
    "stack": "TEXT",
    # version 9: workflow session config {idle_s, ttl_s} and --collect CONTAINER:PATH specs
    "session": "TEXT",
    "collect": "TEXT",
}

EVENTS_SQL = """
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    severity TEXT NOT NULL,
    kind TEXT NOT NULL,
    message TEXT NOT NULL,
    data TEXT
);
CREATE TABLE IF NOT EXISTS holds (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    owner TEXT,
    reason TEXT,
    created_at REAL NOT NULL,
    until REAL NOT NULL,
    released INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS kv (
    key TEXT PRIMARY KEY,
    value TEXT
);
CREATE TABLE IF NOT EXISTS session_steps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    argv TEXT NOT NULL,
    cwd TEXT,
    env TEXT,
    timeout REAL,
    state TEXT NOT NULL,
    exit_code INTEGER,
    reason TEXT,
    queued_at REAL NOT NULL,
    started_at REAL,
    ended_at REAL,
    log_path TEXT
);
CREATE INDEX IF NOT EXISTS jobs_state ON jobs (state, priority, id);
CREATE INDEX IF NOT EXISTS session_steps_job ON session_steps (job_id, seq);
"""

JSON_FIELDS = ("argv", "env", "metrics", "snapshot", "after_ids", "require_inputs", "progress", "checkout", "stack",
               "session", "collect")


def run_seconds(job) -> float | None:
    """How long a finished job ran: from its process start (or claim) to its end, less thermal pauses."""
    start = job.get("run_started_at") or job.get("started_at")
    if not start or not job.get("ended_at"):
        return None
    return round(max(0.0, job["ended_at"] - start - (job.get("paused_s") or 0)), 1)


class Store:
    def __init__(self, path, clock=time.time):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.clock = clock
        self._lock = threading.RLock()
        self.on_event = None  # optional callback(event dict), e.g. the webhook notifier; never inside the lock
        self._db = sqlite3.connect(str(self.path), check_same_thread=False, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._migrate()

    def close(self):
        with self._lock:
            self._db.close()

    def backup(self, dest) -> Path:
        """Consistent copy of the whole database, written to a temp file, checked, then renamed into place."""
        dest = Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(dest.name + ".tmp")
        tmp.unlink(missing_ok=True)
        with self._lock:
            target = sqlite3.connect(str(tmp))
            try:
                self._db.backup(target)
            finally:
                target.close()
        check = sqlite3.connect(str(tmp))
        try:
            ok = check.execute("PRAGMA quick_check").fetchone()[0] == "ok"
        finally:
            check.close()
        if not ok:
            tmp.unlink(missing_ok=True)
            raise sqlite3.DatabaseError(f"backup to {dest} failed its integrity check")
        tmp.replace(dest)
        return dest

    # -- control: open, paused (no new starts), draining (no new starts; running jobs finish) --

    CONTROL_STATES = ("open", "paused", "draining")

    def control_state(self) -> str:
        return self.kv_get("control", "open")

    def set_control(self, state: str) -> str:
        if state not in self.CONTROL_STATES:
            raise ValueError(f"control must be one of {', '.join(self.CONTROL_STATES)}")
        self.kv_set("control", state)
        self.add_event("info", "control", f"queue control set to {state}")
        return state

    # -- hold: a person has the box. No new starts until it expires or is released. Queueing still works. --

    def hold(self, now: float | None = None) -> dict | None:
        raw = self.kv_get("hold")
        if not raw:
            return None
        held = json.loads(raw)
        now = self.clock() if now is None else now
        return held if held["until"] > now else None

    def set_hold(self, reason: str, seconds: float, by: str | None = None) -> dict:
        reason = (reason or "").strip()
        if not reason:
            raise ValueError("a hold needs a reason, shown to everyone who asks for the box")
        now = self.clock()
        held = {"reason": reason[:200], "since": now, "until": now + float(seconds), "by": by}
        self.kv_set("hold", json.dumps(held))
        self.add_event("warn", "hold", f"box held until {held['until']:.0f} by {by or 'admin'}: {held['reason']}")
        return held

    def release_hold(self) -> bool:
        had = self.hold() is not None
        self.kv_del("hold")
        if had:
            self.add_event("info", "hold", "hold released")
        return had

    # -- schema --------------------------------------------------------

    def _migrate(self):
        with self._lock:
            version = self._db.execute("PRAGMA user_version").fetchone()[0]
            exists = self._db.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='jobs'").fetchone()
            if not exists:
                cols = ",\n".join(
                    f"    {name} {kind}" for name, kind in JOB_COLUMNS.items())
                self._db.executescript(
                    "CREATE TABLE jobs (\n    id INTEGER PRIMARY KEY AUTOINCREMENT,\n" + cols + "\n);")
            else:
                have = {row["name"] for row in self._db.execute("PRAGMA table_info(jobs)")}
                for name, kind in JOB_COLUMNS.items():
                    if name not in have:
                        self._db.execute(f"ALTER TABLE jobs ADD COLUMN {name} {kind}")
            self._db.executescript(EVENTS_SQL)
            if version != SCHEMA_VERSION:
                self._db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

    def integrity_ok(self) -> bool:
        with self._lock:
            return self._db.execute("PRAGMA quick_check").fetchone()[0] == "ok"

    # -- views ---------------------------------------------------------

    def view(self, row):
        if row is None:
            return None
        job = dict(row)
        for field in JSON_FIELDS:
            value = job.get(field)
            default = {} if field in ("env", "metrics", "snapshot", "progress", "checkout", "stack", "session") else []
            job[field] = json.loads(value) if value else default
        job["timed"] = bool(job["timed"])
        job["cancel_requested"] = bool(job["cancel_requested"])
        job["resumable"] = bool(job["resumable"])
        job["lease"] = bool(job["lease"])
        job["check_only"] = bool(job["check_only"])
        job["allow_noisy"] = bool(job["allow_noisy"])
        job["notify"] = bool(job.get("notify"))
        # strict: nothing else ran on the box while this job ran. shared: other lanes may have run alongside.
        job["isolation"] = "strict" if job["kind"] == "bench" else "shared"
        now = self.clock()
        # A wall clock that stepped back (NTP, resume from suspend) must not produce a negative duration.
        job["queue_wait_s"] = round(max(0.0, (job["started_at"] or now) - job["queued_at"]), 3)
        # Run time starts when the process starts, so preflight and baselines are not counted.
        run_start = job["run_started_at"] or job["started_at"]
        job["run_s"] = round(max(0.0, (job["ended_at"] or now) - run_start), 3) if run_start else None
        if job["state"] == "running":
            job["progress_eta_s"] = progress.remaining_s(job, now)
        elif job["state"] in ("failed", "lost"):
            job["triage"] = triage.classify(job)
        return job

    # -- jobs: writes -------------------------------------------------

    def submit(self, *, argv, **fields) -> int:
        allowed = set(JOB_COLUMNS) - {"state", "queued_at", "started_at", "ended_at", "pid", "pid_start",
                                      "exit_code", "reason", "metrics", "cancel_requested", "snapshot",
                                      "reason_tail", "progress", "paused_s", "attempts", "job_dir",
                                      "run_started_at", "exit_file"}
        unknown = set(fields) - allowed
        if unknown:
            raise ValueError(f"unknown job fields: {sorted(unknown)}")
        kind = fields.get("kind") or "gpu"
        if kind not in ("gpu", "bench", "light"):
            raise ValueError(f"unknown kind {kind!r}")
        if kind == "bench":
            fields["timed"] = True  # a bench is always power-sampled, whatever entry point submitted it
        row = {
            "argv": json.dumps(list(argv)),
            "state": "queued",
            "queued_at": self.clock(),
        }
        for key, value in fields.items():
            if key in JSON_FIELDS:
                value = json.dumps(value)
            elif key in ("timed", "resumable", "lease", "check_only", "allow_noisy", "notify"):
                value = 1 if value else 0
            row[key] = value
        row.setdefault("env", json.dumps({}))
        with self._lock:
            names = ",".join(row)
            marks = ",".join("?" for _ in row)
            cur = self._db.execute(f"INSERT INTO jobs ({names}) VALUES ({marks})", list(row.values()))
            return int(cur.lastrowid)

    def update(self, job_id, **fields):
        if not fields:
            return
        for key, value in list(fields.items()):
            if key in JSON_FIELDS:
                fields[key] = json.dumps(value)
            elif key in ("timed", "resumable", "lease", "check_only", "cancel_requested", "allow_noisy", "notify"):
                fields[key] = 1 if value else 0
        sets = ",".join(f"{key}=?" for key in fields)
        with self._lock:
            self._db.execute(f"UPDATE jobs SET {sets} WHERE id=?", [*fields.values(), job_id])

    def claim(self, job_id) -> bool:
        """Move a queued job to running. False if it was cancelled or started elsewhere."""
        with self._lock:
            cur = self._db.execute(
                "UPDATE jobs SET state='running', started_at=? WHERE id=? AND state='queued'",
                (self.clock(), job_id))
            return cur.rowcount == 1

    def requeue(self, job_id, reason) -> bool:
        """Put a running job back at the front of the queue for another attempt (resumable jobs only)."""
        with self._lock:
            cur = self._db.execute(
                "UPDATE jobs SET state='queued', front=1, attempts=attempts+1, pid=NULL, pid_start=NULL, "
                "started_at=NULL, run_started_at=NULL, exit_file=NULL, ended_at=NULL, reason=? "
                "WHERE id=? AND state='running'", (reason, job_id))
            return cur.rowcount == 1

    def set_pid(self, job_id, pid, pid_start=None):
        self.update(job_id, pid=pid, pid_start=pid_start)

    def set_metrics(self, job_id, metrics):
        self.update(job_id, metrics=metrics)

    def merge_metrics(self, job_id, **parts):
        with self._lock:
            job = self.get(job_id)
            metrics = dict(job["metrics"]) if job else {}
            for key, value in parts.items():
                if isinstance(value, dict) and isinstance(metrics.get(key), dict):
                    metrics[key] = {**metrics[key], **value}
                else:
                    metrics[key] = value
            self.update(job_id, metrics=metrics)

    def finish(self, job_id, state, exit_code, reason=None, reason_tail=None, ended_at=None):
        with self._lock:
            self._db.execute(
                "UPDATE jobs SET state=?, exit_code=?, reason=?, reason_tail=?, ended_at=? WHERE id=?",
                (state, exit_code, reason, reason_tail, ended_at or self.clock(), job_id))
        self._announce_finish(job_id)

    def _announce_finish(self, job_id) -> None:
        """Record that a job ended, and that the queue is now empty when it was the last one.

        The webhook sees these through on_event. Never raises: a notification problem must not turn a finished job
        into an error."""
        try:
            job = self.get(job_id)
            if job is None:
                return
            run_s = run_seconds(job)
            wait_s = round(job["started_at"] - job["queued_at"], 1) if job.get("started_at") else None
            state = job["state"]
            # lost is "warn", not "alert": the paths that lose a job already raise their own alert, and one
            # incident must not page twice.
            severity = {"done": "info", "cancelled": "info", "failed": "warn"}.get(state, "warn")
            label = job.get("label") or (job["argv"][0] if job["argv"] else "job")
            text = f"job #{job_id} {label} {state}"
            if job.get("exit_code") not in (None, 0):
                text += f" (exit {job['exit_code']})"
            if run_s is not None:
                text += f" after {run_s:g}s"
            if state != "done" and job.get("reason"):
                text += f": {str(job['reason'])[:160]}"
            self.add_event(severity, "job_finished", text, {
                "job": job_id, "label": job.get("label"), "owner": job.get("owner"), "project": job.get("project"),
                "state": state, "exit_code": job.get("exit_code"), "reason": job.get("reason"),
                "run_s": run_s, "queue_wait_s": wait_s, "kind": job.get("kind"), "notify": bool(job.get("notify"))})
            with self._lock:
                busy = self._db.execute(
                    "SELECT COUNT(*) FROM jobs WHERE state IN ('queued','running')").fetchone()[0]
            if busy == 0:
                self.add_event("info", "queue_empty", f"queue is empty after job #{job_id}", {"job": job_id})
        except Exception:
            pass

    def request_cancel(self, job_id, owner=None, force=False):
        """Return the resulting state. Raises PermissionError when another owner's job is cancelled without force."""
        with self._lock:
            row = self._db.execute("SELECT state, owner FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row is None:
                return None
            if owner is not None and not force and row["owner"] not in (None, owner):
                raise PermissionError(f"job {job_id} belongs to {row['owner']}; use --force to cancel it")
            if row["state"] == "queued":
                self._db.execute(
                    "UPDATE jobs SET state='cancelled', reason=COALESCE(reason,'cancelled while queued'),"
                    " ended_at=? WHERE id=? AND state='queued'", (self.clock(), job_id))
                return "cancelled"
            if row["state"] == "running":
                self._db.execute("UPDATE jobs SET cancel_requested=1 WHERE id=?", (job_id,))
                return "cancelling"
            return row["state"]

    def is_cancel_requested(self, job_id) -> bool:
        with self._lock:
            row = self._db.execute("SELECT cancel_requested FROM jobs WHERE id=?", (job_id,)).fetchone()
            return bool(row and row["cancel_requested"])

    def heartbeat(self, job_id):
        self.update(job_id, heartbeat_at=self.clock())

    def expire_leases(self, now=None) -> list[dict]:
        """Cancel work nobody is waiting for: queued jobs past max_wait or with a stale client lease, and running
        jobs whose client stopped heartbeating. Returns what was done, for the events log."""
        now = self.clock() if now is None else now
        done = []
        with self._lock:
            for row in self._db.execute(
                    "SELECT id, queued_at, max_wait, lease_s, heartbeat_at FROM jobs WHERE state='queued'"
                    " AND (max_wait IS NOT NULL OR lease_s > 0)").fetchall():
                reason = None
                if row["max_wait"] and now - row["queued_at"] > row["max_wait"]:
                    reason = f"max wait exceeded ({row['max_wait']:g}s queued)"
                elif row["lease_s"] and now - (row["heartbeat_at"] or row["queued_at"]) > row["lease_s"]:
                    reason = f"lease expired: no heartbeat for {row['lease_s']:g}s"
                if reason:
                    cur = self._db.execute(
                        "UPDATE jobs SET state='cancelled', reason=?, ended_at=? WHERE id=? AND state='queued'",
                        (reason, now, row["id"]))
                    if cur.rowcount:
                        done.append({"id": row["id"], "state": "cancelled", "reason": reason})
            for row in self._db.execute(
                    "SELECT id, heartbeat_at, queued_at, lease_s FROM jobs WHERE state='running' AND lease_s > 0"
                    " AND cancel_requested=0").fetchall():
                if now - (row["heartbeat_at"] or row["queued_at"]) > row["lease_s"]:
                    self._db.execute("UPDATE jobs SET cancel_requested=1, reason=? WHERE id=?",
                                     (f"lease expired: no heartbeat for {row['lease_s']:g}s", row["id"]))
                    done.append({"id": row["id"], "state": "cancelling",
                                 "reason": f"lease expired: no heartbeat for {row['lease_s']:g}s"})
        for item in done:
            self.add_event("warn", "lease_expired", f"job {item['id']}: {item['reason']}", item)
        return done

    # -- jobs: reads --------------------------------------------------

    def get(self, job_id):
        with self._lock:
            return self.view(self._db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone())

    def running(self):
        with self._lock:
            rows = self._db.execute("SELECT * FROM jobs WHERE state='running' ORDER BY id").fetchall()
            return [self.view(r) for r in rows]

    def stack_holders(self, project, exclude=None) -> list:
        """Queued and running jobs that need this compose project up. A stack is torn down when this is empty."""
        with self._lock:
            rows = self._db.execute(
                "SELECT id, state, stack FROM jobs WHERE state IN ('queued','running') AND stack IS NOT NULL"
            ).fetchall()
        out = []
        for row in rows:
            try:
                wanted = (json.loads(row["stack"]) or {}).get("project")
            except ValueError:
                continue
            if wanted == project and row["id"] != exclude:
                out.append({"id": row["id"], "state": row["state"]})
        return out

    def lanes(self) -> dict:
        """Occupancy of each lane, from the store, so it is right even when the worker is busy."""
        running = self.running()
        return {
            "gpu": next((j for j in running if j["kind"] == "gpu"), None),
            "light": [j for j in running if j["kind"] == "light"],
            "bench": next((j for j in running if j["kind"] == "bench"), None),
        }

    def queued(self):
        """Queued jobs in start order: front, priority with aging, owner round-robin (see fairness.py)."""
        now = self.clock()
        with self._lock:
            rows = self._db.execute("SELECT * FROM jobs WHERE state='queued' ORDER BY id").fetchall()
            jobs = [self.view(r) for r in rows]
            starts = self.starts_by_owner(now - DAY_S)
        jobs = fairness.order(jobs, now, starts)
        for position, job in enumerate(jobs, start=1):
            job["position"] = position
        return jobs

    def recent(self, limit=10, project=None, owner=None, states=TERMINAL, label=None):
        marks = ",".join("?" for _ in states)
        sql = f"SELECT * FROM jobs WHERE state IN ({marks})"
        args = list(states)
        if project:
            sql += " AND project=?"
            args.append(project)
        if owner:
            sql += " AND owner=?"
            args.append(owner)
        if label:
            sql += " AND label=?"
            args.append(label)
        sql += " ORDER BY id DESC LIMIT ?"
        args.append(int(limit))
        with self._lock:
            return [self.view(r) for r in self._db.execute(sql, args).fetchall()]

    def ended_since(self, ts):
        """Jobs that ended at or after ts, oldest first. Unlike `since`, this counts work that was queued earlier."""
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM jobs WHERE ended_at>=? AND state IN ('done','failed','cancelled','lost') ORDER BY id",
                (ts,)).fetchall()
            return [self.view(r) for r in rows]

    def since(self, ts):
        with self._lock:
            rows = self._db.execute("SELECT * FROM jobs WHERE queued_at>=? ORDER BY id", (ts,)).fetchall()
            return [self.view(r) for r in rows]

    def count_queued_by_owner(self, owner) -> int:
        with self._lock:
            return self._db.execute(
                "SELECT COUNT(*) FROM jobs WHERE state='queued' AND owner IS ?", (owner,)).fetchone()[0]

    def submits_since(self, owner, ts) -> int:
        with self._lock:
            return self._db.execute(
                "SELECT COUNT(*) FROM jobs WHERE owner IS ? AND queued_at>=?", (owner, ts)).fetchone()[0]

    def find_idem(self, owner, key, since_ts):
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM jobs WHERE owner IS ? AND idem_key=? AND queued_at>=? ORDER BY id DESC LIMIT 1",
                (owner, key, since_ts)).fetchone()
            return self.view(row)

    def prune(self, before_ts: float, events_before_ts: float | None = None) -> dict:
        """Delete finished jobs and old events. Running and queued jobs are never touched."""
        marks = ",".join("?" for _ in TERMINAL)
        with self._lock:
            jobs = self._db.execute(
                f"DELETE FROM jobs WHERE state IN ({marks}) AND COALESCE(ended_at, queued_at) < ?",
                [*TERMINAL, before_ts]).rowcount
            events = self._db.execute(
                "DELETE FROM events WHERE ts < ?", (events_before_ts if events_before_ts is not None
                                                    else before_ts,)).rowcount
            holds = self._db.execute("DELETE FROM holds WHERE released=1 AND until < ?",
                                     (before_ts,)).rowcount
        return {"jobs": jobs, "events": events, "holds": holds}

    def starts_by_owner(self, since_ts) -> dict:
        with self._lock:
            rows = self._db.execute(
                "SELECT owner, COUNT(*) AS n FROM jobs WHERE started_at>=? GROUP BY owner", (since_ts,)).fetchall()
            return {row["owner"]: row["n"] for row in rows}

    def all_jobs(self):
        with self._lock:
            return [self.view(r) for r in self._db.execute("SELECT * FROM jobs ORDER BY id").fetchall()]

    # -- key/value --------------------------------------------------

    def kv_get(self, key, default=None):
        with self._lock:
            row = self._db.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
            return row["value"] if row else default

    def kv_set(self, key, value):
        with self._lock:
            self._db.execute("INSERT INTO kv(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                             (key, None if value is None else str(value)))

    def kv_del(self, key):
        with self._lock:
            self._db.execute("DELETE FROM kv WHERE key=?", (key,))

    def kv_prefix(self, prefix):
        with self._lock:
            rows = self._db.execute("SELECT key, value FROM kv WHERE key LIKE ?", (prefix + "%",)).fetchall()
            return {row["key"]: row["value"] for row in rows}

    # -- events and holds ------------------------------------------

    def add_event(self, severity, kind, message, data=None):
        with self._lock:
            ts = self.clock()
            cur = self._db.execute(
                "INSERT INTO events(ts,severity,kind,message,data) VALUES(?,?,?,?,?)",
                (ts, severity, kind, message, json.dumps(data) if data is not None else None))
            event_id = int(cur.lastrowid)
        if self.on_event is not None:
            try:
                self.on_event({"id": event_id, "ts": ts, "severity": severity, "kind": kind,
                               "message": message, "data": data})
            except Exception:  # a notifier must never break the write that triggered it
                pass
        return event_id

    def events(self, since=0, limit=100):
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM events WHERE ts>=? ORDER BY id DESC LIMIT ?", (since, int(limit))).fetchall()
            out = []
            for row in rows:
                item = dict(row)
                item["data"] = json.loads(item["data"]) if item["data"] else None
                out.append(item)
            return out

    def create_hold(self, owner, reason, until):
        with self._lock:
            cur = self._db.execute("INSERT INTO holds(owner,reason,created_at,until) VALUES(?,?,?,?)",
                                   (owner, reason, self.clock(), until))
            return int(cur.lastrowid)

    def active_holds(self):
        now = self.clock()
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM holds WHERE released=0 AND until>? ORDER BY id", (now,)).fetchall()
            return [dict(r) for r in rows]

    def release_holds(self, owner=None):
        with self._lock:
            if owner is None:
                cur = self._db.execute("UPDATE holds SET released=1 WHERE released=0")
            else:
                cur = self._db.execute("UPDATE holds SET released=1 WHERE released=0 AND owner IS ?", (owner,))
            return cur.rowcount

    # -- workflow sessions ---------------------------------------------

    def _step_view(self, row):
        if row is None:
            return None
        step = dict(row)
        step["argv"] = json.loads(step["argv"]) if step.get("argv") else []
        step["env"] = json.loads(step["env"]) if step.get("env") else {}
        step["terminal"] = step["state"] in TERMINAL
        return step

    def add_session_step(self, job_id: int, argv: list[str], cwd=None, env=None, timeout=None) -> dict:
        with self._lock:
            row = self._db.execute(
                "SELECT COALESCE(MAX(seq), 0) AS n FROM session_steps WHERE job_id=?", (job_id,)).fetchone()
            seq = int(row["n"]) + 1
            cur = self._db.execute(
                "INSERT INTO session_steps(job_id,seq,argv,cwd,env,timeout,state,queued_at) VALUES(?,?,?,?,?,?,?,?)",
                (job_id, seq, json.dumps(argv), cwd, json.dumps(env or {}), timeout, "queued", self.clock()))
            return self.get_session_step(int(cur.lastrowid))

    def get_session_step(self, step_id: int):
        with self._lock:
            row = self._db.execute("SELECT * FROM session_steps WHERE id=?", (step_id,)).fetchone()
            return self._step_view(row)

    def session_steps(self, job_id: int) -> list[dict]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM session_steps WHERE job_id=? ORDER BY seq", (job_id,)).fetchall()
            return [self._step_view(r) for r in rows]

    def next_session_step(self, job_id: int):
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM session_steps WHERE job_id=? AND state='queued' ORDER BY seq LIMIT 1",
                (job_id,)).fetchone()
            return self._step_view(row)

    def start_session_step(self, step_id: int, log_path: str) -> None:
        with self._lock:
            self._db.execute(
                "UPDATE session_steps SET state='running', started_at=?, log_path=? WHERE id=?",
                (self.clock(), log_path, step_id))

    def finish_session_step(self, step_id: int, state: str, exit_code, reason=None) -> None:
        with self._lock:
            self._db.execute(
                "UPDATE session_steps SET state=?, exit_code=?, reason=?, ended_at=? WHERE id=?",
                (state, exit_code, reason, self.clock(), step_id))

    def cancel_pending_session_steps(self, job_id: int, reason: str) -> int:
        with self._lock:
            cur = self._db.execute(
                "UPDATE session_steps SET state='cancelled', reason=?, ended_at=? WHERE job_id=? AND state='queued'",
                (reason, self.clock(), job_id))
            return cur.rowcount

    def request_session_end(self, job_id: int, owner=None, force: bool = False) -> str:
        with self._lock:
            job = self.get(job_id)
            if job is None:
                return "missing"
            if not job.get("session"):
                raise ValueError(f"job {job_id} is not a session")
            if owner is not None and not force and job.get("owner") not in (None, owner):
                raise PermissionError(f"session {job_id} belongs to {job.get('owner')}")
            if job["state"] in TERMINAL:
                return job["state"]
            if job["state"] == "queued":
                self.finish(job_id, "cancelled", None, "session closed before starting")
                return "cancelled"
            self.kv_set(f"session_end:{job_id}", "1")
            return "closing"

    def session_end_requested(self, job_id: int) -> bool:
        return self.kv_get(f"session_end:{job_id}") == "1"
