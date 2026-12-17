"""SQLite job store for dgxq.

Schema version is kept in PRAGMA user_version. Version 1 (the first release) is upgraded in place by
adding the new columns, so an existing queue.db keeps its history.
"""

from __future__ import annotations

import json
import re
import sqlite3
import threading
import time
from pathlib import Path

from . import fairness, progress, triage

DAY_S = 86400.0
TERMINAL = ("done", "failed", "cancelled", "lost")

_REASON_TAIL_STRONG = re.compile(
    r"(Error|Exception|Traceback|ImportError|ModuleNotFound|No module named|error:|FATAL|"
    r"KeyboardInterrupt|FileNotFoundError|OSError|RuntimeError|SystemExit|AttributeError|"
    r"ValueError|TypeError|download stopped:|MISSING_WEIGHTS|Smoke did not produce|"
    r"failed|Cannot|unable to|No such|not found|Permission denied|"
    r"terminated|SIGTERM|SIGKILL|exit code|Killed)",
    re.I,
)
# Multiprocessing / warning / systemd-run noise that used to win over the real exception (#1892 digest unknown).
_REASON_TAIL_NOISE = re.compile(
    r"resource_tracker|UserWarning|DeprecationWarning|PendingDeprecationWarning|"
    r"FutureWarning|RuntimeWarning|warnings\.warn|"
    r"Running as unit:\s*dgxq-job-\d+\.scope|invocation ID:|"
    r"fitz API is deprecated|Run the same command again to continue|"
    r"^\s*File \"[^\"]+\", line \d+|^\s*~+\^~*|^\s*During handling of another|"
    r"^\s*The above exception was the direct cause|^\s*[\}\]\)]\s*$",
    re.I,
)


def _reason_from_tail(reason_tail: str) -> str | None:
    """Pick a useful failure line from the log tail for empty-reason jobs (#1037).

    Prefer exception / Error / KeyboardInterrupt lines over ``resource_tracker`` and
    ``UserWarning`` noise that often sits as the chronologically last line.
    """
    lines = [ln.strip() for ln in str(reason_tail).strip().splitlines() if ln.strip()]
    if not lines:
        return None
    strong = []
    for line in lines:
        noisy = bool(_REASON_TAIL_NOISE.search(line))
        hit = bool(_REASON_TAIL_STRONG.search(line))
        if noisy and not hit:
            continue
        if hit:
            strong.append(line)
    if strong:
        return strong[-1][:240]
    for line in reversed(lines):
        if not _REASON_TAIL_NOISE.search(line):
            return line[:240]
    return lines[-1][:240]
SCHEMA_VERSION = 17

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
    # version 11: the job this one retries (dgxq retry), so a chain of attempts can be read back
    "retry_of": "INTEGER",
    # version 12: files the submit brought (--script, --stage, --checkout-local): {dir, files: [{name, sha256, ...}]},
    # and a bench that fails at once instead of waiting for a box that nothing will free
    "staged": "TEXT",
    "bench_fail_fast": "INTEGER NOT NULL DEFAULT 0",
    # version 13: --require-manifest {manifest, root}. The preflight refuses the job when a named file is missing.
    "require_manifest": "TEXT",
    # version 14: container crash-loop watchdog opt-out (1 = enabled, 0 = disabled via --no-crash-loop-guard)
    "crash_loop_guard": "INTEGER NOT NULL DEFAULT 1",
    # version 15: pre-bench cooldown target temp, soft ordering dependencies (--after-any), and persisted submit spec
    "bench_cool_below_c": "REAL",
    "after_any_ids": "TEXT",
    "submit_spec": "TEXT",
    # version 16: bake-off jobs reclaim models after finish; pull --keep retains ephemeral pulls
    "bakeoff": "INTEGER NOT NULL DEFAULT 0",
    "keep_model": "INTEGER NOT NULL DEFAULT 0",
    # version 17: per-caller actor attribution, cancel audit, and per-job memory overrides
    "actor": "TEXT",
    "cancelled_by": "TEXT",
    "operator_cancelled": "INTEGER NOT NULL DEFAULT 0",
    "run_mem_floor_mb": "INTEGER",
    "stack_mem_floor_mb": "INTEGER",
    "max_mem_mb": "INTEGER",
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
CREATE TABLE IF NOT EXISTS blocks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pattern TEXT NOT NULL,
    field TEXT NOT NULL DEFAULT 'any',
    reason TEXT NOT NULL,
    created_by TEXT,
    created_at REAL NOT NULL,
    expires_at REAL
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
CREATE INDEX IF NOT EXISTS jobs_state_owner ON jobs (state, owner);
CREATE INDEX IF NOT EXISTS jobs_owner_queued ON jobs (owner, queued_at);
CREATE INDEX IF NOT EXISTS jobs_state_id ON jobs (state, id);
CREATE INDEX IF NOT EXISTS jobs_started ON jobs (started_at);
CREATE INDEX IF NOT EXISTS jobs_ended ON jobs (ended_at);
CREATE INDEX IF NOT EXISTS jobs_queued ON jobs (queued_at);
CREATE INDEX IF NOT EXISTS jobs_owner_idem ON jobs (owner, idem_key, queued_at);
CREATE INDEX IF NOT EXISTS events_ts ON events (ts);
CREATE INDEX IF NOT EXISTS session_steps_job ON session_steps (job_id, seq);
CREATE INDEX IF NOT EXISTS session_steps_job_state ON session_steps (job_id, state, seq);
"""

JSON_FIELDS = ("argv", "env", "metrics", "snapshot", "after_ids", "after_any_ids", "require_inputs", "progress",
               "checkout", "stack", "session", "collect", "staged", "require_manifest", "submit_spec")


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
        self._db.execute("PRAGMA busy_timeout=5000")
        self._db.execute("PRAGMA journal_mode=WAL")
        self._migrate()

    def close(self):
        with self._lock:
            self._db.close()

    def backup(self, dest) -> Path:
        """Consistent copy of the whole database, written to a temp file, checked, then renamed into place.

        Uses chunked pages (with short lock releases between chunks) so daily backups do not freeze the API."""
        dest = Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(dest.name + ".tmp")
        tmp.unlink(missing_ok=True)
        target = sqlite3.connect(str(tmp))
        try:
            # SQLite online backup from a separate read connection avoids blocking writers across the whole copy.
            reader = sqlite3.connect(str(self.path))
            reader.execute("PRAGMA busy_timeout=5000")
            try:
                reader.backup(target, pages=100, sleep=0.01)
            finally:
                reader.close()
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

    def maintain(self) -> None:
        """Checkpoint WAL and update query planner stats."""
        with self._lock:
            self._db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            self._db.execute("PRAGMA optimize")

    # -- control: open, paused (no new starts), draining (no new starts; running jobs finish) --

    CONTROL_STATES = ("open", "paused", "draining")

    def control_state(self) -> str:
        return self.kv_get("control", "open")

    def set_control(self, state: str, *, actor: str | None = None, source: str | None = None,
                    reason: str | None = None) -> str:
        if state not in self.CONTROL_STATES:
            raise ValueError(f"control must be one of {', '.join(self.CONTROL_STATES)}")
        now = self.clock()
        self.kv_set("control", state)
        meta = {"state": state, "ts": now}
        if actor:
            meta["actor"] = actor
        if source:
            meta["source"] = source
        if reason:
            meta["reason"] = reason
        self.kv_set("control_meta", json.dumps(meta))
        self.add_event("info", "control", f"queue control set to {state}", meta)
        return state

    def control_meta(self) -> dict:
        """Last control change attribution, or {}."""
        raw = self.kv_get("control_meta")
        if not raw:
            return {}
        try:
            data = json.loads(raw)
        except (TypeError, ValueError):
            return {}
        return data if isinstance(data, dict) else {}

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
            # Never downgrade user_version if an older daemon starts against a newer DB after a rollback.
            if version < SCHEMA_VERSION:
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
            if field in ("require_manifest", "submit_spec"):
                default = None
            elif field in ("env", "metrics", "snapshot", "progress", "checkout", "stack", "session", "staged"):
                default = {}
            else:
                default = []
            job[field] = json.loads(value) if value else default
        job["timed"] = bool(job["timed"])
        job["cancel_requested"] = bool(job["cancel_requested"])
        job["resumable"] = bool(job["resumable"])
        job["lease"] = bool(job["lease"])
        job["check_only"] = bool(job["check_only"])
        job["allow_noisy"] = bool(job["allow_noisy"])
        job["notify"] = bool(job.get("notify"))
        job["crash_loop_guard"] = True if job.get("crash_loop_guard") is None else bool(job["crash_loop_guard"])
        job["bakeoff"] = bool(job.get("bakeoff"))
        job["keep_model"] = bool(job.get("keep_model"))
        job["operator_cancelled"] = bool(job.get("operator_cancelled"))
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
            # The limit the worker is enforcing, so an agent can see how long it has and ask for more in time.
            limit = ((job["metrics"] or {}).get("timeout") or {}).get("limit_s")
            if limit and job["run_s"] is not None:
                left = max(0.0, limit - (job["run_s"] - (job.get("paused_s") or 0)))
                job["timeout_s"] = limit
                job["timeout_remaining_s"] = round(left, 1)
                if job["progress_eta_s"] is not None:
                    job["timeout_at_risk"] = job["progress_eta_s"] > left
        elif job["state"] in ("failed", "lost"):
            job["triage"] = triage.items(job)
        return job

    # -- jobs: writes -------------------------------------------------

    def submit(self, *, argv, **fields) -> int:
        allowed = set(JOB_COLUMNS) - {"state", "queued_at", "started_at", "ended_at", "pid", "pid_start",
                                      "exit_code", "reason", "metrics", "cancel_requested", "snapshot",
                                      "reason_tail", "progress", "paused_s", "attempts", "job_dir",
                                      "run_started_at", "exit_file", "cancelled_by", "operator_cancelled"}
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
            elif key in ("timed", "resumable", "lease", "check_only", "allow_noisy", "notify",
                         "bench_fail_fast", "crash_loop_guard"):
                value = 1 if value else 0
            row[key] = value
        row.setdefault("env", json.dumps({}))
        with self._lock:
            names = ",".join(row)
            marks = ",".join("?" for _ in row)
            cur = self._db.execute(f"INSERT INTO jobs ({names}) VALUES ({marks})", list(row.values()))
            return int(cur.lastrowid)

    def submit_checked(self, *, argv, idem_window_s: float = 86400.0, max_queued: int | None = None,
                       rate_limit: int | None = None, rate_window_s: float = 60.0,
                       max_held_sessions: int | None = None, **fields) -> tuple[int, dict | None, str | None]:
        """Atomically check idempotency, owner queue quota, rate limit, and held-session cap before inserting.

        Returns (job_id, existing_job, error_kind) where error_kind is None, 'quota', 'rate', or 'hold_limit'."""
        owner = fields.get("owner")
        idem_key = fields.get("idem_key")
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                now = self.clock()
                if idem_key:
                    row = self._db.execute(
                        "SELECT * FROM jobs WHERE owner IS ? AND idem_key=? AND queued_at>=? ORDER BY id DESC LIMIT 1",
                        (owner, idem_key, now - idem_window_s),
                    ).fetchone()
                    if row is not None:
                        self._db.execute("COMMIT")
                        existing = self.view(row)
                        return existing["id"], existing, None
                if max_queued is not None and max_queued >= 0:
                    queued_n = self._db.execute(
                        "SELECT COUNT(*) FROM jobs WHERE state='queued' AND owner IS ?", (owner,)
                    ).fetchone()[0]
                    if queued_n >= max_queued:
                        self._db.execute("ROLLBACK")
                        return 0, None, "quota"
                if rate_limit is not None and rate_limit >= 0:
                    recent_n = self._db.execute(
                        "SELECT COUNT(*) FROM jobs WHERE owner IS ? AND queued_at>=?",
                        (owner, now - rate_window_s),
                    ).fetchone()[0]
                    if recent_n >= rate_limit:
                        self._db.execute("ROLLBACK")
                        return 0, None, "rate"
                if max_held_sessions is not None and max_held_sessions >= 0:
                    held_n = self._db.execute(
                        "SELECT COUNT(*) FROM jobs WHERE owner IS ? AND state IN ('queued','running') "
                        "AND json_extract(session, '$.hold') = 1", (owner,)
                    ).fetchone()[0]
                    if held_n >= max_held_sessions:
                        self._db.execute("ROLLBACK")
                        return 0, None, "hold_limit"
                job_id = self.submit(argv=argv, **fields)
                self._db.execute("COMMIT")
                return job_id, None, None
            except Exception:
                if self._db.in_transaction:
                    self._db.execute("ROLLBACK")
                raise

    def open_held_sessions(self, owner) -> int:
        """Held sessions this owner has queued or running. A hold is a session whose spec says `"hold": true`."""
        with self._lock:
            return self._db.execute(
                "SELECT COUNT(*) FROM jobs WHERE owner IS ? AND state IN ('queued','running') "
                "AND json_extract(session, '$.hold') = 1", (owner,)).fetchone()[0]

    def update(self, job_id, **fields):
        if not fields:
            return
        unknown = set(fields) - set(JOB_COLUMNS)
        if unknown:
            raise ValueError(f"unknown job fields: {sorted(unknown)}")
        for key, value in list(fields.items()):
            if key in JSON_FIELDS:
                fields[key] = json.dumps(value)
            elif key in ("timed", "resumable", "lease", "check_only", "cancel_requested", "allow_noisy", "notify",
                         "bench_fail_fast", "crash_loop_guard"):
                fields[key] = 1 if value else 0
        sets = ",".join(f"{key}=?" for key in fields)
        with self._lock:
            self._db.execute(f"UPDATE jobs SET {sets} WHERE id=?", [*fields.values(), job_id])

    def amend(self, job_id, decide):
        """Read a job, let `decide(job)` return (fields, metrics) to write, and write them atomically.

        Returns the job as it was before the change, or None when there is no such job. Whatever `decide` raises
        propagates and nothing is written."""
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                job = self.get(job_id)
                if job is None:
                    self._db.execute("ROLLBACK")
                    return None
                fields, metrics = decide(job)
                if fields:
                    self.update(job_id, **fields)
                if metrics:
                    self.merge_metrics(job_id, **metrics)
                self._db.execute("COMMIT")
                return job
            except Exception:
                if self._db.in_transaction:
                    self._db.execute("ROLLBACK")
                raise

    def timeout_of(self, job_id):
        """The job's own timeout column (None when it has none), without parsing the whole record. The worker polls
        this while a job runs so a limit changed with `dgxq extend` takes effect within a second."""
        with self._lock:
            row = self._db.execute("SELECT timeout FROM jobs WHERE id=?", (job_id,)).fetchone()
            return row["timeout"] if row else None

    def claim(self, job_id) -> bool:
        """Move a queued job to running. False if it was cancelled or started elsewhere."""
        with self._lock:
            cur = self._db.execute(
                "UPDATE jobs SET state='running', started_at=? WHERE id=? AND state='queued'",
                (self.clock(), job_id))
            return cur.rowcount == 1

    def requeue(self, job_id, reason) -> bool:
        """Put a running job back at the front of the queue for another attempt (resumable jobs only).

        Clears cancel_requested so a deploy/stop that requeues cannot leave a sticky cancel bit that
        kills the next attempt immediately.
        """
        with self._lock:
            cur = self._db.execute(
                "UPDATE jobs SET state='queued', front=1, attempts=attempts+1, pid=NULL, pid_start=NULL, "
                "started_at=NULL, run_started_at=NULL, exit_file=NULL, ended_at=NULL, reason=?, "
                "cancel_requested=0 "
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
            # Keep kv['deferred_job_ids'] in sync for O(1) Janitor.sweep_deferred_containers().
            if "reaper" in parts and isinstance(metrics.get("reaper"), dict) and "deferred_containers" in metrics["reaper"]:
                has_deferred = bool(metrics["reaper"].get("deferred_containers"))
                raw = self.kv_get("deferred_job_ids")
                try:
                    ids = json.loads(raw) if raw is not None else []
                except ValueError:
                    ids = []
                if has_deferred and job_id not in ids:
                    ids.append(job_id)
                    self.kv_set("deferred_job_ids", json.dumps(ids))
                elif not has_deferred and job_id in ids:
                    ids = [i for i in ids if i != job_id]
                    self.kv_set("deferred_job_ids", json.dumps(ids))

    def finish(self, job_id, state, exit_code, reason=None, reason_tail=None, ended_at=None):
        # Promote a useful log line into reason when the worker left reason blank (#1037 setup spam).
        # Prefer a triage-looking error line over a trailing progress/status line (avoids false "stalled").
        if not (reason or "").strip() and reason_tail and state in ("failed", "lost", "cancelled"):
            reason = _reason_from_tail(reason_tail)
        marks = ",".join("?" for _ in TERMINAL)
        with self._lock:
            cur = self._db.execute(
                f"UPDATE jobs SET state=?, exit_code=?, reason=?, reason_tail=?, ended_at=? "
                f"WHERE id=? AND state NOT IN ({marks})",
                (state, exit_code, reason, reason_tail, ended_at or self.clock(), job_id, *TERMINAL))
            changed = cur.rowcount == 1
        if changed:
            self._announce_finish(job_id)

    def cancel_reason(self, job_id, default: str = "cancelled by request") -> str:
        """Preserve any pre-recorded cancellation reason (e.g. lease expiration)."""
        with self._lock:
            row = self._db.execute("SELECT reason FROM jobs WHERE id=?", (job_id,)).fetchone()
            return (row["reason"] if row and row["reason"] else None) or default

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

    def request_cancel(self, job_id, owner=None, force=False, reason: str | None = None,
                       cancelled_by: str | None = None, operator_cancelled: bool = False,
                       actor: str | None = None):
        """Return the resulting state. Raises PermissionError when another owner's job is cancelled without force,
        or when a different non-empty actor tries to cancel a running job without force.

        When `reason` is given, it becomes the job's reason text.
        """
        cancelled_now = False
        op_flag = 1 if operator_cancelled else 0
        with self._lock:
            row = self._db.execute("SELECT state, owner, actor FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row is None:
                return None
            if owner is not None and not force and row["owner"] != owner:
                raise PermissionError(f"job {job_id} belongs to {row['owner'] or 'admin'}; use --force to cancel it")
            if row["state"] == "running" and actor and row["actor"] and row["actor"] != actor and not force:
                raise PermissionError(
                    f"job {job_id} is running under actor {row['actor']!r}; pass --force to cancel it")
            if row["state"] == "queued":
                why = reason if reason else None
                if why:
                    cur = self._db.execute(
                        "UPDATE jobs SET state='cancelled', reason=?, ended_at=?,"
                        " cancelled_by=COALESCE(?, cancelled_by),"
                        " operator_cancelled=CASE WHEN ? THEN 1 ELSE operator_cancelled END"
                        " WHERE id=? AND state='queued'",
                        (why, self.clock(), cancelled_by, op_flag, job_id))
                else:
                    cur = self._db.execute(
                        "UPDATE jobs SET state='cancelled', reason=COALESCE(reason,'cancelled while queued'),"
                        " ended_at=?, cancelled_by=COALESCE(?, cancelled_by),"
                        " operator_cancelled=CASE WHEN ? THEN 1 ELSE operator_cancelled END"
                        " WHERE id=? AND state='queued'", (self.clock(), cancelled_by, op_flag, job_id))
                if cur.rowcount == 1:
                    cancelled_now = True
                else:
                    row = self._db.execute("SELECT state FROM jobs WHERE id=?", (job_id,)).fetchone()
                    if row and row["state"] == "running":
                        if why:
                            self._db.execute(
                                "UPDATE jobs SET cancel_requested=1, reason=?,"
                                " cancelled_by=COALESCE(?, cancelled_by),"
                                " operator_cancelled=CASE WHEN ? THEN 1 ELSE operator_cancelled END WHERE id=?",
                                (why, cancelled_by, op_flag, job_id))
                        else:
                            self._db.execute(
                                "UPDATE jobs SET cancel_requested=1,"
                                " cancelled_by=COALESCE(?, cancelled_by),"
                                " operator_cancelled=CASE WHEN ? THEN 1 ELSE operator_cancelled END WHERE id=?",
                                (cancelled_by, op_flag, job_id))
                        return "cancelling"
                    return row["state"] if row else None
            elif row["state"] == "running":
                if reason:
                    self._db.execute(
                        "UPDATE jobs SET cancel_requested=1, reason=?,"
                        " cancelled_by=COALESCE(?, cancelled_by),"
                        " operator_cancelled=CASE WHEN ? THEN 1 ELSE operator_cancelled END WHERE id=?",
                        (reason, cancelled_by, op_flag, job_id))
                else:
                    self._db.execute(
                        "UPDATE jobs SET cancel_requested=1,"
                        " cancelled_by=COALESCE(?, cancelled_by),"
                        " operator_cancelled=CASE WHEN ? THEN 1 ELSE operator_cancelled END WHERE id=?",
                        (cancelled_by, op_flag, job_id))
                return "cancelling"
            else:
                return row["state"]
        if cancelled_now:
            self._announce_finish(job_id)
        return "cancelled"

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
            if item["state"] == "cancelled":
                self._announce_finish(item["id"])
        return done

    # -- jobs: reads --------------------------------------------------

    def get(self, job_id):
        with self._lock:
            return self.view(self._db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone())

    def delete_job(self, job_id: int) -> bool:
        """Remove a job row and its session steps. Used by forget --purge-row. Returns True if a row was deleted."""
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._db.execute("DELETE FROM session_steps WHERE job_id=?", (job_id,))
                cur = self._db.execute("DELETE FROM jobs WHERE id=?", (job_id,))
                self._db.execute("DELETE FROM kv WHERE key=?", (f"session_end:{job_id}",))
                self._db.execute("COMMIT")
                return cur.rowcount == 1
            except Exception:
                if self._db.in_transaction:
                    self._db.execute("ROLLBACK")
                raise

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
        aging = fairness.aging_s()
        for position, job in enumerate(jobs, start=1):
            job["position"] = position
            # What the order is really judged on: the priority it was given plus the levels it has aged into.
            job["effective_priority"] = fairness.level(job, now, aging)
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

    def ended_since(self, ts, kind: str | None = None):
        """Jobs that ended at or after ts, oldest first. Unlike `since`, this counts work that was queued earlier."""
        sql = "SELECT * FROM jobs WHERE ended_at>=? AND state IN ('done','failed','cancelled','lost')"
        params: list = [ts]
        if kind is not None:
            sql += " AND kind=?"
            params.append(kind)
        sql += " ORDER BY id"
        with self._lock:
            rows = self._db.execute(sql, params).fetchall()
            return [self.view(r) for r in rows]

    def since(self, ts):
        with self._lock:
            rows = self._db.execute("SELECT * FROM jobs WHERE queued_at>=? ORDER BY id", (ts,)).fetchall()
            return [self.view(r) for r in rows]

    def state_counts(self) -> dict[str, int]:
        with self._lock:
            rows = self._db.execute("SELECT state, COUNT(*) AS n FROM jobs GROUP BY state").fetchall()
            return {row["state"]: int(row["n"]) for row in rows}

    def recent_run_times(self, limit: int = 200) -> list[tuple[str | None, str, float]]:
        """Lightweight (label, kind, run_s) projection for ETA/lookahead without JSON deserialization."""
        with self._lock:
            rows = self._db.execute(
                "SELECT label, kind, started_at, run_started_at, ended_at FROM jobs "
                "WHERE state='done' AND ended_at IS NOT NULL ORDER BY id DESC LIMIT ?",
                (int(limit),),
            ).fetchall()
        out = []
        for r in rows:
            start = r["run_started_at"] or r["started_at"]
            if start and r["ended_at"]:
                dur = max(0.0, r["ended_at"] - start)
                if dur > 0:
                    out.append((r["label"], r["kind"] or "gpu", dur))
        return out

    def job_states(self, ids) -> dict[int, str]:
        """Lightweight id -> state lookup for dependency checks."""
        id_list = [int(i) for i in ids]
        if not id_list:
            return {}
        marks = ",".join("?" for _ in id_list)
        with self._lock:
            rows = self._db.execute(f"SELECT id, state FROM jobs WHERE id IN ({marks})", id_list).fetchall()
            return {int(r["id"]): r["state"] for r in rows}

    def prune(self, before_ts: float, events_before_ts: float | None = None) -> dict:
        """Delete finished jobs, orphaned session steps, stale kv keys, and old events."""
        marks = ",".join("?" for _ in TERMINAL)
        now = self.clock()
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                jobs = self._db.execute(
                    f"DELETE FROM jobs WHERE state IN ({marks}) AND COALESCE(ended_at, queued_at) < ?",
                    [*TERMINAL, before_ts]).rowcount
                steps = self._db.execute(
                    "DELETE FROM session_steps WHERE job_id NOT IN (SELECT id FROM jobs)").rowcount
                events = self._db.execute(
                    "DELETE FROM events WHERE ts < ?", (events_before_ts if events_before_ts is not None
                                                        else before_ts,)).rowcount
                holds = self._db.execute("DELETE FROM holds WHERE until < ?", (before_ts,)).rowcount
                # Clean up session_end:<id> markers for jobs that are gone or already terminal, and expired keepwarm.
                kv_removed = 0
                for row in self._db.execute("SELECT key, value FROM kv WHERE key LIKE 'session_end:%'").fetchall():
                    try:
                        jid = int(row["key"].split(":", 1)[1])
                    except ValueError:
                        continue
                    jrow = self._db.execute("SELECT state FROM jobs WHERE id=?", (jid,)).fetchone()
                    if jrow is None or jrow["state"] in TERMINAL:
                        self._db.execute("DELETE FROM kv WHERE key=?", (row["key"],))
                        kv_removed += 1
                for row in self._db.execute("SELECT key, value FROM kv WHERE key LIKE 'keepwarm|%'").fetchall():
                    try:
                        if float(row["value"] or 0) <= now:
                            self._db.execute("DELETE FROM kv WHERE key=?", (row["key"],))
                            kv_removed += 1
                    except ValueError:
                        pass
                self._db.execute("COMMIT")
            except Exception:
                if self._db.in_transaction:
                    self._db.execute("ROLLBACK")
                raise
        return {"jobs": jobs, "steps": steps, "events": events, "holds": holds, "kv": kv_removed}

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

    # -- submit blocklist (admin-managed denylist) ---------------------

    BLOCK_FIELDS = ("label", "project", "argv", "any")

    def add_block(self, pattern: str, reason: str, *, field: str = "any",
                  created_by: str | None = None, expires_at: float | None = None) -> dict:
        pat = (pattern or "").strip()
        why = (reason or "").strip()
        fld = (field or "any").strip().lower()
        if not pat or "\0" in pat or len(pat) > 200:
            raise ValueError("pattern must be a non-empty string up to 200 characters")
        if not why or "\0" in why or len(why) > 400:
            raise ValueError("reason must be a non-empty string up to 400 characters")
        if fld not in self.BLOCK_FIELDS:
            raise ValueError(f"field must be one of {', '.join(self.BLOCK_FIELDS)}")
        now = self.clock()
        if expires_at is not None and float(expires_at) <= now:
            raise ValueError("expires_at must be in the future")
        with self._lock:
            cur = self._db.execute(
                "INSERT INTO blocks(pattern,field,reason,created_by,created_at,expires_at) VALUES(?,?,?,?,?,?)",
                (pat, fld, why, created_by, now, float(expires_at) if expires_at is not None else None))
            row = self._db.execute("SELECT * FROM blocks WHERE id=?", (int(cur.lastrowid),)).fetchone()
            return dict(row)

    def list_blocks(self, *, include_expired: bool = False) -> list[dict]:
        now = self.clock()
        with self._lock:
            if include_expired:
                rows = self._db.execute("SELECT * FROM blocks ORDER BY id").fetchall()
            else:
                rows = self._db.execute(
                    "SELECT * FROM blocks WHERE expires_at IS NULL OR expires_at > ? ORDER BY id",
                    (now,)).fetchall()
            return [dict(r) for r in rows]

    def remove_block(self, ref) -> dict | None:
        with self._lock:
            row = None
            if isinstance(ref, int) and not isinstance(ref, bool):
                row = self._db.execute("SELECT * FROM blocks WHERE id=?", (ref,)).fetchone()
            elif isinstance(ref, str):
                s = ref.strip()
                if s.isdigit():
                    row = self._db.execute("SELECT * FROM blocks WHERE id=?", (int(s),)).fetchone()
                if row is None and s:
                    row = self._db.execute(
                        "SELECT * FROM blocks WHERE lower(pattern)=lower(?) ORDER BY id DESC LIMIT 1",
                        (s,)).fetchone()
            if row is None:
                return None
            self._db.execute("DELETE FROM blocks WHERE id=?", (row["id"],))
            return dict(row)

    @staticmethod
    def _block_matches(block: dict, spec: dict) -> bool:
        import fnmatch
        pat = (block.get("pattern") or "").lower()
        if not pat:
            return False
        fld = (block.get("field") or "any").lower()
        label = str(spec.get("label") or "").lower()
        project = str(spec.get("project") or "").lower()
        argv_raw = spec.get("argv") or []
        argv_str = " ".join(str(a) for a in argv_raw).lower()
        if fld == "label":
            targets = (label,)
        elif fld == "project":
            targets = (project,)
        elif fld == "argv":
            targets = (argv_str,)
        else:
            targets = (label, project, argv_str)
        is_glob = any(ch in pat for ch in ("*", "?", "["))
        for t in targets:
            if not t:
                continue
            if is_glob:
                if fnmatch.fnmatchcase(t, pat):
                    return True
            elif pat in t:
                return True
        return False

    def matching_block(self, spec: dict) -> dict | None:
        for blk in self.list_blocks():
            if self._block_matches(blk, spec):
                return blk
        return None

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

    def session_steps_batch(self, job_ids) -> dict[int, list[dict]]:
        """Fetch all steps for multiple sessions in a single query (eliminates N+1 in GET /v1/sessions)."""
        ids = [int(i) for i in job_ids]
        if not ids:
            return {}
        marks = ",".join("?" for _ in ids)
        out: dict[int, list[dict]] = {i: [] for i in ids}
        with self._lock:
            rows = self._db.execute(
                f"SELECT * FROM session_steps WHERE job_id IN ({marks}) ORDER BY job_id, seq", ids
            ).fetchall()
            for r in rows:
                out.setdefault(int(r["job_id"]), []).append(self._step_view(r))
        return out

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

    def lose_running_session_steps(self, job_id: int, reason: str = "daemon restarted") -> int:
        """Mark in-flight steps lost after a daemon restart (their process groups are gone)."""
        with self._lock:
            cur = self._db.execute(
                "UPDATE session_steps SET state='lost', reason=?, ended_at=? WHERE job_id=? AND state='running'",
                (reason, self.clock(), job_id))
            return cur.rowcount

    def add_session_step_if_open(self, job_id: int, argv: list[str], cwd=None, env=None, timeout=None,
                                 owner=None, admin: bool = True) -> tuple[dict | None, str | None, int]:
        """Atomically verify the session is open and owned, then enqueue a step.

        Returns (step, error_message, http_status)."""
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                row = self._db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
                if row is None:
                    self._db.execute("ROLLBACK")
                    return None, f"session {job_id} not found", 404
                job = self.view(row)
                if not job.get("session"):
                    self._db.execute("ROLLBACK")
                    return None, f"job {job_id} is not a session", 400
                if not admin and job.get("owner") != owner:
                    self._db.execute("ROLLBACK")
                    return None, f"session {job_id} belongs to {job.get('owner') or 'admin'}", 403
                if job["state"] == "queued":
                    self._db.execute("ROLLBACK")
                    return None, f"session {job_id} is still queued (wait for it to start)", 409
                end_row = self._db.execute("SELECT value FROM kv WHERE key=?", (f"session_end:{job_id}",)).fetchone()
                if end_row and end_row["value"] == "1":
                    self._db.execute("ROLLBACK")
                    return None, f"session {job_id} is closing and cannot accept new steps", 409
                if job["state"] != "running":
                    self._db.execute("ROLLBACK")
                    return None, f"session {job_id} is {job['state']} and cannot accept steps", 409
                if not ((job.get("metrics") or {}).get("session") or {}).get("ready"):
                    self._db.execute("ROLLBACK")
                    return None, f"session {job_id} is still starting (waiting for stack/admission)", 409
                seq_row = self._db.execute(
                    "SELECT COALESCE(MAX(seq), 0) AS n FROM session_steps WHERE job_id=?", (job_id,)).fetchone()
                seq = int(seq_row["n"]) + 1
                cur = self._db.execute(
                    "INSERT INTO session_steps(job_id,seq,argv,cwd,env,timeout,state,queued_at) VALUES(?,?,?,?,?,?,?,?)",
                    (job_id, seq, json.dumps(argv), cwd, json.dumps(env or {}), timeout, "queued", self.clock()))
                step = self._step_view(
                    self._db.execute("SELECT * FROM session_steps WHERE id=?", (int(cur.lastrowid),)).fetchone()
                )
                self._db.execute("COMMIT")
                return step, None, 201
            except Exception:
                if self._db.in_transaction:
                    self._db.execute("ROLLBACK")
                raise

    def reconcile_session_steps(self) -> int:
        """Mark any queued/running steps whose parent session job is already terminal as lost on daemon restart."""
        marks = ",".join("?" for _ in TERMINAL)
        with self._lock:
            cur = self._db.execute(
                f"UPDATE session_steps SET state='lost', reason='daemon restarted', ended_at=? "
                f"WHERE state IN ('queued','running') AND job_id IN "
                f"(SELECT id FROM jobs WHERE state IN ({marks}))",
                (self.clock(), *TERMINAL),
            )
            return cur.rowcount

    def session_step_counts(self, job_ids) -> dict[int, int]:
        """Batch step count per session job_id (avoids N+1 queries in GET /v1/sessions)."""
        ids = [int(i) for i in job_ids]
        if not ids:
            return {}
        marks = ",".join("?" for _ in ids)
        with self._lock:
            rows = self._db.execute(
                f"SELECT job_id, COUNT(*) AS n FROM session_steps WHERE job_id IN ({marks}) GROUP BY job_id", ids
            ).fetchall()
            return {int(r["job_id"]): int(r["n"]) for r in rows}

    def request_session_end(self, job_id: int, owner=None, force: bool = False) -> str:
        cancelled_now = False
        with self._lock:
            job = self.get(job_id)
            if job is None:
                return "missing"
            if not job.get("session"):
                raise ValueError(f"job {job_id} is not a session")
            if owner is not None and not force and job.get("owner") != owner:
                raise PermissionError(f"session {job_id} belongs to {job.get('owner') or 'admin'}")
            if job["state"] in TERMINAL:
                return job["state"]
            if job["state"] == "queued":
                # Perform the queued-cancel transition inside self._lock so a concurrent claim() cannot race.
                cur = self._db.execute(
                    "UPDATE jobs SET state='cancelled', reason='session closed before starting', ended_at=? "
                    "WHERE id=? AND state='queued'", (self.clock(), job_id))
                if cur.rowcount == 1:
                    cancelled_now = True
                else:
                    fresh = self.get(job_id)
                    if fresh and fresh["state"] in TERMINAL:
                        return fresh["state"]
                    self.kv_set(f"session_end:{job_id}", "1")
                    return "closing"
            else:
                self.kv_set(f"session_end:{job_id}", "1")
                return "closing"
        if cancelled_now:
            self._announce_finish(job_id)
            return "cancelled"
        return "closing"

    def session_end_requested(self, job_id: int) -> bool:
        return self.kv_get(f"session_end:{job_id}") == "1"
