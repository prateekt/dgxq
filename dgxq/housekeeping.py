"""Retention: old job logs and job directories, and finished job rows and events past their retention.

Only finished jobs are ever removed. A job that is queued or running keeps its log and its row whatever its age.
Log and directory retention is by file age, the database by job end time.
"""

from __future__ import annotations

import os
import shutil
import time
from pathlib import Path

from .store import TERMINAL, Store

DAY_S = 86400.0


def _days(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


def run(store: Store, home, now: float | None = None) -> dict:
    now = time.time() if now is None else now
    home = Path(home)
    log_cutoff = now - _days("DGXQ_LOG_RETENTION_DAYS", 14) * DAY_S
    row_cutoff = now - _days("DGXQ_DB_RETENTION_DAYS", 90) * DAY_S
    report = {"logs_removed": 0, "job_dirs_removed": 0, "rows_removed": 0, "events_removed": 0, "holds_removed": 0}

    def finished(job_id: int) -> bool:
        job = store.get(job_id)
        return job is None or job["state"] in TERMINAL

    logs = home / "logs"
    if logs.is_dir():
        for path in logs.glob("*.log"):
            try:
                job_id = int(path.stem)
            except ValueError:
                continue
            if path.stat().st_mtime < log_cutoff and finished(job_id):
                path.unlink(missing_ok=True)
                report["logs_removed"] += 1

    jobs = home / "jobs"
    if jobs.is_dir():
        for path in jobs.iterdir():
            try:
                job_id = int(path.name)
            except ValueError:
                continue
            if path.is_dir() and path.stat().st_mtime < log_cutoff and finished(job_id):
                shutil.rmtree(path, ignore_errors=True)
                report["job_dirs_removed"] += 1

    pruned = store.prune(row_cutoff)
    report["rows_removed"] = pruned["jobs"]
    report["events_removed"] = pruned["events"]
    report["holds_removed"] = pruned["holds"]
    return report
