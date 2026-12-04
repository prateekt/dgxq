"""Retention: old job logs and job directories, and finished job rows and events past their retention.

Only finished jobs are ever removed. A job that is queued or running keeps its log and its row whatever its age.
Log and directory retention is by file age, the database by job end time.
"""

from __future__ import annotations

import os
import shutil
import time
from pathlib import Path

from . import workspace
from .store import TERMINAL, Store

DAY_S = 86400.0


def _days(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


def backup_daily(store: Store, home: Path, now: float) -> str | None:
    """One backup per UTC day, keeping the newest DGXQ_BACKUP_KEEP (default 7)."""
    backups = home / "backups"
    name = time.strftime("queue-%Y%m%d.db", time.gmtime(now))
    if (backups / name).exists():
        return None
    store.backup(backups / name)
    keep = int(_days("DGXQ_BACKUP_KEEP", 7))
    for old in sorted(backups.glob("queue-*.db"))[:-keep] if keep > 0 else []:
        old.unlink(missing_ok=True)
    return name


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

    report.update(workspace.sweep(home, store, now))
    report["backup"] = backup_daily(store, home, now)
    pruned = store.prune(row_cutoff)
    report["rows_removed"] = pruned["jobs"]
    report["events_removed"] = pruned["events"]
    report["holds_removed"] = pruned["holds"]
    return report
