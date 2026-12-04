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


def _rotate_jsonl(path: Path, max_mb: float) -> bool:
    """Rotate an append-only JSONL file to .1 once it exceeds max_mb."""
    if max_mb <= 0 or not path.is_file():
        return False
    try:
        if path.stat().st_size <= max_mb * 1024 * 1024:
            return False
        backup = path.with_name(path.name + ".1")
        os.replace(path, backup)
        return True
    except OSError:
        return False


def run(store: Store, home, now: float | None = None) -> dict:
    now = time.time() if now is None else now
    home = Path(home)
    log_cutoff = now - _days("DGXQ_LOG_RETENTION_DAYS", 14) * DAY_S
    row_cutoff = now - _days("DGXQ_DB_RETENTION_DAYS", 90) * DAY_S
    corrupt_cutoff = now - _days("DGXQ_CORRUPT_RETENTION_DAYS", 30) * DAY_S
    report = {"logs_removed": 0, "job_dirs_removed": 0, "rows_removed": 0, "events_removed": 0,
              "holds_removed": 0, "backups_removed": 0, "corrupt_removed": 0, "rotated": []}

    def job_end_or_none(job_id: int) -> tuple[bool, float | None]:
        job = store.get(job_id)
        if job is None:
            return True, None
        return job["state"] in TERMINAL, job.get("ended_at")

    logs = home / "logs"
    if logs.is_dir():
        for path in logs.glob("*.log"):
            try:
                job_id = int(path.stem)
            except ValueError:
                continue
            is_done, ended_at = job_end_or_none(job_id)
            if not is_done:
                continue
            try:
                mtime = path.stat().st_mtime
                age_ts = min(ended_at, mtime) if ended_at is not None else mtime
            except OSError:
                continue
            if age_ts < log_cutoff:
                path.unlink(missing_ok=True)
                report["logs_removed"] += 1

    jobs = home / "jobs"
    if jobs.is_dir():
        for path in jobs.iterdir():
            try:
                job_id = int(path.name)
            except ValueError:
                continue
            if not path.is_dir():
                continue
            is_done, ended_at = job_end_or_none(job_id)
            if not is_done:
                continue
            try:
                mtime = path.stat().st_mtime
                age_ts = min(ended_at, mtime) if ended_at is not None else mtime
            except OSError:
                continue
            if age_ts < log_cutoff:
                shutil.rmtree(path, ignore_errors=True)
                report["job_dirs_removed"] += 1

    # Prune old pre-deploy snapshots and ancient corrupt DB copies.
    backups = home / "backups"
    if backups.is_dir():
        keep_pre = int(_days("DGXQ_PREDEPLOY_BACKUP_KEEP", 5))
        pre = sorted(backups.glob("pre-deploy-*.db"), key=lambda p: p.stat().st_mtime)
        for old in (pre[:-keep_pre] if keep_pre > 0 else pre):
            old.unlink(missing_ok=True)
            report["backups_removed"] += 1
    for corrupt in home.glob("queue.db.corrupt-*"):
        try:
            if corrupt.stat().st_mtime < corrupt_cutoff:
                corrupt.unlink(missing_ok=True)
                report["corrupt_removed"] += 1
        except OSError:
            pass

    # Cap unbounded JSONL growth (audit.jsonl and telemetry/thermal.jsonl).
    max_mb = _days("DGXQ_JSONL_MAX_MB", 20.0)
    for rel in ("audit.jsonl", "telemetry/thermal.jsonl"):
        if _rotate_jsonl(home / rel, max_mb):
            report["rotated"].append(rel)

    report.update(workspace.sweep(home, store, now))
    report["backup"] = backup_daily(store, home, now)
    pruned = store.prune(row_cutoff)
    report["rows_removed"] = pruned["jobs"]
    report["events_removed"] = pruned["events"]
    report["holds_removed"] = pruned["holds"]
    store.maintain()
    return report
