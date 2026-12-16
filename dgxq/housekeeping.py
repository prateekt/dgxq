"""Retention: old job logs and job directories, and finished job rows and events past their retention.

Only finished jobs are ever removed. A job that is queued or running keeps its log and its row whatever its age.
Log and directory retention is by file age, the database by job end time.

Artifact dirs honor DGXQ_ARTIFACT_GRACE_H (default 12h) for age-based deletion so agents can pull first.
Size-cap eviction may still reclaim the largest finished dirs when over DGXQ_JOBS_MAX_MB (default 512).
"""

from __future__ import annotations

import os
import shutil
import time
from pathlib import Path

from . import disk as disk_mod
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


def _dir_bytes(path: Path) -> int:
    return disk_mod.dir_bytes(path)


def _evict_jobs_to_cap(store: Store, jobs_dir: Path, cap_bytes: int, home: Path,
                       grace_s: float, now: float) -> tuple[int, int]:
    """Evict finished jobs/<id>/ when total size exceeds cap_bytes.

    Prefers the largest finished dirs that are past the artifact grace window. Active jobs are never touched.
    Within the grace window, only evict if still over cap after removing all past-grace candidates (still
    largest-first among in-grace finished jobs).
    """
    if cap_bytes <= 0 or not jobs_dir.is_dir():
        return 0, 0
    total = 0
    past_grace: list[tuple[int, float, Path, int]] = []  # (-size, age_ts, path, job_id)
    in_grace: list[tuple[int, float, Path, int]] = []
    for path in jobs_dir.iterdir():
        if not path.is_dir():
            continue
        size = _dir_bytes(path)
        total += size
        try:
            job_id = int(path.name)
        except ValueError:
            continue
        job = store.get(job_id)
        if job is not None and job["state"] not in TERMINAL:
            continue
        # Never cap-evict pinned expensive/bench artifacts (#1806).
        if job is not None and disk_mod.is_pinned(job, now=now):
            continue
        ended = job.get("ended_at") if job is not None else None
        try:
            mtime = path.stat().st_mtime
        except OSError:
            mtime = 0.0
        age_ts = min(ended, mtime) if ended is not None else mtime
        age = now - age_ts
        entry = (-size, age_ts, path, job_id)
        if age < grace_s:
            in_grace.append(entry)
        else:
            past_grace.append(entry)
    if total <= cap_bytes:
        return 0, 0
    past_grace.sort()  # largest first (negative size)
    in_grace.sort()
    removed = 0
    freed = 0

    def _drop(path: Path, size: int, job_id: int) -> None:
        nonlocal total, removed, freed
        shutil.rmtree(path, ignore_errors=True)
        (home / "logs" / f"{job_id}.log").unlink(missing_ok=True)
        total -= size
        freed += size
        removed += 1
        job = store.get(job_id)
        if job is not None:
            metrics = dict(job.get("metrics") or {})
            disk_meta = dict(metrics.get("disk") or {})
            disk_meta.update({"artifacts_purged": True, "forgotten_at": now,
                              "bytes_freed": size, "evicted_by": "jobs_cap"})
            metrics["disk"] = disk_meta
            try:
                store.update(job_id, metrics=metrics, job_dir=None)
            except Exception:
                pass

    for neg_size, _age, path, job_id in past_grace:
        if total <= cap_bytes:
            break
        _drop(path, -neg_size, job_id)
    for neg_size, _age, path, job_id in in_grace:
        if total <= cap_bytes:
            break
        _drop(path, -neg_size, job_id)
    return removed, freed


def _evict_staging_to_cap(store: Store, staging_dir: Path, cap_bytes: int, now: float) -> tuple[int, int]:
    """Evict oldest unreferenced staging/<hex>/ directories when total size exceeds cap_bytes.

    Active (queued/running) jobs' staging dirs are never touched. Recently failed jobs' staging dirs
    (within DGXQ_STAGING_RETRY_GRACE_H, default 24h) are preserved ahead of older completed/unreferenced dirs.
    """
    if cap_bytes <= 0 or not staging_dir.is_dir():
        return 0, 0
    grace_s = max(0.0, _days("DGXQ_STAGING_RETRY_GRACE_H", 24.0)) * 3600.0
    protected: set[str] = set()
    recent_failed: set[str] = set()
    for job in (*store.running(), *store.queued()):
        staged = job.get("staged") or {}
        rel = staged.get("dir") if isinstance(staged, dict) else None
        if rel:
            protected.add(Path(rel).name)
    for job in store.recent(limit=2000, states=("failed", "lost")):
        staged = job.get("staged") or {}
        rel = staged.get("dir") if isinstance(staged, dict) else None
        if not rel:
            continue
        ended = job.get("ended_at") or job.get("queued_at") or 0.0
        if now - ended <= grace_s:
            recent_failed.add(Path(rel).name)
    total = 0
    evictable: list[tuple[int, float, int, Path]] = []
    for path in staging_dir.iterdir():
        if not path.is_dir():
            continue
        size = _dir_bytes(path)
        total += size
        if path.name in protected:
            continue
        try:
            mtime = path.stat().st_mtime
        except OSError:
            mtime = 0.0
        if path.name in recent_failed:
            continue
        evictable.append((0, mtime, size, path))
    if total <= cap_bytes:
        return 0, 0
    evictable.sort(key=lambda item: (item[0], item[1]))
    removed = 0
    freed = 0
    for _prio, _mtime, size, path in evictable:
        if total <= cap_bytes:
            break
        shutil.rmtree(path, ignore_errors=True)
        total -= size
        freed += size
        removed += 1
    return removed, freed


def run(store: Store, home, now: float | None = None) -> dict:
    now = time.time() if now is None else now
    home = Path(home)
    log_cutoff = now - _days("DGXQ_LOG_RETENTION_DAYS", 2.0) * DAY_S
    grace_s = disk_mod.artifact_grace_s()
    # Age deletion only for jobs past both retention and grace (grace can extend keep beyond retention for young jobs).
    age_cutoff = min(log_cutoff, now - grace_s) if grace_s > 0 else log_cutoff
    row_cutoff = now - _days("DGXQ_DB_RETENTION_DAYS", 90) * DAY_S
    corrupt_cutoff = now - _days("DGXQ_CORRUPT_RETENTION_DAYS", 30) * DAY_S
    report = {"logs_removed": 0, "job_dirs_removed": 0, "staging_removed": 0, "rows_removed": 0,
              "events_removed": 0, "holds_removed": 0, "backups_removed": 0, "corrupt_removed": 0, "rotated": [],
              "work_mb": round(_dir_bytes(home / "work") / (1024 * 1024), 2),
              "repos_mb": round(_dir_bytes(home / "repos") / (1024 * 1024), 2),
              "jobs_mb": round(_dir_bytes(home / "jobs") / (1024 * 1024), 2)}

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
            if age_ts < age_cutoff:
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
            job = store.get(job_id)
            if job is not None and disk_mod.is_pinned(job, now=now):
                continue
            if age_ts < age_cutoff:
                shutil.rmtree(path, ignore_errors=True)
                (home / "logs" / f"{job_id}.log").unlink(missing_ok=True)
                report["job_dirs_removed"] += 1
                if job is not None:
                    metrics = dict(job.get("metrics") or {})
                    disk_meta = dict(metrics.get("disk") or {})
                    disk_meta.update({"artifacts_purged": True, "forgotten_at": now, "evicted_by": "age"})
                    metrics["disk"] = disk_meta
                    try:
                        store.update(job_id, metrics=metrics, job_dir=None)
                    except Exception:
                        pass
        jobs_cap_mb = _days("DGXQ_JOBS_MAX_MB", 512.0)
        if jobs_cap_mb > 0:
            evicted, freed = _evict_jobs_to_cap(store, jobs, int(jobs_cap_mb * 1024 * 1024), home, grace_s, now)
            if evicted:
                report["job_dirs_removed"] += evicted
                report["jobs_evicted_mb"] = round(freed / (1024 * 1024), 2)

    staging_dir = home / "staging"
    if staging_dir.is_dir():
        # Age-evict finished, unreferenced staging past DGXQ_STAGING_AGE_H (default = artifact grace).
        # workspace.sweep also ages staging by worktree TTL; this shorter age reclaims sooner under disk pressure.
        from . import staging as staging_pkg
        staging_age_h = max(0.0, _days("DGXQ_STAGING_AGE_H", disk_mod.artifact_grace_s() / 3600.0))
        if staging_age_h > 0:
            aged = staging_pkg.sweep(home, store, staging_age_h * 3600.0, now)
            if aged:
                report["staging_removed"] = report.get("staging_removed", 0) + aged
                report["staging_aged"] = aged
        staging_cap_mb = _days("DGXQ_STAGING_MAX_MB", 256.0)
        if staging_cap_mb > 0:
            evicted, freed = _evict_staging_to_cap(store, staging_dir, int(staging_cap_mb * 1024 * 1024), now)
            if evicted:
                report["staging_removed"] = report.get("staging_removed", 0) + evicted
                report["staging_evicted_mb"] = round(freed / (1024 * 1024), 2)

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

    fallback_mb = os.environ.get("DGXQ_JSONL_MAX_MB")
    audit_mb = _days("DGXQ_AUDIT_LOG_MAX_MB", float(fallback_mb) if fallback_mb else 20.0)
    thermal_mb = _days("DGXQ_THERMAL_LOG_MAX_MB", float(fallback_mb) if fallback_mb else 10.0)
    for rel, limit_mb in (("audit.jsonl", audit_mb), ("telemetry/thermal.jsonl", thermal_mb)):
        if _rotate_jsonl(home / rel, limit_mb):
            report["rotated"].append(rel)

    report.update(workspace.sweep(home, store, now))
    report["backup"] = backup_daily(store, home, now)
    pruned = store.prune(row_cutoff)
    report["rows_removed"] = pruned["jobs"]
    report["events_removed"] = pruned["events"]
    report["holds_removed"] = pruned["holds"]
    store.maintain()
    return report
