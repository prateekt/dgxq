"""Disk hygiene: usage reports, forget (purge bulky job data), and agent-facing deletion warnings.

Job dirs and logs on the Spark are ephemeral. Agents must pull or return what they need, then forget
their own finished jobs. Automatic retention and size caps will delete the rest.
"""

from __future__ import annotations

import os
import shutil
import time
from pathlib import Path

from . import sysinfo
from .store import TERMINAL


DAY_S = 86400.0
FORGET_HINT_DEFAULT_MB = 100.0
ARTIFACT_GRACE_DEFAULT_H = 12.0
BENCH_ARTIFACT_PIN_DEFAULT_H = 7 * 24.0  # 7d — multi-hour benches must survive casual forget (#1806)
PIN_AFTER_RUN_DEFAULT_S = 30 * 60.0
PROMOTE_NAMES = ("result.json", "progress.json", "checkpoint.json", "score.json", "scores.json")


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


def bench_pin_ttl_s() -> float:
    return max(0.0, _env_float("DGXQ_BENCH_ARTIFACT_PIN_H", BENCH_ARTIFACT_PIN_DEFAULT_H) * 3600.0)


def pin_after_run_s() -> float:
    return max(0.0, _env_float("DGXQ_PIN_AFTER_RUN_S", PIN_AFTER_RUN_DEFAULT_S))


def bench_pin_min_run_s() -> float:
    return max(0.0, _env_float("DGXQ_BENCH_PIN_MIN_RUN_S", 300.0))


def is_pinned(job: dict, *, now: float | None = None) -> bool:
    """True while metrics.disk.pinned_until is in the future."""
    disk_meta = (job.get("metrics") or {}).get("disk") or {}
    until = disk_meta.get("pinned_until")
    if until is None:
        return False
    try:
        until_f = float(until)
    except (TypeError, ValueError):
        return False
    clock = time.time() if now is None else now
    return until_f > clock


def pin_refusal(job: dict, *, force: bool = False, i_pulled: bool = False,
                now: float | None = None) -> str | None:
    """Return an error string when a pinned job must not be forgotten yet."""
    if not is_pinned(job, now=now):
        return None
    disk_meta = (job.get("metrics") or {}).get("disk") or {}
    pulled = disk_meta.get("pulled_at") is not None
    if force and (pulled or i_pulled):
        return None
    until = disk_meta.get("pinned_until")
    why = disk_meta.get("pin_reason") or "expensive/bench outputs"
    if not force:
        return (f"job {job['id']} is pinned until {until} ({why}); "
                f"pull with `dgxq artifacts {job['id']} --pull DIR`, then "
                f"`dgxq forget {job['id']} --force --i-pulled`")
    return (f"job {job['id']} is pinned ({why}); pass --i-pulled after "
            f"`dgxq artifacts {job['id']} --pull DIR` (or wait until pin expires)")


def maybe_pin_job(store, job: dict, bench_report: dict | None, *, run_s: float | None = None) -> dict | None:
    """Auto-pin benches / long runs / count-matched jobs. Returns disk meta update or None."""
    ttl = bench_pin_ttl_s()
    if ttl <= 0:
        return None
    kind = job.get("kind")
    expect = None
    observed = None
    if isinstance(bench_report, dict):
        expect = bench_report.get("expect_count")
        observed = bench_report.get("observed_count")
    count_matched = expect is not None and observed == expect
    long_run = run_s is not None and run_s >= pin_after_run_s() > 0
    if kind != "bench" and not long_run and not count_matched:
        return None
    if (kind == "bench" and job.get("state") != "done" and not count_matched
            and (observed or 0) <= 0 and run_s is not None and run_s < bench_pin_min_run_s()):
        return None
    reasons = []
    if kind == "bench":
        reasons.append("bench")
    if long_run:
        reasons.append(f"run_s={run_s:.0f}")
    if count_matched:
        reasons.append(f"count_matched={observed}")
    now = store.clock()
    pin_meta = {
        "pinned_until": now + ttl,
        "pinned_at": now,
        "pin_reason": "+".join(reasons),
    }
    # merge_metrics only — never store.update(metrics=…) with a stale job copy
    # (that wiped provenance / workspace on #1806-era pin).
    fresh = store.get(job["id"]) or job
    disk_meta = dict((fresh.get("metrics") or {}).get("disk") or {})
    disk_meta.update(pin_meta)
    store.merge_metrics(job["id"], disk=disk_meta)
    store.add_event("info", "artifact_pinned",
                    f"job {job['id']} artifacts pinned {ttl / 3600:.0f}h ({pin_meta['pin_reason']})",
                    {"job": job["id"], **pin_meta})
    return pin_meta


def promote_bench_artifacts(job: dict, job_dir: Path, bench_report: dict | None = None) -> list[str]:
    """Copy result/progress/checkpoint from cwd/worktree into job_dir when missing there.

    Returns list of promoted relative names. Emits nothing to the store (caller may warn).
    """
    job_dir = Path(job_dir)
    job_dir.mkdir(parents=True, exist_ok=True)
    candidates: list[Path] = []
    cwd = job.get("cwd")
    if cwd:
        candidates.append(Path(os.path.expanduser(str(cwd))))
    ws = (job.get("metrics") or {}).get("workspace") or {}
    for key in ("cwd", "worktree"):
        raw = ws.get(key)
        if raw:
            candidates.append(Path(raw))
    promoted: list[str] = []
    for name in PROMOTE_NAMES:
        dest = job_dir / name
        if dest.is_file():
            continue
        for base in candidates:
            src = base / name
            if src.is_file() and src.resolve() != dest.resolve():
                try:
                    shutil.copy2(src, dest)
                    promoted.append(name)
                    break
                except OSError:
                    pass
    # Common nested outputs under logs/ or out/
    for sub in ("logs", "out", "output", "results"):
        for base in candidates:
            src_dir = base / sub
            if not src_dir.is_dir():
                continue
            for pattern in ("result.json", "score*.json", "*_result.json"):
                for src in src_dir.glob(pattern):
                    if not src.is_file():
                        continue
                    dest = job_dir / src.name
                    if dest.exists():
                        continue
                    try:
                        shutil.copy2(src, dest)
                        promoted.append(f"{sub}/{src.name}")
                    except OSError:
                        pass
    if isinstance(bench_report, dict):
        expect = bench_report.get("expect_count")
        observed = bench_report.get("observed_count")
        if expect is not None and observed == expect and not (job_dir / "result.json").is_file():
            # Caller can surface artifacts_missing_result via metrics if desired.
            bench_report.setdefault("warnings", [])
            if isinstance(bench_report["warnings"], list):
                bench_report["warnings"].append("artifacts_missing_result: count matched but no result.json in job_dir")
    return promoted


def mark_pulled(store, job_id: int) -> None:
    """Record that artifacts were pulled so a pinned forget --force --i-pulled is honest."""
    job = store.get(job_id)
    if job is None:
        return
    metrics = dict(job.get("metrics") or {})
    disk_meta = dict(metrics.get("disk") or {})
    disk_meta["pulled_at"] = store.clock()
    metrics["disk"] = disk_meta
    store.update(job_id, metrics=metrics)


def dir_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    if path.is_file():
        try:
            return path.stat().st_size
        except OSError:
            return 0
    for root, _dirs, files in os.walk(path, followlinks=False):
        for name in files:
            try:
                total += (Path(root) / name).lstat().st_size
            except OSError:
                pass
    return total


def artifact_grace_s() -> float:
    return max(0.0, _env_float("DGXQ_ARTIFACT_GRACE_H", ARTIFACT_GRACE_DEFAULT_H) * 3600.0)


def log_retention_days() -> float:
    return max(0.0, _env_float("DGXQ_LOG_RETENTION_DAYS", 2.0))


def jobs_max_mb() -> float:
    return max(0.0, _env_float("DGXQ_JOBS_MAX_MB", 512.0))


def forget_hint_mb() -> float:
    return max(0.0, _env_float("DGXQ_FORGET_HINT_MB", FORGET_HINT_DEFAULT_MB))


def job_paths(home: Path, job_id: int) -> tuple[Path, Path]:
    return home / "jobs" / str(job_id), home / "logs" / f"{job_id}.log"


def job_on_disk_bytes(home: Path, job_id: int) -> int:
    job_dir, log_path = job_paths(home, job_id)
    return dir_bytes(job_dir) + dir_bytes(log_path)


def artifacts_present(home: Path, job: dict) -> bool:
    """True when bulky on-disk data for this finished job still exists."""
    if (job.get("metrics") or {}).get("disk", {}).get("artifacts_purged"):
        return False
    if job.get("state") not in TERMINAL:
        return False
    return job_on_disk_bytes(Path(home), job["id"]) > 0


def deletion_warning(job: dict, *, home: Path | None = None, bytes_on_disk: int | None = None) -> str | None:
    """Agent-facing warning that Spark data can disappear. None when already purged or not terminal."""
    if job.get("state") not in TERMINAL:
        return None
    disk_meta = (job.get("metrics") or {}).get("disk") or {}
    if disk_meta.get("artifacts_purged"):
        return (f"artifacts for #{job['id']} were already purged "
                f"(forgotten_at={disk_meta.get('forgotten_at')}); only slim metrics remain in `dgxq show`")
    size = bytes_on_disk
    if size is None and home is not None:
        size = job_on_disk_bytes(Path(home), job["id"])
    # Always warn for finished jobs; only quote a size when it is meaningful (>= 0.1 MB).
    size_txt = ""
    if size is not None and size >= 100 * 1024:
        size_txt = f" (~{size / (1024 * 1024):.1f} MB on disk)"
    hint_mb = forget_hint_mb()
    expected = ""
    if size is not None and hint_mb > 0 and size >= hint_mb * 1024 * 1024:
        expected = " Cleanup is expected for a job this large."
    return (f"data on the Spark can be deleted (grace/caps/forget){size_txt}. "
            f"Pull or return what you need now: `dgxq artifacts {job['id']} --pull DIR` — "
            f"then clean up your job: `dgxq forget {job['id']}`.{expected}")


def footer_lines(job: dict, home: Path | None = None) -> list[str]:
    warn = deletion_warning(job, home=home)
    return [f"dgxq: {warn}"] if warn else []


def dependents_blocking(store, job_id: int) -> list[int]:
    """Queued jobs that list this id in after_ids / after_any_ids."""
    blocked = []
    for job in store.queued():
        deps = list(job.get("after_ids") or []) + list(job.get("after_any_ids") or [])
        if job_id in deps:
            blocked.append(job["id"])
    return blocked


def forget_job(home, store, job_id: int, *, owner: str | None = None, admin: bool = False,
               purge_row: bool = False, force: bool = False, dry_run: bool = False,
               i_pulled: bool = False) -> dict:
    """Remove bulky on-disk data for a finished job. Keeps the DB row unless purge_row."""
    home = Path(home)
    job = store.get(job_id)
    if job is None:
        raise LookupError(f"no job {job_id}")
    if owner is not None and not admin and job.get("owner") != owner:
        raise PermissionError(f"job {job_id} belongs to {job.get('owner') or 'admin'}")
    if job["state"] not in TERMINAL:
        raise ValueError(f"job {job_id} is {job['state']}; only finished jobs can be forgotten")
    pin_err = pin_refusal(job, force=force, i_pulled=i_pulled, now=store.clock())
    if pin_err:
        raise ValueError(pin_err)
    blockers = dependents_blocking(store, job_id)
    if blockers and not force:
        raise ValueError(
            f"job {job_id} is still a dependency of queued job(s) {blockers[:8]}; "
            "wait for them, or pass --force")
    job_dir, log_path = job_paths(home, job_id)
    bytes_before = dir_bytes(job_dir) + dir_bytes(log_path)
    already = bool((job.get("metrics") or {}).get("disk", {}).get("artifacts_purged")) and bytes_before == 0
    was_pinned = is_pinned(job, now=store.clock())
    result = {
        "id": job_id,
        "state": job["state"],
        "owner": job.get("owner"),
        "label": job.get("label"),
        "bytes": bytes_before,
        "bytes_mb": round(bytes_before / (1024 * 1024), 3),
        "dry_run": dry_run,
        "purge_row": purge_row,
        "already_purged": already,
        "action": "none" if already and not purge_row else ("would_forget" if dry_run else "forgotten"),
    }
    staged_meta = job.get("staged") if isinstance(job.get("staged"), dict) else None
    if staged_meta:
        from . import staging as staging_mod
        try:
            staged_path = staging_mod.directory(home, staged_meta)
            bytes_before += dir_bytes(staged_path)
        except Exception:
            staged_path = None
        result["bytes"] = bytes_before
        result["bytes_mb"] = round(bytes_before / (1024 * 1024), 3)
    else:
        staged_path = None
    if dry_run:
        if purge_row:
            result["action"] = "would_purge_row"
        return result
    if job_dir.is_dir():
        shutil.rmtree(job_dir, ignore_errors=True)
    log_path.unlink(missing_ok=True)
    if staged_meta:
        from . import staging as staging_mod
        staging_mod.discard(home, staged_meta)
        result["staging_removed"] = True
        try:
            store.update(job_id, staged=None)
        except Exception:
            pass
    # Drop worktree for this job id if present (same as post-TTL sweep).
    work = home / "work" / str(job_id)
    if work.is_dir():
        from . import workspace
        workspace.remove_work(home, job_id)
        result["worktree_removed"] = True
    # Incomplete or setup-failed venv for this job (successful shared venvs are left for reuse / TTL).
    ws = (job.get("metrics") or {}).get("workspace") or {}
    venv_path = ws.get("venv")
    if venv_path and (job.get("tag") == "setup_failure"
                      or str(job.get("reason") or "").startswith("workspace:")):
        from . import workspace
        if workspace.discard_incomplete_venv(venv_path):
            result["venv_removed"] = True
    if purge_row:
        store.delete_job(job_id)
        result["action"] = "purged_row"
        store.add_event("info", "job_forgotten",
                        f"job {job_id} purged ({result['bytes_mb']} MB)",
                        {"job": job_id, "bytes": bytes_before, "purge_row": True})
        return result
    now = store.clock()
    metrics = dict(job.get("metrics") or {})
    disk_meta = dict(metrics.get("disk") or {})
    disk_meta.update({
        "artifacts_purged": True,
        "forgotten_at": now,
        "bytes_freed": bytes_before,
        "bytes_freed_mb": round(bytes_before / (1024 * 1024), 3),
    })
    metrics["disk"] = disk_meta
    store.update(job_id, metrics=metrics, job_dir=None)
    store.add_event("info", "job_forgotten",
                    f"job {job_id} forgotten ({result['bytes_mb']} MB)",
                    {"job": job_id, "bytes": bytes_before, "purge_row": False})
    if was_pinned:
        pulled = disk_meta.get("pulled_at") is not None
        level = "info" if pulled else "warn"
        store.add_event(level, "expensive_job_forgotten",
                        f"pinned job {job_id} forgotten after {'pull' if pulled else 'force'} ({result['bytes_mb']} MB)",
                        {"job": job_id, "bytes": bytes_before, "label": job.get("label"), "pulled": pulled})
    result["action"] = "forgotten"
    return result


def forget_many(home, store, *, ids: list[int] | None = None, mine: bool = False,
                owner: str | None = None, admin: bool = False, older_than_s: float | None = None,
                match: str | None = None, purge_row: bool = False, force: bool = False,
                dry_run: bool = False, i_pulled: bool = False) -> dict:
    """Forget by explicit ids, or mine-scoped finished jobs with optional age/match filters."""
    home = Path(home)
    now = store.clock()
    targets: list[int] = []
    if mine:
        if not admin and not owner:
            raise ValueError("mine forget needs an owner identity")
        needle = (match or "").lower()
        for job in store.recent(limit=5000, owner=None if admin else owner, states=TERMINAL):
            if not admin and job.get("owner") != owner:
                continue
            if older_than_s is not None:
                ended = job.get("ended_at") or job.get("queued_at") or 0.0
                if now - ended < older_than_s:
                    continue
            if needle and needle not in (job.get("label") or "").lower() \
                    and needle not in " ".join(job.get("argv") or []).lower():
                continue
            # Skip jobs already purged unless purge_row was requested.
            if not purge_row and (job.get("metrics") or {}).get("disk", {}).get("artifacts_purged"):
                if job_on_disk_bytes(home, job["id"]) == 0:
                    continue
            # Bulk --mine never silently wipes pinned expensive benches (#1806).
            if is_pinned(job, now=now) and not (force and i_pulled):
                continue
            targets.append(job["id"])
    elif ids:
        targets = list(ids)
    else:
        raise ValueError("give job ids, or --mine with optional --older-than / --match")
    rows = []
    skipped_pinned = []
    if mine:
        for job in store.recent(limit=5000, owner=None if admin else owner, states=TERMINAL):
            if is_pinned(job, now=now) and job["id"] not in targets:
                if not admin and owner and job.get("owner") != owner:
                    continue
                skipped_pinned.append(job["id"])
    for job_id in targets:
        try:
            rows.append(forget_job(home, store, job_id, owner=owner, admin=admin,
                                   purge_row=purge_row, force=force, dry_run=dry_run,
                                   i_pulled=i_pulled))
        except (LookupError, PermissionError, ValueError) as exc:
            rows.append({"id": job_id, "error": str(exc)})
    freed = sum(r.get("bytes") or 0 for r in rows if not r.get("error") and not r.get("dry_run"))
    out = {
        "forgotten": rows,
        "count": len([r for r in rows if not r.get("error")]),
        "errors": len([r for r in rows if r.get("error")]),
        "bytes_freed": freed,
        "bytes_freed_mb": round(freed / (1024 * 1024), 3),
        "dry_run": dry_run,
    }
    if skipped_pinned:
        out["skipped_pinned"] = skipped_pinned[:50]
        out["skipped_pinned_n"] = len(skipped_pinned)
    return out


def _disk_pressure(parts: dict) -> str | None:
    """One-line hint when staging/venvs dominate state size."""
    jobs = float(parts.get("jobs_mb") or 0)
    staging = float(parts.get("staging_mb") or 0)
    venvs = float(parts.get("venvs_mb") or 0)
    hints = []
    if staging >= max(256.0, jobs * 2):
        hints.append(f"staging {staging:g} MB (cap/age reclaim; forget also drops a job's staged files)")
    if venvs >= max(1024.0, jobs * 2):
        hints.append(f"venvs {venvs:g} MB (TTL/cap reclaim unused envs)")
    return "; ".join(hints) if hints else None


def host_inventory(*, deep: bool = False, top_n: int = 15) -> dict:
    """Host filesystem consumers outside the dgxq state dir (Ollama/HF/docker/watch paths)."""
    from . import hostdisk
    home = Path.home()
    stats = hostdisk.disk_stats(home)
    roots = []
    watch = os.environ.get(
        "DGXQ_DISK_WATCH_PATHS",
        "~/.ollama:~/vlm_bench/ollama_models:~/.cache/huggingface:~/.cache/huggingface-q1:"
        "~/vlm_bench/hf_cache:/usr/share/ollama",
    )
    for raw in watch.split(":"):
        raw = raw.strip()
        if not raw:
            continue
        path = Path(os.path.expanduser(raw))
        if not path.exists():
            continue
        roots.append({"path": str(path), "mb": round(dir_bytes(path) / (1024 * 1024), 1)})
    roots.sort(key=lambda r: -r["mb"])
    top = []
    if deep:
        try:
            # Depth-1 under $HOME (fast enough for --host)
            for child in home.iterdir():
                if child.name.startswith(".") and child.name not in (
                        ".cache", ".ollama", ".local"):
                    continue
                if not child.is_dir():
                    continue
                top.append({"path": str(child), "mb": round(dir_bytes(child) / (1024 * 1024), 1)})
            top.sort(key=lambda r: -r["mb"])
            top = top[:top_n]
        except OSError:
            pass
    docker_df = None
    try:
        import subprocess as _sp
        out = _sp.run(["docker", "system", "df", "--format", "{{.Type}}\t{{.Size}}\t{{.Reclaimable}}"],
                      capture_output=True, text=True, timeout=30)
        if out.returncode == 0:
            docker_df = out.stdout.strip()
    except (OSError, Exception):
        docker_df = None
    return {
        **stats,
        "level": hostdisk.level(home),
        "roots": roots[:top_n],
        "top_home": top,
        "docker_df": docker_df,
    }


def usage_report(home, store, *, owner: str | None = None, admin: bool = False, top_n: int = 15,
                 host: bool = False) -> dict:
    """Breakdown of dgxq state directory sizes and largest finished job dirs."""
    from . import hostdisk
    home = Path(home)
    parts = {}
    for name in ("jobs", "logs", "staging", "work", "repos", "venvs", "backups", "stacks"):
        parts[name + "_mb"] = round(dir_bytes(home / name) / (1024 * 1024), 2)
    stats = hostdisk.disk_stats(home)
    free = stats.get("free_mb")
    largest = []
    jobs_root = home / "jobs"
    if jobs_root.is_dir():
        for path in jobs_root.iterdir():
            if not path.is_dir() or not path.name.isdigit():
                continue
            job_id = int(path.name)
            job = store.get(job_id)
            size = dir_bytes(path) + dir_bytes(home / "logs" / f"{job_id}.log")
            if size <= 0:
                continue
            row = {
                "id": job_id,
                "bytes": size,
                "bytes_mb": round(size / (1024 * 1024), 2),
                "owner": (job or {}).get("owner"),
                "label": (job or {}).get("label"),
                "state": (job or {}).get("state"),
                "ended_at": (job or {}).get("ended_at"),
                "mine": bool(owner and job and job.get("owner") == owner),
            }
            largest.append(row)
    largest.sort(key=lambda r: (-int(r.get("mine") or 0), -r["bytes"]))
    mine_hint = [
        r["id"] for r in largest
        if r.get("mine") and r.get("ended_at") is not None
        and r.get("state") in ("done", "failed", "cancelled", "lost")
    ][:8]
    out = {
        "home": str(home),
        "free_mb": None if free is None else round(free, 1),
        "used_mb": stats.get("used_mb"),
        "used_pct": stats.get("used_pct"),
        "total_mb": stats.get("total_mb"),
        "level": hostdisk.level(home),
        "parts_mb": parts,
        "total_state_mb": round(sum(parts.values()), 2),
        "caps": {
            "log_retention_days": log_retention_days(),
            "jobs_max_mb": jobs_max_mb(),
            "artifact_grace_h": artifact_grace_s() / 3600.0,
            "forget_hint_mb": forget_hint_mb(),
            "db_retention_days": _env_float("DGXQ_DB_RETENTION_DAYS", 90.0),
            "staging_max_mb": _env_float("DGXQ_STAGING_MAX_MB", 256.0),
            "staging_age_h": _env_float("DGXQ_STAGING_AGE_H", artifact_grace_s() / 3600.0),
            "staging_retry_grace_h": _env_float("DGXQ_STAGING_RETRY_GRACE_H", 24.0),
            "worktree_ttl_s": _env_float("DGXQ_WORKTREE_TTL_S", 2 * 86400),
            "venv_ttl_s": _env_float("DGXQ_VENV_TTL_S", 7 * 86400),
            "venvs_max_mb": _env_float("DGXQ_VENVS_MAX_MB", 4096.0),
            "disk_min_free_mb": hostdisk.min_free_mb(),
            "disk_warn_free_mb": hostdisk.warn_free_mb(),
            "disk_run_floor_mb": hostdisk.run_floor_mb(),
            "disk_warn_used_pct": hostdisk.warn_used_pct(),
            "disk_refuse_used_pct": hostdisk.refuse_used_pct(),
            "disk_kill_used_pct": hostdisk.kill_used_pct(),
        },
        "largest_jobs": largest[:top_n],
        "forget_hint": (
            f"clean up your finished jobs: dgxq forget {' '.join(str(i) for i in mine_hint)}"
            if mine_hint else
            "after you pull artifacts, clean up with: dgxq forget ID   or   dgxq forget --mine --older-than 6h"
        ),
        "warning": ("data on the Spark can be deleted (grace/caps/forget). "
                    "Pull or return what you need, then forget your own finished jobs. "
                    "Host models: `dgxq reclaim --dry-run` / pin workhorses / use --bakeoff for candidates."),
        "pressure": _disk_pressure(parts),
    }
    # Always attach a light host summary; deep scan on --host
    out["host"] = host_inventory(deep=host, top_n=top_n)
    return out


def attach_disk_fields(job: dict, home) -> dict:
    """Enrich a job view with disk warning / purged flag for JSON consumers."""
    home = Path(home)
    out = dict(job)
    disk_meta = dict((out.get("metrics") or {}).get("disk") or {})
    if out.get("state") in TERMINAL:
        on_disk = job_on_disk_bytes(home, out["id"])
        disk_meta["bytes_on_disk"] = on_disk
        disk_meta["bytes_on_disk_mb"] = round(on_disk / (1024 * 1024), 3)
        warn = deletion_warning(out, home=home, bytes_on_disk=on_disk)
        if warn:
            disk_meta["warning"] = warn
            notes = list(out.get("notes") or [])
            if warn not in notes:
                notes.append(warn)
            out["notes"] = notes
    if disk_meta:
        metrics = dict(out.get("metrics") or {})
        metrics["disk"] = {**(metrics.get("disk") or {}), **disk_meta}
        out["metrics"] = metrics
    return out
