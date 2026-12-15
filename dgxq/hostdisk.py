"""Host disk pressure: free-MB and used-% gates for admit, warn, kill, and reclaim triggers."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

from . import sysinfo


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


def warn_free_mb() -> float:
    return max(0.0, _env_float("DGXQ_DISK_WARN_FREE_MB", 102400.0))


def min_free_mb() -> float:
    """Admit refuse floor (also doctor fail). Default 50 GB."""
    return max(0.0, _env_float("DGXQ_DISK_MIN_FREE_MB", 51200.0))


def run_floor_mb() -> float:
    return max(0.0, _env_float("DGXQ_DISK_RUN_FLOOR_MB", 10240.0))


def warn_used_pct() -> float:
    return max(0.0, min(100.0, _env_float("DGXQ_DISK_WARN_USED_PCT", 85.0)))


def refuse_used_pct() -> float:
    return max(0.0, min(100.0, _env_float("DGXQ_DISK_REFUSE_USED_PCT", 92.0)))


def kill_used_pct() -> float:
    return max(0.0, min(100.0, _env_float("DGXQ_DISK_KILL_USED_PCT", 97.0)))


def disk_stats(path) -> dict:
    """Return free_mb, used_mb, total_mb, used_pct for the filesystem of path. None fields if unreadable."""
    try:
        usage = shutil.disk_usage(str(path))
    except OSError:
        return {"free_mb": None, "used_mb": None, "total_mb": None, "used_pct": None}
    total = usage.total / (1024.0 * 1024.0)
    free = usage.free / (1024.0 * 1024.0)
    used = (usage.total - usage.free) / (1024.0 * 1024.0)
    pct = None if total <= 0 else 100.0 * used / total
    return {
        "free_mb": round(free, 1),
        "used_mb": round(used, 1),
        "total_mb": round(total, 1),
        "used_pct": None if pct is None else round(pct, 2),
    }


def free_disk_mb(path) -> float | None:
    return sysinfo.free_disk_mb(path)


def used_pct(path) -> float | None:
    return disk_stats(path).get("used_pct")


def level(path) -> str:
    """ok | warn | refuse | kill — whichever free-MB or used-% trips first (kill > refuse > warn)."""
    stats = disk_stats(path)
    free = stats["free_mb"]
    pct = stats["used_pct"]
    kill_f, refuse_f, warn_f = run_floor_mb(), min_free_mb(), warn_free_mb()
    kill_p, refuse_p, warn_p = kill_used_pct(), refuse_used_pct(), warn_used_pct()
    if free is not None and kill_f > 0 and free < kill_f:
        return "kill"
    if pct is not None and kill_p > 0 and pct >= kill_p:
        return "kill"
    if free is not None and refuse_f > 0 and free < refuse_f:
        return "refuse"
    if pct is not None and refuse_p > 0 and pct >= refuse_p:
        return "refuse"
    if free is not None and warn_f > 0 and free < warn_f:
        return "warn"
    if pct is not None and warn_p > 0 and pct >= warn_p:
        return "warn"
    return "ok"


def admit_refusal(path) -> str | None:
    """Reason string when new work must not start, else None."""
    stats = disk_stats(path)
    free, pct = stats["free_mb"], stats["used_pct"]
    need = min_free_mb()
    if need > 0 and free is not None and free < need:
        return f"disk admission: {free:.0f} MB free, need {need:.0f} MB"
    refuse_p = refuse_used_pct()
    if refuse_p > 0 and pct is not None and pct >= refuse_p:
        return f"disk admission: {pct:.0f}% used, refuse at {refuse_p:.0f}%"
    return None


def pull_size_refusal(path, estimated_mb: float) -> str | None:
    """Refuse a pull that would leave free below the admit floor after download."""
    if estimated_mb <= 0:
        return None
    free = free_disk_mb(path)
    need = min_free_mb()
    if free is None or need <= 0:
        return None
    if free - estimated_mb < need:
        return (f"disk admission: pull needs ~{estimated_mb:.0f} MB but only {free:.0f} MB free "
                f"(need {need:.0f} MB remaining); `dgxq reclaim --dry-run` or free space")
    return None


def run_watchdog_trip(path) -> tuple[bool, float | None, float]:
    """(tripped, free_mb, floor_mb) for the mid-run disk watchdog."""
    floor = run_floor_mb()
    stats = disk_stats(path)
    free, pct = stats["free_mb"], stats["used_pct"]
    if floor > 0 and free is not None and free < floor:
        return True, free, floor
    kill_p = kill_used_pct()
    if kill_p > 0 and pct is not None and pct >= kill_p:
        # Treat used-% kill as floor trip; report free for the reason string.
        return True, free, floor if floor > 0 else 0.0
    return False, free, floor


def home_expand(raw: str) -> Path:
    return Path(os.path.expanduser(raw))
