"""Shared low-level helpers used across dgxq modules (env parsing, durations, /proc)."""

from __future__ import annotations

import math
import os
import re

from . import sysinfo

DURATION_UNITS = {"s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0, "w": 604800.0}
CONTAINER_CGROUP_RE = re.compile(r"docker-[0-9a-f]{12,}\.scope|/docker/[0-9a-f]{12,}|containerd|kubepods|libpod-")


def env_float(name: str, default: float) -> float:
    try:
        value = float(os.environ.get(name, default))
        return value if math.isfinite(value) else float(default)
    except (TypeError, ValueError):
        return float(default)


def env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return int(default)


def parse_duration(text: str, *, default_unit: str = "s", allow_zero: bool = False) -> float:
    """Parse durations like '45s', '90m', '2h', '1d', '1w' into seconds.

    `default_unit` controls what a bare number means ('s' for seconds, 'm' for minutes).
    """
    raw = (text or "").strip().lower()
    if not raw:
        raise ValueError("duration cannot be empty; use for example 90m, 2h or 1d")
    unit = raw[-1] if raw[-1] in DURATION_UNITS else default_unit
    num = raw[:-1] if raw[-1] in DURATION_UNITS else raw
    try:
        seconds = float(num) * DURATION_UNITS[unit]
    except (ValueError, KeyError):
        raise ValueError(f"cannot read {text!r} as a duration; use for example 90m, 2h or 1d") from None
    if not math.isfinite(seconds):
        raise ValueError("duration must be finite")
    if seconds < 0 or (not allow_zero and seconds == 0):
        raise ValueError("duration must be more than zero")
    return seconds


def format_duration(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    total = int(max(0, seconds))
    hours, rest = divmod(total, 3600)
    minutes, secs = divmod(rest, 60)
    if hours:
        return f"{hours}h{minutes:02d}m"
    if minutes:
        return f"{minutes}m{secs:02d}s"
    return f"{secs}s"


OOM_SCORE_MAX = 1000
DEFAULT_CHILD_OOM_BUMP = 300


def child_oom_target(current: int, bump: int = DEFAULT_CHILD_OOM_BUMP) -> int:
    """The oom_score_adj a job's child gets: above the score it inherits, so a runaway job is killed before the daemon.

    An unprivileged process may raise its own oom_score_adj but not lower it. Writing 0 failed silently whenever the
    daemon's unit set a negative score (OOMScoreAdjust=-900 protects the daemon, and its children inherit that), and
    the job stayed as protected as the daemon. The target is the larger of 0 and the inherited score, plus `bump`,
    capped at 1000. It is never below the inherited score, so the write is always allowed.
    runner.py carries the same rule (it runs as a bare script and cannot import this package).
    """
    return min(OOM_SCORE_MAX, max(0, int(current)) + max(0, int(bump)))


def read_oom_score(pid: int | str = "self") -> int | None:
    """/proc/<pid>/oom_score_adj as an int, or None when it cannot be read."""
    try:
        return int((sysinfo.proc_root() / str(pid) / "oom_score_adj").read_text().strip())
    except (OSError, ValueError):
        return None


def child_bump() -> int:
    """DGXQ_CHILD_OOM_BUMP, the points added above the inherited score for a job's child (default 300)."""
    return max(0, env_int("DGXQ_CHILD_OOM_BUMP", DEFAULT_CHILD_OOM_BUMP))


def proc_stat_fields(pid: int) -> list[str] | None:
    """Fields after `(comm)` from /proc/<pid>/stat, or None if unavailable."""
    try:
        stat = (sysinfo.proc_root() / str(pid) / "stat").read_text()
        return stat.rsplit(")", 1)[1].split()
    except (OSError, IndexError):
        return None


def proc_start(pid: int) -> str | None:
    """Process start time from /proc, used to tell a live job from a recycled PID."""
    fields = proc_stat_fields(pid)
    return fields[19] if fields and len(fields) > 19 else None


def pgrp_of(pid: int) -> int | None:
    """Process group id of `pid` from /proc, or None when gone."""
    fields = proc_stat_fields(pid)
    if not fields or len(fields) < 3:
        return None
    try:
        return int(fields[2])
    except ValueError:
        return None


def in_container(pid: int) -> bool:
    """True when `pid` runs inside a container according to /proc/<pid>/cgroup."""
    try:
        text = (sysinfo.proc_root() / str(pid) / "cgroup").read_text()
    except OSError:
        return False
    return bool(CONTAINER_CGROUP_RE.search(text))


def run_mem_floor_mb(job: dict | None = None) -> float:
    """Configured run-time RAM floor in MB (0 = off).

    An explicit per-job `run_mem_floor_mb` (validated/clamped by server.py on submit) overrides
    the host default directly. Otherwise, with a compose stack, subtract DGXQ_STACK_MEM_SLACK_MB
    (default 1024) so a host floor of 4096 becomes ~3072 under privacy stacks — brief rerank dips
    stop killing after grace (#743/#754). Floor never drops below 2048 when a stack slack is applied.
    """
    if job and job.get("run_mem_floor_mb") is not None:
        return max(0.0, float(job["run_mem_floor_mb"]))
    configured = max(0.0, env_float("DGXQ_RUN_MEM_FLOOR_MB", 0))
    if configured <= 0:
        return 0.0
    if job and job.get("stack"):
        slack = max(0.0, env_float("DGXQ_STACK_MEM_SLACK_MB", 1024.0))
        if slack > 0:
            return max(2048.0, configured - slack)
    return configured


def run_mem_floor_hold_s(job: dict | None = None) -> float:
    """Seconds available RAM must stay below the floor before the watchdog kills.

    Stack jobs hold at least 30s: brief dips during rerank/HTTP under a privacy stack are normal.
    """
    hold = max(0.0, env_float("DGXQ_RUN_MEM_FLOOR_HOLD_S", 15.0))
    if job and job.get("stack"):
        hold = max(hold, 30.0)
    return hold


def run_mem_floor_grace_s() -> float:
    """After run start, dips below the floor only warn; no kill until grace expires."""
    return max(0.0, env_float("DGXQ_RUN_MEM_FLOOR_GRACE_S", 120.0))
