"""Thermal guard: pause every running job while the box is too hot, resume when it has cooled.

Above DGXQ_THERMAL_HIGH_C (default 90) the job's process group gets SIGSTOP. It resumes only below
DGXQ_THERMAL_LOW_C (default 75), so it does not flap at the edge. Paused time is not counted against the job's
timeout or stall watchdog, and it is recorded on the job (metrics.thermal, paused_s). Every reading is appended,
with fsync, to telemetry/thermal.jsonl so a crash leaves a complete record of the last temperatures.

A missing sensor never pauses anything; it is reported once as a warning event.
"""

from __future__ import annotations

import os
import signal
import time
from pathlib import Path

from . import sysinfo
from .durable import append_jsonl


def _env(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


def default_read() -> float | None:
    """Hottest of the thermal zones and the GPU. None only when neither can be read."""
    values = [v for v in (sysinfo.thermal_max_c(), sysinfo.gpu_temp_c()) if v is not None]
    return max(values) if values else None


def _signal_group(pgid: int, sig: int) -> None:
    try:
        os.killpg(pgid, sig)
    except (ProcessLookupError, PermissionError):
        pass


class ThermalGuard:
    def __init__(self, store, telemetry, high=None, low=None, interval=None, read=None, clock=time.monotonic):
        self.store = store
        self.telemetry = Path(telemetry)
        self.high = _env("DGXQ_THERMAL_HIGH_C", 90) if high is None else float(high)
        self.low = _env("DGXQ_THERMAL_LOW_C", 75) if low is None else float(low)
        if self.low >= self.high:
            raise ValueError("DGXQ_THERMAL_LOW_C must be below DGXQ_THERMAL_HIGH_C")
        self.interval = _env("DGXQ_THERMAL_INTERVAL_S", 2.0) if interval is None else float(interval)
        self.read = read or default_read
        self.clock = clock
        self.paused: dict[int, dict] = {}   # job_id -> {"pgid", "since"}
        self.totals: dict[int, float] = {}  # job_id -> seconds paused so far
        self.last_check = None
        self.last_temp = None
        self.sensor_missing = False

    def is_paused(self, job_id: int) -> bool:
        return job_id in self.paused

    def any_paused(self) -> bool:
        return bool(self.paused)

    def tick(self, job_id: int, pgid: int) -> float:
        """Called from a job's monitor loop. Returns seconds of pause that ended on this call (usually 0)."""
        now = self.clock()
        if self.last_check is not None and now - self.last_check < self.interval:
            return 0.0
        self.last_check = now
        temp = self.read()
        self.last_temp = temp
        append_jsonl(self.telemetry, {"ts": time.time(), "job": job_id, "temp_c": temp,
                                      "paused": sorted(self.paused), "high": self.high, "low": self.low})
        if temp is None:
            if not self.sensor_missing:
                self.sensor_missing = True
                self.store.add_event("warn", "thermal_sensor_missing",
                                     "no thermal or GPU temperature readable; thermal guard inactive")
            return 0.0
        self.sensor_missing = False
        if job_id not in self.paused and temp >= self.high:
            _signal_group(pgid, signal.SIGSTOP)
            self.paused[job_id] = {"pgid": pgid, "since": now}
            self.store.add_event("alert", "thermal_pause", f"job {job_id} paused at {temp:.0f} C (high {self.high:g})",
                                 {"job": job_id, "temp_c": temp})
            return 0.0
        if job_id in self.paused and temp <= self.low:
            return self._resume(job_id, now, reason=f"cooled to {temp:.0f} C")
        return 0.0

    def release(self, job_id: int) -> float:
        """Resume a paused job unconditionally, e.g. before it is stopped."""
        if job_id not in self.paused:
            return 0.0
        return self._resume(job_id, self.clock(), reason="released for stop")

    def _resume(self, job_id: int, now: float, reason: str) -> float:
        info = self.paused.pop(job_id)
        _signal_group(info["pgid"], signal.SIGCONT)
        duration = max(0.0, now - info["since"])
        self.totals[job_id] = self.totals.get(job_id, 0.0) + duration
        self.store.update(job_id, paused_s=round(self.totals[job_id], 3))
        self.store.merge_metrics(job_id, thermal={"limited": True, "paused_s": round(self.totals[job_id], 3)})
        self.store.add_event("info", "thermal_resume", f"job {job_id} resumed after {duration:.0f}s ({reason})",
                             {"job": job_id, "paused_s": round(duration, 3)})
        return duration
