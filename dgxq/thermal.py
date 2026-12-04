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
import threading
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
        self._lock = threading.Lock()
        self.paused: dict[int, dict] = {}   # job_id -> {"pgid", "since"}
        self.totals: dict[int, float] = {}  # job_id -> seconds paused so far
        self.last_check = None
        self.last_temp = None
        self.sensor_missing = False

    def is_paused(self, job_id: int) -> bool:
        with self._lock:
            return job_id in self.paused

    def pop_total(self, job_id: int) -> float:
        with self._lock:
            return self.totals.pop(job_id, 0.0)

    def note_adopted_stopped(self, job_id: int, pgid: int) -> None:
        """Track an adopted job that was left SIGSTOPped by a crashed daemon so it resumes once cool."""
        with self._lock:
            self.paused.setdefault(job_id, {"pgid": pgid, "since": self.clock()})

    def tick(self, job_id: int, pgid: int) -> float:
        """Called from a job's monitor loop. Returns seconds of pause that ended on this call (usually 0)."""
        now = self.clock()
        need_sample = False
        with self._lock:
            if self.last_check is None or now - self.last_check >= self.interval:
                self.last_check = now
                need_sample = True
            temp = self.last_temp
        if need_sample:
            temp = self.read()
            warn_missing = False
            with self._lock:
                self.last_temp = temp
                paused_snapshot = sorted(self.paused)
                if temp is None:
                    if not self.sensor_missing:
                        self.sensor_missing = True
                        warn_missing = True
                else:
                    self.sensor_missing = False
            append_jsonl(self.telemetry, {"ts": time.time(), "job": job_id, "temp_c": temp,
                                          "paused": paused_snapshot, "high": self.high, "low": self.low})
            if warn_missing:
                self.store.add_event("warn", "thermal_sensor_missing",
                                     "no thermal or GPU temperature readable; thermal guard inactive")
        if temp is None:
            return 0.0
        do_pause = False
        do_resume = False
        with self._lock:
            if job_id not in self.paused and temp >= self.high:
                self.paused[job_id] = {"pgid": pgid, "since": now}
                do_pause = True
            elif job_id in self.paused and temp <= self.low:
                do_resume = True
        if do_pause:
            _signal_group(pgid, signal.SIGSTOP)
            self.store.add_event("alert", "thermal_pause", f"job {job_id} paused at {temp:.0f} C (high {self.high:g})",
                                 {"job": job_id, "temp_c": temp})
            return 0.0
        if do_resume:
            return self._resume(job_id, now, reason=f"cooled to {temp:.0f} C")
        return 0.0

    def release(self, job_id: int) -> float:
        """Resume a paused job unconditionally, e.g. before it is stopped."""
        return self._resume(job_id, self.clock(), reason="released for stop")

    def _resume(self, job_id: int, now: float, reason: str) -> float:
        with self._lock:
            info = self.paused.pop(job_id, None)
            if info is None:
                return 0.0
            duration = max(0.0, now - info["since"])
            total = self.totals.get(job_id, 0.0) + duration
            self.totals[job_id] = total
        _signal_group(info["pgid"], signal.SIGCONT)
        self.store.update(job_id, paused_s=round(total, 3))
        self.store.merge_metrics(job_id, thermal={"limited": True, "paused_s": round(total, 3)})
        self.store.add_event("info", "thermal_resume", f"job {job_id} resumed after {duration:.0f}s ({reason})",
                             {"job": job_id, "paused_s": round(duration, 3)})
        return duration
