"""Thermal guard: pause every running job while the box is too hot, resume when it has cooled.

Above DGXQ_THERMAL_HIGH_C (default 90) the job's process group gets SIGSTOP. It resumes only below
DGXQ_THERMAL_LOW_C (default 75), so it does not flap at the edge. Paused time is not counted against the job's
timeout or stall watchdog, and it is recorded on the job (metrics.thermal, paused_s). Every reading is appended,
with fsync, to telemetry/thermal.jsonl so a crash leaves a complete record of the last temperatures.

Beyond that:
  - The first pause of a job is a `warn`. It becomes an `alert` (thermal_pause_sustained) only once the pause has
    lasted DGXQ_THERMAL_ALERT_S (default 180) seconds, so a short throttle does not page anyone.
  - While a job is paused, its paused_s is flushed to the store every DGXQ_THERMAL_FLUSH_S (default 30) seconds, so
    `dgxq status` and `dgxq show` show the pause as it happens, and a daemon that dies mid-pause loses little.
  - New GPU and bench jobs are not started while the box is at or above the high mark (the start gate). The gate
    reopens only below the low mark.
  - Job-owned containers (a compose stack the job started) are paused with the job, unless
    DGXQ_THERMAL_PAUSE_CONTAINERS=0. Their GPU work is what heats the box; freezing only the host process left the
    container's llama-server burning CPU.
  - The telemetry records the ACPI zones and the GPU separately. The decision uses the hottest of the two.

A missing sensor never pauses anything; it is reported once as a warning event.
"""

from __future__ import annotations

import os
import signal
import threading
import time
from pathlib import Path

from . import docker, sysinfo
from .durable import append_jsonl


def _env(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


def readings() -> dict:
    """The ACPI zones (hottest) and the GPU, kept apart: a CPU package spike and a GPU thermal are different problems."""
    return {"acpi_c": sysinfo.thermal_max_c(), "gpu_c": sysinfo.gpu_temp_c()}


def default_read() -> float | None:
    """Hottest of the thermal zones and the GPU. None only when neither can be read."""
    values = [v for v in readings().values() if v is not None]
    return max(values) if values else None


def _signal_group(pgid: int, sig: int) -> None:
    try:
        os.killpg(pgid, sig)
    except (ProcessLookupError, PermissionError):
        pass


class ThermalGuard:
    def __init__(self, store, telemetry, high=None, low=None, interval=None, read=None, clock=time.monotonic,
                 containers=None):
        self.store = store
        self.telemetry = Path(telemetry)
        self.high = _env("DGXQ_THERMAL_HIGH_C", 90) if high is None else float(high)
        self.low = _env("DGXQ_THERMAL_LOW_C", 75) if low is None else float(low)
        if self.low >= self.high:
            raise ValueError("DGXQ_THERMAL_LOW_C must be below DGXQ_THERMAL_HIGH_C")
        self.interval = _env("DGXQ_THERMAL_INTERVAL_S", 2.0) if interval is None else float(interval)
        self.alert_s = _env("DGXQ_THERMAL_ALERT_S", 180.0)
        self.flush_s = _env("DGXQ_THERMAL_FLUSH_S", 30.0)
        self.read = read or default_read
        self.clock = clock
        self.containers = containers  # callable(job_id) -> container ids to pause with that job, or None
        self._lock = threading.Lock()
        self.paused: dict[int, dict] = {}   # job_id -> {"pgid", "since", "alerted", "flushed", "containers"}
        self.totals: dict[int, float] = {}  # job_id -> seconds paused so far (seeded for adopted jobs)
        self.gate_closed = False            # True while new GPU and bench jobs must wait
        self.last_check = None
        self.last_temp = None
        self.sensor_missing = False

    def is_paused(self, job_id: int) -> bool:
        with self._lock:
            return job_id in self.paused

    def snapshot(self) -> dict:
        """The guard's state for /v1/status and the dashboard: the last reading, the jobs held, and the start gate."""
        with self._lock:
            return {"temp_c": self.last_temp, "high_c": self.high, "low_c": self.low,
                    "paused_jobs": sorted(self.paused), "start_gate_closed": self.gate_closed,
                    "sensor_missing": self.sensor_missing}

    def pop_total(self, job_id: int) -> float:
        with self._lock:
            return self.totals.pop(job_id, 0.0)

    def seed(self, job_id: int, prior_s: float) -> None:
        """An adopted job keeps the pause it had accumulated before the daemon restarted."""
        if prior_s and prior_s > 0:
            with self._lock:
                self.totals[job_id] = float(prior_s)

    def note_adopted_stopped(self, job_id: int, pgid: int) -> None:
        """Track an adopted job that was left SIGSTOPped by a crashed daemon so it resumes once cool."""
        now = self.clock()
        with self._lock:
            self.paused.setdefault(job_id, {"pgid": pgid, "since": now, "alerted": False, "flushed": now,
                                            "containers": []})

    def _sample(self, now: float, job_id) -> float | None:
        """Read the sensors at most once per interval, and record each reading. Returns the latest temperature."""
        with self._lock:
            due = self.last_check is None or now - self.last_check >= self.interval
            if due:
                self.last_check = now
            temp = self.last_temp
        if not due:
            return temp
        extra = {}
        if self.read is default_read:
            split = readings()
            extra = {"acpi_c": split["acpi_c"], "gpu_c": split["gpu_c"]}
            values = [v for v in split.values() if v is not None]
            temp = max(values) if values else None
        else:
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
                                      "paused": paused_snapshot, "high": self.high, "low": self.low, **extra})
        if warn_missing:
            self.store.add_event("warn", "thermal_sensor_missing",
                                 "no thermal or GPU temperature readable; thermal guard inactive")
        return temp

    def tick(self, job_id: int, pgid: int) -> float:
        """Called from a job's monitor loop. Returns seconds of pause that ended on this call (usually 0)."""
        now = self.clock()
        temp = self._sample(now, job_id)
        if temp is None:
            return 0.0
        do_pause = do_resume = False
        with self._lock:
            if job_id not in self.paused and temp >= self.high:
                self.paused[job_id] = {"pgid": pgid, "since": now, "alerted": False, "flushed": now,
                                       "containers": []}
                do_pause = True
            elif job_id in self.paused and temp <= self.low:
                do_resume = True
        if do_pause:
            _signal_group(pgid, signal.SIGSTOP)
            held = self._pause_containers(job_id)
            with self._lock:
                if job_id in self.paused:
                    self.paused[job_id]["containers"] = held
            # The first pause is a warning: a short throttle is expected on a box that runs hot under load.
            self.store.add_event("warn", "thermal_pause", f"job {job_id} paused at {temp:.0f} C (high {self.high:g})",
                                 {"job": job_id, "temp_c": temp})
            return 0.0
        if do_resume:
            return self._resume(job_id, now, reason=f"cooled to {temp:.0f} C")
        self._while_paused(job_id, now, temp)
        return 0.0

    def _while_paused(self, job_id: int, now: float, temp: float) -> None:
        """Escalate a pause that has lasted too long, and flush its time so far to the store."""
        with self._lock:
            info = self.paused.get(job_id)
            if info is None:
                return
            since = info["since"]
            escalate = not info["alerted"] and now - since >= self.alert_s
            if escalate:
                info["alerted"] = True
            flush = now - info["flushed"] >= self.flush_s
            if flush:
                info["flushed"] = now
            total = self.totals.get(job_id, 0.0)
        if escalate:
            self.store.add_event("alert", "thermal_pause_sustained",
                                 f"job {job_id} has been thermally paused for {now - since:.0f}s "
                                 f"(still {temp:.0f} C, high {self.high:g})", {"job": job_id, "temp_c": temp})
        if flush:
            self.store.update(job_id, paused_s=round(total + (now - since), 3))

    def release(self, job_id: int) -> float:
        """Resume a paused job unconditionally, e.g. before it is stopped."""
        return self._resume(job_id, self.clock(), reason="released for stop")

    def start_blocked(self) -> bool:
        """True while the box is too hot to start a GPU or bench job. The gate closes at the high mark and reopens
        only below the low mark, so it does not flap. A missing sensor never blocks a start."""
        temp = self._sample(self.clock(), None)
        if temp is None:
            return False
        with self._lock:
            was = self.gate_closed
            if not was and temp >= self.high:
                self.gate_closed = True
            elif was and temp <= self.low:
                self.gate_closed = False
            now_closed = self.gate_closed
        if now_closed and not was:
            self.store.add_event("warn", "thermal_start_hold",
                                 f"new GPU and bench jobs wait: {temp:.0f} C, starts again below {self.low:g} C",
                                 {"temp_c": temp})
        elif was and not now_closed:
            self.store.add_event("info", "thermal_start_resume", f"new GPU and bench jobs may start: {temp:.0f} C")
        return now_closed

    def _pause_containers(self, job_id: int) -> list[str]:
        """Freeze the job's own containers with it. Only what the job started: a shared stack is never touched."""
        if self.containers is None:
            return []
        try:
            ids = [i for i in (self.containers(job_id) or []) if i]
        except Exception:  # the guard must still pause the host process if docker cannot be asked
            return []
        if ids and not docker.pause(ids):
            self.store.add_event("warn", "thermal_container_pause_failed",
                                 f"job {job_id}: could not pause its containers; only the host process is paused",
                                 {"job": job_id})
            return []
        return ids

    def _resume(self, job_id: int, now: float, reason: str) -> float:
        with self._lock:
            info = self.paused.pop(job_id, None)
            if info is None:
                return 0.0
            duration = max(0.0, now - info["since"])
            total = self.totals.get(job_id, 0.0) + duration
            self.totals[job_id] = total
        _signal_group(info["pgid"], signal.SIGCONT)
        if info.get("containers"):
            docker.unpause(info["containers"])
        self.store.update(job_id, paused_s=round(total, 3))
        self.store.merge_metrics(job_id, thermal={"limited": True, "paused_s": round(total, 3)})
        self.store.add_event("info", "thermal_resume", f"job {job_id} resumed after {duration:.0f}s ({reason})",
                             {"job": job_id, "paused_s": round(duration, 3)})
        return duration
