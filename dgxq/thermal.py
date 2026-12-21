"""Thermal guard: monitor GPU and ACPI temperatures separately, gate new GPU/bench starts when hot, and
(only when opted into DGXQ_THERMAL_MODE=pause) pause eligible running jobs with ineffective-pause protection.

Modes (DGXQ_THERMAL_MODE, default 'gate'):
  - gate:    record telemetry, emit debounced hot/cool events, hold new GPU and bench starts while hot. Never
             SIGSTOPs already-running jobs (hardware DVFS handles active silicon thermals without freezing HTTP
             clients or breaking containerised inference).
  - pause:   gate behavior plus SIGSTOP on running gpu/bench jobs (never light/--no-gpu jobs) and containers the
             job's own dgxq-started stack owns. Auto-releases a paused job if pausing fails to cool the box.
  - monitor: record telemetry and emit debounced hot/cool events; never blocks starts or SIGSTOPs.
  - off:     record telemetry only; never alerts, blocks starts, or SIGSTOPs.

Sensors and thresholds:
  - GPU (nvidia-smi):        DGXQ_GPU_THERMAL_HIGH_C (default 85) / DGXQ_GPU_THERMAL_LOW_C (default 72)
  - ACPI/CPU (sysfs zones):  DGXQ_CPU_THERMAL_HIGH_C (default 98) / DGXQ_CPU_THERMAL_LOW_C (default 82)
  - Legacy DGXQ_THERMAL_HIGH_C / DGXQ_THERMAL_LOW_C (or constructor high/low) apply when sensor-specific vars are
    unset. A sensor must stay >= high continuously for DGXQ_THERMAL_SUSTAIN_S (default 15 s) before tripping, and
    clears only once <= low.

Every reading is appended with fsync to telemetry/thermal.jsonl. A missing sensor never blocks or pauses anything;
it is reported once as a warning event.
"""

from __future__ import annotations

import os
import signal
import threading
import time
from pathlib import Path

from . import docker, sysinfo
from .durable import append_jsonl

MODES = ("gate", "pause", "monitor", "off")
DEFAULT_MODE = "gate"
DEFAULT_GPU_HIGH_C = 85.0
DEFAULT_GPU_LOW_C = 72.0
DEFAULT_CPU_HIGH_C = 98.0
DEFAULT_CPU_LOW_C = 82.0


def _env(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


def _opt_env(name: str) -> float | None:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return None
    try:
        return float(raw)
    except ValueError:
        return None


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
                 containers=None, mode=None, gpu_high=None, gpu_low=None, cpu_high=None, cpu_low=None,
                 sustain_s=None, ineffective_s=None, cool_drop_c=None):
        self.store = store
        self.telemetry = Path(telemetry)

        chosen_mode = (os.environ.get("DGXQ_THERMAL_MODE", DEFAULT_MODE) if mode is None else str(mode)).strip().lower()
        if chosen_mode not in MODES:
            raise ValueError(f"DGXQ_THERMAL_MODE must be one of {', '.join(MODES)}, got {chosen_mode!r}")
        self.mode = chosen_mode

        legacy_high = float(high) if high is not None else _opt_env("DGXQ_THERMAL_HIGH_C")
        legacy_low = float(low) if low is not None else _opt_env("DGXQ_THERMAL_LOW_C")

        env_gpu_high = _opt_env("DGXQ_GPU_THERMAL_HIGH_C")
        env_gpu_low = _opt_env("DGXQ_GPU_THERMAL_LOW_C")
        env_cpu_high = _opt_env("DGXQ_CPU_THERMAL_HIGH_C")
        env_cpu_low = _opt_env("DGXQ_CPU_THERMAL_LOW_C")

        self.gpu_high = (float(gpu_high) if gpu_high is not None else
                         env_gpu_high if env_gpu_high is not None else
                         legacy_high if legacy_high is not None else DEFAULT_GPU_HIGH_C)
        self.gpu_low = (float(gpu_low) if gpu_low is not None else
                        env_gpu_low if env_gpu_low is not None else
                        legacy_low if legacy_low is not None else DEFAULT_GPU_LOW_C)
        self.cpu_high = (float(cpu_high) if cpu_high is not None else
                         env_cpu_high if env_cpu_high is not None else
                         legacy_high if legacy_high is not None else DEFAULT_CPU_HIGH_C)
        self.cpu_low = (float(cpu_low) if cpu_low is not None else
                        env_cpu_low if env_cpu_low is not None else
                        legacy_low if legacy_low is not None else DEFAULT_CPU_LOW_C)

        self.high = legacy_high if legacy_high is not None else self.gpu_high
        self.low = legacy_low if legacy_low is not None else self.gpu_low

        if self.low >= self.high:
            raise ValueError("DGXQ_THERMAL_LOW_C must be below DGXQ_THERMAL_HIGH_C")
        if self.gpu_low >= self.gpu_high:
            raise ValueError("DGXQ_GPU_THERMAL_LOW_C must be below DGXQ_GPU_THERMAL_HIGH_C")
        if self.cpu_low >= self.cpu_high:
            raise ValueError("DGXQ_CPU_THERMAL_LOW_C must be below DGXQ_CPU_THERMAL_HIGH_C")

        self.interval = max(0.1, _env("DGXQ_THERMAL_INTERVAL_S", 2.0)) if interval is None else max(0.0, float(interval))
        self.sustain_s = max(0.0, _env("DGXQ_THERMAL_SUSTAIN_S", 15.0) if sustain_s is None else float(sustain_s))
        self.ineffective_s = max(0.0, _env("DGXQ_THERMAL_INEFFECTIVE_S", 60.0) if ineffective_s is None
                                 else float(ineffective_s))
        self.cool_drop_c = max(0.0, _env("DGXQ_THERMAL_COOL_DROP_C", 3.0) if cool_drop_c is None
                               else float(cool_drop_c))
        self.alert_s = _env("DGXQ_THERMAL_ALERT_S", 180.0)
        self.flush_s = _env("DGXQ_THERMAL_FLUSH_S", 30.0)
        self.read = read or default_read
        self.clock = clock
        self.containers = containers  # callable(job_id) -> container ids to pause with that job, or None
        self._lock = threading.Lock()
        self.paused: dict[int, dict] = {}   # job_id -> pause bookkeeping
        self.totals: dict[int, float] = {}  # job_id -> seconds paused so far (seeded for adopted jobs)
        self.gate_closed = False            # True while new GPU and bench jobs must wait
        self.last_check = None
        self._last_idle_refresh = None
        self.last_temp: float | None = None
        self.last_gpu_c: float | None = None
        self.last_acpi_c: float | None = None
        self._over_since: dict[str, float] = {}
        self.hot_sources: set[str] = set()
        self._episode_id: int = 0
        self._exempt_episode: dict[int, int] = {}
        self._hot_alerted: bool = False
        self.sensor_missing = False

    def is_paused(self, job_id: int) -> bool:
        with self._lock:
            return job_id in self.paused

    def snapshot(self) -> dict:
        """The guard's state for /v1/status and the dashboard: mode, per-sensor readings, hot sources, paused jobs,
        and the start gate."""
        with self._lock:
            return {
                "mode": self.mode,
                "temp_c": self.last_temp,
                "gpu_c": self.last_gpu_c,
                "acpi_c": self.last_acpi_c,
                "high_c": self.high,
                "low_c": self.low,
                "gpu_high_c": self.gpu_high,
                "gpu_low_c": self.gpu_low,
                "cpu_high_c": self.cpu_high,
                "cpu_low_c": self.cpu_low,
                "hot_sources": sorted(self.hot_sources),
                "paused_jobs": sorted(self.paused),
                "start_gate_closed": self.gate_closed,
                "sensor_missing": self.sensor_missing,
            }

    def refresh_if_stale(self, max_age_s: float = 60.0) -> bool:
        """Refresh cached sensor readings for /v1/status when idle, without changing pause/gate state."""
        now = self.clock()
        with self._lock:
            fresh_check = self.last_check is not None and (now - self.last_check) < max_age_s
            fresh_idle = self._last_idle_refresh is not None and (now - self._last_idle_refresh) < max_age_s
            if fresh_check or fresh_idle:
                return False
            self._last_idle_refresh = now
        try:
            split, temp = self._read_sensors()
        except Exception:
            return False
        with self._lock:
            if temp is not None:
                self.last_temp = temp
            if split:
                if split.get("gpu_c") is not None:
                    self.last_gpu_c = split.get("gpu_c")
                if split.get("acpi_c") is not None:
                    self.last_acpi_c = split.get("acpi_c")
        return True

    def probe(self) -> dict:
        """Fresh sensor reading for doctor. Read-only: never mutates hysteresis, gate, or pause state."""
        split, temp = self._read_sensors()
        with self._lock:
            return {
                "mode": self.mode,
                "temp_c": temp,
                "gpu_c": split.get("gpu_c"),
                "acpi_c": split.get("acpi_c"),
                "gpu_high_c": self.gpu_high,
                "gpu_low_c": self.gpu_low,
                "cpu_high_c": self.cpu_high,
                "cpu_low_c": self.cpu_low,
                "high_c": self.high,
                "low_c": self.low,
                "hot_sources": sorted(self.hot_sources),
                "paused_jobs": sorted(self.paused),
                "start_gate_closed": self.gate_closed,
                "split_sensors": bool(split),
            }

    def pop_total(self, job_id: int) -> float:
        with self._lock:
            self._exempt_episode.pop(job_id, None)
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
            self.paused.setdefault(job_id, {
                "pgid": pgid, "since": now, "alerted": False, "flushed": now, "containers": [],
                "pause_sources": frozenset(), "pause_temp": None, "pause_high": None,
            })

    # -- sensor evaluation ------------------------------------------------

    def _read_sensors(self) -> tuple[dict, float | None]:
        """Return (split dict {gpu_c, acpi_c} or empty for scalar custom read, max temp or None)."""
        if self.read is default_read:
            split = readings()
            values = [v for v in (split.get("gpu_c"), split.get("acpi_c")) if v is not None]
            return split, (max(values) if values else None)
        raw = self.read()
        if isinstance(raw, dict):
            split = {"gpu_c": raw.get("gpu_c"), "acpi_c": raw.get("acpi_c")}
            values = [v for v in (split["gpu_c"], split["acpi_c"]) if v is not None]
            return split, (max(values) if values else None)
        return {}, (None if raw is None else float(raw))

    def _source_bounds(self, source: str) -> tuple[float, float]:
        if source == "gpu":
            return self.gpu_high, self.gpu_low
        if source == "acpi":
            return self.cpu_high, self.cpu_low
        return self.high, self.low

    def _source_value(self, source: str, gpu_c, acpi_c, temp) -> float | None:
        if source == "gpu":
            return gpu_c
        if source == "acpi":
            return acpi_c
        return temp

    def _update_source_locked(self, source: str, value: float | None, now: float) -> None:
        if value is None:
            # A sensor that vanished must not wedge hot_sources or the start gate closed forever.
            self.hot_sources.discard(source)
            self._over_since.pop(source, None)
            return
        high, low = self._source_bounds(source)
        if source not in self.hot_sources:
            if value >= high:
                since = self._over_since.setdefault(source, now)
                if now - since >= self.sustain_s:
                    self.hot_sources.add(source)
            else:
                self._over_since.pop(source, None)
        else:
            if value <= low:
                self.hot_sources.discard(source)
                self._over_since.pop(source, None)

    def _reading_summary_locked(self) -> str:
        parts = []
        if self.last_gpu_c is not None:
            parts.append(f"gpu={self.last_gpu_c:.0f} C")
        if self.last_acpi_c is not None:
            parts.append(f"acpi={self.last_acpi_c:.0f} C")
        if parts:
            return ", ".join(parts)
        return f"{self.last_temp:.0f} C" if self.last_temp is not None else "unreadable"

    def _source_detail_locked(self, sources) -> str:
        parts = []
        for src in sorted(sources):
            val = self._source_value(src, self.last_gpu_c, self.last_acpi_c, self.last_temp)
            high, _ = self._source_bounds(src)
            if val is None:
                continue
            label = "" if src == "sensor" else f"{src} "
            parts.append(f"{label}{val:.0f} C >= {high:g} C")
        # Include the other sensor for context so an ACPI spike never looks like a GPU thermal.
        if "acpi" in sources and "gpu" not in sources and self.last_gpu_c is not None:
            parts.append(f"gpu {self.last_gpu_c:.0f} C")
        elif "gpu" in sources and "acpi" not in sources and self.last_acpi_c is not None:
            parts.append(f"acpi {self.last_acpi_c:.0f} C")
        return ", ".join(parts) if parts else self._reading_summary_locked()

    def _resume_hint_locked(self, sources) -> str:
        parts = []
        for src in sorted(sources):
            _, low = self._source_bounds(src)
            label = "" if src == "sensor" else f"{src} "
            parts.append(f"{label}<= {low:g} C")
        return ", ".join(parts) if parts else f"<= {self.low:g} C"

    def _sample(self, now: float, job_id) -> float | None:
        """Read the sensors at most once per interval, update per-sensor hysteresis, and record each reading."""
        with self._lock:
            due = self.last_check is None or now - self.last_check >= self.interval
            if due:
                self.last_check = now
            temp = self.last_temp
        if not due:
            return temp

        split, temp = self._read_sensors()
        extra = {}
        if split:
            extra = {"acpi_c": split.get("acpi_c"), "gpu_c": split.get("gpu_c")}

        warn_missing = False
        emit_hot = None
        emit_cool = None
        with self._lock:
            self.last_temp = temp
            if split:
                self.last_gpu_c = split.get("gpu_c")
                self.last_acpi_c = split.get("acpi_c")
            else:
                self.last_gpu_c = None
                self.last_acpi_c = None

            if temp is None:
                if not self.sensor_missing:
                    self.sensor_missing = True
                    warn_missing = True
            else:
                self.sensor_missing = False
                if self.mode != "off":
                    was_hot = bool(self.hot_sources)
                    if split:
                        self._update_source_locked("gpu", self.last_gpu_c, now)
                        self._update_source_locked("acpi", self.last_acpi_c, now)
                    else:
                        self._update_source_locked("sensor", temp, now)
                    is_hot = bool(self.hot_sources)
                    if is_hot and not was_hot:
                        self._episode_id += 1
                        if not self._hot_alerted:
                            self._hot_alerted = True
                            emit_hot = (self._source_detail_locked(self.hot_sources), sorted(self.hot_sources))
                    elif was_hot and not is_hot:
                        if self._hot_alerted:
                            self._hot_alerted = False
                            emit_cool = self._reading_summary_locked()
            paused_snapshot = sorted(self.paused)
            hot_snapshot = sorted(self.hot_sources)
            gpu_snap = self.last_gpu_c
            acpi_snap = self.last_acpi_c

        append_jsonl(self.telemetry, {
            "ts": time.time(), "job": job_id, "temp_c": temp, "mode": self.mode,
            "paused": paused_snapshot, "hot_sources": hot_snapshot,
            "high": self.high, "low": self.low,
            "gpu_high": self.gpu_high, "gpu_low": self.gpu_low,
            "cpu_high": self.cpu_high, "cpu_low": self.cpu_low,
            **extra,
        })
        if warn_missing:
            self.store.add_event("warn", "thermal_sensor_missing",
                                 "no thermal or GPU temperature readable; thermal guard inactive")
        if emit_hot is not None:
            detail, sources = emit_hot
            self.store.add_event("warn", "thermal_hot", f"box hot ({detail})",
                                 {"temp_c": temp, "gpu_c": gpu_snap, "acpi_c": acpi_snap,
                                  "sources": sources, "mode": self.mode})
        if emit_cool is not None:
            self.store.add_event("info", "thermal_cool", f"box cooled ({emit_cool})",
                                 {"temp_c": temp, "gpu_c": gpu_snap, "acpi_c": acpi_snap,
                                  "mode": self.mode})
        return temp

    # -- job loop & start gate --------------------------------------------

    def tick(self, job_id: int, pgid: int, kind: str = "gpu") -> float:
        """Called from a job's monitor loop. Returns seconds of pause that ended on this call (usually 0)."""
        now = self.clock()
        temp = self._sample(now, job_id)
        # A missing sensor must never leave a paused job stuck on SIGSTOP (watchdogs are suppressed while paused).
        if temp is None:
            with self._lock:
                was_paused = job_id in self.paused
            if was_paused:
                return self._resume(job_id, now, reason="sensor unreadable while paused")
            return 0.0

        do_pause = do_resume = False
        ineffective_msg = None
        pause_detail = None
        pause_sources: list[str] = []
        resume_reason = None

        with self._lock:
            gpu_snap = self.last_gpu_c
            acpi_snap = self.last_acpi_c
            hot_snap = sorted(self.hot_sources)
            in_paused = job_id in self.paused
            if in_paused:
                if self.mode != "pause" or not self.hot_sources:
                    do_resume = True
                    resume_reason = (f"thermal mode is {self.mode}" if self.mode != "pause"
                                     else f"cooled ({self._reading_summary_locked()})")
                else:
                    info = self.paused[job_id]
                    if self.ineffective_s > 0 and now - info["since"] >= self.ineffective_s:
                        # Compute drop per source so GPU (85C) and ACPI (98C) scales are never mixed.
                        pause_temps = info.get("pause_temps") or {}
                        stuck_sources = []
                        if pause_temps:
                            for src, start_val in pause_temps.items():
                                if src not in self.hot_sources:
                                    continue
                                cur_val = self._source_value(src, gpu_snap, acpi_snap, temp)
                                high_val = self._source_bounds(src)[0]
                                if cur_val is not None and cur_val >= high_val and (start_val - cur_val) < self.cool_drop_c:
                                    stuck_sources.append(src)
                        elif info.get("pause_temp") is not None:
                            if temp >= (info.get("pause_high") or self.high) and (info["pause_temp"] - temp) < self.cool_drop_c:
                                stuck_sources.append("sensor")
                        if stuck_sources:
                            self._exempt_episode[job_id] = self._episode_id
                            do_resume = True
                            resume_reason = "pausing did not cool the box"
                            ineffective_msg = (
                                f"job {job_id} resumed after {now - info['since']:.0f}s: pausing did not cool "
                                f"the box ({self._source_detail_locked(self.hot_sources)}; likely an external "
                                f"process or container)"
                            )
            else:
                if (self.mode == "pause" and kind != "light" and self.hot_sources
                        and self._exempt_episode.get(job_id) != self._episode_id):
                    sources = frozenset(self.hot_sources)
                    pause_temps = {
                        s: v for s in sources
                        if (v := self._source_value(s, gpu_snap, acpi_snap, temp)) is not None
                    }
                    src_highs = [self._source_bounds(s)[0] for s in sources]
                    self.paused[job_id] = {
                        "pgid": pgid, "since": now, "alerted": False, "flushed": now, "containers": [],
                        "pause_sources": sources,
                        "pause_temps": pause_temps,
                        "pause_temp": max(pause_temps.values()) if pause_temps else temp,
                        "pause_high": min(src_highs) if src_highs else self.high,
                    }
                    pause_detail = self._source_detail_locked(sources)
                    pause_sources = sorted(sources)
                    do_pause = True

        if do_pause:
            _signal_group(pgid, signal.SIGSTOP)
            held = self._pause_containers(job_id)
            with self._lock:
                if job_id in self.paused:
                    self.paused[job_id]["containers"] = held
            self.store.add_event("warn", "thermal_pause", f"job {job_id} paused ({pause_detail})",
                                 {"job": job_id, "temp_c": temp, "gpu_c": gpu_snap,
                                  "acpi_c": acpi_snap, "sources": pause_sources})
            return 0.0
        if do_resume:
            if ineffective_msg:
                self.store.add_event("alert", "thermal_pause_ineffective", ineffective_msg,
                                     {"job": job_id, "temp_c": temp, "gpu_c": gpu_snap,
                                      "acpi_c": acpi_snap, "sources": hot_snap})
            return self._resume(job_id, now, reason=resume_reason or "cooled")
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
            detail = self._source_detail_locked(self.hot_sources) if escalate else ""
            gpu_snap = self.last_gpu_c
            acpi_snap = self.last_acpi_c
        if escalate:
            self.store.add_event("alert", "thermal_pause_sustained",
                                 f"job {job_id} has been thermally paused for {now - since:.0f}s (still {detail})",
                                 {"job": job_id, "temp_c": temp, "gpu_c": gpu_snap, "acpi_c": acpi_snap})
        if flush:
            self.store.update(job_id, paused_s=round(total + (now - since), 3))

    def release(self, job_id: int) -> float:
        """Resume a paused job unconditionally, e.g. before it is stopped."""
        return self._resume(job_id, self.clock(), reason="released for stop")

    def start_blocked(self) -> bool:
        """True while the box is too hot to start a GPU or bench job. The gate closes only in gate/pause mode once
        a sensor stays hot for sustain_s, and reopens below that sensor's low mark. A missing sensor never blocks."""
        temp = self._sample(self.clock(), None)
        if self.mode in ("off", "monitor"):
            with self._lock:
                self.gate_closed = False
            return False
        if temp is None:
            return False
        hold_msg = resume_msg = None
        sources: list[str] = []
        with self._lock:
            was = self.gate_closed
            is_hot = bool(self.hot_sources)
            gpu_snap = self.last_gpu_c
            acpi_snap = self.last_acpi_c
            if not was and is_hot:
                self.gate_closed = True
                sources = sorted(self.hot_sources)
                hold_msg = (f"new GPU and bench jobs wait: {self._source_detail_locked(self.hot_sources)} "
                            f"(starts again {self._resume_hint_locked(self.hot_sources)})")
            elif was and not is_hot:
                self.gate_closed = False
                resume_msg = f"new GPU and bench jobs may start ({self._reading_summary_locked()})"
            now_closed = self.gate_closed
        if hold_msg:
            self.store.add_event("warn", "thermal_start_hold", hold_msg,
                                 {"temp_c": temp, "gpu_c": gpu_snap, "acpi_c": acpi_snap,
                                  "sources": sources})
        elif resume_msg:
            self.store.add_event("info", "thermal_start_resume", resume_msg,
                                 {"temp_c": temp, "gpu_c": gpu_snap, "acpi_c": acpi_snap})
        return now_closed

    def _pause_containers(self, job_id: int) -> list[str]:
        """Freeze the job's own containers with it. Only what the job started: a shared stack is never touched."""
        if self.containers is None:
            return []
        try:
            ids = [i for i in (self.containers(job_id) or []) if i]
        except Exception:  # the guard must still pause the host process if docker cannot be asked
            return []
        if not ids:
            return []
        if docker.pause(ids):
            return ids
        # Batch pause failed: pause individually so any partially paused containers are recorded and unpaused on resume.
        paused = [cid for cid in ids if docker.pause([cid])]
        if len(paused) < len(ids):
            self.store.add_event("warn", "thermal_container_pause_failed",
                                 f"job {job_id}: could not pause all containers ({len(paused)}/{len(ids)} paused)",
                                 {"job": job_id, "paused": paused})
        return paused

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
