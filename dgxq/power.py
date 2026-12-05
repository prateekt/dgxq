"""nvidia-smi power sampling for timed jobs."""

from __future__ import annotations

from collections import deque
import os
import subprocess
import threading
import time

from . import sysinfo

BUSY_UTIL = 50
DEFAULT_MAX_SAMPLES = 7200  # 2h at 1 Hz retained for per-stage breakdown; running stats cover every sample


def _max_samples() -> int:
    try:
        return max(60, int(float(os.environ.get("DGXQ_POWER_MAX_SAMPLES", str(DEFAULT_MAX_SAMPLES)))))
    except ValueError:
        return DEFAULT_MAX_SAMPLES


def _smi() -> str:
    return sysinfo.smi_exe()


def _number(text: str) -> float | None:
    try:
        return float(text.strip())
    except ValueError:
        return None


def read_sample() -> tuple[float | None, float | None]:
    """Return (power_w, utilization_pct) summed or maxed over GPUs. Unreadable values are None."""
    return sysinfo.gpu_power_util()


def power_limit_probe() -> str:
    """Record what the driver reports for the power limit. dgxq never changes a power cap."""
    try:
        out = subprocess.run(
            [_smi(), "--query-gpu=power.limit,power.management", "--format=csv,noheader"],
            capture_output=True, text=True, timeout=10,
        )
        return (out.stdout or out.stderr).strip()
    except (OSError, subprocess.SubprocessError) as exc:
        return f"unavailable: {exc}"


class PowerSampler(threading.Thread):
    def __init__(self, interval: float = 1.0, max_samples: int | None = None):
        super().__init__(daemon=True)
        self.interval = interval
        self._stop_event = threading.Event()
        self._lock = threading.Lock()
        self._power_sum = 0.0
        self._power_n = 0
        self._power_max: float | None = None
        self._busy_sum = 0.0
        self._busy_n = 0
        self._samples: deque[dict] = deque(maxlen=max_samples if max_samples is not None else _max_samples())

    @property
    def samples(self) -> list[dict]:
        with self._lock:
            return list(self._samples)

    def run(self) -> None:
        while True:
            watts, util = read_sample()
            sample = {"ts": time.time(), "power_w": watts, "util": util,
                      "mem_avail_mb": sysinfo.mem_available_mb()}
            with self._lock:
                self._samples.append(sample)
                if watts is not None:
                    self._power_sum += watts
                    self._power_n += 1
                    self._power_max = watts if self._power_max is None else max(self._power_max, watts)
                    if util is not None and util >= BUSY_UTIL:
                        self._busy_sum += watts
                        self._busy_n += 1
            if self._stop_event.wait(self.interval):
                return

    def finish(self) -> dict:
        self._stop_event.set()
        if self.is_alive():
            self.join(timeout=15)
        with self._lock:
            n = self._power_n
            bn = self._busy_n
            return {
                "samples": n,
                "avg_power_w": round(self._power_sum / n, 2) if n else None,
                "max_power_w": round(self._power_max, 2) if self._power_max is not None else None,
                "busy_samples": bn,
                "avg_busy_power_w": round(self._busy_sum / bn, 2) if bn else None,
                "busy_util_threshold": BUSY_UTIL,
            }
