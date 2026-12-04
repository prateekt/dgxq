"""nvidia-smi power sampling for timed jobs."""

from __future__ import annotations

import os
import subprocess
import threading
import time

from . import sysinfo

BUSY_UTIL = 50


def _smi() -> str:
    return os.environ.get("DGXQ_NVIDIA_SMI", "nvidia-smi")


def _number(text: str) -> float | None:
    try:
        return float(text.strip())
    except ValueError:
        return None


def read_sample() -> tuple[float | None, float | None]:
    """Return (power_w, utilization_pct) summed or maxed over GPUs. Unreadable values are None."""
    try:
        out = subprocess.run(
            [_smi(), "--query-gpu=power.draw,utilization.gpu", "--format=csv,noheader,nounits"],
            capture_output=True, text=True, timeout=10, check=True,
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return None, None
    power = None
    util = None
    for line in out.splitlines():
        parts = line.split(",")
        if len(parts) < 2:
            continue
        watts = _number(parts[0])
        pct = _number(parts[1])
        if watts is not None:
            power = (power or 0.0) + watts
        if pct is not None:
            util = pct if util is None else max(util, pct)
    return power, util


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
    def __init__(self, interval: float = 1.0):
        super().__init__(daemon=True)
        self.interval = interval
        self._stop_event = threading.Event()
        self.power: list[float] = []
        self.busy_power: list[float] = []
        self.samples: list[dict] = []  # timestamped, so a job's stages can be given their own power and RAM

    def run(self) -> None:
        while True:
            watts, util = read_sample()
            self.samples.append({"ts": time.time(), "power_w": watts, "util": util,
                                 "mem_avail_mb": sysinfo.mem_available_mb()})
            if watts is not None:
                self.power.append(watts)
                if util is not None and util >= BUSY_UTIL:
                    self.busy_power.append(watts)
            if self._stop_event.wait(self.interval):
                return

    def finish(self) -> dict:
        self._stop_event.set()
        self.join(timeout=15)

        def mean(values):
            return round(sum(values) / len(values), 2) if values else None

        return {
            "samples": len(self.power),
            "avg_power_w": mean(self.power),
            "max_power_w": round(max(self.power), 2) if self.power else None,
            "busy_samples": len(self.busy_power),
            "avg_busy_power_w": mean(self.busy_power),
            "busy_util_threshold": BUSY_UTIL,
        }
