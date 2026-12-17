"""Host probes: memory, swap, thermal zones, boot id, and nvidia-smi queries.

Every probe returns None when the value cannot be read, never a guessed number. Locations come from
environment variables so tests can point them at fakes (see tests/support/harness.py).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path


def proc_root() -> Path:
    return Path(os.environ.get("DGXQ_PROC_ROOT") or "/proc")


def sys_root() -> Path:
    return Path(os.environ.get("DGXQ_SYS_ROOT") or "/sys")


def smi_exe() -> str:
    return os.environ.get("DGXQ_NVIDIA_SMI", "nvidia-smi")


def _meminfo() -> dict:
    out = {}
    try:
        for line in (proc_root() / "meminfo").read_text().splitlines():
            key, _, rest = line.partition(":")
            parts = rest.split()
            if parts:
                out[key.strip()] = int(parts[0])  # kB
    except (OSError, ValueError):
        return {}
    return out


def mem_and_swap_mb() -> tuple[float | None, float | None]:
    """Read /proc/meminfo once and return (mem_available_mb, swap_used_mb)."""
    info = _meminfo()
    avail = None if "MemAvailable" not in info else info["MemAvailable"] / 1024.0
    swap = (None if "SwapTotal" not in info or "SwapFree" not in info
            else (info["SwapTotal"] - info["SwapFree"]) / 1024.0)
    return avail, swap


def mem_available_mb() -> float | None:
    return mem_and_swap_mb()[0]


def swap_used_mb() -> float | None:
    return mem_and_swap_mb()[1]


def boot_id() -> str | None:
    try:
        return (proc_root() / "sys" / "kernel" / "random" / "boot_id").read_text().strip() or None
    except OSError:
        return None


def thermal_max_c() -> float | None:
    """Hottest thermal zone in degrees C, or None when no zone can be read."""
    base = sys_root() / "class" / "thermal"
    try:
        zones = sorted(base.glob("thermal_zone*"))
    except OSError:
        return None
    temps = []
    for zone in zones:
        try:
            temps.append(int((zone / "temp").read_text().strip()) / 1000.0)
        except (OSError, ValueError):
            continue
    return max(temps) if temps else None


def free_disk_mb(path) -> float | None:
    try:
        return shutil.disk_usage(str(path)).free / (1024.0 * 1024.0)
    except OSError:
        return None


def load_per_cpu() -> float | None:
    try:
        return os.getloadavg()[0] / (os.cpu_count() or 1)
    except OSError:
        return None


# -- nvidia-smi ------------------------------------------------------------

_SMI_META_LOCK = threading.Lock()
_SMI_INFLIGHT: dict[str, threading.Lock] = {}
_SMI_STATE: dict[str, dict] = {}


def _smi_reset(exe: str | None = None) -> None:
    """Clear nvidia-smi circuit-breaker state (used by tests)."""
    with _SMI_META_LOCK:
        if exe is None:
            _SMI_STATE.clear()
        else:
            _SMI_STATE.pop(exe, None)


def _smi(args, timeout=10.0):
    """Run nvidia-smi. Returns (returncode, stdout) or (None, "") when it cannot run.

    Uses a per-executable single-flight lock and timeout backoff so concurrent threads never
    pile up D-state nvidia-smi processes against a wedged NVRM rw-semaphore.
    """
    exe = smi_exe()
    now = time.monotonic()
    with _SMI_META_LOCK:
        st = _SMI_STATE.setdefault(exe, {"until": 0.0, "fails": 0, "warned": False})
        if now < st["until"]:
            return None, ""
        lock = _SMI_INFLIGHT.get(exe)
        if lock is None:
            lock = threading.Lock()
            _SMI_INFLIGHT[exe] = lock
    wait_s = min(1.0, max(0.05, float(timeout or 1.0)))
    if not lock.acquire(timeout=wait_s):
        return None, ""
    try:
        # Re-check cooldown after acquiring the lock (another caller may have just timed out).
        with _SMI_META_LOCK:
            if time.monotonic() < st["until"]:
                return None, ""
        out = subprocess.run([exe, *args], capture_output=True, text=True, timeout=timeout)
        with _SMI_META_LOCK:
            st["fails"] = 0
            st["until"] = 0.0
            st["warned"] = False
        return out.returncode, out.stdout
    except subprocess.TimeoutExpired:
        try:
            base = max(0.0, float(os.environ.get("DGXQ_SMI_BACKOFF_BASE_S", "15") or 0))
            cap = max(base, float(os.environ.get("DGXQ_SMI_BACKOFF_MAX_S", "60") or base))
        except ValueError:
            base, cap = 15.0, 60.0
        with _SMI_META_LOCK:
            st["fails"] += 1
            if base > 0:
                delay = min(cap, base * (2 ** min(st["fails"] - 1, 4)))
                st["until"] = time.monotonic() + delay
                if not st["warned"]:
                    st["warned"] = True
                    print(f"[dgxq] warn: {exe} timed out after {timeout}s; backing off {delay:.0f}s "
                          "to avoid piling up D-state processes", file=sys.stderr, flush=True)
        return None, ""
    except (OSError, subprocess.SubprocessError):
        return None, ""
    finally:
        lock.release()


def gpu_power_util():
    """(total watts, max utilization percent) or (None, None)."""
    rc, out = _smi(["--query-gpu=power.draw,utilization.gpu", "--format=csv,noheader,nounits"])
    if rc != 0:
        return None, None
    power = util = None
    for line in out.splitlines():
        parts = [p.strip() for p in line.split(",")]
        try:
            watts = float(parts[0])
            power = (power or 0.0) + watts
        except (ValueError, IndexError):
            pass
        try:
            pct = float(parts[1])
            util = pct if util is None else max(util, pct)
        except (ValueError, IndexError):
            pass
    return power, util


# NVML active throttle bits that indicate real abnormal throttling:
# 0x08 HwSlowdown | 0x20 SwThermal | 0x40 HwThermal | 0x80 HwPowerBrake.
# Excludes 0x01 GpuIdle, 0x02 ApplicationsClocksSetting, 0x04 SwPowerCap
# (normal factory TDP boost cap on GB10, which also pulses intermittently at idle 4.5 W / 42 C),
# 0x10 SyncBoost, 0x100 DisplayClockSetting.
THROTTLE_MASK = 0x08 | 0x20 | 0x40 | 0x80


def _raw_throttle_mask(text: str) -> int | None:
    combined = 0
    seen = False
    for line in (text or "").splitlines():
        token = line.strip()
        if not token:
            continue
        try:
            mask = int(token, 16)
        except ValueError:
            continue
        seen = True
        combined |= mask
    return combined if seen else None


def _parse_throttle_mask(text: str) -> bool | None:
    mask = _raw_throttle_mask(text)
    if mask is None:
        return None
    return bool(mask & THROTTLE_MASK)


def gpu_temp_c() -> float | None:
    rc, out = _smi(["--query-gpu=temperature.gpu", "--format=csv,noheader,nounits"])
    if rc != 0:
        return None
    temps = []
    for line in out.splitlines():
        token = line.strip()
        if not token:
            continue
        try:
            temps.append(float(token))
        except ValueError:
            continue
    return max(temps) if temps else None


_THROTTLE_CACHE: dict[str, str | None] = {}


def gpu_throttled(fields=("clocks_throttle_reasons.active", "clocks_event_reasons.active")) -> bool | None:
    """True when any real throttle bit is set, False when none, None when unreadable."""
    for field in fields:
        rc, out = _smi([f"--query-gpu={field}", "--format=csv,noheader"])
        if rc != 0:
            continue
        parsed = _parse_throttle_mask(out)
        if parsed is not None:
            return parsed
    return None


def gpu_telemetry() -> dict:
    """Power, utilization, temperature, and throttle state in a single nvidia-smi call."""
    exe = smi_exe()
    field = _THROTTLE_CACHE.get(exe, "clocks_throttle_reasons.active")
    fields = ("power.draw,utilization.gpu,temperature.gpu" + (f",{field}" if field else ""))
    rc, out = _smi([f"--query-gpu={fields}", "--format=csv,noheader,nounits"])
    if rc is None:
        # Timeout, backoff, or missing binary — do not fan out 3-4 extra nvidia-smi calls.
        return {"power_w": None, "util": None, "temp_c": None, "throttled": None}
    if rc != 0:
        if field == "clocks_throttle_reasons.active":
            # Newer drivers (e.g. Blackwell/GB10) use clocks_event_reasons.active instead.
            rc2, out2 = _smi([
                "--query-gpu=power.draw,utilization.gpu,temperature.gpu,clocks_event_reasons.active",
                "--format=csv,noheader,nounits",
            ])
            if rc2 is None:
                return {"power_w": None, "util": None, "temp_c": None, "throttled": None}
            if rc2 == 0:
                _THROTTLE_CACHE[exe] = "clocks_event_reasons.active"
                rc, out, field = rc2, out2, "clocks_event_reasons.active"
        if rc != 0:
            power, util = gpu_power_util()
            return {"power_w": power, "util": util, "temp_c": gpu_temp_c(), "throttled": gpu_throttled()}
    power = util = temp = None
    throttle_lines = []
    for line in out.splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) < 3:
            continue
        try:
            power = (power or 0.0) + float(parts[0])
        except ValueError:
            pass
        try:
            pct = float(parts[1])
            util = pct if util is None else max(util, pct)
        except ValueError:
            pass
        try:
            t = float(parts[2])
            temp = t if temp is None else max(temp, t)
        except ValueError:
            pass
        if len(parts) >= 4:
            throttle_lines.append(parts[3])
    raw_mask = _raw_throttle_mask("\n".join(throttle_lines)) if throttle_lines else None
    throttled = None if raw_mask is None else bool(raw_mask & THROTTLE_MASK)
    if throttled is None and field == "clocks_throttle_reasons.active":
        # Only query the alternate field once rather than re-querying clocks_throttle_reasons.active.
        throttled = gpu_throttled(fields=("clocks_event_reasons.active",))
        if throttled is not None:
            _THROTTLE_CACHE[exe] = "clocks_event_reasons.active"
    out_tel = {"power_w": power, "util": util, "temp_c": temp, "throttled": throttled}
    if raw_mask is not None:
        out_tel["throttle_mask"] = hex(raw_mask)
    return out_tel


def compute_apps():
    """List of (pid, name, used_mb) for processes holding GPU compute contexts. None if unreadable."""
    rc, out = _smi(["--query-compute-apps=pid,process_name,used_memory", "--format=csv,noheader,nounits"])
    if rc != 0:
        return None
    apps = []
    for line in out.splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) < 2:
            continue
        try:
            pid = int(parts[0])
        except ValueError:
            continue
        mem = None
        if len(parts) > 2:
            try:
                mem = float(parts[2])
            except ValueError:
                mem = None
        apps.append((pid, parts[1], mem))
    return apps


def gpu_health():
    """(ok, reason). A GPU that does not answer nvidia-smi is not healthy."""
    rc, out = _smi([], timeout=15.0)
    if rc is None:
        return False, "nvidia-smi cannot run"
    if rc != 0:
        return False, f"nvidia-smi exited {rc}"
    return True, "ok"


def driver_version() -> str | None:
    rc, out = _smi(["--query-gpu=driver_version,name", "--format=csv,noheader"])
    if rc != 0 or not out.strip():
        return None
    return out.strip().splitlines()[0]
