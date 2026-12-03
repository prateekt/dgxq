"""Host probes: memory, swap, thermal zones, boot id, and nvidia-smi queries.

Every probe returns None when the value cannot be read, never a guessed number. Locations come from
environment variables so tests can point them at fakes (see tests/support/harness.py).
"""

from __future__ import annotations

import os
import shutil
import subprocess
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


def mem_available_mb() -> float | None:
    value = _meminfo().get("MemAvailable")
    return None if value is None else value / 1024.0


def swap_used_mb() -> float | None:
    info = _meminfo()
    if "SwapTotal" not in info or "SwapFree" not in info:
        return None
    return (info["SwapTotal"] - info["SwapFree"]) / 1024.0


def boot_id() -> str | None:
    try:
        return (proc_root() / "sys" / "boot_id").read_text().strip() or None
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

def _smi(args, timeout=10.0):
    """Run nvidia-smi. Returns (returncode, stdout) or (None, "") when it cannot run."""
    try:
        out = subprocess.run([smi_exe(), *args], capture_output=True, text=True, timeout=timeout)
        return out.returncode, out.stdout
    except (OSError, subprocess.SubprocessError):
        return None, ""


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


def gpu_temp_c() -> float | None:
    rc, out = _smi(["--query-gpu=temperature.gpu", "--format=csv,noheader,nounits"])
    if rc != 0:
        return None
    try:
        return max(float(line) for line in out.split() if line.strip())
    except ValueError:
        return None


def gpu_throttled() -> bool | None:
    """True when any throttle reason bit is set, False when none, None when unreadable."""
    rc, out = _smi(["--query-gpu=clocks_throttle_reasons.active", "--format=csv,noheader"])
    if rc != 0:
        return None
    text = out.strip()
    try:
        return int(text, 16) != 0
    except ValueError:
        return None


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
