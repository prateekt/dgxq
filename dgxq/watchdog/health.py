"""Host health probes: ICMP/TCP, dgxq HTTP, SSH. No plug required."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass, field
from typing import Any

from .config import WatchdogConfig


@dataclass
class RunningJob:
    id: int | None = None
    label: str | None = None
    kind: str | None = None
    model: str | None = None
    owner: str | None = None


@dataclass
class HealthSnapshot:
    ts: float
    ping_ok: bool
    dgxq_ok: bool
    ssh_ok: bool
    host_down: bool
    gpu_temp_c: float | None = None
    acpi_temp_c: float | None = None
    daemon_started_at: float | None = None
    running: list[RunningJob] = field(default_factory=list)
    dgxq_error: str | None = None
    detail: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        d = asdict(self)
        return d


def _ping(host: str, timeout_s: float = 2.0) -> bool:
    # Prefer TCP connect to common ports (ICMP may be blocked).
    for port in (22, 7878):
        try:
            with socket.create_connection((host, port), timeout=timeout_s):
                return True
        except OSError:
            continue
    try:
        # macOS ping -W takes milliseconds; Linux iputils ping -W takes seconds.
        wait_arg = "1000" if sys.platform == "darwin" else "1"
        r = subprocess.run(
            ["ping", "-c", "1", "-W", wait_arg, host],
            capture_output=True,
            timeout=timeout_s + 1,
        )
        return r.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def _ssh_ok(host: str, timeout_s: float = 5.0) -> bool:
    try:
        r = subprocess.run(
            [
                "ssh",
                "-o", "BatchMode=yes",
                "-o", "ConnectTimeout=3",
                "-o", "StrictHostKeyChecking=accept-new",
                host,
                "true",
            ],
            capture_output=True,
            timeout=timeout_s,
        )
        return r.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def _dgxq_url() -> str:
    from ..cli.client import base_url_safe
    return base_url_safe()


def _dgxq_status(timeout_s: float = 5.0) -> tuple[bool, dict | None, str | None]:
    url = _dgxq_url()
    if url == "?":
        return False, None, "no dgxq url"
    token = ""
    try:
        from ..cli.client import token as get_token
        token = get_token()
    except SystemExit:
        token = os.environ.get("DGXQ_TOKEN", "")
    except Exception as exc:
        return False, None, f"token: {exc}"
    req = urllib.request.Request(
        f"{url.rstrip('/')}/v1/status",
        headers={"Authorization": f"Bearer {token}"} if token else {},
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            data = json.loads(raw)
            return True, data, None
    except urllib.error.HTTPError as exc:
        return False, None, f"HTTP {exc.code}"
    except Exception as exc:
        return False, None, f"{type(exc).__name__}: {exc}"


def _parse_running(status: dict | None) -> list[RunningJob]:
    if not status:
        return []
    out: list[RunningJob] = []
    running = status.get("running_all")
    if running is None:
        running = status.get("running") or status.get("job") or []
    if isinstance(running, dict):
        running = [running]
    for row in running:
        if not isinstance(row, dict):
            continue
        kind = (row.get("kind") or "").lower()
        if kind not in ("gpu", "bench", "") and not row.get("model"):
            # keep GPU/bench-ish; also keep anything with a model
            if kind == "light":
                continue
        out.append(
            RunningJob(
                id=row.get("id"),
                label=row.get("label"),
                kind=row.get("kind"),
                model=row.get("model"),
                owner=row.get("owner"),
            )
        )
    return out


def _temps_from_status(status: dict | None) -> tuple[float | None, float | None]:
    if not status:
        return None, None
    thermal = status.get("thermal") or status.get("doctor") or {}
    if not isinstance(thermal, dict):
        return None, None
    gpu = next((thermal.get(k) for k in ("gpu_c", "gpu", "gpu_temp_c") if thermal.get(k) is not None), None)
    acpi = next((thermal.get(k) for k in ("acpi_c", "acpi", "cpu_temp_c") if thermal.get(k) is not None), None)
    try:
        gpu_f = float(gpu) if gpu is not None else None
    except (TypeError, ValueError):
        gpu_f = None
    try:
        acpi_f = float(acpi) if acpi is not None else None
    except (TypeError, ValueError):
        acpi_f = None
    return gpu_f, acpi_f


def probe(cfg: WatchdogConfig) -> HealthSnapshot:
    ping_ok = _ping(cfg.dgx_host)
    dgxq_ok, status, dgxq_err = _dgxq_status()
    ssh_ok = _ssh_ok(cfg.ssh_host)
    # Host is "down" only when all three fail (plan: all primary checks failing).
    host_down = (not ping_ok) and (not dgxq_ok) and (not ssh_ok)
    gpu_t, acpi_t = _temps_from_status(status)
    started_raw = ((status or {}).get("daemon") or {}).get("started_at") if isinstance(status, dict) else None
    try:
        started_at = float(started_raw) if started_raw is not None else None
    except (TypeError, ValueError):
        started_at = None
    return HealthSnapshot(
        ts=time.time(),
        ping_ok=ping_ok,
        dgxq_ok=dgxq_ok,
        ssh_ok=ssh_ok,
        host_down=host_down,
        gpu_temp_c=gpu_t,
        acpi_temp_c=acpi_t,
        daemon_started_at=started_at,
        running=_parse_running(status),
        dgxq_error=dgxq_err,
        detail={"url": _dgxq_url()},
    )


def restart_daemon(cfg: WatchdogConfig) -> tuple[bool, str]:
    """Attempt SSH user-service restart of dgxq before escalating to a full reboot."""
    try:
        r = subprocess.run(
            [
                "ssh",
                "-o", "BatchMode=yes",
                "-o", "ConnectTimeout=5",
                cfg.ssh_host,
                "systemctl", "--user", "restart", "dgxq",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        if r.returncode == 0:
            return True, "dgxq daemon restart requested"
        return False, (r.stderr or r.stdout or f"exit {r.returncode}").strip()
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"


def soft_reboot(cfg: WatchdogConfig) -> tuple[bool, str]:
    """Attempt SSH reboot. Returns (ok, message)."""
    try:
        r = subprocess.run(
            [
                "ssh",
                "-o", "BatchMode=yes",
                "-o", "ConnectTimeout=5",
                cfg.ssh_host,
                "sudo", "-n", "reboot",
            ],
            capture_output=True,
            text=True,
            timeout=15,
        )
        if r.returncode == 0:
            return True, "reboot requested"
        return False, (r.stderr or r.stdout or f"exit {r.returncode}").strip()
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"
