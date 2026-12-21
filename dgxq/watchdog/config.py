"""Watchdog configuration (YAML-ish via plain JSON/YAML-compatible dict, stdlib)."""

from __future__ import annotations

import json
import os
import sys
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from ..cli.client import config_dir


@dataclass
class WatchdogConfig:
    dgx_host: str = "spark-a75c.tailac2de5.ts.net"
    ssh_host: str = "dgx-spark"
    plug_alias: str = "DGX"
    plug_host: str = "192.168.1.114"
    interval_s: float = 30.0
    failure_threshold_s: float = 300.0
    soft_reboot: bool = True
    soft_failure_threshold_s: float | None = None  # default: max(60, failure_threshold_s / 2)
    soft_failure_min_ticks: int = 3
    daemon_restart_grace_s: float = 45.0
    plug_zero_watts_temp_c: float = 60.0
    cycle_off_s: float = 15.0
    boot_grace_s: float = 300.0
    max_cycles_per_hour: int = 2
    storm_cycles: int = 3
    storm_window_s: float = 21600.0  # 6h
    power_cycle_enabled: bool = False
    auto_ack_boot: bool = False
    w_freeze: float = 15.0
    w_idle: float = 5.0
    rssi_min_dbm: float = -80.0
    suspect_ttl_s: float = 86400.0
    metrics_max_bytes: int = 5_000_000
    metrics_max_age_s: float = 604800.0  # 7d
    blocked_labels: list[str] = field(default_factory=list)

    @classmethod
    def path(cls) -> Path:
        return config_dir() / "watchdog.yaml"

    @classmethod
    def load(cls) -> "WatchdogConfig":
        path = cls.path()
        data: dict[str, Any] = {}
        if path.exists():
            text = path.read_text(encoding="utf-8")
            try:
                data = json.loads(text)
            except json.JSONDecodeError:
                # Minimal YAML subset: key: value lines (no nested structures required).
                for line in text.splitlines():
                    line = line.split("#", 1)[0].strip()
                    if not line or ":" not in line:
                        continue
                    key, _, val = line.partition(":")
                    key, val = key.strip(), val.strip().strip("'\"")
                    if val.lower() in ("true", "false"):
                        data[key] = val.lower() == "true"
                    else:
                        try:
                            if "." in val:
                                data[key] = float(val)
                            else:
                                data[key] = int(val)
                        except ValueError:
                            if val.startswith("[") and val.endswith("]"):
                                inner = val[1:-1].strip()
                                data[key] = [x.strip().strip("'\"") for x in inner.split(",") if x.strip()] if inner else []
                            else:
                                data[key] = val
        known = {f.name for f in cls.__dataclass_fields__.values()}  # type: ignore[attr-defined]
        filtered = {k: v for k, v in data.items() if k in known}
        cfg = cls(**filtered)
        env_host = os.environ.get("DGXQ_WATCHDOG_PLUG_HOST")
        if env_host:
            cfg.plug_host = env_host
        if os.environ.get("DGXQ_WATCHDOG_POWER_CYCLE", "").lower() in ("1", "true", "yes"):
            cfg.power_cycle_enabled = True
        return cfg

    def save(self) -> None:
        path = self.path()
        path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        path.write_text(json.dumps(asdict(self), indent=2) + "\n", encoding="utf-8")
        path.chmod(0o600)

    def maintenance_path(self) -> Path:
        return config_dir() / "WATCHDOG_MAINTENANCE"

    def maintenance_active(self) -> bool:
        return self.maintenance_path().exists()


def logs_dir() -> Path:
    override = os.environ.get("DGXQ_WATCHDOG_LOG_DIR")
    if override:
        p = Path(override)
    elif sys.platform == "darwin":
        p = Path.home() / "Library" / "Logs" / "dgxq"
    else:
        state_home = os.environ.get("XDG_STATE_HOME")
        base = Path(state_home) if state_home else Path.home() / ".local" / "state"
        p = base / "dgxq"
    p.mkdir(parents=True, exist_ok=True)
    return p


def status_path() -> Path:
    return config_dir() / "watchdog_status.json"


def events_path() -> Path:
    return logs_dir() / "watchdog_events.jsonl"


def metrics_path() -> Path:
    return logs_dir() / "watchdog_metrics.jsonl"


def watchdog_log_path() -> Path:
    return logs_dir() / "watchdog.log"
