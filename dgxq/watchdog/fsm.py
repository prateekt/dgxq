"""Recovery state machine: classify, rate-limit, crash-suspect policy."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

from .config import WatchdogConfig
from .health import HealthSnapshot, RunningJob
from .plug import PlugStatus


@dataclass
class CycleRecord:
    ts: float
    reason: str


@dataclass
class WatchState:
    down_since: float | None = None
    last_seen_running: list[dict[str, Any]] = field(default_factory=list)
    died_while_running: list[dict[str, Any]] = field(default_factory=list)
    died_at: float | None = None
    daemon_started_at: float | None = None
    cycles: list[CycleRecord] = field(default_factory=list)
    soft_reboot_attempted: bool = False
    soft_reboot_denied: bool = False
    soft_failure_since: float | None = None
    soft_failure_ticks: int = 0
    daemon_restart_attempted: bool = False
    daemon_restart_at: float | None = None
    zero_watts_alerted: bool = False
    in_boot_grace_until: float = 0.0
    state: str = "ok"
    blocked_labels: dict[str, float] = field(default_factory=dict)  # label -> blocked_until
    last_voltage: float | None = None
    voltage_sag_alerted: bool = False

    def prune_cycles(self, now: float, window_s: float) -> None:
        self.cycles = [c for c in self.cycles if now - c.ts <= window_s]


def job_dicts(jobs: list[RunningJob]) -> list[dict[str, Any]]:
    return [
        {"id": j.id, "label": j.label, "kind": j.kind, "model": j.model, "owner": j.owner}
        for j in jobs
    ]


def rssi_ok(plug: PlugStatus | None, cfg: WatchdogConfig) -> bool:
    if plug is None or not plug.reachable:
        return False
    if plug.rssi is None:
        return True
    return plug.rssi >= cfg.rssi_min_dbm


@dataclass
class Decision:
    action: str  # ok | wait | soft_reboot | cycle | turn_on | alert_only | maintenance
    reason: str
    classify: str = ""


def classify(health: HealthSnapshot, plug: PlugStatus | None, cfg: WatchdogConfig) -> Decision:
    """Decide recovery action from probes + optional plug telemetry."""
    if cfg.maintenance_active():
        return Decision("maintenance", "WATCHDOG_MAINTENANCE present")

    if not health.host_down:
        # Soft path: SSH up but dgxq/ping unhealthy — only if SSH works and others fail.
        if health.ssh_ok and (not health.dgxq_ok or not health.ping_ok) and cfg.soft_reboot:
            return Decision("soft_reboot", "ssh up but dgxq/ping unhealthy", "soft")
        return Decision("ok", "host probes healthy")

    # Host down.
    if plug is None or not plug.reachable:
        return Decision("alert_only", "host down but plug unreachable (LAN?)", "lan")
    if not rssi_ok(plug, cfg):
        return Decision("alert_only", f"host down and plug RSSI weak ({plug.rssi})", "lan")
    if plug.overheated or plug.overloaded:
        return Decision("alert_only", "plug reports overheated/overloaded", "plug_fault")

    watts = plug.watts if plug.watts is not None else 0.0
    if watts >= cfg.w_freeze or plug.overloaded:
        return Decision("cycle", f"host down, freeze-class load ({watts} W)", "freeze")
    if plug.is_on is False:
        return Decision("turn_on", "host down, plug off", "off")
    if watts < cfg.w_idle and plug.is_on:
        return Decision("wait", f"host down, idle watts ({watts} W) — waiting", "idle_on")
    return Decision("cycle", f"host down, watts={watts}", "down")


def note_voltage(state: WatchState, plug: PlugStatus | None) -> str | None:
    """Return sag message if voltage dropped sharply."""
    if plug is None or plug.voltage is None:
        return None
    prev = state.last_voltage
    state.last_voltage = plug.voltage
    if prev is None:
        return None
    if prev - plug.voltage >= 8.0 and not state.voltage_sag_alerted:
        state.voltage_sag_alerted = True
        return f"voltage sag {prev:.1f}V → {plug.voltage:.1f}V"
    if plug.voltage >= prev - 2:
        state.voltage_sag_alerted = False
    return None


def note_zero_watts_under_load(
    state: WatchState, health: HealthSnapshot, plug: PlugStatus | None, cfg: WatchdogConfig
) -> str | None:
    """Warn once when a reachable, ON plug reports 0.0 W while the Spark shows active thermal load."""
    if plug is None or not plug.reachable or plug.is_on is not True or plug.watts is None:
        return None
    temp = max(t for t in (health.acpi_temp_c, health.gpu_temp_c) if t is not None) if (
        health.acpi_temp_c is not None or health.gpu_temp_c is not None
    ) else None
    if plug.watts > 0.0 or temp is None or temp < cfg.plug_zero_watts_temp_c:
        state.zero_watts_alerted = False
        return None
    if not state.zero_watts_alerted:
        state.zero_watts_alerted = True
        return (f"plug {plug.host} reports 0.0 W while ON and Spark temp is {temp:.1f} C "
                "(verify Spark is plugged into this outlet)")
    return None


def record_soft_failure(
    state: WatchState, cfg: WatchdogConfig, now: float | None = None
) -> tuple[bool, str]:
    """Track consecutive soft probe failures; require both min ticks and sustained duration."""
    now = time.time() if now is None else now
    if state.soft_failure_since is None:
        state.soft_failure_since = now
    state.soft_failure_ticks += 1
    threshold = (
        float(cfg.soft_failure_threshold_s)
        if cfg.soft_failure_threshold_s is not None
        else max(60.0, float(cfg.failure_threshold_s) / 2.0)
    )
    elapsed = now - state.soft_failure_since
    min_ticks = max(1, int(cfg.soft_failure_min_ticks))
    if state.soft_failure_ticks < min_ticks or elapsed < threshold:
        return False, (f"soft failure hysteresis: tick {state.soft_failure_ticks}/{min_ticks}, "
                       f"{elapsed:.0f}s/{threshold:.0f}s")
    return True, "ok"


def record_healthy_running(state: WatchState, health: HealthSnapshot, cfg: WatchdogConfig | None = None) -> None:
    if health.host_down:
        return
    if health.dgxq_ok:
        gpuish = [j for j in health.running if (j.kind or "").lower() in ("gpu", "bench") or j.model]
        state.last_seen_running = job_dicts(gpuish)
        if health.daemon_started_at is not None:
            if state.daemon_started_at is not None and health.daemon_started_at == state.daemon_started_at:
                # Daemon never restarted (transient probe blip); nothing died in a crash.
                state.died_while_running = []
                state.died_at = None
            state.daemon_started_at = health.daemon_started_at
        if state.died_while_running:
            live_ids = {j.id for j in health.running if j.id is not None}
            if live_ids:
                state.died_while_running = [j for j in state.died_while_running if j.get("id") not in live_ids]
            if cfg is not None and state.died_at is not None and (health.ts - state.died_at) > cfg.suspect_ttl_s:
                state.died_while_running = []
            if not state.died_while_running:
                state.died_at = None
    state.down_since = None
    state.soft_reboot_attempted = False
    state.soft_reboot_denied = False
    state.soft_failure_since = None
    state.soft_failure_ticks = 0
    state.daemon_restart_attempted = False
    state.daemon_restart_at = None
    state.state = "ok"


def mark_host_down(state: WatchState, now: float | None = None) -> None:
    now = now or time.time()
    if state.down_since is None:
        state.down_since = now
        state.died_while_running = list(state.last_seen_running)
        state.died_at = now if state.died_while_running else None
        state.state = "host_down"


def down_duration(state: WatchState, now: float | None = None) -> float:
    now = now or time.time()
    if state.down_since is None:
        return 0.0
    return now - state.down_since


def can_hard_cycle(state: WatchState, cfg: WatchdogConfig, now: float | None = None) -> tuple[bool, str]:
    now = now or time.time()
    if not cfg.power_cycle_enabled:
        return False, "power_cycle_enabled is false (confirm UEFI Auto Boot, then dgxq watchdog enable-cycles)"
    if cfg.maintenance_active():
        return False, "maintenance"
    if now < state.in_boot_grace_until:
        return False, "boot grace"
    state.prune_cycles(now, max(3600.0, cfg.storm_window_s))
    hour_count = sum(1 for c in state.cycles if now - c.ts <= 3600.0)
    if hour_count >= cfg.max_cycles_per_hour:
        return False, f"rate limit {cfg.max_cycles_per_hour}/hour"
    storm_count = sum(1 for c in state.cycles if now - c.ts <= cfg.storm_window_s)
    if storm_count >= cfg.storm_cycles:
        return False, "storm brake"
    if down_duration(state, now) < cfg.failure_threshold_s:
        return False, f"need {cfg.failure_threshold_s:.0f}s persistent failure"
    return True, "ok"


def register_cycle(state: WatchState, reason: str, cfg: WatchdogConfig, now: float | None = None) -> bool:
    """Record a cycle. Returns True if storm brake should engage."""
    now = now or time.time()
    state.cycles.append(CycleRecord(ts=now, reason=reason))
    state.in_boot_grace_until = now + cfg.boot_grace_s
    state.state = "cycling"
    # Apply crash suspects from died_while_running.
    for job in state.died_while_running:
        label = job.get("label")
        if label:
            state.blocked_labels[label] = now + cfg.suspect_ttl_s
    storm = sum(1 for c in state.cycles if now - c.ts <= cfg.storm_window_s)
    return storm >= cfg.storm_cycles


def build_retry_plan(state: WatchState, unclean: dict | None, cfg: WatchdogConfig) -> dict[str, Any]:
    now = time.time()
    # Drop expired blocks and stale crash suspects.
    state.blocked_labels = {k: v for k, v in state.blocked_labels.items() if v > now}
    for label in cfg.blocked_labels:
        state.blocked_labels.setdefault(label, now + cfg.suspect_ttl_s)
    if state.died_while_running and state.died_at is not None and (now - state.died_at) > cfg.suspect_ttl_s:
        state.died_while_running = []
        state.died_at = None

    blocked = sorted(state.blocked_labels)
    suspects = list(state.died_while_running)
    for job in suspects:
        kind = (job.get("kind") or "").lower()
        if kind == "bench" or job.get("label") in state.blocked_labels:
            if job.get("label") and job["label"] not in blocked:
                blocked.append(job["label"])

    retry_safe: list[dict[str, Any]] = []
    if unclean:
        for jid in unclean.get("requeued") or []:
            retry_safe.append({"id": jid, "note": "daemon requeued (resumable)", "action": f"dgxq show {jid}"})
        for jid in unclean.get("lost") or []:
            # lost benches are never auto-safe
            retry_safe.append({"id": jid, "note": "lost on unclean boot — review before retry", "action": f"dgxq show {jid}"})

    hints: list[str] = []
    if suspects or blocked or unclean:
        hints = [
            "dgxq doctor",
            "dgxq digest --since last --mine",
            "do not run: dgxq retry --mine --failed wholesale while retry_blocked is non-empty",
        ]
        if blocked:
            hints.append(f"blocked labels: {', '.join(blocked)}")
        hints.append("ack-boot only if doctor shows boot quarantine (user ask)")

    return {
        "died_while_running": suspects,
        "retry_blocked": blocked,
        "retry_safe": [r for r in retry_safe if True],  # proposals only
        "hints": hints,
    }


def unblock_label(state: WatchState, label: str) -> None:
    state.blocked_labels.pop(label, None)
    if state.died_while_running:
        state.died_while_running = [j for j in state.died_while_running if j.get("label") != label]
        if not state.died_while_running:
            state.died_at = None
