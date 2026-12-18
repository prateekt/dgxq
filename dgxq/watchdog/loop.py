"""Main watchdog loop."""

from __future__ import annotations

import sys
import time
import traceback
from typing import TextIO

from . import chart as chart_mod
from . import notify
from . import plug as plug_mod
from .config import WatchdogConfig, watchdog_log_path
from .fsm import (
    WatchState,
    build_retry_plan,
    can_hard_cycle,
    classify,
    down_duration,
    mark_host_down,
    note_voltage,
    note_zero_watts_under_load,
    record_healthy_running,
    record_soft_failure,
    register_cycle,
)
from .health import probe, restart_daemon, soft_reboot
from .metrics import append_metric
from .status_file import append_event, merge_status, write_status


def _log(msg: str, fh: TextIO | None = None) -> None:
    line = time.strftime("%Y-%m-%d %H:%M:%S") + " " + msg
    print(line, flush=True)
    if fh is not None:
        fh.write(line + "\n")
        fh.flush()


def tick(cfg: WatchdogConfig, state: WatchState, logfh: TextIO | None = None) -> str:
    health = probe(cfg)
    plug_host = cfg.plug_host
    plug = None
    try:
        plug_host = plug_mod.run(plug_mod.resolve_host(cfg))
        plug = plug_mod.run(plug_mod.get_status(plug_host))
    except Exception as exc:
        _log(f"plug resolve/status failed: {exc}", logfh)

    sag = note_voltage(state, plug)
    if sag:
        notify.alert("dgxq watchdog", sag, event="voltage_sag")
        append_event("voltage_sag", sag)
        _log(sag, logfh)

    warnings: list[str] = []
    if plug and plug.reachable and plug.auto_off_enabled:
        msg = "WARNING: plug auto_off_enabled is True — disable for unattended DGX"
        warnings.append(msg)
        _log(msg, logfh)
    zero_w = note_zero_watts_under_load(state, health, plug, cfg)
    if zero_w:
        warnings.append(zero_w)
        notify.alert("dgxq watchdog", zero_w, event="plug_zero_watts")
        append_event("plug_zero_watts", zero_w, plug=plug.as_dict() if plug else None)
        _log(f"WARNING: {zero_w}", logfh)
    elif state.zero_watts_alerted and plug and plug.reachable:
        warnings.append(f"plug {plug.host} still reporting 0.0 W under thermal load")

    append_metric(
        {
            "ts": health.ts,
            "plug_on": None if plug is None else plug.is_on,
            "plug_watts": None if plug is None else plug.watts,
            "plug_voltage": None if plug is None else plug.voltage,
            "plug_amps": None if plug is None else plug.amps,
            "plug_rssi": None if plug is None else plug.rssi,
            "plug_overheated": None if plug is None else plug.overheated,
            "plug_overloaded": None if plug is None else plug.overloaded,
            "gpu_temp_c": health.gpu_temp_c,
            "acpi_temp_c": health.acpi_temp_c,
            "dgxq_ok": health.dgxq_ok,
            "ping_ok": health.ping_ok,
            "ssh_ok": health.ssh_ok,
            "state": state.state,
        },
        cfg,
    )

    decision = classify(health, plug, cfg)

    if decision.action == "ok":
        was_down = state.state in ("host_down", "cycling", "recovering")
        record_healthy_running(state, health, cfg)
        retry = build_retry_plan(state, None, cfg)
        payload = {
            "state": "recovered" if was_down else "ok",
            "health": health.as_dict(),
            "plug": None if plug is None else plug.as_dict(),
            "plug_host": plug_host,
            "power_cycle_enabled": cfg.power_cycle_enabled,
            "maintenance": cfg.maintenance_active(),
            "warnings": warnings,
            **retry,
        }
        if was_down:
            notify.alert("dgxq watchdog", "DGX probes healthy again", event="recovered")
            append_event("recovered", "host probes healthy")
            try:
                path = chart_mod.write_chart(since_s=cfg.failure_threshold_s * 4)
                payload["chart_path"] = str(path)
            except Exception:
                pass
        write_status(payload)
        return "ok"

    if decision.action == "maintenance":
        state.state = "maintenance"
        write_status({"state": "maintenance", "reason": decision.reason})
        return "maintenance"

    if decision.action == "soft_reboot":
        ready, why = record_soft_failure(state, cfg, now=health.ts)
        if not ready:
            state.state = "degraded"
            _log(f"wait ({why}): {decision.reason}", logfh)
            merge_status(
                state="degraded",
                reason=f"{decision.reason} ({why})",
                health=health.as_dict(),
                plug=None if plug is None else plug.as_dict(),
                warnings=warnings,
            )
            return "wait"
        if not health.dgxq_ok and health.ssh_ok and not state.daemon_restart_attempted:
            state.daemon_restart_attempted = True
            state.daemon_restart_at = health.ts
            ok, msg = restart_daemon(cfg)
            append_event("daemon_restart", msg, ok=ok)
            notify.alert("dgxq watchdog", f"dgxq restart: {msg}", event="daemon_restart")
            _log(f"daemon restart: {msg}", logfh)
            state.state = "recovering"
            merge_status(state="recovering", last_action="daemon_restart", detail=msg, warnings=warnings)
            return "restart_daemon"
        if (state.daemon_restart_attempted and state.daemon_restart_at is not None
                and (health.ts - state.daemon_restart_at) < cfg.daemon_restart_grace_s
                and not state.soft_reboot_attempted):
            rem = cfg.daemon_restart_grace_s - (health.ts - state.daemon_restart_at)
            _log(f"wait: waiting {rem:.0f}s after daemon restart before escalating", logfh)
            merge_status(state="recovering", reason=f"daemon restart grace ({rem:.0f}s left)", warnings=warnings)
            return "wait"
        if not state.soft_reboot_attempted and cfg.soft_reboot:
            state.soft_reboot_attempted = True
            ok, msg = soft_reboot(cfg)
            if not ok and "password is required" in msg.lower():
                state.soft_reboot_denied = True
                msg = f"{msg} (configure NOPASSWD sudoers for /sbin/reboot or set soft_reboot: false)"
                append_event("soft_reboot_denied", msg, ok=False)
                notify.alert("dgxq watchdog", f"soft reboot unavailable: {msg}", event="soft_reboot_denied")
                _log(f"soft reboot denied: {msg}", logfh)
                state.state = "degraded"
                merge_status(
                    state="degraded",
                    reason="soft reboot unavailable (sudo password required); ssh is still up",
                    last_action="soft_reboot_denied",
                    detail=msg,
                    health=health.as_dict(),
                    warnings=warnings,
                )
                return "alert_only"
            append_event("soft_reboot", msg, ok=ok)
            notify.alert("dgxq watchdog", f"soft reboot: {msg}", event="soft_reboot")
            _log(f"soft reboot: {msg}", logfh)
            state.state = "recovering"
            merge_status(state="recovering", last_action="soft_reboot", detail=msg, warnings=warnings)
            return "soft_reboot"
        if state.soft_reboot_denied:
            state.state = "degraded"
            merge_status(
                state="degraded",
                reason="soft reboot unavailable (sudo password required); ssh is still up",
                health=health.as_dict(),
                warnings=warnings,
            )
            return "alert_only"
        # fall through toward hard cycle classification if still unhealthy next ticks
        mark_host_down(state)
        write_status({"state": "host_down", "reason": "soft reboot already tried / still unhealthy",
                      "health": health.as_dict(), "died_while_running": state.died_while_running,
                      "warnings": warnings})
        return "wait"

    if health.host_down:
        mark_host_down(state)

    if decision.action == "alert_only":
        state.state = "host_down"
        merge_status(
            state="host_down",
            reason=decision.reason,
            classify=decision.classify,
            health=health.as_dict(),
            plug=None if plug is None else plug.as_dict(),
            died_while_running=state.died_while_running,
            down_s=down_duration(state),
        )
        append_event("alert_only", decision.reason)
        _log(f"alert_only: {decision.reason}", logfh)
        return "alert_only"

    if decision.action == "wait":
        merge_status(
            state="host_down",
            reason=decision.reason,
            down_s=down_duration(state),
            health=health.as_dict(),
            plug=None if plug is None else plug.as_dict(),
        )
        _log(f"wait: {decision.reason} (down {down_duration(state):.0f}s)", logfh)
        return "wait"

    if decision.action == "turn_on":
        ok_cycle, why = can_hard_cycle(state, cfg)
        if not ok_cycle:
            _log(f"turn_on blocked: {why}", logfh)
            merge_status(state="host_down", reason=f"turn_on blocked: {why}", down_s=down_duration(state))
            return "blocked"
        try:
            plug_mod.run(plug_mod.turn_on(plug_host))
            register_cycle(state, "turn_on", cfg)
            notify.alert("dgxq watchdog", "turned plug ON", event="turn_on")
            append_event("turn_on", "plug on")
            merge_status(state="recovering", last_action="turn_on")
            _log("turned plug ON", logfh)
        except Exception as exc:
            _log(f"turn_on failed: {exc}", logfh)
        return "turn_on"

    if decision.action == "cycle":
        ok_cycle, why = can_hard_cycle(state, cfg)
        if not ok_cycle:
            _log(f"cycle blocked: {why} (down {down_duration(state):.0f}s)", logfh)
            merge_status(
                state="host_down",
                reason=f"cycle blocked: {why}",
                down_s=down_duration(state),
                health=health.as_dict(),
                plug=None if plug is None else plug.as_dict(),
                died_while_running=state.died_while_running,
            )
            return "blocked"
        try:
            notify.alert("dgxq watchdog", f"power cycling DGX: {decision.reason}", event="cycle")
            append_event("cycle_start", decision.reason, plug=None if plug is None else plug.as_dict())
            _log(f"power cycle: {decision.reason}", logfh)
            plug_mod.run(plug_mod.power_cycle(plug_host, cfg.cycle_off_s))
            storm = register_cycle(state, decision.reason, cfg)
            path = None
            try:
                path = chart_mod.write_chart(since_s=3600)
            except Exception:
                pass
            retry = build_retry_plan(state, None, cfg)
            merge_status(
                state="recovering",
                last_action="cycle",
                chart_path=str(path) if path else None,
                **retry,
            )
            append_event("cycle_done", decision.reason, chart_path=str(path) if path else None)
            if storm:
                cfg.maintenance_path().write_text("storm brake\n", encoding="utf-8")
                notify.alert("dgxq watchdog", "storm brake — maintenance enabled", event="storm")
                append_event("storm", "maintenance enabled")
                _log("storm brake engaged", logfh)
        except Exception as exc:
            _log(f"cycle failed: {exc}", logfh)
            append_event("cycle_failed", str(exc))
        return "cycle"

    return decision.action


def run_loop(once: bool = False, cfg: WatchdogConfig | None = None) -> int:
    cfg = cfg or WatchdogConfig.load()
    state = WatchState()
    # seed blocked labels from config
    now = time.time()
    for label in cfg.blocked_labels:
        state.blocked_labels[label] = now + cfg.suspect_ttl_s

    log_path = watchdog_log_path()
    with log_path.open("a", encoding="utf-8") as logfh:
        _log(
            f"watchdog start once={once} power_cycle_enabled={cfg.power_cycle_enabled} "
            f"plug_host={cfg.plug_host} interval={cfg.interval_s}s",
            logfh,
        )
        write_status({
            "state": "starting",
            "power_cycle_enabled": cfg.power_cycle_enabled,
            "plug_host": cfg.plug_host,
        })
        while True:
            try:
                tick(cfg, state, logfh)
            except Exception:
                _log("tick error:\n" + traceback.format_exc(), logfh)
            if once:
                return 0
            time.sleep(cfg.interval_s)
    return 0
