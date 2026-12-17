"""dgxq doctor: one read-only report on whether the box can take a job right now.

Every check is independent and reports its own failure. A check that cannot run is "ok": false with the reason,
never silently skipped.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

from . import disk as disk_mod, guardrails, ollama, orphans, reaper, runtimes, sysinfo, workspace

# Admit floor comes from hostdisk.min_free_mb() (DGXQ_DISK_MIN_FREE_MB, default 50G).


def _check(name, ok, detail, **extra):
    return {"name": name, "ok": bool(ok), "detail": detail, **extra}


def _advisory(name, ok, detail, **extra):
    """A host setting that protects the box but does not by itself stop a job. Reported, never fails `ok`."""
    return _check(name, ok, detail, advisory=True, **extra)


def earlyoom_cmdline() -> str | None:
    """Return the earlyoom process command line from /proc when running, else None."""
    try:
        entries = list(sysinfo.proc_root().iterdir())
    except OSError:
        return None
    for entry in entries:
        if not entry.name.isdigit():
            continue
        try:
            if (entry / "comm").read_text().strip() == "earlyoom":
                try:
                    raw = (entry / "cmdline").read_bytes()
                    return " ".join(p for p in raw.decode("utf-8", errors="replace").split("\0") if p)
                except OSError:
                    return ""
        except OSError:
            continue
    return None


def earlyoom_running() -> bool:
    """True when an earlyoom process is in /proc. Read from /proc so it needs no systemctl and works in a sandbox."""
    return earlyoom_cmdline() is not None


def container_gpu_checks() -> list[dict]:
    """For each running Ollama container: can `nvidia-smi -L` see the GPU from inside it? NVML failing inside a
    container is what makes Ollama silently fall back to CPU. Read-only; advisory."""
    from . import docker
    out = []
    running = docker.running_ids()
    if running is None:
        return [_advisory("container gpu", False, "docker unavailable: container NVML not checked")]
    for row in docker.inspect(running):
        if "ollama" not in row["image"]:
            continue
        ok, tail = docker.exec_in(row["id"], ["nvidia-smi", "-L"])
        if ok:
            detail = "NVML sees the GPU"
        else:
            detail = f"NVML unavailable in container: {tail}"
            low = (tail or "").lower()
            if "nvml" in low or "driver" in low or "nvidia" in low or "libnvidia" in low:
                detail += "; recreate container to refresh NVIDIA runtime mounts"
        out.append(_advisory(f"container {row['name'] or row['id'][:12]} gpu", ok, detail))
    return out


def _host_state(checks: list[dict]) -> dict:
    """The live readings guardrails needs, taken from the advisory checks just made."""
    by_name = {c["name"]: c for c in checks}
    floors = [c for c in checks if c["name"].startswith("floor:")]
    state = {"daemon_oom": by_name.get("daemon_oom_score", {}).get("score"),
             "earlyoom": by_name.get("earlyoom", {}).get("ok", False),
             "floors_set": bool(floors) and all(c["ok"] for c in floors)}
    if "earlyoom_prefer" in by_name:
        state["earlyoom_prefer"] = by_name["earlyoom_prefer"].get("ok", True)
    return state


def oom_and_floor_checks() -> list[dict]:
    """Host memory protection, read live: the daemon's real oom_score_adj, earlyoom, and the memory floors. Advisory."""
    from . import common
    out = []
    daemon = common.read_oom_score("self")
    if daemon is None:
        out.append(_advisory("daemon_oom_score", True, "unreadable from /proc: not checked", score=None))
    else:
        out.append(_advisory("daemon_oom_score", daemon < 0,
                             f"daemon oom_score_adj {daemon}" + (
                                 "" if daemon < 0 else
                                 "; at or above 0 the kernel OOM killer can pick the daemon. Set OOMScoreAdjust=-900 "
                                 "in the unit (deploy/dgxq.service)"), score=daemon))
    early_cmd = earlyoom_cmdline()
    early = early_cmd is not None
    out.append(_advisory("earlyoom", early, "earlyoom running" if early else
                         "earlyoom not running: a runaway process can freeze the host before the kernel reacts"))
    if early and early_cmd:
        missing = [tok for tok in ("llama-server", "EngineCore") if tok not in early_cmd]
        out.append(_advisory(
            "earlyoom_prefer", not missing,
            "earlyoom --prefer covers llama-server and EngineCore" if not missing else
            f"earlyoom cmdline omits {', '.join(missing)} from --prefer; add them so GB10 GPU servers "
            "are reaped before NVRM wedges"))
    for var in ("DGXQ_MEM_FLOOR_MB", "DGXQ_RUN_MEM_FLOOR_MB"):
        try:
            value = float(os.environ.get(var, "0") or 0)
        except ValueError:
            value = 0.0
        out.append(_advisory(f"floor:{var}", value > 0,
                             f"{var}={value:g}" if value > 0 else f"{var} is 0 (no memory floor set)"))
    return out


def report(store, home, worker=None, janitor=None, *, owner: str | None = None) -> dict:
    from . import reservations
    checks = []
    db_ok = store.integrity_ok()
    checks.append(_check("database", db_ok, "quick_check ok" if db_ok else "quick_check failed"))
    if worker is not None:
        fresh = time.monotonic() - worker.last_tick < 60
        alive = worker.is_alive() and fresh
        checks.append(_check("worker", alive and not worker.quarantined,
                             "alive" if alive else "not alive or not ticking"))
        checks.append(_check("gpu_lane", not worker.quarantined,
                             "quarantined: a job ignored SIGKILL; refusing GPU jobs until restart"
                             if worker.quarantined else "not quarantined"))
        boot_q = worker.boot.quarantine()
        boot_detail = (
            "crash loop: unclean host resets; GPU and bench refused until `dgxq ack-boot`"
            if boot_q else "no unclean-boot quarantine"
        )
        # Surface latest unclean_boot_summary (recovered vs lost) when present.
        try:
            for ev in reversed(store.events(limit=200) or []):
                if ev.get("kind") == "unclean_boot_summary":
                    boot_detail += f"; last handoff: {ev.get('message') or ''}"[:220]
                    break
                if ev.get("kind") == "unclean_boot":
                    boot_detail += f"; last unclean: {ev.get('message') or ''}"[:180]
                    break
        except Exception:
            pass
        checks.append(_check("boot", boot_q is None, boot_detail))
        th = worker.thermal.probe()
        mode = th["mode"]
        if th["split_sensors"]:
            parts = []
            if th["gpu_c"] is not None:
                parts.append(f"gpu={th['gpu_c']:.0f} C (high {th['gpu_high_c']:g})")
            if th["acpi_c"] is not None:
                parts.append(f"acpi={th['acpi_c']:.0f} C (high {th['cpu_high_c']:g})")
            reading_text = " ".join(parts)
        elif th["temp_c"] is not None:
            reading_text = f"{th['temp_c']:.0f} C (high {th['high_c']:g}, low {th['low_c']:g})"
        else:
            reading_text = ""

        if mode == "off":
            detail = f"disabled (mode=off); {reading_text}" if reading_text else "disabled (mode=off)"
            checks.append(_advisory("thermal", True, detail, temp_c=th["temp_c"], gpu_c=th["gpu_c"],
                                    acpi_c=th["acpi_c"], mode=mode, hot_sources=th["hot_sources"]))
        elif th["temp_c"] is None:
            checks.append(_check("thermal", False, f"unreadable: thermal guard inactive (mode={mode})", mode=mode))
        else:
            if th["split_sensors"]:
                over = ((th["gpu_c"] is not None and th["gpu_c"] >= th["gpu_high_c"])
                        or (th["acpi_c"] is not None and th["acpi_c"] >= th["cpu_high_c"]))
            else:
                over = th["temp_c"] >= th["high_c"]
            paused = th["paused_jobs"]
            extra_notes = []
            if th["start_gate_closed"]:
                extra_notes.append("start gate closed")
            if paused:
                extra_notes.append(f"paused jobs {paused}")
            suffix = ("; " + "; ".join(extra_notes)) if extra_notes else ""
            checks.append(_check("thermal", not (over or th["hot_sources"] or paused),
                                 f"{reading_text} mode={mode}{suffix}",
                                 temp_c=th["temp_c"], gpu_c=th["gpu_c"], acpi_c=th["acpi_c"],
                                 mode=mode, hot_sources=th["hot_sources"]))
    control = store.control_state()
    meta = store.control_meta() if hasattr(store, "control_meta") else {}
    stuck_s = float(os.environ.get("DGXQ_DRAIN_STUCK_S", "600") or 600)
    control_ok = control == "open"
    control_detail = f"queue {control}"
    if control == "draining" and not store.running():
        age = None
        ts_raw = meta.get("ts") if isinstance(meta, dict) else None
        try:
            if ts_raw is not None and float(ts_raw) > 0:
                age = time.time() - float(ts_raw)
        except (TypeError, ValueError):
            age = None
        # Deploy lockdir means activate is in progress — not stuck.
        home_path = Path(home) if home else Path.home()
        state_dir = Path(os.environ.get("DGXQ_STATE_DIR") or (home_path / ".local" / "state" / "dgxq"))
        lock_busy = (state_dir / "deploy.lock.d").exists()
        # Missing ts still counts as stuck when nothing is running (prior false negative).
        stuck = (not lock_busy) and (age is None or age >= stuck_s)
        if stuck:
            control_ok = False
            if age is None:
                control_detail = ("queue draining with nothing running and no control timestamp "
                                  "(stuck; run `dgxq resume` or finish deploy)")
            else:
                control_detail = (f"queue draining with nothing running for {age:.0f}s "
                                  f"(stuck; run `dgxq resume` or finish deploy)")
            if not any(e.get("kind") == "control_stuck_draining"
                       for e in (store.events(since=time.time() - 300, limit=20) or [])):
                store.add_event("warn", "control_stuck_draining", control_detail,
                                {"age_s": age, "meta": meta})
        elif control != "open":
            control_ok = False
            control_detail = f"queue {control}" + (f" ({meta.get('reason')})" if meta.get("reason") else "")
    elif control != "open":
        control_ok = False
        control_detail = f"queue {control}" + (f" ({meta.get('reason')})" if meta.get("reason") else "")
    checks.append(_check("control", control_ok, control_detail))
    from . import breaker as _breaker
    for broken in _breaker.list_stack_broken(store):
        checks.append(_check(
            f"stack_broken:{broken['project']}", False,
            f"{broken['project']} blocked by #{broken['job_id']} — "
            f"`dgxq stacks unblock {broken['project']}` then fix/recreate",
            project=broken["project"], job_id=broken["job_id"]))
    if janitor is not None:
        checks.append(_check("janitor", janitor.last_error is None,
                             janitor.last_error or "last sweep ok"))

    gpu_ok, gpu_why = sysinfo.gpu_health()
    checks.append(_check("gpu_health", gpu_ok, gpu_why))
    apps, foreign_raw = runtimes.classify_gpu_users(store)
    if apps is None:
        checks.append(_check("gpu_users", False, "compute processes unreadable"))
    else:
        foreign = [orphans.describe(f) if f.get("orphan") else f"{f['name']} (pid {f['pid']})"
                   for f in foreign_raw]
        checks.append(_check("gpu_users", not foreign, "none" if not foreign else "; ".join(foreign)))
    throttled = sysinfo.gpu_throttled()
    checks.append(_check("gpu_throttle", throttled is False, "not throttled" if throttled is False
                         else ("throttled" if throttled else "unreadable")))

    avail, swap = sysinfo.mem_and_swap_mb()
    try:
        floor = float(os.environ.get("DGXQ_MEM_FLOOR_MB", "0") or 0)
    except ValueError:
        floor = 0.0
    checks.append(_check("memory", avail is not None and avail >= floor,
                         "unreadable" if avail is None else f"{avail:.0f} MB available, floor {floor:.0f} MB",
                         available_mb=avail, floor_mb=floor))
    checks.append(_check("swap", swap is not None, "unreadable" if swap is None else f"{swap:.0f} MB used",
                         swap_used_mb=swap))
    checks.extend(oom_and_floor_checks())
    token_problem = workspace.github_token_problem()
    token_path = workspace.github_token_file()
    if token_problem:
        checks.append(_check("github_token", False, token_problem))
    elif token_path.is_file():
        checks.append(_check("github_token", True, f"mode 600 at {token_path}"))
    else:
        checks.append(_advisory("github_token", True,
                                "not set; a private https://github.com checkout needs a mode-600 token file"))

    from . import hostdisk
    disk_stats = hostdisk.disk_stats(Path(home))
    free_disk = disk_stats.get("free_mb")
    used_pct = disk_stats.get("used_pct")
    min_free = hostdisk.min_free_mb()
    refuse_pct = hostdisk.refuse_used_pct()
    disk_ok = True
    if free_disk is None:
        disk_ok = False
    elif min_free > 0 and free_disk < min_free:
        disk_ok = False
    elif used_pct is not None and refuse_pct > 0 and used_pct >= refuse_pct:
        disk_ok = False
    disk_msg = "unreadable" if free_disk is None else (
        f"{free_disk:.0f} MB free"
        + (f", {used_pct:.0f}% used" if used_pct is not None else "")
        + f" (admit floor {min_free:.0f} MB / {refuse_pct:.0f}%)")
    checks.append(_check("disk", disk_ok, disk_msg, free_mb=free_disk, used_pct=used_pct,
                         min_free_mb=min_free))
    warn_lvl = hostdisk.level(Path(home))
    if warn_lvl == "warn":
        checks.append(_advisory("disk_pressure", False,
                                f"host disk pressure ({warn_lvl}): run `dgxq disk --host` / "
                                f"`dgxq reclaim --dry-run`",
                                level=warn_lvl, **disk_stats))
    disk_usage = disk_mod.usage_report(home, store, owner=owner)
    jobs_mb = disk_usage["parts_mb"].get("jobs_mb", 0)
    jobs_cap = disk_usage["caps"].get("jobs_max_mb", 512)
    checks.append(_advisory(
        "disk_jobs",
        jobs_mb < jobs_cap * 0.9,
        f"jobs/ {jobs_mb} MB (cap {jobs_cap} MB); retention "
        f"{disk_usage['caps'].get('log_retention_days')}d grace "
        f"{disk_usage['caps'].get('artifact_grace_h')}h — pull then `dgxq forget`",
        jobs_mb=jobs_mb, jobs_max_mb=jobs_cap))
    host = disk_usage.get("host") or {}
    if host.get("roots"):
        top = ", ".join(f"{r['path']} {r['mb']:.0f}MB" for r in (host.get("roots") or [])[:4])
        checks.append(_advisory("disk_host", True, f"host roots: {top}" if top else "host inventory empty",
                                **{k: host[k] for k in ("free_mb", "used_pct") if k in host}))

    resident = {}
    for url in ollama.endpoints():
        details = ollama.resident_details(url)
        names = None if details is None else [d["name"] for d in details]
        resident[url] = names
        checks.append(_check(f"ollama {url}", names is not None,
                             "unreachable" if names is None else f"{len(names)} resident: {', '.join(names) or 'none'}"))
        # A model resident with no VRAM is running on CPU: the GPU was not reachable when it loaded. Advisory, because
        # it is slow rather than unsafe, but it is the symptom an NVML failure in a container leaves behind.
        cpu = [] if details is None else [d["name"] for d in details if d["size"] > 0 and d["size_vram"] == 0]
        if cpu:
            checks.append(_advisory(f"ollama {url} vram", False,
                                    f"on CPU, no VRAM: {', '.join(cpu)} (GPU unreachable to Ollama)", cpu_models=cpu))
    if ollama.discover_enabled():
        checks.extend(container_gpu_checks())

    lanes = store.lanes()
    now = store.clock()
    active_holds = list(store.active_holds())
    live_hold = store.hold(now)
    if live_hold:
        active_holds.append({"owner": live_hold.get("by") or "admin", "reason": live_hold.get("reason"),
                             "until": live_hold.get("until"), "kind": "hold"})
    live_res = reservations.active(store, now)
    if live_res:
        active_holds.append({"owner": live_res.get("owner"), "reason": live_res.get("reason"),
                             "until": live_res.get("end"), "kind": "reservation"})
    return {
        "ok": all(c["ok"] for c in checks if c["name"] not in ("gpu_users", "gpu_throttle")
                  and not c.get("advisory")),
        "checks": checks,
        "lanes": {k: ([j["id"] for j in v] if isinstance(v, list) else (v["id"] if v else None))
                  for k, v in lanes.items()},
        "resident": resident,
        "pins": [{"url": u, "model": m} for u, m in reaper.pins(store)],
        "holds": active_holds,
        "disk": disk_usage,
        "recommendations": guardrails.recommendations(_host_state(checks)),
        "generated_at": store.clock(),
    }
