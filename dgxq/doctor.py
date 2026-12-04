"""dgxq doctor: one read-only report on whether the box can take a job right now.

Every check is independent and reports its own failure. A check that cannot run is "ok": false with the reason,
never silently skipped.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

from . import guardrails, ollama, orphans, reaper, stacks, sysinfo
from .bench import is_ollama, pgrp_of

MIN_FREE_DISK_MB = 1024


def _check(name, ok, detail, **extra):
    return {"name": name, "ok": bool(ok), "detail": detail, **extra}


def report(store, home, worker=None, janitor=None) -> dict:
    checks = []
    checks.append(_check("database", store.integrity_ok(), "quick_check ok" if store.integrity_ok()
                         else "quick_check failed"))
    if worker is not None:
        fresh = time.monotonic() - worker.last_tick < 60
        alive = worker.is_alive() and fresh
        checks.append(_check("worker", alive and not worker.quarantined,
                             "alive" if alive else "not alive or not ticking"))
        checks.append(_check("gpu_lane", not worker.quarantined,
                             "quarantined: a job ignored SIGKILL; refusing GPU jobs until restart"
                             if worker.quarantined else "not quarantined"))
        boot_q = worker.boot.quarantine()
        checks.append(_check("boot", boot_q is None,
                             "crash loop: unclean host resets; GPU and bench refused until `dgxq ack-boot`"
                             if boot_q else "no unclean-boot quarantine"))
        temp = worker.thermal.read()
        if temp is None:
            checks.append(_check("thermal", False, "unreadable: thermal guard inactive"))
        else:
            paused = sorted(worker.thermal.paused)
            checks.append(_check("thermal", temp < worker.thermal.high and not paused,
                                 f"{temp:.0f} C (pause above {worker.thermal.high:g}, resume below "
                                 f"{worker.thermal.low:g})" + (f"; paused jobs {paused}" if paused else ""),
                                 temp_c=temp))
    control = store.control_state()
    checks.append(_check("control", control == "open", f"queue {control}"))
    if janitor is not None:
        checks.append(_check("janitor", janitor.last_error is None,
                             janitor.last_error or "last sweep ok"))

    gpu_ok, gpu_why = sysinfo.gpu_health()
    checks.append(_check("gpu_health", gpu_ok, gpu_why))
    apps = sysinfo.compute_apps()
    if apps is None:
        checks.append(_check("gpu_users", False, "compute processes unreadable"))
    else:
        running = store.running()
        own_pids = {j["pid"] for j in running if j.get("pid")}
        own_pgids = {pgrp_of(pid) for pid in own_pids} - {None}
        in_stack = stacks.owned_gpu_pids(store, [pid for pid, _, _ in apps])
        def ours(pid):
            return pid in own_pids or pgrp_of(pid) in own_pgids or pid in in_stack
        foreign = [f"{name} (pid {pid})" for pid, name, _ in apps if not is_ollama(name) and not ours(pid)]
        foreign += [orphans.describe(o) for o in orphans.find(apps, exclude=ours)]
        checks.append(_check("gpu_users", not foreign, "none" if not foreign else "; ".join(foreign)))
    throttled = sysinfo.gpu_throttled()
    checks.append(_check("gpu_throttle", throttled is False, "not throttled" if throttled is False
                         else ("throttled" if throttled else "unreadable")))

    avail = sysinfo.mem_available_mb()
    floor = float(os.environ.get("DGXQ_MEM_FLOOR_MB", "0") or 0)
    checks.append(_check("memory", avail is not None and avail >= floor,
                         "unreadable" if avail is None else f"{avail:.0f} MB available, floor {floor:.0f} MB",
                         available_mb=avail, floor_mb=floor))
    swap = sysinfo.swap_used_mb()
    checks.append(_check("swap", swap is not None, "unreadable" if swap is None else f"{swap:.0f} MB used",
                         swap_used_mb=swap))

    disk = sysinfo.free_disk_mb(Path(home))
    checks.append(_check("disk", disk is not None and disk >= MIN_FREE_DISK_MB,
                         "unreadable" if disk is None else f"{disk:.0f} MB free",
                         free_mb=disk))

    resident = {}
    for url in ollama.endpoints():
        names = ollama.resident(url)
        resident[url] = names
        checks.append(_check(f"ollama {url}", names is not None,
                             "unreachable" if names is None else f"{len(names)} resident: {', '.join(names) or 'none'}"))

    lanes = store.lanes()
    active_holds = store.active_holds()
    return {
        "ok": all(c["ok"] for c in checks if c["name"] not in ("gpu_users", "gpu_throttle")),
        "checks": checks,
        "lanes": {k: ([j["id"] for j in v] if isinstance(v, list) else (v["id"] if v else None))
                  for k, v in lanes.items()},
        "resident": resident,
        "pins": [{"url": u, "model": m} for u, m in reaper.pins(store)],
        "holds": active_holds,
        "recommendations": guardrails.recommendations(),
        "generated_at": store.clock(),
    }
