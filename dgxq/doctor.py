"""dgxq doctor: one read-only report on whether the box can take a job right now.

Every check is independent and reports its own failure. A check that cannot run is "ok": false with the reason,
never silently skipped.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

from . import guardrails, ollama, orphans, reaper, runtimes, sysinfo

MIN_FREE_DISK_MB = 1024


def _check(name, ok, detail, **extra):
    return {"name": name, "ok": bool(ok), "detail": detail, **extra}


def report(store, home, worker=None, janitor=None) -> dict:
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
    floor = float(os.environ.get("DGXQ_MEM_FLOOR_MB", "0") or 0)
    checks.append(_check("memory", avail is not None and avail >= floor,
                         "unreadable" if avail is None else f"{avail:.0f} MB available, floor {floor:.0f} MB",
                         available_mb=avail, floor_mb=floor))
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
