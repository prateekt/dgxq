"""Is the DGX free? One answer for agents and people: a state, an exit code, a one-line brief, and wait-for-free.

Precedence, first match wins:
  held     a person set a hold (dgxq hold). Nothing new starts, whatever the GPU is doing.
  reserved someone booked the GPU for now (dgxq reserve). Only that owner's gpu and bench jobs start.
  busy     a gpu or bench job from the queue is running.
  foreign  a GPU compute process that is not from the queue, not in a stack a running gpu job holds, and not Ollama
           (a stray trainer, another stack, a stack held only by a light job), or an
           Ollama runner left holding GPU memory with no model loaded (an orphan; see orphans.py).
  unknown  nvidia-smi could not be read, so nobody can say the GPU is free.
  free     none of the above. Light (no-GPU) jobs do not make the box busy.
"""

from __future__ import annotations

import time

from . import orphans, reservations, stacks, sysinfo
from .bench import is_ollama, pgrp_of

EXIT_FREE = 0
EXIT_BUSY = 20
EXIT_FOREIGN = 21
EXIT_UNKNOWN = 23
EXIT_HELD = 22
EXIT_RESERVED = 24
EXIT_WAIT_TIMEOUT = 124

EXIT_CODES = {"free": EXIT_FREE, "busy": EXIT_BUSY, "foreign": EXIT_FOREIGN,
              "unknown": EXIT_UNKNOWN, "held": EXIT_HELD, "reserved": EXIT_RESERVED}


def _age(seconds: float) -> str:
    seconds = int(max(0, seconds))
    if seconds < 90:
        return f"{seconds}s"
    if seconds < 90 * 60:
        return f"{seconds // 60}m"
    return f"{seconds // 3600}h{(seconds % 3600) // 60:02d}m"


def report(store, now: float | None = None) -> dict:
    now = store.clock() if now is None else now
    running = store.running()
    gpu_jobs = [j for j in running if (j.get("kind") or "gpu") in ("gpu", "bench")]
    light_jobs = [j for j in running if (j.get("kind") or "gpu") == "light"]
    queued = store.queued()
    hold = store.hold(now)

    own_pids = {j["pid"] for j in running if j.get("pid")}
    own_pgids = {pgrp_of(pid) for pid in own_pids} - {None}
    apps = sysinfo.compute_apps()
    in_stack = stacks.owned_gpu_pids(store, [pid for pid, _, _ in apps]) if apps else set()
    def ours(pid):
        return pid in own_pids or pgrp_of(pid) in own_pgids or pid in in_stack

    foreign = []
    if apps is not None:
        for pid, name, _mem in apps:
            if is_ollama(name) or ours(pid):
                continue
            foreign.append({"pid": pid, "name": name})
        for orphan in orphans.find(apps, exclude=ours):
            foreign.append({"pid": orphan["pid"], "name": orphan["name"], "orphan": True, "why": orphan["why"],
                            "mb": orphan["mb"]})

    reservation = reservations.active(store, now)
    coming = reservations.upcoming(store, now)
    if hold is not None:
        state = "held"
    elif reservation is not None:
        state = "reserved"
    elif gpu_jobs:
        state = "busy"
    elif foreign:
        state = "foreign"
    elif apps is None:
        state = "unknown"
    else:
        state = "free"

    busy_jobs = [{
        "id": j["id"], "label": j["label"], "owner": j["owner"], "kind": j.get("kind") or "gpu",
        "run_s": j.get("run_s"),
        **({"session": (j.get("metrics") or {}).get("session") or {"state": "starting"}} if j.get("session") else {}),
    } for j in gpu_jobs]
    result = {
        "state": state,
        "exit_code": EXIT_CODES[state],
        "hold": hold,
        "reservation": reservation,
        "next_reservation": coming,
        "gpu_jobs": busy_jobs,
        "light_running": len(light_jobs),
        "queued": len(queued),
        "foreign": foreign,
        "gpu_readable": apps is not None,
        "checked_at": now,
    }
    result["brief"] = brief(result, now)
    return result


def brief(rep: dict, now: float | None = None) -> str:
    """One line for an agent or a glance: 'free', or the thing that is in the way, then the queue depth."""
    now = time.time() if now is None else now
    parts = []
    state = rep["state"]
    if state == "free":
        parts.append("free")
    elif state == "held":
        held = rep["hold"]
        parts.append(f"HELD until {time.strftime('%a %H:%M', time.localtime(held['until']))}"
                     f" ({_age(held['until'] - now)} left): {held['reason']}")
    elif state == "reserved":
        booked = rep["reservation"]
        parts.append(f"RESERVED for {booked['owner']} until {time.strftime('%a %H:%M', time.localtime(booked['end']))}"
                     f" ({_age(booked['end'] - now)} left): {booked['reason']}")
    elif state == "busy":
        job = rep["gpu_jobs"][0]
        more = f" +{len(rep['gpu_jobs']) - 1} more" if len(rep["gpu_jobs"]) > 1 else ""
        if job.get("session"):
            sess = job["session"]
            steps = sess.get("steps", 0)
            parts.append(f"BUSY session #{job['id']} {job['label']!r} ({job['owner'] or 'anon'}, "
                         f"{steps} step(s), {_age(job['run_s'] or 0)}){more}")
        else:
            parts.append(f"BUSY #{job['id']} {job['label']!r} ({job['owner'] or 'anon'}, {job['kind']}, "
                         f"{_age(job['run_s'] or 0)}){more}")
    elif state == "foreign":
        names = ", ".join(f"{'orphaned ' if f.get('orphan') else ''}{f['name']} (pid {f['pid']})"
                          for f in rep["foreign"])
        parts.append(f"FOREIGN GPU use: {names}")
    else:
        parts.append("UNKNOWN: nvidia-smi unreadable")
    if rep["light_running"]:
        parts.append(f"{rep['light_running']} light job(s) running")
    coming = rep.get("next_reservation")
    if coming:
        parts.append(f"next reserved for {coming['owner']} from "
                     f"{time.strftime('%a %H:%M', time.localtime(coming['start']))}")
    parts.append(f"{rep['queued']} queued")
    return " | ".join(parts)
