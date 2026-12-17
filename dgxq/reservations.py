"""Time-boxed reservations: a person or agent books the GPU for a window, and nobody else's GPU or bench job starts in it.

A hold (`dgxq hold`) is "I have the box right now". A reservation names an owner and a window, possibly in the future,
and that owner's own jobs run normally inside it. What it does and does not do:
  - It stops other owners' gpu and bench jobs from starting during the window. They stay queued, they are not cancelled.
    Light jobs (downloads, tests) are not affected.
  - It never stops a job that is already running. A job whose history says it will not finish before a window opens
    waits, so it does not run into the window.
  - Windows do not overlap, whoever holds them.
Owners may book up to DGXQ_RESERVE_MAX_S (12 hours) at a time and DGXQ_RESERVE_MAX_ACTIVE (3) windows at once; the admin
is not limited beyond 7 days.
"""

from __future__ import annotations

import json
import math

from . import common

MAX_AHEAD_S = 30 * 86400
ADMIN_MAX_S = 7 * 86400
MIN_S = 60.0

_env_float = common.env_float


def parse_duration(text: str) -> float:
    return common.parse_duration(text, default_unit="s", allow_zero=True)


def _load(store) -> list[dict]:
    try:
        rows = json.loads(store.kv_get("reservations") or "[]")
    except ValueError:
        return []
    return rows if isinstance(rows, list) else []


def _save(store, rows) -> None:
    store.kv_set("reservations", json.dumps(rows))


def listing(store, now=None) -> list[dict]:
    """Reservations that have not ended, soonest first."""
    now = store.clock() if now is None else now
    return sorted((r for r in _load(store) if r["end"] > now), key=lambda r: r["start"])


def active(store, now=None):
    now = store.clock() if now is None else now
    return next((r for r in listing(store, now) if r["start"] <= now < r["end"]), None)


def upcoming(store, now=None):
    now = store.clock() if now is None else now
    return next((r for r in listing(store, now) if r["start"] > now), None)


def create(store, owner, seconds, reason, start_in=0.0, by=None, admin=False, actor=None) -> dict:
    owner = (owner or "").strip()
    reason = (reason or "").strip()
    actor_clean = (actor or "").strip()[:120] or None
    if not owner:
        raise ValueError("a reservation needs an owner: whose jobs may run in the window")
    if not reason:
        raise ValueError("a reservation needs a reason, shown to everyone who asks for the box")
    seconds, start_in = float(seconds), float(start_in or 0)
    if not math.isfinite(seconds) or not math.isfinite(start_in):
        raise ValueError("reservation duration and start_in must be finite numbers")
    limit = ADMIN_MAX_S if admin else _env_float("DGXQ_RESERVE_MAX_S", 12 * 3600)
    if not MIN_S <= seconds <= limit:
        raise ValueError(f"a reservation lasts between 1 minute and {limit / 3600:g} hours"
                         + ("" if admin else " (the admin can book longer)"))
    if not 0 <= start_in <= MAX_AHEAD_S:
        raise ValueError("a reservation can start now or up to 30 days ahead")
    with store._lock:
        now = store.clock()
        start, end = now + start_in, now + start_in + seconds
        rows = [r for r in _load(store) if r["end"] > now]
        for other in rows:
            if start < other["end"] and other["start"] < end:
                raise ValueError(f"overlaps reservation {other['id']} for {other['owner']} "
                                 f"({other['reason']}); pick a window after it")
        cap = int(_env_float("DGXQ_RESERVE_MAX_ACTIVE", 3))
        if not admin and sum(1 for r in rows if r["owner"] == owner) >= cap:
            raise ValueError(f"{owner} already has {cap} reservations; release one first")
        seq = int(store.kv_get("reservation_seq") or 0) + 1
        store.kv_set("reservation_seq", seq)
        booking = {"id": seq, "owner": owner, "start": start, "end": end, "reason": reason[:200], "by": by}
        if actor_clean:
            booking["actor"] = actor_clean
        rows.append(booking)
        _save(store, rows)
    store.add_event("info", "reservation", f"{owner} reserved the GPU from {start:.0f} to {end:.0f}: {reason[:120]}",
                    {"reservation": seq})
    return booking


def release(store, reservation_id: int, by=None, admin=False) -> bool:
    """End a reservation early. Only its owner (or whoever booked it) and the admin may. Returns False when no
    such reservation is left."""
    with store._lock:
        rows = _load(store)
        target = next((r for r in rows if r["id"] == reservation_id), None)
        if target is None or target["end"] <= store.clock():
            return False
        if not admin and by not in (target["owner"], target.get("by")):
            raise PermissionError(f"reservation {reservation_id} belongs to {target['owner']}")
        _save(store, [r for r in rows if r["id"] != reservation_id])
    store.add_event("info", "reservation", f"reservation {reservation_id} for {target['owner']} released")
    return True


def _holder_matches(job: dict, res: dict) -> bool:
    if job.get("owner") != res["owner"]:
        return False
    res_actor = res.get("actor")
    if res_actor and job.get("actor") != res_actor:
        return False
    return True


def _holder_label(res: dict) -> str:
    return f"{res['owner']} ({res['actor']})" if res.get("actor") else str(res["owner"])


def blocks(store, job: dict, now=None, estimate=None) -> str | None:
    """Why this job may not start now because of a reservation, or None. Only gpu and bench jobs are affected.
    `estimate` is the job's expected run time in seconds, when history gives one."""
    if (job.get("kind") or "gpu") not in ("gpu", "bench"):
        return None
    now = store.clock() if now is None else now
    current = active(store, now)
    if current and not _holder_matches(job, current):
        return f"reserved for {_holder_label(current)} until {current['end']:.0f}"
    coming = upcoming(store, now)
    if coming and not _holder_matches(job, coming) and estimate and now + estimate > coming["start"]:
        return f"would run into the reservation for {_holder_label(coming)} at {coming['start']:.0f}"
    return None
