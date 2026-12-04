"""Changing a job after it was submitted: more time for one that is queued or running, and a new priority for one that
is waiting.

A time limit that is wrong when the job is submitted used to be final. A job that turned out to be longer than its
estimate was killed at the limit and its work was lost. Now the agent (or the person) that owns the job asks for more
time, and the worker reads the new limit on its next tick. The same call re-ranks a queued job when it becomes more or
less urgent than it was.

What may change, by state:

    queued   timeout (any positive value), priority, max_wait
    running  timeout, only upward: a running job's limit can grow, and stopping it is a cancel

The rules that keep an agent loop from taking the box:

    * only the job's owner (or the admin token) may change it, as with cancel;
    * a limit above DGXQ_MAX_TIMEOUT_S (default 48 h) and a priority above DGXQ_MAX_PRIORITY (default 10) need the
      admin token and `force`;
    * a job can be changed DGXQ_MAX_AMENDMENTS times (default 20) before the admin has to step in;
    * every change is written to the job (`metrics.amendments`) and to the events log, with who asked and why.
"""

from __future__ import annotations

import math

from . import common
from .store import TERMINAL
from .worker import default_timeout

FIELDS = ("timeout", "extend_by", "priority", "bump", "max_wait", "reason", "force")
MAX_REASON = 200
HISTORY_KEEP = 20
MIN_PRIORITY = -100


class AmendError(Exception):
    """A change that cannot be made. `status` is the HTTP status the daemon answers with."""

    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


def max_timeout_s() -> float:
    return common.env_float("DGXQ_MAX_TIMEOUT_S", 48 * 3600.0)


def max_priority() -> int:
    return common.env_int("DGXQ_MAX_PRIORITY", 10)


def max_amendments() -> int:
    return common.env_int("DGXQ_MAX_AMENDMENTS", 20)


def _number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value))


def _whole(value) -> bool:
    return _number(value) and float(value) == int(value)


def effective_limit(job: dict) -> float | None:
    """The time limit that applies to a job now, in seconds, or None for no limit.

    A running job's worker publishes the limit it is enforcing (`metrics.timeout.limit_s`), which includes the lane's
    default; a queued job has its own `timeout`, else the lane default."""
    published = ((job.get("metrics") or {}).get("timeout") or {}).get("limit_s")
    if job.get("state") == "running" and published:
        return float(published)
    return float(job["timeout"]) if job.get("timeout") else default_timeout(job.get("kind") or "gpu")


def validate(body: dict) -> dict:
    """The request, checked for shape only. Raises AmendError. State rules are applied in plan()."""
    unknown = sorted(set(body) - set(FIELDS))
    if unknown:
        raise AmendError(f"unknown fields: {', '.join(unknown)}; use {', '.join(FIELDS)}")
    if "timeout" in body and "extend_by" in body:
        raise AmendError("give timeout (a new total) or extend_by (seconds to add), not both")
    if "priority" in body and "bump" in body:
        raise AmendError("give priority (a new value) or bump (a change), not both")
    for key in ("timeout", "extend_by", "max_wait"):
        if key in body and (not _number(body[key]) or float(body[key]) <= 0):
            raise AmendError(f"{key} must be a positive number of seconds")
    for key in ("priority", "bump"):
        if key in body and not _whole(body[key]):
            raise AmendError(f"{key} must be a whole number")
    reason = body.get("reason")
    if reason is not None and (not isinstance(reason, str) or len(reason) > MAX_REASON):
        raise AmendError(f"reason must be text of at most {MAX_REASON} characters")
    if not isinstance(body.get("force", False), bool):
        raise AmendError("force must be true or false")
    if not any(key in body for key in ("timeout", "extend_by", "priority", "bump", "max_wait")):
        raise AmendError("nothing to change: give timeout, extend_by, priority, bump or max_wait")
    return body


def plan(job: dict, body: dict, *, admin: bool) -> dict:
    """What the request would change on this job: {field: {"from": old, "to": new}}. Raises AmendError.

    An empty result means the request asks for what is already true."""
    body = validate(body)
    force = bool(body.get("force"))
    if force and not admin:
        raise AmendError("force needs the admin token", 403)
    job_id, state = job["id"], job["state"]
    if state in TERMINAL:
        raise AmendError(f"job {job_id} is already {state}, so there is nothing to change", 409)
    if job.get("session") and any(key in body for key in ("timeout", "extend_by")):
        raise AmendError(f"job {job_id} is a session: its lifetime is the ttl it was started with, not a timeout. "
                         "Extract what you need, end it, and start a new one", 409)
    changes: dict = {}

    if "timeout" in body or "extend_by" in body:
        current = effective_limit(job)
        if "extend_by" in body:
            if current is None:
                raise AmendError(f"job {job_id} has no time limit, so there is nothing to extend", 409)
            new = current + float(body["extend_by"])
        else:
            new = float(body["timeout"])
        if state == "running":
            if current is None:
                raise AmendError(f"job {job_id} is running without a time limit; setting one now could only stop it",
                                 409)
            if new < current:
                raise AmendError(f"job {job_id} is running: its limit can only grow (now {common.format_duration(current)}"
                                 "). To stop it, cancel it", 409)
        if new > max_timeout_s() and not force and (current is None or new > current):
            raise AmendError(f"{common.format_duration(new)} is above the longest limit an owner may set "
                             f"({common.format_duration(max_timeout_s())}, DGXQ_MAX_TIMEOUT_S). Ask for less, or have "
                             "the admin do it with force", 400)
        if current is None or abs(new - current) > 1e-6:
            changes["timeout"] = {"from": current, "to": new}

    if "priority" in body or "bump" in body:
        if state != "queued":
            raise AmendError(f"job {job_id} is {state}: priority only orders jobs that are still waiting", 409)
        old = int(job.get("priority") or 0)
        new = int(body["priority"]) if "priority" in body else old + int(body["bump"])
        if new < MIN_PRIORITY:
            raise AmendError(f"priority cannot go below {MIN_PRIORITY}", 400)
        if new > max_priority() and new > old and not force:
            raise AmendError(f"priority {new} is above the highest an owner may set ({max_priority()}, "
                             "DGXQ_MAX_PRIORITY). Ask for less, or have the admin do it with force", 400)
        if new != old:
            changes["priority"] = {"from": old, "to": new}

    if "max_wait" in body:
        if state != "queued":
            raise AmendError(f"job {job_id} is {state}: max_wait only applies to a job that is still waiting", 409)
        new = float(body["max_wait"])
        old = job.get("max_wait")
        if old is None or abs(new - float(old)) > 1e-6:
            changes["max_wait"] = {"from": old, "to": new}
    return changes


def _describe(changes: dict) -> str:
    parts = []
    fmt = common.format_duration
    for name, change in changes.items():
        old, new = change["from"], change["to"]
        if name == "priority":
            parts.append(f"priority {old} -> {new}")
        else:
            parts.append(f"{name} {fmt(old) if old is not None else 'none'} -> {fmt(new)}")
    return ", ".join(parts)


def apply(store, job_id: int, body: dict, *, who: str, admin: bool) -> dict:
    """Validate and write a change as one step, so two agents cannot both extend from the same starting limit.

    Returns {"job": the job after the change, "changes": {...}, "changed": bool}. Raises AmendError (404 when the job
    does not exist, 403 when it belongs to someone else, 429 when it has been changed too often)."""
    outcome: dict = {}

    def decide(job: dict):
        if not admin and job.get("owner") != who:
            raise AmendError(f"job {job_id} belongs to {job.get('owner') or 'admin'}", 403)
        history = list((job.get("metrics") or {}).get("amendments") or [])
        changes = plan(job, body, admin=admin)
        outcome["changes"] = changes
        if not changes:
            return {}, {}
        if not admin and len(history) >= max_amendments():
            raise AmendError(f"job {job_id} has been changed {len(history)} times (DGXQ_MAX_AMENDMENTS); "
                             "ask the admin for any more", 429)
        fields = {}
        metrics: dict = {}
        if "timeout" in changes:
            fields["timeout"] = changes["timeout"]["to"]
            if job["state"] == "running":
                metrics["timeout"] = {"limit_s": changes["timeout"]["to"]}
        if "priority" in changes:
            fields["priority"] = changes["priority"]["to"]
        if "max_wait" in changes:
            fields["max_wait"] = changes["max_wait"]["to"]
        record = {"ts": store.clock(), "by": who, "state": job["state"], "changes": changes}
        if body.get("reason"):
            record["reason"] = body["reason"].strip()
        metrics["amendments"] = (history + [record])[-HISTORY_KEEP:]
        return fields, metrics

    job = store.amend(job_id, decide)
    if job is None:
        raise AmendError(f"no job {job_id}", 404)
    changes = outcome["changes"]
    after = store.get(job_id)
    if after and after["state"] == "queued":  # where it stands now, so a priority change shows what it bought
        ahead = next((j for j in store.queued() if j["id"] == job_id), None)
        if ahead:
            after["position"], after["effective_priority"] = ahead["position"], ahead["effective_priority"]
    if changes:
        label = job.get("label") or (job["argv"][0] if job.get("argv") else "job")
        reason = f" ({body['reason'].strip()})" if body.get("reason") else ""
        store.add_event("info", "job_amended", f"job #{job_id} {label}: {_describe(changes)} by {who}{reason}",
                        {"job": job_id, "by": who, "state": job["state"], "changes": changes,
                         "reason": body.get("reason")})
    return {"job": after, "changes": changes, "changed": bool(changes)}
