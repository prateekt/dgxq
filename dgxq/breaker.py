"""Same-label circuit breaker: stop blind overnight resubmits of the same failing job.

Two trips refuse new submits of that owner+label unless `--override-breaker` is set
(or a more recent successful `done` for the label clears the streak):

1. Same-family streak: N failures sharing a coarse triage family (default 3 / 2h).
2. Any-fail streak: M failures of any triage kind (default 4 / 2h) — stops mixed-triage thrash.

Cancelled / dependency / stack_cascade victims do not count. Inflight and sticky
stack_broken checks live here too so submit can refuse before enqueue.
"""

from __future__ import annotations

from . import common, triage

DEFAULT_FAILURES = 3
DEFAULT_ANY_FAILURES = 4
DEFAULT_WINDOW_S = 2 * 3600.0

# Coarse families so prep/stack/ingest thrash trips the same-kind path even when
# exact triage kinds differ (setup → missing_package → stack_env_missing).
_FAMILY = {
    "setup": "prep",
    "missing_package": "prep",
    "stack_env_missing": "prep",
    "env_missing": "prep",
    "not_found": "prep",
    "staged_path_footgun": "prep",
    "preflight": "prep",
    "syntax_error": "prep",
    "workspace": "prep",
    "workspace_resolution_too_deep": "prep",
    "workspace_venv_timeout": "prep",
    "stack": "stack",
    "stack_partial": "stack",
    "stack_images_missing": "stack",
    "nvml_container": "stack",
    "crash_loop": "stack",
    "ingest_failed": "ingest",
    "schema_mapper": "ingest",
}


def failures_needed() -> int:
    return max(1, common.env_int("DGXQ_LABEL_BREAKER_N", DEFAULT_FAILURES))


def any_failures_needed() -> int:
    return max(1, common.env_int("DGXQ_LABEL_BREAKER_ANY_N", DEFAULT_ANY_FAILURES))


def window_s() -> float:
    return max(60.0, common.env_float("DGXQ_LABEL_BREAKER_WINDOW_S", DEFAULT_WINDOW_S))


def family(kind: str | None) -> str | None:
    """Map a triage kind to a coarse family used for same-streak matching."""
    if not kind:
        return None
    if kind.startswith("tag:") or kind.startswith("reason:"):
        # reason:stack / reason:RuntimeError → stack / ingest-ish
        head = kind.split(":", 1)[-1]
        if head.startswith("stack"):
            return "stack"
        if head.lower().startswith("runtimeerror") or "ingest" in head.lower():
            return "ingest"
        return kind
    return _FAMILY.get(kind, kind)


def _kind(job: dict) -> str | None:
    """Primary triage kind (family-bucketed), or a coarse fallback. Cancel victims do not count."""
    if job.get("state") == "cancelled":
        return None
    if (job.get("reason") or "").startswith("stack_cascade:"):
        return None
    primary = triage.primary(job) or {}
    kind = primary.get("kind")
    if kind:
        return family(str(kind))
    if job.get("tag"):
        return family(f"tag:{job['tag']}") or f"tag:{job['tag']}"
    if job.get("reason"):
        # First word-ish class from the reason, stable enough for a streak.
        head = str(job["reason"]).strip().split(":", 1)[0].strip().lower()
        raw = f"reason:{head[:40]}" if head else "unknown"
        return family(raw) or raw
    return "unknown"


def recent_failures(store, owner: str | None, label: str | None, *, now: float | None = None,
                    window: float | None = None) -> list[dict]:
    """Finished failed/lost jobs for owner+label inside the window, oldest first."""
    if not owner or not label:
        return []
    now = store.clock() if now is None else now
    window = window_s() if window is None else window
    since = now - window
    out = []
    for job in store.ended_since(since):
        if job.get("owner") != owner or job.get("label") != label:
            continue
        if job.get("state") not in ("failed", "lost"):
            continue
        if _kind(job) is None:
            continue
        out.append(job)
    return out


def _last_done_at(store, owner: str, label: str, *, since: float) -> float | None:
    last_done_at = None
    for job in store.ended_since(since):
        if job.get("owner") != owner or job.get("label") != label:
            continue
        if job.get("state") == "done":
            ended = job.get("ended_at") or 0
            if last_done_at is None or ended > last_done_at:
                last_done_at = ended
    return last_done_at


def _failures_after_done(store, owner: str, label: str, *, now: float | None = None,
                         window: float | None = None) -> list[dict]:
    now = store.clock() if now is None else now
    window = window_s() if window is None else window
    since = now - window
    last_done = _last_done_at(store, owner, label, since=since)
    failures = []
    for job in recent_failures(store, owner, label, now=now, window=window):
        ended = job.get("ended_at") or 0
        if last_done is not None and ended <= last_done:
            continue
        failures.append(job)
    return failures


def streak(store, owner: str | None, label: str | None, *, now: float | None = None,
           window: float | None = None) -> dict | None:
    """Same-family streak (legacy path). Return {kind, count, last_id, failures, mode} or None."""
    if not owner or not label:
        return None
    now = store.clock() if now is None else now
    window = window_s() if window is None else window
    needed = failures_needed()
    failures = _failures_after_done(store, owner, label, now=now, window=window)
    if len(failures) < needed:
        return None
    tip = failures[-needed:]
    kinds = [_kind(j) for j in tip]
    if not kinds[0] or any(k != kinds[0] for k in kinds):
        return None
    return {
        "kind": kinds[0],
        "count": len(tip),
        "last_id": tip[-1]["id"],
        "failures": [j["id"] for j in tip],
        "window_s": window,
        "needed": needed,
        "mode": "same_family",
    }


def any_streak(store, owner: str | None, label: str | None, *, now: float | None = None,
               window: float | None = None) -> dict | None:
    """Any-fail streak: N failures of any triage kind after the last done."""
    if not owner or not label:
        return None
    now = store.clock() if now is None else now
    window = window_s() if window is None else window
    needed = any_failures_needed()
    failures = _failures_after_done(store, owner, label, now=now, window=window)
    if len(failures) < needed:
        return None
    tip = failures[-needed:]
    return {
        "kind": "any",
        "count": len(tip),
        "last_id": tip[-1]["id"],
        "failures": [j["id"] for j in tip],
        "window_s": window,
        "needed": needed,
        "mode": "any_fail",
        "kinds": [_kind(j) for j in tip],
    }


def streak_hit(store, owner: str | None, label: str | None, *, now: float | None = None,
               window: float | None = None) -> dict | None:
    """Prefer same-family trip; fall back to any-fail."""
    hit = streak(store, owner, label, now=now, window=window)
    if hit is not None:
        return hit
    return any_streak(store, owner, label, now=now, window=window)


def check(store, owner: str | None, label: str | None, *, override: bool = False,
          now: float | None = None) -> dict | None:
    """Return a refusal payload when the breaker is tripped, else None. Override skips the check."""
    if override:
        return None
    hit = streak_hit(store, owner, label, now=now)
    if hit is None:
        return None
    if hit.get("mode") == "any_fail":
        error = (
            f"label breaker: '{label}' failed {hit['count']}× (mixed triage) "
            f"in the last {int(hit['window_s']) // 60}m (last #{hit['last_id']}). "
            f"Fix the root cause, then retry, or pass --override-breaker once."
        )
    else:
        error = (
            f"label breaker: '{label}' failed {hit['count']}× as {hit['kind']} "
            f"in the last {int(hit['window_s']) // 60}m (last #{hit['last_id']}). "
            f"Fix the root cause, then retry, or pass --override-breaker once."
        )
    return {"error": error, "breaker": hit}


def inflight(store, owner: str | None, label: str | None) -> dict | None:
    """Return the queued/running job with the same owner+label, if any."""
    if not owner or not label:
        return None
    for job in list(store.running()) + list(store.queued()):
        if job.get("owner") == owner and job.get("label") == label:
            return job
    return None


def check_inflight(store, owner: str | None, label: str | None, *, override: bool = False,
                   idem_key: str | None = None, kind: str | None = None,
                   session: dict | None = None, retry_of: int | None = None) -> dict | None:
    """Refuse a second concurrent submit of the same owner+label (unless override or idem replay).

    Light jobs and held/workflow sessions are exempt — agents often submit many short helpers
    with a shared label. GPU/bench thrash is what burns the exclusive lane.
    An idem_key only exempts when the inflight job is the same-key replay target — not any
    submit that happens to carry an idempotency key.
    """
    if override or retry_of or session:
        return None
    if (kind or "gpu") not in ("gpu", "bench"):
        return None
    other = inflight(store, owner, label)
    if other is None:
        return None
    if idem_key and other.get("idem_key") == idem_key:
        return None  # submit_checked will return the prior job
    return {
        "error": (
            f"label inflight: '{label}' already {other.get('state')} as #{other['id']}. "
            f"Wait for it, cancel it, or pass --override-breaker once."
        ),
        "inflight": {"id": other["id"], "state": other.get("state"), "label": label},
    }


def check_stack_broken(store, stack: dict | None) -> dict | None:
    """Refuse submit when the job's compose project is sticky-broken."""
    if not isinstance(stack, dict):
        return None
    project = stack.get("project")
    if not project:
        return None
    broken_by = stack_broken_by(store, project)
    if broken_by is None:
        return None
    return {
        "error": (
            f"stack broken: project '{project}' is blocked by job #{broken_by}. "
            f"Run `dgxq stacks unblock {project}` (after fix) or "
            f"`dgxq stacks recreate {project} --file COMPOSE`, then retry."
        ),
        "stack_broken": {"project": project, "job_id": broken_by},
    }


def refuse_submit(store, body: dict, *, override: bool = False,
                  enforce_inflight: bool = False) -> tuple[dict | None, int]:
    """Single gate for label breaker, inflight, and sticky stack before enqueue.

    Returns (payload, http_status) when refused, else (None, 0).
    `enforce_inflight` ignores idem/retry/session exemptions (bulk retry must not skip them).
    """
    owner = body.get("owner")
    label = body.get("label")
    refusal = check(store, owner, label, override=override)
    if refusal:
        return refusal, 409
    if enforce_inflight:
        inflight_hit = check_inflight(
            store, owner, label, override=override, kind=body.get("kind"))
    else:
        inflight_hit = check_inflight(
            store, owner, label, override=override,
            idem_key=body.get("idem_key"), kind=body.get("kind"),
            session=body.get("session"), retry_of=body.get("retry_of"))
    if inflight_hit:
        return inflight_hit, 409
    stack_hit = check_stack_broken(store, body.get("stack"))
    if stack_hit:
        return stack_hit, 422
    return None, 0


def stack_broken_key(project: str) -> str:
    return f"stack_broken:{project}"


def stack_broken_ttl_s() -> float:
    return max(60.0, common.env_float("DGXQ_STACK_BROKEN_TTL_S", 3600.0))


def mark_stack_broken(store, project: str, job_id: int) -> None:
    import json
    import time
    store.kv_set(stack_broken_key(project), json.dumps({"job_id": int(job_id), "ts": time.time()}))


def clear_stack_broken(store, project: str) -> None:
    store.kv_del(stack_broken_key(project))


def _parse_broken(raw) -> tuple[int | None, float | None]:
    """Return (job_id, ts). Accepts legacy bare id strings and JSON {job_id, ts}."""
    if raw is None:
        return None, None
    try:
        import json
        data = json.loads(raw)
        if isinstance(data, dict) and "job_id" in data:
            return int(data["job_id"]), float(data.get("ts") or 0)
        if isinstance(data, (int, float)):
            return int(data), None
    except (TypeError, ValueError):
        pass
    try:
        return int(raw), None
    except (TypeError, ValueError):
        return None, None


def stack_broken_by(store, project: str, *, now: float | None = None) -> int | None:
    """Job id that marked the project broken, or None if absent/expired."""
    import time
    raw = store.kv_get(stack_broken_key(project))
    job_id, ts = _parse_broken(raw)
    if job_id is None:
        return None
    now = time.time() if now is None else now
    if ts is not None and now - ts > stack_broken_ttl_s():
        clear_stack_broken(store, project)
        return None
    # Legacy bare ids: treat as fresh enough to keep, but expire after TTL from "now" on first read
    # by rewriting with ts so they do not stick forever (#1047).
    if ts is None:
        mark_stack_broken(store, project, job_id)
    return job_id


def list_stack_broken(store, *, now: float | None = None) -> list[dict]:
    """Broken compose projects still blocking admits: [{project, job_id, age_s}, ...]."""
    import time
    now = time.time() if now is None else now
    out = []
    for key, raw in (store.kv_prefix("stack_broken:") or {}).items():
        project = key.split(":", 1)[-1]
        job_id = stack_broken_by(store, project, now=now)
        if job_id is None:
            continue
        _, ts = _parse_broken(store.kv_get(stack_broken_key(project)))
        age = (now - ts) if ts else None
        out.append({"project": project, "job_id": job_id, "age_s": round(age, 1) if age is not None else None})
    return sorted(out, key=lambda r: r["project"])


def cancel_queued_for_stack(store, project: str, failed_job_id: int) -> list[int]:
    """Cancel every queued job that needs the same compose project. Returns cancelled ids."""
    reason = f"stack_cascade: {project} failed on job {failed_job_id}"
    cancelled = []
    for job in store.queued():
        stack = job.get("stack") or {}
        if not isinstance(stack, dict) or stack.get("project") != project:
            continue
        if job["id"] == failed_job_id:
            continue
        state = store.request_cancel(job["id"], force=True, reason=reason)
        if state == "cancelled":
            cancelled.append(job["id"])
    if cancelled:
        store.add_event(
            "warn", "stack_cascade",
            f"stack {project} failed on job {failed_job_id}; cancelled {len(cancelled)} queued job(s)",
            {"project": project, "job": failed_job_id, "cancelled": cancelled},
        )
    return cancelled
