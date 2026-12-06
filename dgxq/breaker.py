"""Same-label circuit breaker: stop blind overnight resubmits of the same failing job.

After N finished failures in a window with the same owner + label + primary triage kind,
new submits of that label for that owner are refused unless `--override-breaker` is set
(or a more recent successful `done` for the label clears the streak).
"""

from __future__ import annotations

from . import common, triage

DEFAULT_FAILURES = 3
DEFAULT_WINDOW_S = 2 * 3600.0


def failures_needed() -> int:
    return max(1, common.env_int("DGXQ_LABEL_BREAKER_N", DEFAULT_FAILURES))


def window_s() -> float:
    return max(60.0, common.env_float("DGXQ_LABEL_BREAKER_WINDOW_S", DEFAULT_WINDOW_S))


def _kind(job: dict) -> str | None:
    """Primary triage kind, or a coarse fallback. Cancelled / dependency victims do not count."""
    if job.get("state") == "cancelled":
        return None
    if (job.get("reason") or "").startswith("stack_cascade:"):
        return None
    primary = triage.primary(job) or {}
    kind = primary.get("kind")
    if kind:
        return str(kind)
    if job.get("tag"):
        return f"tag:{job['tag']}"
    if job.get("reason"):
        # First word-ish class from the reason, stable enough for a streak.
        head = str(job["reason"]).strip().split(":", 1)[0].strip().lower()
        return f"reason:{head[:40]}" if head else "unknown"
    return "unknown"


def recent_failures(store, owner: str | None, label: str | None, *, now: float | None = None,
                    window: float | None = None) -> list[dict]:
    """Finished failed/lost jobs for owner+label inside the window, oldest first, with matching kind streak tip."""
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


def streak(store, owner: str | None, label: str | None, *, now: float | None = None,
           window: float | None = None) -> dict | None:
    """If the breaker would trip, return {kind, count, last_id, failures}; else None.

    A more recent successful `done` for the same owner+label clears older failures.
    """
    if not owner or not label:
        return None
    now = store.clock() if now is None else now
    window = window_s() if window is None else window
    since = now - window
    needed = failures_needed()

    last_done_at = None
    for job in store.ended_since(since):
        if job.get("owner") != owner or job.get("label") != label:
            continue
        if job.get("state") == "done":
            ended = job.get("ended_at") or 0
            if last_done_at is None or ended > last_done_at:
                last_done_at = ended

    failures = []
    for job in recent_failures(store, owner, label, now=now, window=window):
        ended = job.get("ended_at") or 0
        if last_done_at is not None and ended <= last_done_at:
            continue
        failures.append(job)
    if len(failures) < needed:
        return None
    # Require the last N failures to share a triage kind (same root cause streak).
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
    }


def check(store, owner: str | None, label: str | None, *, override: bool = False,
          now: float | None = None) -> dict | None:
    """Return a refusal payload when the breaker is tripped, else None. Override skips the check."""
    if override:
        return None
    hit = streak(store, owner, label, now=now)
    if hit is None:
        return None
    return {
        "error": (
            f"label breaker: '{label}' failed {hit['count']}× as {hit['kind']} "
            f"in the last {int(hit['window_s']) // 60}m (last #{hit['last_id']}). "
            f"Fix the root cause, then retry, or pass --override-breaker once."
        ),
        "breaker": hit,
    }


def stack_broken_key(project: str) -> str:
    return f"stack_broken:{project}"


def mark_stack_broken(store, project: str, job_id: int) -> None:
    store.kv_set(stack_broken_key(project), str(job_id))


def clear_stack_broken(store, project: str) -> None:
    store.kv_del(stack_broken_key(project))


def stack_broken_by(store, project: str) -> int | None:
    raw = store.kv_get(stack_broken_key(project))
    if raw is None:
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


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
