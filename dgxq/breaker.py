"""Same-label circuit breaker: stop blind overnight resubmits of the same failing job.

Two trips refuse new submits of that owner+label unless `--override-breaker` is set
(or a more recent successful `done` for the label clears the streak):

1. Same-family streak: N failures sharing a coarse triage family (default 3 / 2h).
2. Any-fail streak: M failures of any triage kind (default 4 / 2h) — stops mixed-triage thrash.

Cancelled / dependency / stack_cascade victims do not count. Inflight and sticky
stack_broken checks live here too so submit can refuse before enqueue.
"""

from __future__ import annotations

import hashlib
import re

from . import common, triage

DEFAULT_FAILURES = 3
DEFAULT_ANY_FAILURES = 4
DEFAULT_WINDOW_S = 2 * 3600.0
DEFAULT_FINGERPRINT_N = 2
NONTRIVIAL_DONE_S = 30.0

# Strip agent rename-dodges: foo-v2, foo_r3, foo-retry2, foo-attempt1.
# Require the v/r/try/retry/attempt token — do not peel bare trailing digits (q0 ≠ q1).
_LABEL_SUFFIX_RE = re.compile(r"[-_.](?:v|r|try|retry|attempt)\d+$", re.I)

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
    "stack_mount_missing": "stack",
    "stack_cold_start_mem": "stack",
    "nvml_container": "stack",
    "crash_loop": "stack",
    "ingest_failed": "ingest",
    "schema_mapper": "ingest",
}

# Admission refusals (submit-time memory/disk) must not burn breaker budget.
# Runtime watchdogs (memory_watchdog / disk_watchdog mid-job) still count — those are real thrash.
_ADMISSION_KINDS = frozenset({
    "refused_memory", "refused_disk", "stack_cold_start_mem",
})


def normalize_label(label: str | None) -> str | None:
    """Strip trailing -vN / -rN / -retryN so rename-dodges share a breaker key."""
    if not label:
        return label
    base = label
    # Peel repeatedly: foo-v2-r3 → foo
    for _ in range(4):
        nxt = _LABEL_SUFFIX_RE.sub("", base)
        if nxt == base or not nxt:
            break
        base = nxt
    return base or label


def fingerprint_of(job: dict) -> str:
    """Stable fingerprint of what failed: stack project or argv hash + reason family."""
    stack = job.get("stack") if isinstance(job.get("stack"), dict) else {}
    project = (stack or {}).get("project") or ""
    argv = job.get("argv") or []
    argv_key = hashlib.sha256(("\0".join(str(a) for a in argv)).encode()).hexdigest()[:12]
    fam = _kind(job) or "unknown"
    return f"{project}|{argv_key}|{fam}"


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
        fam = family(str(kind))
        # Admission refusals are not app thrash — exclude from breaker.
        if str(kind) in _ADMISSION_KINDS or fam in _ADMISSION_KINDS:
            return None
        return fam
    if job.get("tag"):
        return family(f"tag:{job['tag']}") or f"tag:{job['tag']}"
    if job.get("reason"):
        reason = str(job["reason"])
        if reason.startswith(("memory admission", "disk admission", "memory watchdog", "disk watchdog")):
            return None
        # First word-ish class from the reason, stable enough for a streak.
        head = reason.strip().split(":", 1)[0].strip().lower()
        raw = f"reason:{head[:40]}" if head else "unknown"
        return family(raw) or raw
    return "unknown"


def _labels_match(a: str | None, b: str | None) -> bool:
    if not a or not b:
        return False
    return a == b or normalize_label(a) == normalize_label(b)


def recent_failures(store, owner: str | None, label: str | None, *, now: float | None = None,
                    window: float | None = None) -> list[dict]:
    """Finished failed/lost jobs for owner+normalized-label inside the window, oldest first."""
    if not owner or not label:
        return []
    now = store.clock() if now is None else now
    window = window_s() if window is None else window
    since = now - window
    out = []
    for job in store.ended_since(since):
        if job.get("owner") != owner or not _labels_match(job.get("label"), label):
            continue
        if job.get("state") not in ("failed", "lost"):
            continue
        if _kind(job) is None:
            continue
        out.append(job)
    return out


def _last_done_at(store, owner: str, label: str, *, since: float) -> float | None:
    """Last nontrivial done for this owner+label family. Echo/no-gpu under 30s does not clear."""
    last_done_at = None
    for job in store.ended_since(since):
        if job.get("owner") != owner or not _labels_match(job.get("label"), label):
            continue
        if job.get("state") != "done":
            continue
        if (job.get("kind") or "gpu") == "light":
            continue
        run_s = ((job.get("metrics") or {}).get("phases") or {}).get("run_s")
        if run_s is not None and float(run_s) < NONTRIVIAL_DONE_S:
            continue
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


_STACK_FINGERPRINT_KINDS = frozenset({
    "stack",
    "stack_env_missing",
    "stack_partial",
    "stack_images_missing",
    "stack_mount_missing",
    "stack_cold_start_mem",
    "crash_loop",
    "schema_mapper",
    "nvml_container",
})


def _argv_hash(argv) -> str:
    return hashlib.sha256(("\0".join(str(a) for a in (argv or []))).encode()).hexdigest()[:12]


def _is_nontrivial_done(job: dict) -> bool:
    if job.get("state") != "done":
        return False
    if (job.get("kind") or "gpu") == "light":
        return False
    run_s = ((job.get("metrics") or {}).get("phases") or {}).get("run_s")
    if run_s is not None and float(run_s) < NONTRIVIAL_DONE_S:
        return False
    return True


def fingerprint_streak(store, owner: str | None, body: dict | None = None, *,
                       now: float | None = None, window: float | None = None) -> dict | None:
    """Refuse when the same failure fingerprint hit N times in the window (rename-proof).

    Ignores `lost` (host reset / infrastructure) jobs, resets after a matching `done` job,
    and scopes compose-project matches to stack/environment failure families so unrelated
    commands on the same project (e.g. restore/hold after pytest exit 1) are not blocked.
    """
    if not owner or not body:
        return None
    needed = max(1, common.env_int("DGXQ_LABEL_BREAKER_FINGERPRINT_N", DEFAULT_FINGERPRINT_N))
    now = store.clock() if now is None else now
    window = window_s() if window is None else window
    probe = {"argv": body.get("argv") or [], "stack": body.get("stack") or {},
             "reason": body.get("reason") or "probe", "state": "failed"}
    # Fingerprint without a real failure reason uses stack+argv only (family unknown → use stack/prep probe).
    target_fp_base = fingerprint_of({**probe, "reason": "stack: probe"})
    project = ((body.get("stack") or {}) if isinstance(body.get("stack"), dict) else {}).get("project") or ""
    argv_key = _argv_hash(body.get("argv"))
    since = now - window
    ended = list(store.ended_since(since))
    last_done_argv = None
    last_done_proj = None
    for job in ended:
        if job.get("owner") != owner or job.get("state") != "done":
            continue
        ended_at = job.get("ended_at") or 0
        jstack = (job.get("stack") or {}) if isinstance(job.get("stack"), dict) else {}
        jproj = jstack.get("project") or ""
        if _argv_hash(job.get("argv")) == argv_key:
            if last_done_argv is None or ended_at > last_done_argv:
                last_done_argv = ended_at
        if project and jproj == project and _is_nontrivial_done(job):
            if last_done_proj is None or ended_at > last_done_proj:
                last_done_proj = ended_at
    hits = []
    for job in ended:
        if job.get("owner") != owner or job.get("state") != "failed":
            continue
        kind = _kind(job)
        if kind is None:
            continue
        ended_at = job.get("ended_at") or 0
        jstack = (job.get("stack") or {}) if isinstance(job.get("stack"), dict) else {}
        jproj = jstack.get("project") or ""
        jargv = _argv_hash(job.get("argv"))
        if jargv == argv_key:
            if last_done_argv is not None and ended_at <= last_done_argv:
                continue
            hits.append(job)
        elif project and jproj == project and kind in _STACK_FINGERPRINT_KINDS:
            if last_done_proj is not None and ended_at <= last_done_proj:
                continue
            hits.append(job)
    if len(hits) < needed:
        return None
    tip = hits[-needed:]
    return {
        "kind": "fingerprint",
        "count": len(tip),
        "last_id": tip[-1]["id"],
        "failures": [j["id"] for j in tip],
        "window_s": window,
        "needed": needed,
        "mode": "fingerprint",
        "fingerprint": target_fp_base,
    }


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
               window: float | None = None, body: dict | None = None) -> dict | None:
    """Prefer same-family trip; fall back to any-fail; then fingerprint (rename-proof)."""
    hit = streak(store, owner, label, now=now, window=window)
    if hit is not None:
        return hit
    hit = any_streak(store, owner, label, now=now, window=window)
    if hit is not None:
        return hit
    return fingerprint_streak(store, owner, body, now=now, window=window)


def check(store, owner: str | None, label: str | None, *, override: bool = False,
          now: float | None = None, body: dict | None = None) -> dict | None:
    """Return a refusal payload when the breaker is tripped, else None. Override skips the check."""
    if override:
        return None
    hit = streak_hit(store, owner, label, now=now, body=body)
    if hit is None:
        return None
    if hit.get("mode") == "any_fail":
        error = (
            f"label breaker: '{label}' failed {hit['count']}× (mixed triage) "
            f"in the last {int(hit['window_s']) // 60}m (last #{hit['last_id']}). "
            f"Fix the root cause, then retry, or pass --override-breaker once."
        )
    elif hit.get("mode") == "fingerprint":
        error = (
            f"label breaker: same failure fingerprint hit {hit['count']}× "
            f"in the last {int(hit['window_s']) // 60}m (last #{hit['last_id']}; renaming the label "
            f"does not dodge this). Fix the root cause, then retry, or pass --override-breaker once."
        )
    else:
        error = (
            f"label breaker: '{label}' (and renames like -v2/-r2) failed {hit['count']}× as {hit['kind']} "
            f"in the last {int(hit['window_s']) // 60}m (last #{hit['last_id']}). "
            f"Fix the root cause, then retry, or pass --override-breaker once."
        )
    return {"error": error, "breaker": hit}


def inflight(store, owner: str | None, label: str | None) -> dict | None:
    """Return the queued/running job with the same owner+normalized-label, if any."""
    if not owner or not label:
        return None
    for job in list(store.running()) + list(store.queued()):
        if job.get("owner") == owner and _labels_match(job.get("label"), label):
            return job
    return None


LIGHT_LONG_INFLIGHT_S = 600.0


def _norm_argv(argv) -> tuple[str, ...] | None:
    if not isinstance(argv, (list, tuple)) or not argv:
        return None
    parts = tuple(str(a).strip() for a in argv if str(a).strip())
    return parts or None


def check_inflight(store, owner: str | None, label: str | None, *, override: bool = False,
                   idem_key: str | None = None, kind: str | None = None,
                   session: dict | None = None, retry_of: int | None = None,
                   argv=None, timeout: float | None = None) -> dict | None:
    """Refuse a second concurrent submit of the same owner+label (unless override or idem replay).

    Held/workflow sessions are exempt. Short `light` helpers with distinct commands are allowed
    to share a label, but a duplicate `light` job with the exact same normalized `argv` (or a
    long timeout >= LIGHT_LONG_INFLIGHT_S, e.g. concurrent multi-hour downloads corrupting the
    same file like #1960/#1966) is refused.
    An idem_key only exempts when the inflight job is the same-key replay target — not any
    submit that happens to carry an idempotency key.
    """
    if override or retry_of or session:
        return None
    eff_kind = kind or "gpu"
    if eff_kind not in ("gpu", "bench", "light"):
        return None
    other = inflight(store, owner, label)
    if other is None:
        return None
    if idem_key and other.get("idem_key") == idem_key:
        return None  # submit_checked will return the prior job
    if eff_kind == "light":
        long_threshold = common.env_float("DGXQ_LIGHT_INFLIGHT_TIMEOUT_S", LIGHT_LONG_INFLIGHT_S)
        is_long = timeout is not None and long_threshold > 0 and float(timeout) >= long_threshold
        my_argv = _norm_argv(argv)
        if not is_long and my_argv is None:
            return None
        for cand in list(store.running()) + list(store.queued()):
            if cand.get("owner") != owner or not _labels_match(cand.get("label"), label):
                continue
            if idem_key and cand.get("idem_key") == idem_key:
                return None
            same_argv = my_argv is not None and my_argv == _norm_argv(cand.get("argv"))
            if is_long or same_argv:
                why_kind = "same command" if same_argv else f"timeout >= {int(long_threshold)}s"
                return {
                    "error": (
                        f"label inflight (light, {why_kind}): '{label}' already {cand.get('state')} as #{cand['id']}. "
                        f"Wait for it, cancel it, or pass --override-breaker once."
                    ),
                    "inflight": {"id": cand["id"], "state": cand.get("state"), "label": label, "light": True},
                }
        return None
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
    refusal = check(store, owner, label, override=override, body=body)
    if refusal:
        return refusal, 409
    if enforce_inflight:
        inflight_hit = check_inflight(
            store, owner, label, override=override, kind=body.get("kind"),
            argv=body.get("argv"), timeout=body.get("timeout"))
    else:
        inflight_hit = check_inflight(
            store, owner, label, override=override,
            idem_key=body.get("idem_key"), kind=body.get("kind"),
            session=body.get("session"), retry_of=body.get("retry_of"),
            argv=body.get("argv"), timeout=body.get("timeout"))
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
    store.kv_set(stack_broken_key(project), json.dumps({"job_id": int(job_id), "ts": store.clock()}))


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
    raw = store.kv_get(stack_broken_key(project))
    job_id, ts = _parse_broken(raw)
    if job_id is None:
        return None
    now = store.clock() if now is None else now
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
    now = store.clock() if now is None else now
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


def cancel_queued_for_stack(store, project: str, failed_job_id: int,
                            *, same_owner_only: bool = False, owner: str | None = None) -> list[int]:
    """Cancel queued jobs that need the same compose project. Returns cancelled ids.

    When same_owner_only (config-class failures: missing mmproj/mount), only cancel that
    owner's queued jobs so other owners are not wiped by a host-contract miss.
    """
    reason = f"stack_cascade: {project} failed on job {failed_job_id}"
    cancelled = []
    for job in store.queued():
        stack = job.get("stack") or {}
        if not isinstance(stack, dict) or stack.get("project") != project:
            continue
        if job["id"] == failed_job_id:
            continue
        if same_owner_only and owner is not None and job.get("owner") != owner:
            continue
        state = store.request_cancel(job["id"], force=True, reason=reason)
        if state == "cancelled":
            cancelled.append(job["id"])
    if cancelled:
        store.add_event(
            "warn", "stack_cascade",
            f"stack {project} failed on job {failed_job_id}; cancelled {len(cancelled)} queued job(s)",
            {"project": project, "job": failed_job_id, "cancelled": cancelled,
             "same_owner_only": same_owner_only},
        )
    return cancelled
