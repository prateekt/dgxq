"""Things worth telling a person: a hold about to lapse, a queue that is not moving, and the digest of what happened
while they were away. The webhook (webhook.py) delivers events; this module decides which events exist."""

from __future__ import annotations

import time

from . import common, triage
from .store import TERMINAL, run_seconds

# Events that describe routine traffic, not something to look at. The digest counts them; `dgxq events` hides them
# unless asked.
ROUTINE_KINDS = ("job_finished", "queue_empty")

_env_float = common.env_float


def hold_warn_s() -> float:
    return _env_float("DGXQ_HOLD_WARN_S", 600)


def stuck_after_s() -> float:
    return _env_float("DGXQ_STUCK_S", 300)


def tick(store, quarantined: bool = False) -> list[str]:
    """Raise the events that depend on the passage of time. Each fires once per cause. Returns the kinds raised."""
    raised = []
    now = store.clock()

    held = store.hold(now)
    if held and held["until"] - now <= hold_warn_s() and store.kv_get("hold_warned") != str(held["until"]):
        store.kv_set("hold_warned", held["until"])
        left = max(0, int(held["until"] - now))
        store.add_event("warn", "hold_expiring",
                        f"hold ends in {left // 60}m{left % 60:02d}s: {held['reason']}",
                        {"until": held["until"], "reason": held["reason"], "by": held.get("by")})
        raised.append("hold_expiring")

    stuck = stuck_job(store, now, quarantined)
    if stuck is not None and store.kv_get("stuck_warned") != str(stuck["id"]):
        store.kv_set("stuck_warned", stuck["id"])
        waited = int(now - stuck["queued_at"])
        store.add_event("alert", "lane_stuck",
                        f"job #{stuck['id']} {stuck.get('label') or ''} has waited {waited}s with nothing running "
                        "and no hold or pause in the way",
                        {"job": stuck["id"], "waited_s": waited, "kind": stuck.get("kind")})
        raised.append("lane_stuck")
    return raised


def stuck_job(store, now: float, quarantined: bool = False):
    """The oldest queued job that should have started by now but has not, or None.

    Only a box with nothing running, an open queue, no hold, no active reservation and no quarantine can be stuck:
    anything else is a good reason to wait. A job behind an unfinished --after dependency is waiting for that
    dependency, not stuck."""
    from . import reservations
    if quarantined or store.running() or store.hold(now) or store.control_state() != "open":
        return None
    active_res = reservations.active(store, now)
    queued = store.queued()
    if not queued:
        return None
    limit = stuck_after_s()
    all_deps = sorted({dep for j in queued for dep in (*(j.get("after_ids") or []), *(j.get("after_any_ids") or []))})
    dep_states = store.job_states(all_deps) if all_deps else {}
    for job in queued:
        if active_res and job.get("kind") != "light" and job.get("owner") != active_res.get("owner"):
            continue
        if job.get("after_ids") and not all(dep_states.get(dep) == "done" for dep in job["after_ids"]):
            continue
        if job.get("after_any_ids") and not all(
                dep_states.get(dep) in (None, "done", "failed", "cancelled", "lost") for dep in job["after_any_ids"]):
            continue
        if now - job["queued_at"] > limit:
            return job
    return None


# -- the digest ---------------------------------------------------------

def _last_line(text) -> str:
    for line in reversed((text or "").strip().splitlines()):
        if line.strip():
            return line.strip()[:200]
    return ""


def digest(store, since_ts: float, owner: str | None = None) -> dict:
    """What happened since since_ts, for a person coming back: outcomes, failures, benches, energy, and what needs
    attention. Pass owner to see only that owner's jobs; alerts are about the box and are always included."""
    now = store.clock()
    jobs = [j for j in store.ended_since(since_ts) if owner is None or j["owner"] == owner]
    by_state = {s: 0 for s in TERMINAL}
    by_owner: dict = {}
    failures, never_ran_benches, ran_invalid_benches = [], [], []
    benches = {"total": 0, "valid": 0, "never_ran": 0, "ran_invalid": 0}
    energy_wh, energy_jobs, run_total, max_wait = 0.0, 0, 0.0, 0.0
    for job in jobs:
        state = job["state"]
        by_state[state] = by_state.get(state, 0) + 1
        run_s = run_seconds(job) or 0.0
        run_total += run_s
        row = by_owner.setdefault(job["owner"] or "-", {"jobs": 0, "run_s": 0.0, **{s: 0 for s in TERMINAL}})
        row["jobs"] += 1
        row["run_s"] = round(row["run_s"] + run_s, 1)
        row[state] = row.get(state, 0) + 1
        if job.get("started_at") and job.get("queued_at"):
            max_wait = max(max_wait, job["started_at"] - job["queued_at"])
        if state in ("failed", "lost"):
            primary = triage.primary(job) or {}
            failures.append({"id": job["id"], "label": job.get("label"), "owner": job["owner"], "state": state,
                             "exit_code": job.get("exit_code"), "reason": job.get("reason"),
                             "last_line": _last_line(job.get("reason_tail")),
                             "why": primary.get("summary"),
                             "triage_kind": primary.get("kind")})
        metrics = job.get("metrics") or {}
        bench = metrics.get("bench")
        if bench:
            benches["total"] += 1
            if bench.get("valid"):
                benches["valid"] += 1
            else:
                reasons = [str(r)[:160] for r in (bench.get("invalid_reasons") or [])][:3]
                item = {"id": job["id"], "label": job.get("label"), "reasons": reasons, "state": state}
                # Never-ran: died before a measured run. A long failed/lost job with power samples
                # (e.g. #1077 36h then driver_rc=1) is ran_invalid, not never_ran.
                samples = ((bench.get("run") or {}).get("samples") if isinstance(bench.get("run"), dict) else None)
                power = metrics.get("power") or {}
                no_samples = not samples or "no run samples" in (bench.get("invalid_reasons") or [])
                ran_then_failed = (
                    (isinstance(samples, (int, float)) and samples > 0)
                    or (power.get("avg_power_w") is not None and run_s and run_s >= 60)
                    or (run_s and run_s >= 300)
                )
                if ran_then_failed:
                    benches["ran_invalid"] += 1
                    ran_invalid_benches.append(item)
                elif no_samples or state != "done":
                    benches["never_ran"] += 1
                    never_ran_benches.append(item)
                else:
                    benches["ran_invalid"] += 1
                    ran_invalid_benches.append(item)
        power = metrics.get("power") or {}
        if power.get("avg_power_w") is not None and run_s:
            energy_wh += power["avg_power_w"] * run_s / 3600
            energy_jobs += 1

    attention: dict = {}
    activity: dict = {}
    holds = []
    for event in reversed(store.events(since=since_ts, limit=5000)):  # oldest first, so "last" is the latest
        kind = event["kind"]
        if kind in ROUTINE_KINDS:
            continue
        if kind == "hold":
            holds.append({"ts": event["ts"], "message": event["message"]})
        if event["severity"] in ("warn", "alert"):
            row = attention.setdefault(kind, {"kind": kind, "severity": event["severity"], "count": 0})
            row["count"] += 1
            row["last_message"] = event["message"][:240]
            row["last_ts"] = event["ts"]
            if event["severity"] == "alert":
                row["severity"] = "alert"
        else:
            activity[kind] = activity.get(kind, 0) + 1

    triage_kinds: dict[str, int] = {}
    for row in failures:
        kind = row.get("triage_kind") or "unknown"
        triage_kinds[kind] = triage_kinds.get(kind, 0) + 1
    # Also roll up setup-ish event kinds that often explain overnight cascades / refuse storms.
    for kind in ("stack_failed", "workspace_failed", "dependency_blocked", "stack_cascade",
                 "label_breaker", "stack_broken_refuse", "label_inflight", "stack_dirty",
                 "stack_nvml", "override_breaker"):
        if kind in attention:
            triage_kinds[f"event:{kind}"] = attention[kind]["count"]

    # Repeat-label thrash: ≥3 fails of the same label in the window, even with mixed triage.
    # One attention row per label (not a single summed blob) so agents see each offender.
    from collections import Counter
    label_fails = Counter(
        (j.get("label") or "?") for j in jobs
        if j.get("state") in ("failed", "lost") and j.get("label")
    )
    repeat_labels = [(lab, c) for lab, c in label_fails.most_common() if c >= 3]
    for lab, c in repeat_labels[:10]:
        last = next(
            (j for j in reversed(jobs)
             if j.get("label") == lab and j.get("state") in ("failed", "lost")),
            None,
        )
        key = f"repeat_label:{lab}"
        attention[key] = {
            "kind": "repeat_label",
            "label": lab,
            "severity": "warn",
            "count": c,
            "last_message": (
                f"repeat failures: '{lab}' ×{c}"
                + (f" (last #{last['id']})" if last else "")
            ),
            "last_ts": (last.get("ended_at") or now) if last else now,
        }

    # Quieter cascade noise: one hint instead of treating each dependency_blocked as a separate story.
    hints = []
    dep = attention.get("dependency_blocked")
    if dep and dep["count"] >= 3:
        hints.append(
            f"{dep['count']} dependency_blocked cancels — use --after-any (hard --after needs --strict-after)"
        )
    if by_state.get("failed", 0) >= 3:
        hints.append("fix the root cause, then `dgxq retry --mine --failed --match LABEL` (not blind resubmit)")
    if attention.get("label_breaker"):
        hints.append("label breaker tripped — fix the cause or pass --override-breaker once")
    if any(k.startswith("repeat_label") for k in attention):
        hints.append(
            "repeat_label thrash — fix cause / unblock stack before resubmitting; renaming the label dodges nothing useful"
        )
    refuse_n = sum(attention[k]["count"] for k in ("stack_broken_refuse", "label_inflight", "label_breaker")
                   if k in attention)
    if refuse_n >= 3:
        hints.append(f"{refuse_n} submit refuses in window — stop thrashing; unblock/recreate or fix the root cause")
    if attention.get("override_breaker"):
        hints.append("override_breaker was used — audit why the breaker fired before repeating the override")
    if attention.get("unclean_boot") or attention.get("unclean_boot_summary") or attention.get("boot_quarantine"):
        hints.append(
            "unclean boot — check `unclean_boot_summary` for recovered vs lost ids; "
            "pull artifacts if pinned before forget"
        )
    if attention.get("job_lost"):
        hints.append("job_lost on daemon restart — resumable jobs requeue; others need pull-if-pinned then retry")

    attention_rows = sorted(attention.values(), key=lambda r: (r["severity"] != "alert", -r["last_ts"]))
    return {
        "since": since_ts, "until": now, "window_s": round(now - since_ts, 1), "owner": owner,
        "totals": {"jobs": len(jobs), **by_state, "run_s": round(run_total, 1), "max_queue_wait_s": round(max_wait, 1)},
        "by_owner": by_owner,
        "failures": failures[-20:],
        "triage_kinds": dict(sorted(triage_kinds.items(), key=lambda kv: (-kv[1], kv[0]))),
        "benches": {
            **benches,
            "invalid": (ran_invalid_benches + never_ran_benches)[-10:],
            "never_ran_list": never_ran_benches[-10:],
            "ran_invalid_list": ran_invalid_benches[-10:],
        },
        "energy": {"measured_wh": round(energy_wh, 2), "jobs": energy_jobs},
        "attention": attention_rows,
        "hints": hints,
        "activity": activity,
        "holds": holds[-10:],
        "now": {"running": [j["id"] for j in store.running()], "queued": len(store.queued()), "hold": store.hold(now)},
    }


def seen_key(who: str) -> str:
    return f"digest_seen:{who}"


def parse_since(text: str, now: float | None = None) -> float:
    """Seconds back from now for '90s', '30m', '8h', '2d', '1w', or a bare number of seconds."""
    seconds = common.parse_duration(text, default_unit="s", allow_zero=False)
    return (time.time() if now is None else now) - seconds
