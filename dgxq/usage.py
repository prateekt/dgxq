"""The usage and energy ledger: who used the GPU for how long, and what it drew.

GPU hours count the lanes that hold the GPU (gpu and bench); light jobs are counted apart. Energy is known only for
jobs that were sampled (--timed and --bench), so every figure says how much of the time it covers, and a job with no
power data adds nothing rather than a guess. "Net" energy takes away what the box draws idle over the same time, from
the unloaded baseline of the benchmarks in the last 30 days (or DGXQ_IDLE_W), so it is the energy the work added.
"""

from __future__ import annotations

import os
import statistics

from . import report

GROUPS = ("project", "owner", "label", "kind", "model")
GPU_KINDS = ("gpu", "bench")
IDLE_LOOKBACK_S = 30 * 86400


def idle_watts(store, now: float) -> tuple[float | None, str | None]:
    """(watts, where it came from). None when nothing measured the idle box."""
    forced = os.environ.get("DGXQ_IDLE_W")
    if forced:
        try:
            return float(forced), "DGXQ_IDLE_W"
        except ValueError:
            pass
    seen = []
    for job in store.ended_since(now - IDLE_LOOKBACK_S):
        bench = (job.get("metrics") or {}).get("bench") or {}
        if job.get("kind") != "bench" or bench.get("valid") is not True:
            continue
        watts = ((bench.get("phases") or {}).get("baseline_unloaded") or {}).get("avg_power_w")
        if watts:
            seen.append(float(watts))
    if seen:
        return round(statistics.median(seen), 1), f"median of {len(seen)} valid benchmark baselines"
    return None, None


def _key(job: dict, by: str) -> str:
    return str(job.get(by) or "(none)")


def build(store, since: float, until: float, by: str = "project") -> dict:
    if by not in GROUPS:
        raise ValueError(f"by must be one of {', '.join(GROUPS)}")
    idle_w, idle_source = idle_watts(store, until)
    rows: dict[str, dict] = {}

    def row(key):
        return rows.setdefault(key, {"key": key, "jobs": 0, "failed": 0, "gpu_hours": 0.0, "light_hours": 0.0,
                                     "measured_hours": 0.0, "energy_kwh": 0.0, "net_kwh": 0.0 if idle_w else None,
                                     "wait_s": 0.0, "waited": 0})

    for job in store.ended_since(since):
        if job["ended_at"] > until:
            continue
        s = report.summary(job)
        r = row(_key(job, by))
        r["jobs"] += 1
        r["failed"] += 1 if job["state"] != "done" else 0
        hours = (s["run_s"] or 0.0) / 3600
        if job.get("kind") in GPU_KINDS:
            r["gpu_hours"] += hours
        else:
            r["light_hours"] += hours
        if s["queue_wait_s"] is not None:
            r["wait_s"] += s["queue_wait_s"]
            r["waited"] += 1
        if job.get("kind") in GPU_KINDS and s["avg_power_w"] is not None and s["run_s"]:
            r["measured_hours"] += hours
            r["energy_kwh"] += s["avg_power_w"] * hours / 1000
            if idle_w:
                r["net_kwh"] += max(0.0, s["avg_power_w"] - idle_w) * hours / 1000
    out = []
    for r in rows.values():
        out.append({
            "key": r["key"], "jobs": r["jobs"], "failed": r["failed"],
            "gpu_hours": round(r["gpu_hours"], 3), "light_hours": round(r["light_hours"], 3),
            "measured_hours": round(r["measured_hours"], 3),
            "measured_share": round(r["measured_hours"] / r["gpu_hours"], 3) if r["gpu_hours"] else None,
            "energy_kwh": round(r["energy_kwh"], 4),
            "net_kwh": None if r["net_kwh"] is None else round(r["net_kwh"], 4),
            "avg_wait_s": round(r["wait_s"] / r["waited"], 1) if r["waited"] else None,
        })
    out.sort(key=lambda r: (-r["gpu_hours"], r["key"]))
    totals = {"jobs": sum(r["jobs"] for r in out), "failed": sum(r["failed"] for r in out),
              "gpu_hours": round(sum(r["gpu_hours"] for r in out), 3),
              "light_hours": round(sum(r["light_hours"] for r in out), 3),
              "measured_hours": round(sum(r["measured_hours"] for r in out), 3),
              "energy_kwh": round(sum(r["energy_kwh"] for r in out), 4),
              "net_kwh": None if idle_w is None else round(sum(r["net_kwh"] or 0 for r in out), 4)}
    totals["measured_share"] = round(totals["measured_hours"] / totals["gpu_hours"], 3) if totals["gpu_hours"] else None
    return {"since": since, "until": until, "by": by, "idle_w": idle_w, "idle_source": idle_source,
            "totals": totals, "rows": out}
