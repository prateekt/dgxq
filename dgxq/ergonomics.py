"""Helpers for the agent-facing surface: dependencies (--after), ETA from history, artifacts, metrics, dashboard.

Everything here reads the store or the filesystem. Nothing here changes what runs; the worker decides that.
"""

from __future__ import annotations

import os
import statistics
from pathlib import Path

from .store import TERMINAL


def dependency_state(store, job: dict) -> tuple[str, str | None]:
    """("ready", None) when every --after job is done, ("waiting", why) while one is still running or queued,
    ("blocked", why) when one ended without success, so this job cannot run."""
    waiting = []
    for dep_id in job.get("after_ids") or []:
        dep = store.get(dep_id)
        if dep is None:
            return "blocked", f"dependency #{dep_id} does not exist"
        if dep["state"] not in TERMINAL:
            waiting.append(dep_id)
        elif dep["state"] != "done":
            return "blocked", f"dependency #{dep_id} ended {dep['state']}"
    if waiting:
        return "waiting", f"waiting for #{', #'.join(str(w) for w in waiting)}"
    return "ready", None


def run_estimate(store, label: str | None, kind: str, samples: int = 10) -> float | None:
    """Median run time of the last finished jobs with this label (or, failing that, this lane). None when no history."""
    done = store.recent(limit=200, states=("done",))
    same_label = [j["run_s"] for j in done if label and j["label"] == label and j.get("run_s")][:samples]
    if same_label:
        return float(statistics.median(same_label))
    same_lane = [j["run_s"] for j in done if (j.get("kind") or "gpu") == kind and j.get("run_s")][:samples]
    return float(statistics.median(same_lane)) if same_lane else None


def queued_eta(store, running: list[dict], queued: list[dict]) -> dict[int, float | None]:
    """Seconds until each queued job is expected to start, assuming history repeats. Only the exclusive GPU lane
    (gpu and bench) serialises; light jobs are estimated from their own history."""
    eta: dict[int, float | None] = {}
    gpu_busy = [j for j in running if (j.get("kind") or "gpu") in ("gpu", "bench")]
    t = 0.0
    for job in gpu_busy:
        left = job.get("progress_eta_s")  # what the job itself reports beats what history says
        if left is not None:
            t += left
            continue
        est = run_estimate(store, job["label"], job.get("kind") or "gpu")
        t += max(0.0, (est or 0.0) - (job.get("run_s") or 0.0))
    for job in queued:
        kind = job.get("kind") or "gpu"
        est = run_estimate(store, job["label"], kind)
        if kind == "light":
            eta[job["id"]] = 0.0 if est is None else round(est, 1)
            continue
        eta[job["id"]] = round(t, 1)
        t += est or 0.0
    return eta


def artifacts(job_dir) -> list[dict]:
    """Files a job left in $DGXQ_JOB_DIR, with sizes. Subdirectories are listed by their files."""
    root = Path(job_dir) if job_dir else None
    if root is None or not root.is_dir():
        return []
    rows = []
    for path in sorted(root.rglob("*")):
        if path.is_file():
            rows.append({"path": str(path.relative_to(root)), "bytes": path.stat().st_size})
    return rows


def prometheus(store, worker, janitor=None) -> str:
    """Prometheus text exposition for the queue. Gauges only; scrape it every 15 s or so."""
    from . import sysinfo
    lines = []

    def gauge(name, value, help_text, labels=""):
        if value is None:
            return
        if not any(l.startswith(f"# HELP {name} ") for l in lines):
            lines.append(f"# HELP {name} {help_text}")
            lines.append(f"# TYPE {name} gauge")
        lines.append(f"{name}{labels} {value}")

    counts = {}
    for row in store._db.execute("SELECT state, COUNT(*) AS n FROM jobs GROUP BY state").fetchall():
        counts[row["state"]] = row["n"]
    for state in ("queued", "running", "done", "failed", "cancelled", "lost"):
        gauge("dgxq_jobs", counts.get(state, 0), "Jobs by state", f'{{state="{state}"}}')
    lanes = store.lanes()
    gauge("dgxq_lane_busy", 1 if lanes["gpu"] else 0, "GPU lane occupied", '{lane="gpu"}')
    gauge("dgxq_lane_busy", 1 if lanes["bench"] else 0, "Bench lane occupied", '{lane="bench"}')
    gauge("dgxq_lane_busy", len(lanes["light"]), "Light jobs running", '{lane="light"}')
    gauge("dgxq_control_open", 1 if store.control_state() == "open" else 0, "1 when the queue accepts starts")
    gauge("dgxq_worker_alive", 1 if worker.is_alive() else 0, "Worker thread alive")
    gauge("dgxq_boot_quarantine", 0 if worker.boot.quarantine() is None else 1, "Crash-loop quarantine active")
    gauge("dgxq_thermal_paused_jobs", len(worker.thermal.paused), "Jobs paused by the thermal guard")
    temp = worker.thermal.last_temp
    gauge("dgxq_temperature_celsius", temp, "Hottest thermal zone or GPU, last reading")
    gauge("dgxq_memory_available_mb", sysinfo.mem_available_mb(), "MemAvailable")
    gauge("dgxq_swap_used_mb", sysinfo.swap_used_mb(), "Swap in use")
    return "\n".join(lines) + "\n"


DASHBOARD = """<!doctype html>
<meta charset="utf-8"><title>dgxq</title>
<style>body{font:14px/1.4 -apple-system,sans-serif;margin:24px;max-width:960px}
table{border-collapse:collapse;width:100%}td,th{border-bottom:1px solid #ddd;padding:4px 8px;text-align:left}
.bad{color:#b00}.ok{color:#080}</style>
<h2>dgxq</h2>
<p>Token: <input id=t type=password size=40> <button onclick="save()">use</button>
<span id=err class=bad></span></p>
<div id=out>enter the token to load the queue</div>
<script>
let token = localStorage.getItem("dgxq-token") || "";
document.getElementById("t").value = token;
function save(){ token = document.getElementById("t").value; localStorage.setItem("dgxq-token", token); refresh(); }
async function get(path){ const r = await fetch(path, {headers: {Authorization: "Bearer " + token}});
  if(!r.ok) throw new Error(path + " HTTP " + r.status); return r.json(); }
function esc(s){ return String(s ?? "").replace(/[&<>]/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;"}[c])); }
async function refresh(){
  try {
    const s = await get("/v1/status");
    document.getElementById("err").textContent = "";
    const rows = (s.queued || []).map(j => `<tr><td>#${j.id}</td><td>${esc(j.label)}</td><td>${esc(j.owner)}</td><td>${esc(j.kind)}</td><td>${j.eta_s ?? ""}</td></tr>`).join("");
    const run = (s.running_all || []).map(j => `<tr><td>#${j.id}</td><td>${esc(j.label)}</td><td>${esc(j.owner)}</td><td>${esc(j.kind)}</td><td>${Math.round(j.run_s||0)} s</td></tr>`).join("");
    document.getElementById("out").innerHTML = `<p>control: <b>${esc(s.control)}</b></p>
      <h3>running</h3><table><tr><th>id</th><th>label</th><th>owner</th><th>lane</th><th>run</th></tr>${run || "<tr><td colspan=5>none</td></tr>"}</table>
      <h3>queued</h3><table><tr><th>id</th><th>label</th><th>owner</th><th>lane</th><th>eta s</th></tr>${rows || "<tr><td colspan=5>none</td></tr>"}</table>`;
  } catch (e) { document.getElementById("err").textContent = e.message; }
}
setInterval(() => { if (token) refresh(); }, 5000);
if (token) refresh();
"""
