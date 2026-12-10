"""Helpers for the agent-facing surface: dependencies (--after), ETA from history, artifacts, metrics, dashboard.

Everything here reads the store or the filesystem. Nothing here changes what runs; the worker decides that.
"""

from __future__ import annotations

import os
import statistics
from pathlib import Path

from .store import TERMINAL


def dependency_state(store, job: dict) -> tuple[str, str | None]:
    """("ready", None) when every --after job is done and every --after-any job has reached a terminal state,
    ("waiting", why) while one is still running or queued, ("blocked", why) when a strict --after job ended without
    success, so this job cannot run."""
    strict = job.get("after_ids") or []
    soft = job.get("after_any_ids") or []
    if not strict and not soft:
        return "ready", None
    states = store.job_states(list(strict) + list(soft))
    waiting = []
    for dep_id in strict:
        dep_state = states.get(int(dep_id))
        if dep_state is None:
            return "blocked", f"dependency #{dep_id} does not exist"
        if dep_state not in TERMINAL:
            waiting.append(dep_id)
        elif dep_state != "done":
            return "blocked", f"dependency #{dep_id} ended {dep_state}"
    for dep_id in soft:
        dep_state = states.get(int(dep_id))
        if dep_state is None:
            continue  # pruned or missing soft ordering target does not cancel the job
        if dep_state not in TERMINAL:
            waiting.append(dep_id)
    if waiting:
        return "waiting", f"waiting for #{', #'.join(str(w) for w in waiting)}"
    return "ready", None


def _load_history(store, limit: int = 200) -> list[tuple[str | None, str, float]]:
    if hasattr(store, "recent_run_times"):
        return store.recent_run_times(limit=limit)
    done = store.recent(limit=limit, states=("done",))
    return [(j.get("label"), j.get("kind") or "gpu", float(j["run_s"])) for j in done if j.get("run_s")]


def _estimate_from_history(history: list[tuple[str | None, str, float]], label: str | None, kind: str,
                           samples: int = 10) -> float | None:
    same_label = [dur for lbl, _k, dur in history if label and lbl == label][:samples]
    if same_label:
        return float(statistics.median(same_label))
    same_lane = [dur for _lbl, k, dur in history if k == kind][:samples]
    return float(statistics.median(same_lane)) if same_lane else None


def run_estimate(store, label: str | None, kind: str, samples: int = 10, history=None) -> float | None:
    """Median run time of the last finished jobs with this label (or, failing that, this lane). None when no history."""
    rows = history if history is not None else _load_history(store, limit=200)
    return _estimate_from_history(rows, label, kind, samples=samples)


def _remaining_run_s(job: dict, history) -> float:
    """Best estimate of how long a running job still needs before the lane frees."""
    left = job.get("progress_eta_s")
    if left is not None:
        try:
            return max(0.0, float(left))
        except (TypeError, ValueError):
            pass
    run_s = float(job.get("run_s") or 0.0)
    timeout = job.get("timeout")
    if timeout is not None:
        try:
            rem = float(timeout) - run_s
            if rem > 0:
                return rem
        except (TypeError, ValueError):
            pass
    est = _estimate_from_history(history, job.get("label"), job.get("kind") or "gpu")
    return max(0.0, (est or 0.0) - run_s)


def queued_eta(store, running: list[dict], queued: list[dict]) -> dict[int, float | None]:
    """Seconds until each queued job is expected to start, assuming history repeats. Only the exclusive GPU lane
    (gpu and bench) serialises; light jobs wait only for a running bench or when light slots are full."""
    eta: dict[int, float | None] = {}
    if not queued:
        return eta
    history = _load_history(store, limit=200)
    gpu_busy = [j for j in running if (j.get("kind") or "gpu") in ("gpu", "bench")]
    bench_busy = [j for j in running if (j.get("kind") or "gpu") == "bench"]
    light_busy = [j for j in running if (j.get("kind") or "gpu") == "light" and not (j.get("session") or {}).get("hold")]
    try:
        light_cap = max(1, int(float(os.environ.get("DGXQ_LIGHT_CONCURRENCY", "2"))))
    except ValueError:
        light_cap = 2
    t = 0.0
    for job in gpu_busy:
        t += _remaining_run_s(job, history)
    # Never advertise "next" (0s) while an exclusive runner still owns the lane.
    if gpu_busy and t <= 0:
        t = 1.0
    bench_left = 0.0
    for job in bench_busy:
        bench_left += _remaining_run_s(job, history)
    if bench_busy and bench_left <= 0:
        bench_left = 1.0
    light_slots = sorted(
        max(0.0, (j.get("progress_eta_s") if j.get("progress_eta_s") is not None else
                  ((_estimate_from_history(history, j["label"], "light") or 0.0) - (j.get("run_s") or 0.0))))
        for j in light_busy
    )
    light_slots = light_slots + [0.0] * max(0, light_cap - len(light_slots))
    light_slots.sort()
    bench_barrier = bench_left
    for job in queued:
        kind = job.get("kind") or "gpu"
        # Deps still waiting: no honest start ETA (lane math would under-promise).
        if job.get("after_ids") or job.get("after_any_ids"):
            dep_state, _why = dependency_state(store, job)
            if dep_state == "waiting":
                eta[job["id"]] = None
                continue
        est = _estimate_from_history(history, job["label"], kind)
        if kind == "light":
            wait_s = max(bench_barrier, light_slots[0] if light_slots else 0.0)
            eta[job["id"]] = round(wait_s, 1)
            if light_slots and not (job.get("session") or {}).get("hold"):
                light_slots[0] = wait_s + (est or 0.0)
                light_slots.sort()
            continue
        eta[job["id"]] = round(t, 1)
        t += est or 0.0
        if kind == "bench":
            bench_barrier = max(bench_barrier, t)
    return eta


def artifacts(job_dir, max_files: int | None = None) -> list[dict]:
    """Files a job left in $DGXQ_JOB_DIR, with sizes. Subdirectories are listed by their files.

    Symlinks escaping job_dir are skipped so host file metadata cannot leak. Bounded to prevent OOM on huge dirs."""
    root = Path(job_dir) if job_dir else None
    if root is None or not root.is_dir():
        return []
    if max_files is None:
        try:
            max_files = max(100, int(float(os.environ.get("DGXQ_ARTIFACTS_MAX_FILES", "2000"))))
        except ValueError:
            max_files = 2000
    resolved_root = root.resolve()
    rows = []
    for path in sorted(root.rglob("*")):
        if len(rows) >= max_files:
            break
        if path.is_symlink():
            try:
                if not path.resolve().is_relative_to(resolved_root):
                    continue
            except OSError:
                continue
        if path.is_file():
            try:
                size = path.stat().st_size
            except OSError:
                continue
            rows.append({"path": str(path.relative_to(root)), "bytes": size})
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

    counts = store.state_counts()
    for state in ("queued", "running", "done", "failed", "cancelled", "lost"):
        gauge("dgxq_jobs", counts.get(state, 0), "Jobs by state", f'{{state="{state}"}}')
    lanes = store.lanes()
    gauge("dgxq_lane_busy", 1 if lanes["gpu"] else 0, "GPU lane occupied", '{lane="gpu"}')
    gauge("dgxq_lane_busy", 1 if lanes["bench"] else 0, "Bench lane occupied", '{lane="bench"}')
    gauge("dgxq_lane_busy", len(lanes["light"]), "Light jobs running", '{lane="light"}')
    gauge("dgxq_control_open", 1 if store.control_state() == "open" else 0, "1 when the queue accepts starts")
    gauge("dgxq_worker_alive", 1 if worker.is_alive() else 0, "Worker thread alive")
    if janitor is not None:
        gauge("dgxq_janitor_alive", 1 if janitor.is_alive() else 0, "Janitor thread alive")
    gauge("dgxq_boot_quarantine", 0 if worker.boot.quarantine() is None else 1, "Crash-loop quarantine active")
    gauge("dgxq_thermal_paused_jobs", len(worker.thermal.paused), "Jobs paused by the thermal guard")
    temp = worker.thermal.last_temp
    gauge("dgxq_temperature_celsius", temp, "Hottest thermal zone or GPU, last reading")
    gauge("dgxq_gpu_temperature_celsius", worker.thermal.last_gpu_c, "GPU temperature, last reading")
    gauge("dgxq_acpi_temperature_celsius", worker.thermal.last_acpi_c, "Hottest ACPI thermal zone, last reading")
    avail, swap = sysinfo.mem_and_swap_mb()
    gauge("dgxq_memory_available_mb", avail, "MemAvailable")
    gauge("dgxq_swap_used_mb", swap, "Swap in use")
    if hasattr(worker, "home"):
        gauge("dgxq_disk_free_mb", sysinfo.free_disk_mb(worker.home), "Free disk space in state directory")
    return "\n".join(lines) + "\n"


# The dashboard as of 0.6.0: what a person watching the box needs at a glance. Everything it shows is read from
# /v1/status and /v1/events, the same endpoints the CLI uses, so it cannot show anything the CLI would not.
DASHBOARD = """<!doctype html>
<meta charset="utf-8"><title>dgxq</title>
<style>body{font:14px/1.4 -apple-system,sans-serif;margin:24px;max-width:1100px}
table{border-collapse:collapse;width:100%;margin-bottom:8px}td,th{border-bottom:1px solid #ddd;padding:4px 8px;text-align:left;vertical-align:top}
.bad{color:#b00}.ok{color:#080}.warn{color:#a60}.muted{color:#777}
.chip{display:inline-block;border:1px solid #ccc;border-radius:4px;padding:2px 8px;margin-right:8px}</style>
<h2>dgxq</h2>
<p>Token: <input id=t type=password size=40> <button onclick="save()">use</button>
<span id=err class=bad></span></p>
<div id=out>enter the token to load the queue</div>
<script>
let token = sessionStorage.getItem("dgxq-token") || "";
document.getElementById("t").value = token;
function save(){ token = document.getElementById("t").value; sessionStorage.setItem("dgxq-token", token); refresh(); }
async function get(path){ const r = await fetch(path, {headers: {Authorization: "Bearer " + token}});
  if(!r.ok) throw new Error(path + " HTTP " + r.status); return r.json(); }
function esc(s){ return String(s ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c])); }
function left(s){ if (s == null || isNaN(Number(s))) return "-"; const t = Math.max(0, Math.round(Number(s)));
  const h = Math.floor(t / 3600), m = Math.floor((t % 3600) / 60); return h ? `${h}h${String(m).padStart(2, "0")}m` : `${m}m`; }
function short(v, n = 60){ const t = typeof v === "string" ? v : JSON.stringify(v ?? ""); return esc(t.length > n ? t.slice(0, n) + "..." : t); }
function ago(ts){ if (!ts) return ""; const s = Math.max(0, Date.now() / 1000 - Number(ts)); return s < 3600 ? Math.round(s / 60) + " min ago" : Math.round(s / 3600) + " h ago"; }
function risk(j){ return j.timeout_at_risk ? ' <b class=bad>at risk</b>' : ""; }
function heldCell(j){
  const spec = j.session || {};
  if (!spec.hold) return "";
  const ttl = ((j.metrics || {}).session || {}).ttl_left_s;
  return `<b class=warn>HELD</b> ${esc(spec.reason || "")}${ttl != null ? " (" + left(ttl) + " left)" : ""}`;
}
function thermalChip(th){
  const mode = (th && th.mode) || "gate";
  if (!th || th.temp_c == null) {
    return mode === "off"
      ? `<span class="chip muted">thermal: off</span>`
      : `<span class="chip bad">temperature unreadable</span>`;
  }
  const hot = (th.hot_sources || []).length > 0 || th.start_gate_closed;
  const cls = mode === "off" ? "muted" : (hot ? "bad" : "ok");
  const sensors = [];
  if (th.gpu_c != null) sensors.push(`gpu ${Number(th.gpu_c).toFixed(0)}/${esc(th.gpu_high_c ?? th.high_c)} C`);
  if (th.acpi_c != null) sensors.push(`acpi ${Number(th.acpi_c).toFixed(0)}/${esc(th.cpu_high_c ?? th.high_c)} C`);
  const label = sensors.length ? sensors.join(" · ") : `${Number(th.temp_c).toFixed(0)}/${esc(th.high_c)} C`;
  const paused = (th.paused_jobs || []).length ? th.paused_jobs.map(id => "#" + esc(id)).join(", ") : "none";
  const gate = th.start_gate_closed ? ` <b class=bad>new GPU/bench starts held</b>` : "";
  return `<span class="chip ${cls}">temperature: ${label} (${esc(mode)})</span>` +
    `<span class=chip>thermal-paused: ${paused}</span>${gate}`;
}
let inFlight = false;
async function refresh(){
  if (inFlight) return;
  inFlight = true;
  try {
    const [s, ev] = await Promise.all([get("/v1/status"), get("/v1/events?limit=40").catch(() => ({events: []}))]);
    document.getElementById("err").textContent = "";
    const d = s.daemon || {};
    const holdChip = s.hold ? `<span class="chip warn"><b>HOLD</b> ${esc(s.hold.reason || "")} (${left(s.hold.until - Date.now()/1000)} left)</span>` : "";
    const resChip = (s.reservations || []).length ? `<span class="chip warn">reservations: ${s.reservations.length}</span>` : "";
    const head = `<p><span class=chip>control: <b>${esc(s.control)}</b></span>` +
      `<span class=chip>daemon ${esc(d.version || "?")}${d.sha ? " @ " + esc(d.sha) : ""}</span>` +
      `${thermalChip(s.thermal)}${holdChip}${resChip}</p>`;
    const pausedSet = new Set((s.thermal && s.thermal.paused_jobs) || []);
    const run = (s.running_all || []).map(j => {
      const cl = (j.metrics && j.metrics.crash_loop) ? ` <b class=bad>[CRASH-LOOP: ${esc(j.metrics.crash_loop.container)}]</b>` : "";
      return `<tr><td>#${esc(j.id)}</td><td>${esc(j.label)}${pausedSet.has(j.id) ? ' <b class=bad>[THERMALLY PAUSED]</b>' : ""}${cl}</td><td>${esc(j.owner)}</td><td>${esc(j.kind)}</td>` +
      `<td>${Math.round(Number(j.run_s) || 0)} s</td><td>${left(j.timeout_remaining_s)}${risk(j)}</td>` +
      `<td>${short(j.progress)}</td><td>${heldCell(j)}</td></tr>`;
    }).join("");
    const rows = (s.queued || []).map(j =>
      `<tr><td>#${esc(j.id)}</td><td>${esc(j.label)}</td><td>${esc(j.owner)}</td><td>${esc(j.kind)}</td>` +
      `<td>${esc(j.eta_s ?? "")}</td></tr>`).join("");
    const alerts = (ev.events || []).filter(e => e.severity === "alert" || e.severity === "warn").slice(0, 12).map(e =>
      `<tr><td class="${e.severity === "alert" ? "bad" : "warn"}">${esc(e.severity)}</td><td>${esc(e.kind)}</td>` +
      `<td>${esc(e.message)}</td><td class=muted>${esc(ago(e.ts))}</td></tr>`).join("");
    document.getElementById("out").innerHTML = head +
      `<h3>running</h3><table><tr><th>id</th><th>label</th><th>owner</th><th>lane</th><th>run</th>` +
      `<th>limit left</th><th>progress</th><th>held</th></tr>${run || "<tr><td colspan=8>none</td></tr>"}</table>` +
      `<h3>queued</h3><table><tr><th>id</th><th>label</th><th>owner</th><th>lane</th><th>eta s</th></tr>` +
      `${rows || "<tr><td colspan=5>none</td></tr>"}</table>` +
      `<h3>recent warnings and alerts</h3><table><tr><th>level</th><th>kind</th><th>message</th><th>when</th></tr>` +
      `${alerts || "<tr><td colspan=4 class=muted>none</td></tr>"}</table>`;
  } catch (e) { document.getElementById("err").textContent = e.message; }
  finally { inFlight = false; }
}
setInterval(() => { if (token) refresh(); }, 5000);
if (token) refresh();
</script>
"""
