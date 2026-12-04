"""Reports built from a finished job record: one job as markdown, two jobs side by side, and a label's history.

Everything here is a pure function of job dicts, so the CLI and the tests use the same code."""

from __future__ import annotations

import statistics
import time
from pathlib import Path

from . import provenance
from .store import run_seconds


def fmt_s(seconds) -> str:
    if seconds is None:
        return "-"
    seconds = float(seconds)
    if seconds < 60:
        return f"{seconds:.1f}s" if seconds < 10 else f"{seconds:.0f}s"
    minutes, secs = divmod(int(round(seconds)), 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h{minutes:02d}m{secs:02d}s" if hours else f"{minutes}m{secs:02d}s"


def _num(value, unit="", digits=1) -> str:
    if value is None:
        return "-"
    text = f"{value:.{digits}f}"
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text + unit


def fmt_mb(mb) -> str:
    if mb is None:
        return "-"
    return f"{mb / 1024:.1f} GB" if mb >= 1024 else f"{mb:.0f} MB"


def one_line(argv, limit=200) -> str:
    """A command on one line, so it survives inline code in markdown however many lines the script has."""
    text = " ".join(" ".join(argv).split()).replace("`", "'")
    return text if len(text) <= limit else text[:limit - 3] + "..."


def _step_rows(job: dict) -> list[dict]:
    """A session's steps with how long each took, from the records the daemon keeps. Empty for any other job."""
    rows = []
    for step in job.get("steps") or []:
        started, ended = step.get("started_at"), step.get("ended_at")
        rows.append({"seq": step.get("seq"), "state": step.get("state"), "exit_code": step.get("exit_code"),
                     "argv": step.get("argv") or [], "reason": step.get("reason"),
                     "duration_s": None if started is None or ended is None else round(ended - started, 1)})
    return rows


def _session_line(job: dict) -> str:
    spec = job.get("session") or {}
    if spec.get("hold"):
        return (f"- session: held until released ({spec.get('reason') or 'no reason'}), "
                f"time limit {fmt_s(spec.get('ttl_s'))}")
    return f"- session: closes after {fmt_s(spec.get('idle_s'))} idle or {fmt_s(spec.get('ttl_s'))} in all"


def _step_table(rows: list[dict]) -> list[str]:
    out = ["| step | result | time | command |", "|---:|---|---:|---|"]
    for row in rows:
        result = row["state"] if row["exit_code"] in (None, 0) else f"{row['state']} (exit {row['exit_code']})"
        out.append(f"| {row['seq']} | {result} | {fmt_s(row['duration_s'])} | `{one_line(row['argv'], 90)}` |")
    return out


def summary(job: dict) -> dict:
    """The numbers a person compares: time, power, energy, RAM, validity, and per-stage rows."""
    metrics = job.get("metrics") or {}
    power = metrics.get("power") or {}
    bench = metrics.get("bench")
    stages = metrics.get("stages") or []
    run_s = run_seconds(job)
    avg = power.get("avg_power_w")
    peaks = [s["peak_ram_mb"] for s in stages if s.get("peak_ram_mb") is not None]
    wait = (job["started_at"] - job["queued_at"]) if job.get("started_at") and job.get("queued_at") else None
    return {
        "id": job["id"], "label": job.get("label"), "owner": job.get("owner"), "project": job.get("project"),
        "state": job.get("state"), "exit_code": job.get("exit_code"), "kind": job.get("kind"),
        "isolation": job.get("isolation") or metrics.get("isolation"),
        "model": job.get("model"),
        "queue_wait_s": None if wait is None else round(wait, 1),
        "run_s": run_s,
        "avg_power_w": avg, "max_power_w": power.get("max_power_w"),
        "avg_busy_power_w": power.get("avg_busy_power_w"), "power_samples": power.get("samples"),
        "energy_wh": None if avg is None or run_s is None else round(avg * run_s / 3600, 3),
        "peak_ram_mb": max(peaks) if peaks else None,
        "bench_valid": None if bench is None else bool(bench.get("valid")),
        "invalid_reasons": [] if bench is None else list(bench.get("invalid_reasons") or []),
        "stages": stages,
        "provenance": metrics.get("provenance"),
        "ended_at": job.get("ended_at"),
        "session": ({"hold": bool((job.get("session") or {}).get("hold")),
                     "reason": (job.get("session") or {}).get("reason"),
                     "ttl_s": (job.get("session") or {}).get("ttl_s"),
                     "steps": _step_rows(job)} if job.get("session") else None),
        "containers_removed": list(((metrics.get("reaper") or {}).get("removed")) or []),
    }


def _stage_table(stages: list[dict]) -> list[str]:
    rows = ["| stage | time | share | avg W | max W | Wh | peak RAM |", "|---|---:|---:|---:|---:|---:|---:|"]
    for s in stages:
        rows.append("| {stage} | {t} | {share:.0f}% | {avg} | {mx} | {wh} | {ram} |".format(
            stage=s["stage"], t=fmt_s(s["duration_s"]), share=100 * s.get("share", 0),
            avg=_num(s.get("avg_power_w")), mx=_num(s.get("max_power_w")),
            wh=_num(s.get("energy_wh"), digits=3),
            ram=fmt_mb(s.get("peak_ram_mb"))))
    return rows


def _provenance_lines(p) -> list[str]:
    if not p:
        return []
    out = ["", "## Provenance", ""]
    git = p.get("git")
    if git:
        line = f"- code: {git.get('branch') or '?'} @ {(git.get('sha') or '?')[:10]}"
        if git.get("dirty"):
            line += f" **DIRTY** ({len(git.get('dirty_files') or [])} changed files"
            line += f", diff {git['diff_sha256'][:10]})" if git.get("diff_sha256") else ")"
        out.append(line)
    else:
        out.append("- code: not in a git repository")
    host = p.get("host") or {}
    if host:
        out.append(f"- host: {host.get('hostname')}, {host.get('gpu') or 'GPU ?'}, driver {host.get('driver') or '?'}, "
                   f"CUDA {host.get('cuda') or '?'}, kernel {host.get('kernel') or '?'}")
        versions = ", ".join(f"{v}" for v in (host.get("ollama") or {}).values() if v)
        if versions:
            out.append(f"- Ollama: {versions}")
    model = p.get("model")
    if model:
        digest = (model.get("digest") or "unknown")[:12]
        extra = ", ".join(str(model[k]) for k in ("parameters", "quantization") if model.get(k))
        out.append(f"- model: {model['name']} digest {digest}" + (f" ({extra})" if extra else ""))
    for item in p.get("inputs") or []:
        out.append(f"- input: {item['path']} sha256 {(item.get('sha256') or '?')[:12]}")
    if p.get("images"):
        out.append(f"- {len(p['images'])} containers were running: "
                   + ", ".join(sorted({i['image'] for i in p['images']}))[:300])
    return out


def render(job: dict) -> str:
    """One finished job as a markdown report."""
    s = summary(job)
    metrics = job.get("metrics") or {}
    out = [f"# Job #{s['id']}: {s['label'] or (job['argv'][0] if job.get('argv') else 'session')}", ""]
    status = f"**{(s['state'] or '?').upper()}**"
    if s["exit_code"] not in (None, 0):
        status += f" (exit {s['exit_code']})"
    if job.get("reason") and s["state"] != "done":
        status += f": {job['reason']}"
    out += [status, ""]
    out += [f"- project/owner: {s['project'] or '-'} / {s['owner'] or '-'}",
            f"- lane: {s['kind'] or 'gpu'}" + (f", isolation {s['isolation']}" if s["isolation"] else ""),
            _session_line(job) if job.get("session") else f"- command: `{one_line(job['argv'])}`"]
    if s["model"]:
        out.append(f"- model: {s['model']}")
    if s["ended_at"]:
        out.append("- ended: " + time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(s["ended_at"])))
    out += ["", "## Time", "",
            f"- queue wait: {fmt_s(s['queue_wait_s'])}", f"- run: {fmt_s(s['run_s'])}"]
    phases = metrics.get("phases") or {}
    extra = [f"{name[:-2]} {fmt_s(phases[name])}" for name in ("admission_s", "preflight_s", "reaper_s")
             if phases.get(name) is not None]
    if extra:
        out.append("- around the run: " + ", ".join(extra))

    if s["session"] and s["session"]["steps"]:
        out += ["", "## Steps", ""] + _step_table(s["session"]["steps"])

    if s["avg_power_w"] is not None:
        out += ["", "## Power", "",
                f"- average {_num(s['avg_power_w'], ' W')}, max {_num(s['max_power_w'], ' W')}"
                + (f", busy average {_num(s['avg_busy_power_w'], ' W')}" if s["avg_busy_power_w"] is not None else "")
                + f" ({s['power_samples']} samples)",
                f"- energy: {_num(s['energy_wh'], ' Wh', 3)}"]
        if s["isolation"] != "strict":
            out.append("- shared box: other work may have been running, so this is not a strict measurement")

    if s["bench_valid"] is not None:
        out += ["", "## Benchmark validity", ""]
        if s["bench_valid"]:
            out.append("VALID: quiet box, baselines taken, no contamination.")
        else:
            out.append("**INVALID**. Do not report these numbers as a result:")
            out += [f"- {r}" for r in s["invalid_reasons"]]

    if s["stages"]:
        out += ["", "## Stages", ""] + _stage_table(s["stages"])
        slowest = max(s["stages"], key=lambda r: r["duration_s"])
        out += ["", f"Most time went to `{slowest['stage']}` ({fmt_s(slowest['duration_s'])}, "
                    f"{100 * slowest.get('share', 0):.0f}% of the run)."]

    ws = metrics.get("workspace")
    if ws:
        out += ["", "## Workspace", "",
                f"- checked out {ws['repo']} " + (f"pull request {ws['pr']}" if ws.get("pr") else f"@ {ws.get('ref')}")
                + f" as {ws['sha'][:10]} in {ws['setup_s']}s",
                f"- virtualenv: " + (f"{Path(ws['venv']).name} ({'built now' if ws.get('venv_built') else 'reused'}, "
                                     f"from {ws['requirements']})" if ws.get("venv") else "none")]
    out += _provenance_lines(s["provenance"])

    reaper = metrics.get("reaper") or {}
    notes = []
    if reaper.get("unloaded"):
        notes.append("unloaded " + ", ".join(m["model"] for m in reaper["unloaded"]))
    if reaper.get("processes_stopped"):
        notes.append(f"stopped {len(reaper['processes_stopped'])} leftover process(es)")
    if reaper.get("removed"):
        gone = reaper["removed"]
        names = ", ".join(gone[:6]) + (f" and {len(gone) - 6} more" if len(gone) > 6 else "")
        notes.append(f"removed {len(gone)} container(s) the job started ({names}); what was inside them is gone. "
                     f"Logs and --collect files are saved: `dgxq artifacts {s['id']}`")
    ram = (reaper.get("residue") or {}).get("ram")
    if ram:
        notes.append(f"available RAM {ram['end_mb']} MB after, {ram['start_mb']} MB before the job")
    problems = (reaper.get("residue") or {}).get("problems")
    if notes or problems:
        out += ["", "## Cleanup", ""] + [f"- {n}" for n in notes] + [f"- PROBLEM: {p}" for p in problems or []]
    if s["state"] != "done" and job.get("reason_tail"):
        tail = job["reason_tail"].strip().splitlines()[-8:]
        out += ["", "## Last output", "", "```", *tail, "```"]
    return "\n".join(out) + "\n"


# -- compare ----------------------------------------------------------------

# (key, label, unit, lower is better)
COMPARED = (("run_s", "run time", "s", True), ("queue_wait_s", "queue wait", "s", True),
            ("avg_power_w", "average power", "W", True), ("max_power_w", "max power", "W", True),
            ("avg_busy_power_w", "busy power", "W", True), ("energy_wh", "energy", "Wh", True),
            ("peak_ram_mb", "peak RAM", "MB", True))


def _change(a, b):
    if a is None or b is None:
        return None, None
    delta = b - a
    return round(delta, 3), (round(100 * delta / a, 1) if a else None)


def by_stage(stages: list[dict]) -> dict:
    """Stages summed by name, in order of first appearance (a stage that repeats is one stage)."""
    out: dict = {}
    for s in stages:
        row = out.setdefault(s["stage"], {"duration_s": 0.0, "energy_wh": None, "avg": [], "peak_ram_mb": None})
        row["duration_s"] += s["duration_s"]
        if s.get("energy_wh") is not None:
            row["energy_wh"] = (row["energy_wh"] or 0.0) + s["energy_wh"]
        if s.get("avg_power_w") is not None:
            row["avg"].append(s["avg_power_w"])
        if s.get("peak_ram_mb") is not None:
            row["peak_ram_mb"] = max(row["peak_ram_mb"] or 0.0, s["peak_ram_mb"])
    for row in out.values():
        row["avg_power_w"] = round(sum(row["avg"]) / len(row["avg"]), 2) if row["avg"] else None
        row["duration_s"] = round(row["duration_s"], 2)
        del row["avg"]
    return out


def compare(a: dict, b: dict) -> dict:
    """A against B. delta is B minus A, so a negative delta on a lower-is-better row means B improved."""
    sa, sb = summary(a), summary(b)
    rows = []
    for key, label, unit, lower_better in COMPARED:
        delta, pct = _change(sa[key], sb[key])
        verdict = None
        if delta is not None and pct is not None and abs(pct) >= 5:
            verdict = "better" if (delta < 0) == lower_better else "worse"
        rows.append({"metric": label, "key": key, "unit": unit, "a": sa[key], "b": sb[key],
                     "delta": delta, "pct": pct, "verdict": verdict})
    stage_a, stage_b = by_stage(sa["stages"]), by_stage(sb["stages"])
    stage_rows = []
    for name in [*stage_a, *[n for n in stage_b if n not in stage_a]]:
        ra, rb = stage_a.get(name), stage_b.get(name)
        delta, pct = _change(ra and ra["duration_s"], rb and rb["duration_s"])
        stage_rows.append({"stage": name, "a_s": ra and ra["duration_s"], "b_s": rb and rb["duration_s"],
                           "delta_s": delta, "pct": pct,
                           "a_wh": ra and ra["energy_wh"], "b_wh": rb and rb["energy_wh"]})
    cautions = []
    for tag, s in (("A", sa), ("B", sb)):
        if s["state"] != "done":
            cautions.append(f"job {tag} (#{s['id']}) did not finish: {s['state']}")
        if s["bench_valid"] is False:
            cautions.append(f"job {tag} (#{s['id']}) is an INVALID benchmark; its numbers are not a result")
        elif s["bench_valid"] is None and s["avg_power_w"] is not None:
            cautions.append(f"job {tag} (#{s['id']}) was sampled on a shared box, not a strict benchmark")
    if sa["model"] != sb["model"]:
        cautions.append(f"different models: {sa['model'] or '-'} vs {sb['model'] or '-'}")
    cautions.extend(provenance.differences(sa["provenance"], sb["provenance"]))
    return {"a": sa, "b": sb, "rows": rows, "stages": stage_rows, "cautions": cautions}


def render_compare(c: dict) -> str:
    a, b = c["a"], c["b"]
    out = [f"# #{a['id']} {a['label'] or ''} vs #{b['id']} {b['label'] or ''}", "",
           "Delta is B minus A.", "",
           "| metric | A | B | delta | change | |", "|---|---:|---:|---:|---:|---|"]
    for r in c["rows"]:
        if r["a"] is None and r["b"] is None:
            continue
        fmt = (lambda v: "-" if v is None else (fmt_s(v) if r["unit"] == "s" else f"{v:g} {r['unit']}"))
        delta = "-" if r["delta"] is None else (("+" if r["delta"] > 0 else "") + (
            fmt_s(r["delta"]) if r["unit"] == "s" else f"{r['delta']:g} {r['unit']}"))
        pct = "-" if r["pct"] is None else f"{r['pct']:+.1f}%"
        out.append(f"| {r['metric']} | {fmt(r['a'])} | {fmt(r['b'])} | {delta} | {pct} | {r['verdict'] or ''} |")
    if c["stages"]:
        out += ["", "## Stages", "", "| stage | A | B | change |", "|---|---:|---:|---:|"]
        for r in c["stages"]:
            pct = "-" if r["pct"] is None else f"{r['pct']:+.1f}%"
            out.append(f"| {r['stage']} | {fmt_s(r['a_s'])} | {fmt_s(r['b_s'])} | {pct} |")
    for note in c["cautions"]:
        out.append(f"\n> {note}")
    return "\n".join(out) + "\n"


# -- history ----------------------------------------------------------------

def history(jobs: list[dict]) -> dict:
    """A label's runs, newest first, with how the newest compares to the median of the earlier finished ones."""
    rows = [summary(j) for j in jobs]
    earlier = [r for r in rows[1:] if r["state"] == "done" and r["run_s"] is not None]
    trend = None
    if rows and rows[0]["state"] == "done" and rows[0]["run_s"] is not None and len(earlier) >= 2:
        median = statistics.median(r["run_s"] for r in earlier)
        trend = {"median_run_s": round(median, 1), "latest_run_s": rows[0]["run_s"],
                 "pct": round(100 * (rows[0]["run_s"] - median) / median, 1) if median else None}
    return {"rows": rows, "trend": trend}


def render_history(label: str, h: dict) -> str:
    out = [f"# {label}: {len(h['rows'])} runs", "",
           "| job | state | run | wait | avg W | Wh | valid |", "|---:|---|---:|---:|---:|---:|---|"]
    for r in h["rows"]:
        valid = "-" if r["bench_valid"] is None else ("yes" if r["bench_valid"] else "NO")
        out.append(f"| #{r['id']} | {r['state']} | {fmt_s(r['run_s'])} | {fmt_s(r['queue_wait_s'])} | "
                   f"{_num(r['avg_power_w'])} | {_num(r['energy_wh'], digits=3)} | {valid} |")
    if h["trend"]:
        t = h["trend"]
        out.append(f"\nLatest run {fmt_s(t['latest_run_s'])} against a median of {fmt_s(t['median_run_s'])}"
                   + (f" ({t['pct']:+.1f}%)." if t["pct"] is not None else "."))
    return "\n".join(out) + "\n"
