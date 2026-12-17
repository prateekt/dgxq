"""Read-only inspection, reporting, status, doctor, models, usage, digest, and artifact commands."""

from __future__ import annotations

import argparse
import csv
import io
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from .. import progress, triage
from .client import (
    EX_NOINPUT,
    EX_NOPERM,
    EX_UNAVAILABLE,
    EX_USAGE,
    _Transient,
    api_raw,
    call_api as api,
    call_base_url as base_url,
    base_url_safe,
    config_dir,
    default_owner,
    describe,
    die,
    duration,
    limit_text,
    require_capabilities,
    call_token as token,
)
from .submit import follow


def cmd_show(args) -> int:
    print(json.dumps(api("GET", f"/v1/jobs/{args.id}"), indent=2))
    return 0


def cmd_list(args) -> int:
    query = [f"limit={args.limit}"]
    if args.state:
        query.append(f"state={args.state}")
    if args.match:
        query.append("q=" + urllib.parse.quote(args.match))
    jobs = api("GET", "/v1/jobs?" + "&".join(query))["jobs"]
    if args.json:
        print(json.dumps(jobs, indent=2))
        return 0
    for job in jobs:
        print(f"#{job['id']:<6} {job['state']:<9} {describe(job)} owner={job['owner'] or '-'}")
    if not jobs:
        print("no matching jobs")
    return 0


def cmd_artifacts(args) -> int:
    if getattr(args, "pull", None):
        return _pull_artifacts(args)
    if getattr(args, "cat", None):
        require_capabilities({"collect": "dgxq artifacts --cat"})
        qs = urllib.parse.urlencode({"path": args.cat})
        res = api("GET", f"/v1/jobs/{args.id}/artifacts?{qs}")
        if args.json:
            print(json.dumps(res, indent=2))
            return 0
        if getattr(args, "out", None):
            Path(args.out).write_text(res["text"], encoding="utf-8")
            print(f"wrote {res['bytes']} bytes to {args.out}" + (" (truncated)" if res.get("truncated") else ""))
            return 0
        sys.stdout.write(res["text"])
        if res["text"] and not res["text"].endswith("\n"):
            sys.stdout.write("\n")
        if res.get("truncated"):
            print("dgxq: artifact output was truncated", file=sys.stderr)
        return 0
    rows = api("GET", f"/v1/jobs/{args.id}/artifacts")["artifacts"]
    if args.json:
        print(json.dumps(rows, indent=2))
        return 0
    for row in rows:
        print(f"{row['bytes']:>12}  {row['path']}")
    if not rows:
        print("no artifacts (write files to $DGXQ_JOB_DIR)")
    return 0


def _pull_artifacts(args) -> int:
    """Copy every artifact of a job into a local directory, binary-safe. Paths come from the daemon's listing, and
    each one must stay inside the chosen directory."""
    require_capabilities({"artifact-pull": "dgxq artifacts --pull"})
    rows = api("GET", f"/v1/jobs/{args.id}/artifacts")["artifacts"]
    dest = Path(args.pull).expanduser().resolve()
    dest.mkdir(parents=True, exist_ok=True)
    pulled = 0
    for row in rows:
        target = (dest / row["path"]).resolve()
        if not target.is_relative_to(dest):
            print(f"dgxq: skipped {row['path']}: it would land outside {dest}", file=sys.stderr)
            continue
        data = api_raw(f"/v1/jobs/{args.id}/artifacts?" + urllib.parse.urlencode({"path": row["path"], "raw": "1"}))
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        pulled += 1
        if not args.json:
            print(f"{len(data):>12}  {target}")
    if args.json:
        print(json.dumps({"id": args.id, "dir": str(dest), "pulled": pulled}))
    elif not rows:
        print("no artifacts to pull (write files to $DGXQ_JOB_DIR)")
    return 0


def cmd_containers(args) -> int:
    """Read-only look at the Spark's containers: the list, or the recent logs of one compose service."""
    require_capabilities({"containers": "dgxq containers"})
    qs = {}
    if args.project:
        qs["project"] = args.project
    if args.logs:
        if not args.project:
            die("dgxq containers --logs SERVICE needs --project NAME to say which stack", EX_USAGE)
        qs["logs"] = args.logs
        qs["tail"] = str(args.tail)
    res = api("GET", "/v1/containers" + ("?" + urllib.parse.urlencode(qs) if qs else ""))
    if args.json:
        print(json.dumps(res, indent=2))
        return 0
    if args.logs:
        for item in res["containers"]:
            print(f"== {item['name']} ({'running' if item['running'] else 'stopped'})")
            sys.stdout.write(item["logs"])
            if item["logs"] and not item["logs"].endswith("\n"):
                sys.stdout.write("\n")
        return 0
    rows = res["containers"]
    if not rows:
        print("no containers")
        return 0
    print(f"{'NAME':<40} {'STATE':<10} {'HEALTH':<10} {'PROJECT':<18} IMAGE")
    for row in rows:
        state = "running" if row["running"] else "stopped"
        print(f"{row['name'][:40]:<40} {state:<10} {str(row['health'] or '-'):<10} "
              f"{str(row['project'] or '-')[:18]:<18} {row['image']}")
    return 0


def cmd_free(args) -> int:
    rep = api("GET", "/v1/free")
    if args.json:
        print(json.dumps(rep, indent=2))
    else:
        print(rep["brief"])
    return rep["exit_code"]


def cmd_wait_free(args) -> int:
    deadline = time.monotonic() + args.timeout
    rep = api("GET", "/v1/free")
    while rep["state"] != "free":
        if time.monotonic() >= deadline:
            print(f"timed out after {args.timeout:g}s: {rep['brief']}", file=sys.stderr)
            return 124
        if not args.quiet:
            print(f"waiting: {rep['brief']}", flush=True)
        time.sleep(min(args.interval, max(0.5, deadline - time.monotonic())))
        rep = api("GET", "/v1/free")
    print("free" if args.quiet else f"free now: {rep['brief']}")
    return 0


def _probe(name, timeout):
    req = urllib.request.Request(base_url() + "/v1/free", headers={"Authorization": f"Bearer {token()}"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.load(resp)
    except urllib.error.HTTPError as exc:
        exc.close()
        if exc.code in (401, 403):
            raise SystemExit(EX_NOPERM)
        raise _Transient(f"HTTP {exc.code}")
    except (urllib.error.URLError, OSError, ValueError) as exc:
        raise _Transient(f"cannot reach {base_url()}: {getattr(exc, 'reason', exc)}")


def probe_targets(timeout=5.0) -> list[dict]:
    """One line of state per registered target, never raising: a box that is down is a result, not an error."""
    from .. import targets
    pkg = sys.modules["dgxq.cli"]
    saved, out = pkg.ACTIVE_TARGET, []
    try:
        for name in sorted(targets.load(config_dir())):
            pkg.ACTIVE_TARGET = name
            row = {"target": name, "url": base_url_safe()}
            try:
                free = _probe(name, timeout)
                row.update(reachable=True, brief=free["brief"], exit_code=free["exit_code"])
            except _Transient as exc:
                row.update(reachable=False, brief=str(exc), exit_code=EX_UNAVAILABLE)
            except SystemExit:
                row.update(reachable=False, brief="refused: check the token and URL", exit_code=EX_NOPERM)
            out.append(row)
    finally:
        pkg.ACTIVE_TARGET = saved
    return out


def cmd_status_all(args) -> int:
    rows = probe_targets()
    if args.json:
        print(json.dumps(rows, indent=2))
        return 0
    if not rows:
        print("no targets registered; `dgxq targets add NAME URL --token-file PATH` adds one")
    for row in rows:
        print(f"{row['target']:<16} {row['brief']}")
    return 0 if any(r["reachable"] for r in rows) or not rows else EX_UNAVAILABLE


def cmd_status(args) -> int:
    if getattr(args, "all", False):
        return cmd_status_all(args)
    if args.brief:
        rep = api("GET", "/v1/free")
        if args.json:
            print(json.dumps(rep, indent=2))
        else:
            print(rep["brief"])
        return rep["exit_code"]
    data = api("GET", "/v1/status")
    if args.json:
        print(json.dumps(data, indent=2))
        return 0
    daemon = data["daemon"]
    sha = daemon.get("sha")
    sha_tag = f" ({sha})" if sha and sha != "unknown" else ""
    print(f"dgxq {daemon['version']}{sha_tag} on {daemon['host']}, up {duration(time.time() - daemon['started_at'])}")
    control = data.get("control") or "open"
    meta = data.get("control_meta") or {}
    ctrl_extra = []
    if meta.get("reason"):
        ctrl_extra.append(str(meta["reason"])[:80])
    if meta.get("actor") or meta.get("source"):
        ctrl_extra.append(f"by {meta.get('actor') or meta.get('source')}")
    if meta.get("ts"):
        try:
            ctrl_extra.append(f"{duration(time.time() - float(meta['ts']))} ago")
        except (TypeError, ValueError):
            pass
    print(f"CONTROL  {control}" + (f" ({'; '.join(ctrl_extra)})" if ctrl_extra else ""))
    for broken in data.get("stack_broken") or []:
        age = f", {duration(broken['age_s'])} ago" if broken.get("age_s") is not None else ""
        print(f"BROKEN   stack {broken['project']} blocked by #{broken['job_id']}{age} "
              f"(dgxq stacks unblock {broken['project']})")
    held = data.get("hold")
    if held:
        print(f"HOLD     {held['reason']} (until {time.strftime('%H:%M', time.localtime(held['until']))}, "
              f"{duration(held['until'] - time.time())} left; by {held.get('by') or 'admin'})")
    for booked in data.get("reservations") or []:
        start = time.strftime("%a %H:%M", time.localtime(booked["start"]))
        end = time.strftime("%H:%M", time.localtime(booked["end"]))
        when = "RESERVED" if booked["start"] <= time.time() else "RESERVED LATER"
        print(f"{when:<8} for {booked['owner']} {start} to {end}: {booked['reason']}")
    thermal = data.get("thermal") or {}
    paused_ids = set(thermal.get("paused_jobs") or [])
    if thermal.get("start_gate_closed") or paused_ids or thermal.get("hot_sources"):
        parts = []
        if thermal.get("gpu_c") is not None:
            parts.append(f"gpu={thermal['gpu_c']:.0f} C")
        if thermal.get("acpi_c") is not None:
            parts.append(f"acpi={thermal['acpi_c']:.0f} C")
        if not parts and thermal.get("temp_c") is not None:
            parts.append(f"{thermal['temp_c']:.0f} C")
        if thermal.get("mode"):
            parts.append(f"mode={thermal['mode']}")
        if thermal.get("start_gate_closed"):
            parts.append("new GPU/bench starts held")
        if paused_ids:
            parts.append("paused " + ", ".join(f"#{i}" for i in sorted(paused_ids)))
        print("THERMAL  " + " | ".join(parts))
    running = data.get("running_all") or ([data["running"]] if data["running"] else [])
    if not running:
        print("RUNNING  none (box is empty)")
    for job in running:
        note = progress.text(job)
        paused_tag = " [THERMALLY PAUSED]" if job["id"] in paused_ids else ""
        cl = (job.get("metrics") or {}).get("crash_loop")
        cl_tag = f" [CRASH-LOOP: {cl['container']} x{cl['restart_count']}]" if cl else ""
        print(f"RUNNING  {describe(job)} running {duration(job['run_s'])} lane={job.get('kind') or 'gpu'}"
              + paused_tag + cl_tag + (f" [{note}]" if note else "") + limit_text(job))
    for job in data["queued"]:
        eta = "" if job.get("eta_s") is None else f" eta ~{duration(job['eta_s'])}"
        effective = job.get("effective_priority")
        aged = f" (effective {effective})" if effective is not None and effective != job["priority"] else ""
        print(f"QUEUED   {describe(job)}{aged} position {job['position']} waiting {duration(job['queue_wait_s'])}{eta}")
    for job in data["recent"]:
        print(f"{job['state'].upper():8} {describe(job)} run {duration(job['run_s'])}"
              f" wait {duration(job['queue_wait_s'])} exit {job['exit_code']}")
        if job["state"] == "failed" and job.get("reason_tail"):
            last = job["reason_tail"].strip().splitlines()[-1:] or [""]
            print(f"         last output: {last[0][:160]}")
    disk_info = data.get("disk") or {}
    if disk_info:
        print(f"DISK     free={disk_info.get('free_mb')} MB jobs={disk_info.get('jobs_mb')} MB "
              f"staging={disk_info.get('staging_mb')} MB venvs={disk_info.get('venvs_mb')} MB "
              f"grace={disk_info.get('grace_h')}h retention={disk_info.get('retention_days')}d "
              f"cap={disk_info.get('jobs_max_mb')}MB")
        if disk_info.get("warning"):
            print(f"         {disk_info['warning']}")
    return 0


def _mark(ok, advisory: bool = False) -> str:
    if ok:
        return "ok  "
    return "WARN" if advisory else "FAIL"


def cmd_disk(args) -> int:
    require_capabilities({"disk": "dgxq disk"})
    params = []
    if getattr(args, "host", False):
        params.append("host=1")
    owner = default_owner()
    if owner:
        params.append("owner=" + urllib.parse.quote(owner, safe=""))
    q = ("?" + "&".join(params)) if params else ""
    data = api("GET", f"/v1/disk{q}")
    if args.json:
        print(json.dumps(data, indent=2))
        return 0
    parts = data.get("parts_mb") or {}
    print(f"dgxq home {data.get('home')}  free={data.get('free_mb')} MB  "
          f"state={data.get('total_state_mb')} MB")
    print("  " + "  ".join(f"{k.replace('_mb', '')}={v}" for k, v in parts.items()))
    caps = data.get("caps") or {}
    print(f"  caps: retention={caps.get('log_retention_days')}d "
          f"grace={caps.get('artifact_grace_h')}h jobs_max={caps.get('jobs_max_mb')}MB "
          f"venv_ttl={caps.get('venv_ttl_s')}s venvs_max={caps.get('venvs_max_mb')}MB "
          f"staging_max={caps.get('staging_max_mb')}MB")
    if data.get("warning"):
        print(f"  note: {data['warning']}")
    if data.get("pressure"):
        print(f"  pressure: {data['pressure']}")
    largest = data.get("largest_jobs") or []
    if largest:
        print("largest finished job dirs:")
        for row in largest:
            mine = " (mine)" if row.get("mine") else ""
            label = row.get("label") or "-"
            print(f"  #{row['id']} {row['bytes_mb']} MB  {row.get('owner') or '-'}  {label}{mine}")
    if data.get("forget_hint"):
        print(data["forget_hint"])
    host = data.get("host") or {}
    if host:
        print(f"host: level={host.get('level') or data.get('level')}  "
              f"free={host.get('free_mb')} MB  used={host.get('used_pct')}%")
        for row in (host.get("roots") or [])[:8]:
            print(f"  {row.get('mb')} MB  {row.get('path')}")
        for row in (host.get("top_home") or [])[:8]:
            print(f"  home {row.get('mb')} MB  {row.get('path')}")
    return 0


def cmd_reclaim(args) -> int:
    require_capabilities({"reclaim": "dgxq reclaim"})
    apply = bool(getattr(args, "apply", False))
    if apply and not getattr(args, "yes", False):
        print("dgxq: reclaim --apply needs --yes", file=sys.stderr)
        return EX_USAGE
    body = {
        "dry_run": not apply,
        "apply": apply,
        "yes": bool(getattr(args, "yes", False)),
        "orphans": not bool(getattr(args, "no_orphans", False)),
    }
    data = api("POST", "/v1/reclaim", body)
    if args.json:
        print(json.dumps(data, indent=2))
        return 0
    if data.get("dry_run", True) and "items" in data:
        print(f"reclaim plan  level={data.get('level')}  est_mb={data.get('est_mb')}  "
              f"delete={len(data.get('delete') or [])} keep={len(data.get('keep') or [])}")
        for item in (data.get("items") or [])[:40]:
            action = item.get("action")
            tier = item.get("tier")
            detail = item.get("path") or item.get("model") or item.get("detail") or ""
            print(f"  [{tier}] {action}  {detail}")
        if len(data.get("items") or []) > 40:
            print(f"  … {len(data['items']) - 40} more")
        print("run with: dgxq reclaim --apply --yes")
        return 0
    print(f"reclaim {'dry-run' if data.get('dry_run') else 'applied'}: "
          f"deleted={len(data.get('deleted') or [])} "
          f"errors={len(data.get('errors') or [])} "
          f"reclaimed_mb={data.get('reclaimed_mb')}")
    return 0 if not data.get("errors") else 1


def cmd_doctor(args) -> int:
    owner = default_owner()
    q = ("?owner=" + urllib.parse.quote(owner, safe="")) if owner else ""
    data = api("GET", f"/v1/doctor{q}")
    if args.json:
        print(json.dumps(data, indent=2))
        return 0 if data["ok"] else 1
    for check in data["checks"]:
        print(f"{_mark(check['ok'], bool(check.get('advisory')))} {check['name']:<28} {check['detail']}")
    print(f"lanes: gpu={data['lanes']['gpu']} light={data['lanes']['light']} bench={data['lanes']['bench']}")
    if data["pins"]:
        print("pinned: " + ", ".join(f"{p['model']} @ {p['url']}" for p in data["pins"]))
    disk_info = data.get("disk")
    if disk_info:
        parts = disk_info.get("parts_mb") or {}
        print(f"disk: free={disk_info.get('free_mb')} MB  jobs={parts.get('jobs_mb')} MB  "
              f"staging={parts.get('staging_mb')} MB  venvs={parts.get('venvs_mb')} MB  "
              f"work={parts.get('work_mb')} MB  repos={parts.get('repos_mb')} MB  "
              f"retention={disk_info.get('caps', {}).get('log_retention_days')}d "
              f"grace={disk_info.get('caps', {}).get('artifact_grace_h')}h "
              f"venv_ttl={disk_info.get('caps', {}).get('venv_ttl_s')}s")
        if disk_info.get("pressure"):
            print(f"  pressure: {disk_info['pressure']}")
        if disk_info.get("forget_hint"):
            print(f"  {disk_info['forget_hint']}")
    if data.get("recommendations"):
        print("recommendations:")
        for item in data["recommendations"]:
            print(f"  - [{item['id']}] {item['text']}")
    return 0 if data["ok"] else 1


def cmd_events(args) -> int:
    data = api("GET", f"/v1/events?limit={args.limit}" + ("&all=1" if args.all else ""))
    if args.json:
        print(json.dumps(data, indent=2))
        return 0
    for event in reversed(data["events"]):
        stamp = time.strftime("%m-%d %H:%M:%S", time.localtime(event["ts"]))
        print(f"{stamp} {event['severity']:<5} {event['kind']:<18} {event['message']}")
    return 0


def _clock(ts) -> str:
    return time.strftime("%H:%M" if time.time() - ts < 86400 else "%m-%d %H:%M", time.localtime(ts))


def job_outcome(job: dict) -> list[str]:
    """The lines that say what happened to one finished job."""
    metrics = job.get("metrics") or {}
    fallback = job["argv"][0] if job.get("argv") else ("session" if job.get("session") else "job")
    head = f"{job['state'].upper()} #{job['id']} {job.get('label') or fallback}"
    if job.get("exit_code") not in (None, 0):
        head += f" (exit {job['exit_code']})"
    lines = [head]
    ended = job.get("ended_at")
    run_s = None
    if ended and (job.get("run_started_at") or job.get("started_at")):
        run_s = ended - (job.get("run_started_at") or job["started_at"]) - (job.get("paused_s") or 0)
    wait_s = (job["started_at"] - job["queued_at"]) if job.get("started_at") else None
    parts = [f"ran {duration(run_s)}", f"waited {duration(wait_s)}"]
    if ended:
        parts.append(f"ended {_clock(ended)} ({duration(time.time() - ended)} ago)")
    lines.append("  " + ", ".join(parts) + f"; {job.get('project') or '-'}/{job.get('owner') or '-'}")
    lines.extend("  " + line for line in triage.lines(job))
    power = metrics.get("power") or {}
    if power.get("avg_power_w") is not None:
        text = f"power avg {power['avg_power_w']:g} W"
        if power.get("max_power_w") is not None:
            text += f", max {power['max_power_w']:g} W"
        if power.get("avg_busy_power_w") is not None:
            text += f", busy avg {power['avg_busy_power_w']:g} W"
        lines.append("  " + text)
    bench = metrics.get("bench")
    if bench:
        if bench.get("valid"):
            lines.append("  bench: valid")
        else:
            lines.append("  bench: INVALID")
            for reason in (bench.get("invalid_reasons") or [])[:4]:
                lines.append(f"    - {str(reason)[:200]}")
            # Partial result.json still records how far the run got (hours of work stay visible).
            if bench.get("observed_count") is not None:
                expect = bench.get("expect_count")
                extra = f" (expected {expect})" if expect is not None else ""
                lines.append(f"  observed_count: {bench['observed_count']}{extra}")
    if job["state"] != "done":
        reason = (job.get("reason") or "").strip()
        # Prefer triage summary when reason is weak multiprocessing/warning noise.
        primary = triage.primary(job) or {}
        weak_reason = bool(reason) and bool(
            re.search(r"resource_tracker|warnings\.warn|UserWarning", reason, re.I)
        )
        if reason and not weak_reason:
            lines.append(f"  reason: {reason[:240]}")
        elif primary.get("summary"):
            lines.append(f"  reason: {str(primary['summary'])[:240]}"
                         + (f" (log: {reason[:80]})" if weak_reason and reason else ""))
        elif reason:
            lines.append(f"  reason: {reason[:240]}")
        tail_lines = (job.get("reason_tail") or "").strip().splitlines()
        if tail_lines:
            from ..store import _reason_from_tail
            picked = _reason_from_tail("\n".join(tail_lines))
            last = (picked or tail_lines[-1])[:200]
            lines.append(f"  last output: {last}")
    disk_warn = (metrics.get("disk") or {}).get("warning")
    if not disk_warn:
        for note in job.get("notes") or []:
            if "can be deleted" in note or "already purged" in note:
                disk_warn = note
                break
    if disk_warn:
        lines.append(f"  disk: {disk_warn}")
    return lines


def cmd_last(args) -> int:
    require_capabilities({"last": "dgxq last"})
    query = f"limit={max(1, args.limit)}&finished=1"
    if not args.all:
        # mine=1 lets a per-owner token resolve its own owner name on the server; admin tokens fall back to owner=.
        query += "&mine=1&owner=" + urllib.parse.quote(default_owner())
    jobs = api("GET", "/v1/jobs?" + query)["jobs"]
    if args.json:
        print(json.dumps(jobs, indent=2))
        return 0 if jobs else EX_NOINPUT
    if not jobs:
        print("no finished jobs" + ("" if args.all else f" for {default_owner()} (use --all for every owner)"))
        return EX_NOINPUT
    for index, job in enumerate(jobs):
        if index:
            print()
        print("\n".join(job_outcome(job)))
    return 0


def render_digest(d: dict) -> list[str]:
    t = d["totals"]
    out = [f"dgxq digest, last {duration(d['window_s'])}" + (f", owner {d['owner']}" if d.get("owner") else "")]
    if not t["jobs"]:
        out.append("no jobs finished in this window")
    else:
        out.append(f"{t['jobs']} jobs: {t['done']} done, {t['failed']} failed, {t['cancelled']} cancelled, "
                   f"{t['lost']} lost; {duration(t['run_s'])} of run time, longest queue wait "
                   f"{duration(t['max_queue_wait_s'])}")
        if len(d["by_owner"]) > 1 or d.get("owner") is None:
            for name, row in sorted(d["by_owner"].items(), key=lambda kv: -kv[1]["run_s"]):
                out.append(f"  {name}: {row['jobs']} jobs, {row['done']} done, {row['failed'] + row['lost']} "
                           f"failed/lost, {duration(row['run_s'])}")
    if d["energy"]["jobs"]:
        out.append(f"measured energy: {d['energy']['measured_wh']:g} Wh across {d['energy']['jobs']} sampled jobs")
    b = d["benches"]
    if b["total"]:
        never_ran = b.get("never_ran") or 0
        ran_invalid = b.get("ran_invalid") or 0
        line = f"benchmarks: {b['valid']} of {b['total']} valid"
        if never_ran or ran_invalid:
            line += f"; {never_ran} never ran (failed/setup); {ran_invalid} ran but invalid"
        out.append(line)
        # List ran-but-invalid first (real bench misses); collapse never-ran under failures.
        for item in (b.get("ran_invalid_list") or [])[:5]:
            out.append(f"  INVALID (ran) #{item['id']} {item.get('label') or ''}: " + "; ".join(item["reasons"]))
        if never_ran and not (b.get("ran_invalid_list") or []):
            # Only show a sample of never-ran when there are no ran-invalid to highlight.
            for item in (b.get("never_ran_list") or b.get("invalid") or [])[:3]:
                out.append(f"  INVALID (never ran) #{item['id']} {item.get('label') or ''}: "
                           + "; ".join(item["reasons"]))
        elif never_ran:
            out.append(f"  ({never_ran} more invalid because the job never completed a measured run — see failures)")
    kinds = d.get("triage_kinds") or {}
    if kinds:
        out.append("triage: " + ", ".join(f"{k} x{v}" for k, v in kinds.items()))
    if d["failures"]:
        out.append("failures:")
        for f in d["failures"]:
            line = f"  #{f['id']} {f.get('label') or ''} {f['state']}"
            if f.get("exit_code") not in (None, 0):
                line += f" (exit {f['exit_code']})"
            if f.get("reason"):
                line += f": {str(f['reason'])[:120]}"
            out.append(line)
            if f.get("last_line"):
                out.append(f"      last output: {f['last_line'][:140]}")
            if f.get("why"):
                out.append(f"      why: {f['why']}")
    for hint in d.get("hints") or []:
        out.append(f"hint: {hint}")
    if d["attention"]:
        out.append("needs a look:")
        for a in d["attention"]:
            # dependency_blocked is rolled up; message already says the count.
            out.append(f"  {a['severity']:<5} {a['kind']} x{a['count']}, latest {_clock(a['last_ts'])}: {a['last_message']}")
    for h in d["holds"]:
        out.append(f"  hold {_clock(h['ts'])}: {h['message']}")
    if d["activity"]:
        out.append("housekeeping: " + ", ".join(f"{k} x{v}" for k, v in sorted(d["activity"].items())))
    now = d["now"]
    out.append(f"now: {len(now['running'])} running, {now['queued']} queued"
               + (f", HELD: {now['hold']['reason']}" if now.get("hold") else ""))
    return out


def cmd_digest(args) -> int:
    require_capabilities({"digest": "dgxq digest"})
    query = "since=" + urllib.parse.quote(args.since)
    if args.mark:
        query += "&mark=1"
    if args.mine:
        query += "&mine=1&owner=" + urllib.parse.quote(default_owner())
    report = api("GET", "/v1/digest?" + query)
    if args.json:
        print(json.dumps(report, indent=2))
        return 0
    print("\n".join(render_digest(report)))
    return 0


def cmd_models(args) -> int:
    require_capabilities({"models": "dgxq models"})
    data = api("GET", "/v1/models")
    if args.json:
        print(json.dumps(data, indent=2))
        return 0
    for endpoint in data["endpoints"]:
        if not endpoint["reachable"]:
            print(f"{endpoint['url']}: not answering")
            continue
        print(f"{endpoint['url']}")
        for m in endpoint["models"]:
            flags = [f for f, on in (("resident", m["resident"]), ("pinned", m["pinned"]),
                                     ("keep-warm", m["keep_warm"]), ("not installed", not m["installed"])) if on]
            print(f"  {m['name']:<32} {m['size_mb']:>8} MB  {' '.join(flags)}")
        if not endpoint["models"]:
            print("  no models")
    holders = data.get("gpu_processes")
    if holders is None:
        print("GPU processes: unreadable (nvidia-smi failed)")
    elif holders:
        print("GPU processes:")
        for h in holders:
            mine = f" job #{h['job']}" if h.get("job") else (" (from an earlier job)" if h.get("from_a_job") else "")
            orphan = f"  ORPHAN: {h['why']}, not stopped (dgxq never kills a process it did not start)" \
                if h.get("orphan") else ""
            print(f"  {h['runtime']:<10} pid {h['pid']:<8} {h['mb'] or 0:>8.0f} MB  "
                  f"{h['model'] or h['name']}{mine}{orphan}")
    else:
        print("GPU processes: none")
    if data.get("ram_available_mb") is not None:
        print(f"RAM available: {data['ram_available_mb']} MB")
    return 0


def cmd_fit(args) -> int:
    require_capabilities({"models": "dgxq fit"})
    query = "model=" + urllib.parse.quote(args.model) + f"&extra_mb={args.extra_mb}"
    if args.url:
        query += "&url=" + urllib.parse.quote(args.url)
    report = api("GET", "/v1/fit?" + query)
    code = {"fits": 0, "already_resident": 0, "does_not_fit": 1, "unknown_model": EX_NOINPUT,
            "unreachable": EX_UNAVAILABLE, "unknown": EX_UNAVAILABLE}[report["verdict"]]
    if args.json:
        print(json.dumps(report, indent=2))
        return code
    v = report["verdict"]
    if v == "already_resident":
        print(f"{args.model} is already loaded; it needs no more room")
    elif v in ("fits", "does_not_fit"):
        word = "fits" if v == "fits" else "does NOT fit"
        extra = f" + {report['extra_mb']:.0f} MB for context" if report["extra_mb"] else ""
        print(f"{args.model} {word}: needs {report['size_mb']} MB{extra}, {report['available_mb']} MB available "
              f"({report['headroom_mb']:+d} MB)")
    elif v == "unknown_model":
        print(f"{args.model} is not installed at {report['url']}; `dgxq pull {args.model}` installs it")
    elif v == "unreachable":
        print("no Ollama endpoint answered")
    else:
        print("available memory could not be read")
    return code


def cmd_pull(args) -> int:
    require_capabilities({"models": "dgxq pull"})
    body = {"model": args.model, "owner": args.owner or default_owner(),
            "keep": bool(getattr(args, "keep", False))}
    if args.url:
        body["url"] = args.url
    if getattr(args, "estimated_mb", None) is not None:
        body["estimated_mb"] = args.estimated_mb
    job = api("POST", "/v1/pull", body)
    print(f"dgxq: queued {describe(job)}", file=sys.stderr)
    if args.no_wait:
        print(job["id"])
        return 0
    return follow(job["id"], show_logs=True)


def render_usage(data: dict, rate: float | None) -> list[str]:
    t = data["totals"]
    days = (data["until"] - data["since"]) / 86400
    lines = [f"usage over the last {days:.1f} days, by {data['by']}: {t['jobs']} jobs ({t['failed']} not done), "
             f"{t['gpu_hours']:.2f} GPU-hours"]
    share = t["measured_share"]
    if t["gpu_hours"]:
        lines.append(f"energy: {t['energy_kwh']:.3f} kWh measured, covering "
                     + ("none" if not share else f"{100 * share:.0f}%") + " of the GPU-hours "
                     "(only --timed and --bench jobs are sampled)")
    if data["idle_w"]:
        lines.append(f"idle box: {data['idle_w']:.0f} W ({data['idle_source']}); "
                     f"energy above idle: {t['net_kwh']:.3f} kWh")
    else:
        lines.append("idle box: not measured yet (a valid --bench records it, or set DGXQ_IDLE_W), so no net energy")
    if rate is not None and t["energy_kwh"]:
        lines.append(f"cost at {rate:g} per kWh: {t['energy_kwh'] * rate:.2f} measured"
                     + (f", {t['net_kwh'] * rate:.2f} above idle" if t["net_kwh"] is not None else ""))
    if data["rows"]:
        lines.append("")
        lines.append(f"{data['by']:<28} {'jobs':>5} {'failed':>6} {'GPU h':>8} {'light h':>8} {'kWh':>8} {'net kWh':>8} "
                     f"{'covered':>8}")
        for r in data["rows"]:
            net = "-" if r["net_kwh"] is None else f"{r['net_kwh']:.3f}"
            cov = "-" if r["measured_share"] is None else f"{100 * r['measured_share']:.0f}%"
            lines.append(f"{r['key'][:28]:<28} {r['jobs']:>5} {r['failed']:>6} {r['gpu_hours']:>8.2f} "
                         f"{r['light_hours']:>8.2f} {r['energy_kwh']:>8.3f} {net:>8} {cov:>8}")
    return lines


def cmd_usage(args) -> int:
    require_capabilities({"usage": "dgxq usage"})
    data = api("GET", f"/v1/usage?since={urllib.parse.quote(args.since)}&by={urllib.parse.quote(args.by)}")
    if args.json:
        print(json.dumps(data, indent=2))
    elif args.csv:
        cols = ("key", "jobs", "failed", "gpu_hours", "light_hours", "measured_hours",
                "energy_kwh", "net_kwh", "avg_wait_s")
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n")
        writer.writerow(cols)
        for r in data["rows"]:
            writer.writerow(["" if r[k] is None else r[k] for k in cols])
        sys.stdout.write(buf.getvalue())
    else:
        print("\n".join(render_usage(data, args.rate)))
    return 0


def cmd_stacks(args) -> int:
    require_capabilities({"stack": "dgxq stacks"})
    action = getattr(args, "action", None) or "list"
    if action == "list":
        rows = api("GET", "/v1/stacks")["stacks"]
        if args.json:
            print(json.dumps(rows, indent=2))
            return 0
        if not rows:
            print("no stacks started by dgxq")
            return 0
        for row in rows:
            who = ", ".join(f"#{h['id']} ({h['state']})" for h in row["holders"]) or "nobody"
            owned = "started by dgxq" if row.get("started_by_dgxq") else "was already running"
            print(f"{row['project']}: {owned}, needed by {who}")
        return 0
    if not args.project:
        die(f"dgxq stacks {action} needs a PROJECT name")
    if action == "check":
        if not args.file:
            die("dgxq stacks check needs --file COMPOSE_PATH on the Spark")
        require_capabilities({"stack-check": "dgxq stacks check"})
        body = {"project": args.project, "file": args.file}
        if args.env_file:
            body["env_file"] = args.env_file
        result = api("POST", "/v1/stacks/check", body)
        if args.json:
            print(json.dumps(result, indent=2))
        else:
            if result.get("ok"):
                print(f"{args.project}: host contract ok")
            else:
                print(f"{args.project}: problems:")
                for p in result.get("problems") or []:
                    print(f"  - {p}")
        return 0 if result.get("ok") else 1
    require_capabilities({"stack-lifecycle": f"dgxq stacks {action}"})
    if action == "down":
        body = {"project": args.project, "force": bool(args.force)}
        if args.file:
            body["file"] = args.file
        if args.env_file:
            body["env_file"] = args.env_file
        result = api("POST", "/v1/stacks/down", body)
    elif action == "unblock":
        require_capabilities({"stack-unblock": "dgxq stacks unblock"})
        result = api("POST", "/v1/stacks/unblock", {"project": args.project})
    elif action == "build":
        if not args.file:
            die("dgxq stacks build needs --file COMPOSE_PATH on the Spark")
        require_capabilities({"stack-no-build": "dgxq stacks build"})
        body = {"project": args.project, "file": args.file, "timeout": getattr(args, "timeout", 3600.0)}
        if args.env_file:
            body["env_file"] = args.env_file
        result = api("POST", "/v1/stacks/build", body)
    else:  # recreate
        if not args.file:
            die("dgxq stacks recreate needs --file COMPOSE_PATH on the Spark")
        require_capabilities({"stack-recreate": "dgxq stacks recreate"})
        body = {"project": args.project, "file": args.file, "wait": args.wait, "force": bool(args.force)}
        if args.env_file:
            body["env_file"] = args.env_file
        result = api("POST", "/v1/stacks/recreate", body)
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        extra = ""
        if result.get("up_s") is not None:
            extra = f" in {result.get('up_s')}s"
        elif result.get("build_s") is not None:
            extra = f" in {result.get('build_s')}s"
        print(f"{result.get('project')}: {result.get('action')}{extra}")
        if result.get("why"):
            print(f"  {result['why']}")
        if result.get("still_missing"):
            print(f"  still missing: {', '.join(result['still_missing'][:8])}")
    return 0 if result.get("action") not in ("failed",) else 1


def _finished_job(job_id: int) -> dict:
    job = api("GET", f"/v1/jobs/{job_id}")
    if job.get("session"):  # a session's report lists its steps, which the job record does not carry
        job["steps"] = api("GET", f"/v1/sessions/{job_id}").get("steps") or []
    return job


def cmd_report(args) -> int:
    from .. import report
    job = _finished_job(args.id)
    if args.json:
        print(json.dumps(report.summary(job), indent=2))
    else:
        print(report.render(job), end="")
    return 0


def cmd_compare(args) -> int:
    from .. import report
    result = report.compare(_finished_job(args.a), _finished_job(args.b))
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print(report.render_compare(result), end="")
    return 0


def cmd_history(args) -> int:
    from .. import report
    require_capabilities({"history": "dgxq history"})
    jobs = api("GET", f"/v1/jobs?finished=1&limit={max(1, args.limit)}&label=" + urllib.parse.quote(args.label))["jobs"]
    if args.json:
        print(json.dumps(report.history(jobs), indent=2))
        return 0 if jobs else EX_NOINPUT
    if not jobs:
        print(f"no finished jobs labelled {args.label!r}")
        return EX_NOINPUT
    print(report.render_history(args.label, report.history(jobs)), end="")
    return 0


def cmd_pins(args) -> int:
    data = api("GET", "/v1/pins")
    if args.json:
        print(json.dumps(data, indent=2))
        return 0
    for pin in data["pins"]:
        print(f"{pin['model']} @ {pin['url']}")
    if not data["pins"]:
        print("no pins")
    return 0


def cmd_why_busy(args) -> int:
    """Name every foreign GPU process: what it is, where it runs, and how long. Read-only; nothing is stopped."""
    data = api("GET", "/v1/why-busy")
    if args.json:
        print(json.dumps(data, indent=2))
        return 0 if not data["holders"] else 21
    if not data["readable"]:
        print("GPU processes cannot be read on this machine (nvidia-smi is unavailable): nothing to name")
        return 23
    if not data["holders"]:
        print("no foreign process holds the GPU: nothing outside the queue is in the way")
        return 0
    for holder in data["holders"]:
        label = "ORPHAN" if holder.get("orphan") else "FOREIGN"
        print(f"{label}  {holder['sentence']}")
        if holder.get("cmdline"):
            print(f"         command: {holder['cmdline']}")
        if holder.get("parent_cmdline"):
            print(f"         started by: {holder['parent_cmdline']}")
        if holder.get("why"):
            print(f"         why it counts: {holder['why']}")
    print("dgxq never stops a process it did not start. If it is yours, stop it; if it is someone else's, ask them.")
    print("A bench waits for a quiet box (--bench-wait S, default 600) and is refused if it stays busy.")
    return 21


def cmd_watch(args) -> int:
    """Redraw the status every few seconds until Ctrl-C. --once prints a single frame for a status bar or a script."""
    interval = max(1.0, float(args.interval))
    tty = sys.stdout.isatty() and not args.once
    try:
        while True:
            if tty:
                sys.stdout.write("\033[H\033[2J")
            print(f"dgxq watch  {time.strftime('%H:%M:%S')}  (every {interval:g}s; Ctrl-C to stop)")
            try:
                cmd_status(argparse.Namespace(all=False, brief=False, json=False))
            except SystemExit as exc:  # the daemon is unreachable: say so and keep watching
                print(f"daemon not answering (exit {exc.code}); retrying")
            sys.stdout.flush()
            if args.once:
                return 0
            time.sleep(interval)
    except KeyboardInterrupt:
        return 0
