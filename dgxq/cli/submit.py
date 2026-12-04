"""Job submission, waiting, log streaming, heartbeats, cancellation, and in-job progress/stage markers."""

from __future__ import annotations

import json
import os
import re
import sys
import threading
import time

from .. import progress, triage
from .client import (
    EX_NOINPUT,
    EX_NOPERM,
    EX_USAGE,
    call_api as api,
    call_base_url as base_url,
    default_owner,
    default_project,
    describe,
    die,
    duration,
    exit_code_for,
    is_local,
    require_capabilities,
    resolve_workspace_and_stack,
    workspace_project,
)


def _needs(args, kind: str) -> dict:
    """Daemon capabilities this submission depends on, mapped to the flag that needs each."""
    needs = {}
    if kind == "bench":
        needs["bench"] = "--bench"
    elif kind == "light":
        needs["lanes"] = "--no-gpu"
    if args.require_input:
        needs["inputs"] = "--require-input"
    if args.expect_count is not None:
        needs["inputs"] = "--expect-count"
    if args.after:
        needs["after"] = "--after"
    if args.idem:
        needs["idem"] = "--idem"
    if args.lease or args.max_wait:
        needs["lease"] = "--lease/--max-wait"
    if args.resumable:
        needs["resumable"] = "--resumable"
    if args.stall_timeout:
        needs["stall"] = "--stall-timeout"
    if args.keep_warm:
        needs["keepwarm"] = "--keep-warm"
    if args.notify:
        needs["notify"] = "--notify"
    if args.checkout:
        needs["checkout"] = "--checkout"
    if args.needs_stack:
        needs["stack"] = "--needs-stack"
    if getattr(args, "collect", None):
        needs["collect"] = "--collect"
    if args.check or args.dry_run:
        needs["check"] = "--check" if args.check else "--dry-run"
    return needs


def cmd_submit(args, wait: bool = False) -> int:
    command = list(args.command)
    if command and command[0] == "--":
        command = command[1:]
    if not command:
        die("no command given. Usage: dgxq submit [options] -- <command>")
    if args.shell or len(command) == 1 and re.search(r"\s", command[0]):
        command = ["bash", "-lc", " ".join(command)]
    if args.bench and args.no_gpu:
        die("--bench and --no-gpu are different lanes; pick one")
    if not args.bench and (args.allow_noisy or args.bench_wait is not None or args.expect_count is not None):
        die("--allow-noisy, --bench-wait and --expect-count only apply to --bench jobs")
    if args.bench and args.resumable:
        die("--resumable does not apply to --bench jobs: a bench never resumes")
    if args.max_attempts is not None and not args.resumable:
        die("--max-attempts only applies with --resumable")
    if args.keep_warm and not args.model:
        die("--keep-warm keeps a model resident, so it needs --model")

    local = is_local(base_url())
    require_inputs = []
    for spec in args.require_input or []:
        path, sep, digest = spec.rpartition(":")
        if sep and len(digest) == 64:
            spec = f"{os.path.abspath(path)}:{digest}" if local else spec
        elif local:
            spec = os.path.abspath(spec)
        require_inputs.append(spec)
    kind = "bench" if args.bench else "light" if args.no_gpu else "gpu"
    require_capabilities(_needs(args, kind))

    checkout, stack, cwd, env = resolve_workspace_and_stack(args, local=local)
    after_ids = []
    for chunk in args.after or []:
        for item in chunk.split(","):
            if item.strip():
                if not item.strip().isdigit():
                    die(f"--after takes job ids, got {item!r}")
                after_ids.append(int(item))
    body = {
        "after_ids": after_ids or None,
        "argv": command,
        "cwd": cwd,
        "env": env,
        "label": args.label or (command[2].split()[0] if command[:2] == ["bash", "-lc"] and command[2].split()
                                else os.path.basename(command[0])),
        "project": args.project or os.environ.get("DGXQ_PROJECT") or (
            workspace_project(checkout) if checkout else (default_project(cwd) if cwd else None)),
        "checkout": checkout,
        "requirements": args.requirements,
        "stack": stack,
        "owner": args.owner or default_owner(),
        "priority": args.priority,
        "timeout": args.timeout,
        "stall_timeout": args.stall_timeout,
        "resumable": args.resumable,
        "max_attempts": args.max_attempts,
        "idem_key": args.idem,
        "lease_s": args.lease,
        "max_wait": args.max_wait,
        "timed": args.timed,
        "kind": kind,
        "allow_noisy": bool(args.allow_noisy),
        "bench_wait": args.bench_wait,
        "expect_count": args.expect_count,
        "require_inputs": require_inputs,
        "model": args.model,
        "keep_warm": args.keep_warm,
        "notify": bool(args.notify),
        "ollama_url": args.ollama_url,
        "collect": args.collect or None,
        "check": bool(args.check or args.dry_run),
        "dry_run": bool(args.dry_run),
    }
    if args.dry_run:
        result = api("POST", "/v1/jobs", body)
        if args.json:
            print(json.dumps(result, indent=2))
        elif result["ok"]:
            print("dgxq: preflight ok: nothing in the way (nothing was queued)")
        else:
            print("dgxq: preflight found problems (nothing was queued):", file=sys.stderr)
            for problem in result["problems"]:
                print(f"  - {problem}", file=sys.stderr)
        return 0 if result["ok"] else EX_USAGE
    job = api("POST", "/v1/jobs", body)
    status = api("GET", "/v1/status")
    ahead = len(status["queued"]) - 1 + len(status.get("running_all") or [])
    print(f"dgxq: queued {describe(job)}; {max(ahead, 0)} ahead", file=sys.stderr)
    if kind == "bench":
        print("dgxq: bench runs alone: waits for the box to empty, blocks other lanes until done",
              file=sys.stderr)
    if wait or args.wait:
        if args.lease:
            return _follow_with_lease(job["id"], args.lease)
        return follow(job["id"], show_logs=True)
    if args.json:
        print(json.dumps(job))
    else:
        print(job["id"])
    return 0


def _follow_with_lease(job_id: int, lease: float) -> int:
    """Attached waits keep the job's lease alive. Keep retrying across brief network blips."""
    stop = threading.Event()
    interval = max(1.0, lease / 3)

    def beat() -> None:
        while not stop.wait(interval):
            try:
                api("POST", f"/v1/jobs/{job_id}/heartbeat", {})
            except SystemExit as exc:
                if exc.code in (EX_NOINPUT, EX_NOPERM, EX_USAGE):
                    return
                # Transient failure: stay alive and try again on the next beat.

    thread = threading.Thread(target=beat, daemon=True, name="dgxq-heartbeat")
    thread.start()
    try:
        return follow(job_id, show_logs=True)
    finally:
        stop.set()


def cmd_heartbeat(args) -> int:
    result = api("POST", f"/v1/jobs/{args.id}/heartbeat", {})
    if args.json:
        print(json.dumps(result))
    else:
        print(f"#{result['id']}: heartbeat {time.strftime('%H:%M:%S', time.localtime(result['heartbeat_at']))}")
    return 0


def follow(job_id: int, show_logs: bool) -> int:
    offset = 0
    announced = False
    delay = 0.25
    while True:
        job = api("GET", f"/v1/jobs/{job_id}")
        if job["state"] != "queued" and not announced:
            print(f"dgxq: #{job_id} started after {duration(job['queue_wait_s'])} in queue",
                  file=sys.stderr)
            announced = True
        got_data = False
        drained = False
        while show_logs and job["state"] != "queued" and not drained:
            chunk = api("GET", f"/v1/jobs/{job_id}/logs?offset={offset}")
            if chunk["data"]:
                sys.stdout.write(chunk["data"])
                sys.stdout.flush()
                got_data = True
            drained = chunk["next"] == offset
            offset = chunk["next"]
        if job["state"] in ("done", "failed", "cancelled", "lost"):
            job = api("GET", f"/v1/jobs/{job_id}")
            summary = (f"dgxq: #{job_id} {job['state']} exit={job['exit_code']} "
                       f"queue_wait={duration(job['queue_wait_s'])} run={duration(job['run_s'])}"
                       f" isolation={job.get('isolation', 'shared')}")
            if job.get("reason"):
                summary += f" ({job['reason']})"
            print(summary, file=sys.stderr)
            for line in triage.lines(job):
                print(f"dgxq: {line}", file=sys.stderr)
            power = job.get("metrics", {}).get("power")
            if power:
                print("dgxq: power " + json.dumps(power), file=sys.stderr)
            bench = job.get("metrics", {}).get("bench")
            if bench:
                verdict = "valid" if bench.get("valid") else "INVALID: " + "; ".join(bench.get("invalid_reasons", []))
                print(f"dgxq: bench {verdict} (isolation={job.get('isolation')})", file=sys.stderr)
            return exit_code_for(job)
        delay = 0.25 if got_data else min(1.0, delay * 1.5)
        time.sleep(delay)


def cmd_wait(args) -> int:
    return follow(args.id, show_logs=not args.quiet)


def cmd_logs(args) -> int:
    if args.follow:
        return follow(args.id, show_logs=True)
    offset = 0
    while True:
        chunk = api("GET", f"/v1/jobs/{args.id}/logs?offset={offset}")
        sys.stdout.write(chunk["data"])
        if chunk["next"] == offset:
            return 0
        offset = chunk["next"]


def cmd_cancel(args) -> int:
    result = api("POST", f"/v1/jobs/{args.id}/cancel")
    if args.json:
        print(json.dumps(result))
    else:
        print(f"#{result['id']}: {result['state']}")
    return 0


def cmd_progress(args) -> int:
    """Tell the queue how far this job is. Like `stage`, it does nothing outside a job, so a script can call it
    unconditionally and run unchanged on a laptop."""
    path = args.file or os.environ.get("DGXQ_PROGRESS")
    if not path:
        print("dgxq progress: not inside a dgxq job (DGXQ_PROGRESS is not set); nothing recorded", file=sys.stderr)
        return 0
    if args.percent is None and args.done is None and not args.message:
        die("give a percent, --done and --total, or --message")
    if (args.done is None) != (args.total is None):
        die("--done and --total go together")
    try:
        progress.write(path, percent=args.percent, message=args.message, done=args.done, total=args.total)
    except OSError as exc:
        print(f"dgxq progress: cannot write {path}: {exc}", file=sys.stderr)
        return 1
    return 0


def cmd_stage(args) -> int:
    """Mark the start of a stage of this job. Outside a dgxq job there is nowhere to write, which is not an error:
    the same script then runs unchanged on a laptop."""
    from .. import stages
    path = args.file or os.environ.get("DGXQ_STAGE_FILE")
    if not path:
        print("dgxq stage: not inside a dgxq job (DGXQ_STAGE_FILE is not set); nothing recorded", file=sys.stderr)
        return 0
    try:
        stages.mark(args.name, path)
    except OSError as exc:
        print(f"dgxq stage: cannot write {path}: {exc}", file=sys.stderr)
        return 1
    return 0
