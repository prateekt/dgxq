"""Queued workflow sessions (`dgxq session start|exec|end|list|show`)."""

from __future__ import annotations

import json
import os
import re
import sys
import time

from .. import triage
from .client import (
    EX_USAGE,
    call_api as api,
    call_base_url as base_url,
    default_owner,
    default_project,
    die,
    exit_code_for,
    is_local,
    require_capabilities,
    resolve_workspace_and_stack,
    teardown_note,
    workspace_project,
)

EXTRACT_NOTE = (
    "containers this session starts are removed when it ends ({ends}). Extract what you need first, inside a step: "
    "dgxq session exec {id} --shell 'docker cp CONTAINER:/path \"$DGXQ_JOB_DIR/\"' (or --collect at start), then read "
    "it with `dgxq artifacts {id}`. Release the session with `dgxq session end {id}` when you are done."
)


def cmd_session_start(args) -> int:
    needs = {"session": "dgxq session"}
    if args.checkout:
        needs["checkout"] = "--checkout"
    if args.needs_stack:
        needs["stack"] = "--needs-stack"
    if args.collect:
        needs["collect"] = "--collect"
    if args.check or args.dry_run:
        needs["check"] = "--check" if args.check else "--dry-run"
    if args.reason and not args.hold:
        die("--reason is for a held session: add --hold")
    if args.hold:
        needs["held-session"] = "--hold"
        if not args.reason:
            die("--hold needs --reason TEXT, so whoever looks at `dgxq status` can tell why this is held")
        if args.idle is not None:
            die("a held session has no idle close: it stays until `dgxq session end` or --ttl. Drop --idle")
    require_capabilities(needs)

    local = is_local(base_url())
    checkout, stack, cwd, env = resolve_workspace_and_stack(args, local=local)
    if not args.checkout and args.cwd and local:
        cwd = os.path.abspath(args.cwd)
    session_cfg: dict = {}
    if args.idle is not None:
        session_cfg["idle_s"] = args.idle
    if args.ttl is not None:
        session_cfg["ttl_s"] = args.ttl
    if args.hold:
        session_cfg["hold"] = True
        session_cfg["reason"] = args.reason

    body = {
        "argv": [],
        "cwd": cwd,
        "env": env,
        "label": args.label or (stack["project"] if stack else "session"),
        "project": args.project or os.environ.get("DGXQ_PROJECT") or (
            workspace_project(checkout) if checkout else (default_project(cwd) if cwd else None)),
        "checkout": checkout,
        "requirements": args.requirements,
        "stack": stack,
        "owner": args.owner or default_owner(),
        "priority": args.priority,
        "kind": "light" if args.hold else "gpu",
        "timed": bool(args.timed),
        "model": args.model,
        "ollama_url": args.ollama_url,
        "collect": args.collect or None,
        "session": session_cfg,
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
            for item in result["problems"]:
                print(f"dgxq: problem: {item}", file=sys.stderr)
        return 0 if result["ok"] else EX_USAGE

    job = api("POST", "/v1/jobs", body)
    job_id = job["id"]
    if args.hold or stack:
        ends = ("at --ttl or when you release it" if args.hold else "when it ends: `session end`, idle or --ttl")
        print("dgxq: note: " + EXTRACT_NOTE.format(ends=ends, id=job_id), file=sys.stderr)
    if not args.wait:
        if args.json:
            print(json.dumps(job, indent=2))
        else:
            print(job_id)
        return 0

    status = api("GET", "/v1/status")
    ahead = max(0, len(status["queued"]) - 1 + len(status.get("running_all") or []))
    print(f"dgxq: queued session #{job_id} {job['label']} ({ahead} ahead); waiting until ready...",
          file=sys.stderr, flush=True)
    delay = 0.2
    while True:
        current = api("GET", f"/v1/sessions/{job_id}")
        sess = (current.get("metrics") or {}).get("session") or {}
        if sess.get("ready"):
            if args.json:
                print(json.dumps(current, indent=2))
            else:
                print(job_id)
            return 0
        if current["state"] in ("done", "failed", "cancelled", "lost"):
            msg = current.get("reason") or current["state"]
            print(f"dgxq: session #{job_id} ended before becoming ready ({current['state']}: {msg})", file=sys.stderr)
            for line in triage.lines(current):
                print(f"dgxq: {line}", file=sys.stderr)
            return exit_code_for(current) or 1
        time.sleep(delay)
        delay = min(1.0, delay * 1.4)


def cmd_session_exec(args) -> int:
    require_capabilities({"session": "dgxq session"})
    command = list(args.command)
    if command and command[0] == "--":
        command = command[1:]
    if not command:
        die("no command given. Usage: dgxq session exec <id> -- <command>")
    if args.shell or (len(command) == 1 and re.search(r"\s", command[0])):
        command = ["bash", "-lc", " ".join(command)]
    env = {}
    for pair in args.env or []:
        if "=" not in pair:
            die(f"--env expects KEY=VALUE, got {pair!r}")
        k, v = pair.split("=", 1)
        env[k] = v
    step = api("POST", f"/v1/sessions/{args.id}/exec", {
        "argv": command,
        "cwd": args.cwd,
        "env": env,
        "timeout": args.timeout,
    })
    step_id = step["id"]
    if args.no_wait:
        if args.json:
            print(json.dumps(step, indent=2))
        else:
            print(step_id)
        return 0

    offset = 0
    delay = 0.15
    while True:
        got_data = False
        terminal = False
        while True:
            chunk = api("GET", f"/v1/sessions/{args.id}/steps/{step_id}/logs?offset={offset}")
            terminal = bool(chunk.get("terminal"))
            if chunk["data"]:
                if not args.json:
                    sys.stdout.write(chunk["data"])
                    sys.stdout.flush()
                got_data = True
            if chunk["next"] == offset:
                break
            offset = chunk["next"]
        if terminal:
            break
        delay = 0.15 if got_data else min(0.6, delay * 1.5)
        time.sleep(delay)

    final = api("GET", f"/v1/sessions/{args.id}/steps/{step_id}")
    if args.json:
        print(json.dumps(final, indent=2))
    if final.get("reason") and final["state"] != "done":
        print(f"dgxq: step {final['seq']} {final['state']}: {final['reason']}", file=sys.stderr)
    _expiry_reminder(args.id)
    return exit_code_for(final)


def _expiry_reminder(session_id: int) -> None:
    """After a step, say so when the session is close to its time limit: its containers go with it."""
    try:
        info = (api("GET", f"/v1/sessions/{session_id}").get("metrics") or {}).get("session") or {}
    except SystemExit:
        return
    left = info.get("ttl_left_s")
    if left is not None and left <= 900:
        print(f"dgxq: note: session #{session_id} ends in {int(left // 60)} min and its containers are removed "
              "then. Extract what you need now (docker cp into $DGXQ_JOB_DIR), or end it yourself.", file=sys.stderr)


def cmd_session_end(args) -> int:
    require_capabilities({"session": "dgxq session"})
    res = api("POST", f"/v1/sessions/{args.id}/end", {})
    if args.no_wait or res["state"] in ("done", "failed", "cancelled", "lost"):
        if args.json:
            print(json.dumps(res, indent=2))
        else:
            print(f"session #{args.id}: {res['state']}")
        return 0
    delay = 0.2
    while True:
        current = api("GET", f"/v1/sessions/{args.id}")
        if current["state"] in ("done", "failed", "cancelled", "lost"):
            if args.json:
                print(json.dumps(current, indent=2))
            else:
                arts = api("GET", f"/v1/jobs/{args.id}/artifacts")["artifacts"]
                extra = f", {len(arts)} artifact(s) saved (`dgxq artifacts {args.id}`)" if arts else ""
                print(f"session #{args.id}: {current['state']}{extra}")
                note = teardown_note(current)
                if note:
                    print(f"dgxq: note: {note}", file=sys.stderr)
                print(f"dgxq: results and metrics: `dgxq report {args.id}`", file=sys.stderr)
                from .. import disk as disk_mod
                for line in disk_mod.footer_lines(current):
                    print(line, file=sys.stderr)
            return 0
        time.sleep(delay)
        delay = min(1.0, delay * 1.4)


def cmd_session_list(args) -> int:
    require_capabilities({"session": "dgxq session"})
    rows = api("GET", f"/v1/sessions?limit={args.limit}")["sessions"]
    if args.json:
        print(json.dumps(rows, indent=2))
        return 0
    if not rows:
        print("no sessions")
        return 0
    for row in rows:
        steps = row.get("step_count") if row.get("step_count") is not None else len(row.get("steps") or [])
        stack_name = (row.get("stack") or {}).get("project") or "-"
        held = f" HELD ({(row.get('session') or {}).get('reason')})" if (row.get("session") or {}).get("hold") else ""
        print(f"#{row['id']:<6} {row['state']:<10} {row['label'] or '-':<24} stack={stack_name:<18} "
              f"steps={steps} owner={row.get('owner') or 'anon'}{held}")
    return 0


def cmd_session_show(args) -> int:
    require_capabilities({"session": "dgxq session"})
    row = api("GET", f"/v1/sessions/{args.id}")
    if args.json:
        print(json.dumps(row, indent=2))
        return 0
    print(f"session #{row['id']} ({row['state']}) label={row['label']} owner={row.get('owner') or 'anon'}")
    if row.get("stack"):
        print(f"stack: {row['stack'].get('project')} ({row['stack'].get('file')})")
    if row.get("session"):
        spec = row["session"]
        if spec.get("hold"):
            left = ((row.get("metrics") or {}).get("session") or {}).get("ttl_left_s")
            print(f"HELD until released: {spec.get('reason')} (ttl {spec.get('ttl_s')}s"
                  + (f", {int(left)}s left" if left is not None and row["state"] == "running" else "") + ")")
        else:
            print(f"limits: idle={spec.get('idle_s')}s ttl={spec.get('ttl_s')}s")
    if row.get("reason"):
        print(f"reason: {row['reason']}")
    for step in row.get("steps") or []:
        print(f"  step {step['seq']:03d} [{step['state']:<9}] exit={step['exit_code']}  {' '.join(step['argv'])}")
    return 0
