"""Operator and admin CLI commands: owners, holds, stop-all, reservations, pins, control, targets, serve."""

from __future__ import annotations

import json
import os
import sys
import time
from urllib.parse import quote

from .client import (
    EX_NOINPUT,
    EX_USAGE,
    call_api as api,
    config_dir,
    default_actor,
    default_owner,
    die,
    require_capabilities,
)


def cmd_owner(args) -> int:
    if args.action in ("add", "revoke") and not args.name:
        die(f"usage: dgxq owner {args.action} NAME", EX_USAGE)
    if args.action == "add":
        result = api("POST", "/v1/owners", {"name": args.name})
        print(result["token"])
        print(f"owner {result['name']} created; the token is shown once. Set DGXQ_TOKEN to it for that owner.",
              file=sys.stderr)
    elif args.action == "revoke":
        result = api("POST", "/v1/owners", {"name": args.name, "action": "revoke"})
        print(f"owner {args.name} " + ("revoked" if result["revoked"] else "had no active token"))
    else:
        for owner in api("GET", "/v1/owners")["owners"]:
            state = "revoked" if owner["revoked"] else "active"
            print(f"{owner['name']:<24} {state}")
    return 0


def cmd_hold(args) -> int:
    if args.release:
        released = api("POST", "/v1/hold", {"action": "release"})["released"]
        print("hold released" if released else "no hold was set")
        return 0
    if args.duration is None or not args.reason:
        die("hold needs --for DURATION and --reason TEXT (or --release)", EX_USAGE)
    held = api("POST", "/v1/hold", {"action": "set", "seconds": args.duration, "reason": args.reason})["hold"]
    print(f"box held until {time.strftime('%a %H:%M', time.localtime(held['until']))}: {held['reason']}")
    print("agent starts wait behind the hold; queued jobs are kept. Release with: dgxq hold --release")
    return 0


def cmd_stop_all(args) -> int:
    http_timeout = max(60.0, float(args.timeout or 45.0) + 30.0)
    report = api("POST", "/v1/stop-all", {"cleanup": args.cleanup, "timeout": args.timeout}, timeout=http_timeout)
    if args.json:
        print(json.dumps(report, indent=2))
        return 0
    print(f"cancelled queued: {', '.join('#%d' % i for i in report['cancelled']) or 'none'}")
    print(f"cancelling running: {', '.join('#%d' % i for i in report['cancelling']) or 'none'}")
    if args.cleanup:
        if report["running_left"]:
            print(f"still running after {args.timeout:g}s: {', '.join('#%d' % i for i in report['running_left'])}")
            return 1
        cleanup = report["cleanup"] or {}
        if not cleanup:
            print("cleanup skipped (the box was not empty)")
        else:
            print(f"cleanup: unloaded {len(cleanup.get('unloaded', []))} model(s), "
                  f"stopped {len(cleanup.get('stopped', []))} container(s)")
    return 0


def cmd_targets(args) -> int:
    from .. import targets
    try:
        if args.action == "add":
            if not (args.name and args.url):
                die("usage: dgxq targets add NAME URL [--token-file PATH | --token-env VAR] [--note TEXT]")
            entry = targets.add(config_dir(), args.name, args.url, args.token_file, args.token_env, args.note)
            print(f"target {args.name} -> {entry['url']}")
            return 0
        if args.action == "remove":
            if not args.name:
                die("usage: dgxq targets remove NAME")
            if not targets.remove(config_dir(), args.name):
                die(f"no target named {args.name}", EX_NOINPUT)
            print(f"target {args.name} removed")
            return 0
        rows = targets.load(config_dir())
    except targets.TargetError as exc:
        die(str(exc), EX_USAGE)
    if args.json:
        print(json.dumps(rows, indent=2))
        return 0
    if not rows:
        print("no targets registered; `dgxq targets add NAME URL --token-file PATH` adds one")
    for name, entry in sorted(rows.items()):
        where = entry.get("token_file") or (f"${entry['token_env']}" if entry.get("token_env") else "no token")
        note = f"  # {entry['note']}" if entry.get("note") else ""
        print(f"{name:<16} {entry['url']}  token: {where}{note}")
    return 0


def cmd_reserve(args) -> int:
    require_capabilities({"reserve": "dgxq reserve"})
    if args.release is not None:
        result = api("POST", "/v1/reserve", {"action": "release", "id": args.release})
        if args.json:
            print(json.dumps(result, indent=2))
        else:
            print(f"reservation {args.release} " + ("released" if result["released"] else "was not found or had ended"))
        return 0 if result["released"] else EX_NOINPUT
    if not args.duration:
        rows = api("GET", "/v1/reservations")["reservations"]
        if args.json:
            print(json.dumps(rows, indent=2))
            return 0
        if not rows:
            print("no reservations")
        for r in rows:
            start = time.strftime("%a %H:%M", time.localtime(r["start"]))
            end = time.strftime("%a %H:%M", time.localtime(r["end"]))
            state = "NOW" if r["start"] <= time.time() else "later"
            who = f"{r['owner']} ({r['actor']})" if r.get("actor") else r["owner"]
            print(f"#{r['id']:<4} {state:<6} {start} to {end}  {who}: {r['reason']}")
        return 0
    from .. import reservations
    try:
        seconds = reservations.parse_duration(args.duration)
        start_in = reservations.parse_duration(args.start_in) if args.start_in else 0.0
    except ValueError as exc:
        die(str(exc), EX_USAGE)
    if not args.reason:
        die("--reason is required: it is shown to everyone who asks for the box", EX_USAGE)
    body = {"seconds": seconds, "start_in": start_in, "reason": args.reason,
            "owner": args.owner or default_owner()}
    act = getattr(args, "actor", None) or default_actor()
    if act:
        body["actor"] = act
    booking = api("POST", "/v1/reserve", body)
    if args.json:
        print(json.dumps(booking, indent=2))
        return 0
    start = time.strftime("%a %H:%M", time.localtime(booking["start"]))
    end = time.strftime("%a %H:%M", time.localtime(booking["end"]))
    who = f"{booking['owner']} ({booking['actor']})" if booking.get("actor") else booking["owner"]
    print(f"reservation #{booking['id']}: {who} from {start} to {end}. Release it with "
          f"`dgxq reserve --release {booking['id']}` when you are done.")
    return 0


def cmd_block(args) -> int:
    require_capabilities({"blocks": "dgxq block"})
    sub = args.block_cmd
    if sub == "list":
        qs = "?all=1" if getattr(args, "all", False) else ""
        rows = api("GET", f"/v1/blocks{qs}")["blocks"]
        if args.json:
            print(json.dumps(rows, indent=2))
            return 0
        if not rows:
            print("no active blocks")
            return 0
        now = time.time()
        for b in rows:
            exp = "never"
            if b.get("expires_at") is not None:
                rem = int(b["expires_at"] - now)
                exp = "expired" if rem <= 0 else time.strftime("%Y-%m-%d %H:%M", time.localtime(b["expires_at"]))
            print(f"#{b['id']:<4} {b['field']:<7} {b['pattern']!r:<28} expires={exp:<16} by={b.get('created_by') or '-'}  {b['reason']}")
        return 0
    if sub == "add":
        if not args.reason:
            die("--reason is required when adding a block", EX_USAGE)
        body: dict = {
            "pattern": args.pattern,
            "field": args.field or "any",
            "reason": args.reason,
            "cancel": bool(getattr(args, "cancel", False)),
        }
        if getattr(args, "ttl", None) is not None:
            body["ttl_s"] = args.ttl
        res = api("POST", "/v1/blocks", body)
        if args.json:
            print(json.dumps(res, indent=2))
            return 0
        blk = res["block"]
        print(f"block #{blk['id']} added ({blk['field']} ~ {blk['pattern']!r}): {blk['reason']}")
        for c in res.get("cancelled") or []:
            print(f"  cancelled #{c['id']}: {c['state']}")
        return 0
    if sub == "rm":
        res = api("DELETE", f"/v1/blocks/{quote(str(args.ref), safe='')}")
        if args.json:
            print(json.dumps(res, indent=2))
            return 0
        blk = res["removed"]
        print(f"block #{blk['id']} removed ({blk['pattern']!r})")
        return 0
    die(f"unknown block command: {sub}", EX_USAGE)


def cmd_pin(args) -> int:
    body = {"model": args.model, "action": "unpin" if args.unpin else "pin"}
    if args.url:
        body["url"] = args.url
    result = api("POST", "/v1/pins", body)
    print(("unpinned " if args.unpin else "pinned ") + f"{result['model']} at {result['url']}")
    return 0


def cmd_control(args) -> int:
    body = {"action": args.action, "source": "cli"}
    if getattr(args, "reason", None):
        body["reason"] = args.reason
    result = api("POST", "/v1/control", body)
    state = result["control"]
    print(f"queue {state}" + (" (running jobs finish; nothing new starts)" if state == "draining" else ""))
    if args.action == "drain" and args.wait:
        deadline = time.monotonic() + args.timeout
        while time.monotonic() < deadline:
            status = api("GET", "/v1/status")
            running = status.get("running_all") or []
            if not running:
                print("drained: the box is empty")
                return 0
            print(f"waiting: {len(running)} running ({', '.join(str(j['id']) for j in running)})")
            time.sleep(min(10.0, max(1.0, deadline - time.monotonic())))
        print("timed out waiting for the box to drain", file=sys.stderr)
        return 1
    return 0


def cmd_ack_boot(args) -> int:
    result = api("POST", "/v1/boot/ack", {})
    print("quarantine cleared" if result["cleared"] else "no quarantine was active")
    return 0


def cmd_serve(args) -> int:
    from ..server import serve
    bind = [a.strip() for a in (args.bind or os.environ.get("DGXQ_BIND") or "127.0.0.1").split(",") if a.strip()]
    port = int(args.port or os.environ.get("DGXQ_PORT") or 7878)
    serve(bind, port)
    return 0
