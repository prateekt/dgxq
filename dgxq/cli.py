"""dgxq command line client and daemon entry point."""

from __future__ import annotations

import argparse
import getpass
import json
import os
import re
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import urlparse

from . import progress, triage

DEFAULT_URL = "http://127.0.0.1:7878"
FORWARD_ENV = ("PATH", "VIRTUAL_ENV", "CONDA_PREFIX", "CONDA_DEFAULT_ENV", "LD_LIBRARY_PATH",
               "PYTHONPATH", "HF_HOME", "CUDA_VISIBLE_DEVICES", "OLLAMA_HOST")


def config_dir() -> Path:
    return Path(os.environ.get("DGXQ_CONFIG_DIR") or Path.home() / ".config" / "dgxq")


ACTIVE_TARGET: str | None = None  # set by main() from --target or DGXQ_TARGET


def _target_entry() -> dict | None:
    if not ACTIVE_TARGET:
        return None
    from . import targets
    try:
        return targets.resolve(config_dir(), ACTIVE_TARGET)
    except targets.TargetError as exc:
        die(str(exc), EX_USAGE)


def base_url() -> str:
    entry = _target_entry()
    if entry:
        return entry["url"]
    if os.environ.get("DGXQ_URL"):
        return os.environ["DGXQ_URL"].rstrip("/")
    path = config_dir() / "url"
    if path.exists():
        return path.read_text().strip().rstrip("/")
    return DEFAULT_URL


def is_local(url: str) -> bool:
    host = urlparse(url).hostname or ""
    return host in ("127.0.0.1", "localhost", "::1")


def token() -> str:
    entry = _target_entry()
    if entry:
        from . import targets
        try:
            return targets.token_for(entry)
        except targets.TargetError as exc:
            die(f"target {ACTIVE_TARGET}: {exc}", EX_NOPERM)
    if os.environ.get("DGXQ_TOKEN"):
        return os.environ["DGXQ_TOKEN"].strip()
    path = Path(os.environ.get("DGXQ_TOKEN_FILE") or config_dir() / "token")
    if not path.exists():
        die(f"no token: set DGXQ_TOKEN or create {path}")
    return path.read_text().strip()


def die(message: str, code: int = 2) -> "None":
    print(f"dgxq: {message}", file=sys.stderr)
    raise SystemExit(code)


# Exit codes. Job results use 0 (done), 1 (failed), 124 (timed out), 125 (lost), 130 (cancelled); the rest are
# client and daemon conditions, using the sysexits.h meanings where one fits.
EX_USAGE = 2
EX_NOINPUT = 66     # no such job or path
EX_UNAVAILABLE = 69  # daemon unreachable
EX_SOFTWARE = 70    # daemon error
EX_TEMPFAIL = 75    # rate limited or quota reached: try again later
EX_NOPERM = 77      # token missing, wrong, or not allowed for this action
EX_CONFIG = 78      # the daemon is older than this client and cannot honor what was asked


class _Transient(Exception):
    pass


def _request_once(method: str, path: str, body: dict | None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        base_url() + path, data=data, method=method,
        headers={"Authorization": f"Bearer {token()}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return json.load(resp)
    except urllib.error.HTTPError as exc:
        try:
            detail = json.load(exc).get("error", "")
        except Exception:
            detail = ""
        exc.close()
        if exc.code in (502, 503, 504):
            raise _Transient(f"HTTP {exc.code} {detail}".strip())
        if exc.code == 404 and not re.match(r"^/v1/jobs/\d+", path):
            die(f"{method} {path}: the daemon at {base_url()} does not have this endpoint, so it is older than this "
                "client (`dgxq status` shows its version). Tell the user the DGX queue needs its rollout.",
                EX_CONFIG)
        code = {401: EX_NOPERM, 403: EX_NOPERM, 404: EX_NOINPUT, 429: EX_TEMPFAIL}.get(
            exc.code, EX_SOFTWARE if exc.code >= 500 else EX_USAGE)
        die(f"{method} {path}: HTTP {exc.code} {detail}".strip(), code)
    except (urllib.error.URLError, OSError) as exc:
        raise _Transient(f"cannot reach {base_url()}: {getattr(exc, 'reason', exc)}")


def api(method: str, path: str, body: dict | None = None) -> dict:
    """One API call. Transient failures (daemon down, 502-504) are retried with backoff when the call is safe to
    repeat: reads, heartbeats, cancels, and submits that carry an idempotency key. DGXQ_RETRIES sets the attempts."""
    retries = max(0, int(os.environ.get("DGXQ_RETRIES", "3")))
    safe = method == "GET" or path.endswith(("/heartbeat", "/cancel")) or bool((body or {}).get("idem_key"))
    attempt = 0
    while True:
        try:
            return _request_once(method, path, body)
        except _Transient as exc:
            if not safe or attempt >= retries:
                die(str(exc), EX_UNAVAILABLE)
            time.sleep(0.5 * (2 ** attempt))
            attempt += 1


def duration(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    seconds = int(seconds)
    hours, rest = divmod(seconds, 3600)
    minutes, secs = divmod(rest, 60)
    if hours:
        return f"{hours}h{minutes:02d}m"
    if minutes:
        return f"{minutes}m{secs:02d}s"
    return f"{secs}s"


def describe(job: dict) -> str:
    who = f"{job.get('project') or '-'}/{job.get('owner') or '-'}"
    extra = " timed" if job.get("timed") else ""
    kind = job.get("kind") or "gpu"
    kind_tag = "" if kind == "gpu" else f" [{kind}]"
    return (f"#{job['id']} {job.get('label') or job['argv'][0]}{kind_tag}"
            f" ({who}, prio {job['priority']}{extra})")


# -- commands ----------------------------------------------------------


def workspace_project(checkout: dict) -> str:
    from . import workspace
    return workspace.default_project(checkout)


def default_owner() -> str:
    return os.environ.get("DGXQ_OWNER") or f"{getpass.getuser()}@{socket.gethostname()}"


def default_project(cwd: str) -> str:
    try:
        top = subprocess.run(["git", "-C", cwd, "rev-parse", "--show-toplevel"],
                             capture_output=True, text=True, timeout=5).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        top = ""
    return os.path.basename(top or cwd) or "unknown"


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


def require_capabilities(needs: dict) -> None:
    """Refuse, before anything is queued, a flag the daemon would silently ignore."""
    if not needs:
        return
    daemon = api("GET", "/v1/status")["daemon"]
    have = set(daemon.get("capabilities") or [])
    missing = sorted({flag for cap, flag in needs.items() if cap not in have})
    if missing:
        die(f"the daemon at {base_url()} is dgxq {daemon.get('version', 'unknown')} and does not support "
            f"{', '.join(missing)}. An older daemon ignores these flags and would run the job without what they "
            "promise (for --bench: no isolation and no power sampling, so the number would not be a valid "
            "benchmark). Nothing was queued. Tell the user the DGX queue needs its rollout.", EX_CONFIG)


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
    require_inputs = []
    for spec in args.require_input or []:
        path, sep, digest = spec.rpartition(":")
        if sep and len(digest) == 64:
            spec = f"{os.path.abspath(path)}:{digest}" if is_local(base_url()) else spec
        elif is_local(base_url()):
            spec = os.path.abspath(spec)
        require_inputs.append(spec)
    kind = "bench" if args.bench else "light" if args.no_gpu else "gpu"
    require_capabilities(_needs(args, kind))
    local = is_local(base_url())
    checkout = None
    if args.requirements and not args.checkout:
        die("--requirements names a file inside a --checkout")
    if args.checkout:
        from . import workspace
        try:
            checkout = workspace.parse_spec(args.checkout)
            workspace.check_subdir(args.cwd)
        except ValueError as exc:
            die(str(exc))
        # A relative path on this machine means nothing to a daemon that may run elsewhere, but when the daemon is
        # here it is the same machine, so make it absolute.
        here = os.path.expanduser(checkout["repo"])
        if local and "://" not in here and ":" not in here and os.path.isdir(here):
            checkout["repo"] = os.path.abspath(here)
    stack = None
    if args.needs_stack:
        if not args.stack_project:
            die("--needs-stack needs --stack-project NAME, the compose project to bring up")
        stack = {"file": args.needs_stack, "project": args.stack_project, "wait": args.stack_wait}
    elif args.stack_project:
        die("--stack-project goes with --needs-stack FILE")
    # With a checkout, the job runs inside it: --cwd is a path within, never this machine's directory.
    cwd = args.cwd if checkout else (args.cwd or (os.getcwd() if local else None))
    env = {}
    if local:
        env.update({k: os.environ[k] for k in FORWARD_ENV if k in os.environ})
    for item in args.env or []:
        key, sep, value = item.partition("=")
        if not sep:
            die(f"bad -e value {item!r}, expected KEY=VALUE")
        env[key] = value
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


def exit_code_for(job: dict) -> int:
    state = job["state"]
    if state == "done":
        return 0
    if state == "cancelled":
        return 130
    if state == "lost":
        return 125
    if str(job.get("reason") or "").startswith("timeout"):
        return 124
    code = job.get("exit_code")
    if code is None:
        return 1
    return 128 - code if code < 0 else code or 1


def _follow_with_lease(job_id: int, lease: float) -> int:
    """Attached waits keep the job's lease alive. If this process dies, the lease expires and the queue drops it."""
    stop = threading.Event()

    def beat() -> None:
        while not stop.wait(max(1.0, lease / 3)):
            try:
                api("POST", f"/v1/jobs/{job_id}/heartbeat", {})
            except SystemExit:
                return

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


def cmd_owner(args) -> int:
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


def follow(job_id: int, show_logs: bool) -> int:
    offset = 0
    announced = False
    while True:
        job = api("GET", f"/v1/jobs/{job_id}")
        if job["state"] != "queued" and not announced:
            print(f"dgxq: #{job_id} started after {duration(job['queue_wait_s'])} in queue",
                  file=sys.stderr)
            announced = True
        drained = False
        while show_logs and job["state"] != "queued" and not drained:
            chunk = api("GET", f"/v1/jobs/{job_id}/logs?offset={offset}")
            sys.stdout.write(chunk["data"])
            sys.stdout.flush()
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
        time.sleep(1.0)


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


def cmd_show(args) -> int:
    print(json.dumps(api("GET", f"/v1/jobs/{args.id}"), indent=2))
    return 0


def cmd_cancel(args) -> int:
    result = api("POST", f"/v1/jobs/{args.id}/cancel")
    if args.json:
        print(json.dumps(result))
    else:
        print(f"#{result['id']}: {result['state']}")
    return 0


_DURATION_UNITS = {"": 60.0, "s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}


def parse_duration(text: str) -> float:
    """'45s', '90m', '3h', '2d' in seconds. A bare number is minutes."""
    match = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([smhd]?)\s*", text or "")
    if not match:
        raise argparse.ArgumentTypeError(f"expected a duration like 45s, 90m, 3h or 2d, got {text!r}")
    seconds = float(match.group(1)) * _DURATION_UNITS[match.group(2)]
    if seconds <= 0:
        raise argparse.ArgumentTypeError("duration must be more than zero")
    return seconds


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
    report = api("POST", "/v1/stop-all", {"cleanup": args.cleanup, "timeout": args.timeout})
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
    if getattr(args, "cat", None):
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


def cmd_free(args) -> int:
    rep = api("GET", "/v1/free")
    if args.json:
        print(json.dumps(rep, indent=2))
    else:
        print(rep["brief"])
    return rep["exit_code"]


def cmd_wait_free(args) -> int:
    deadline = time.time() + args.timeout
    rep = api("GET", "/v1/free")
    while rep["state"] != "free":
        if time.time() >= deadline:
            print(f"timed out after {args.timeout:g}s: {rep['brief']}", file=sys.stderr)
            return 124
        if not args.quiet:
            print(f"waiting: {rep['brief']}", flush=True)
        time.sleep(min(args.interval, max(0.5, deadline - time.time())))
        rep = api("GET", "/v1/free")
    print("free" if args.quiet else f"free now: {rep['brief']}")
    return 0


def cmd_targets(args) -> int:
    from . import targets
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


def probe_targets(timeout=5.0) -> list[dict]:
    """One line of state per registered target, never raising: a box that is down is a result, not an error."""
    global ACTIVE_TARGET
    from . import targets
    saved, out = ACTIVE_TARGET, []
    try:
        for name in sorted(targets.load(config_dir())):
            ACTIVE_TARGET = name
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
        ACTIVE_TARGET = saved
    return out


def base_url_safe() -> str:
    try:
        return base_url()
    except SystemExit:
        return "?"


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
        print(rep["brief"])
        return rep["exit_code"]
    data = api("GET", "/v1/status")
    if args.json:
        print(json.dumps(data, indent=2))
        return 0
    daemon = data["daemon"]
    print(f"dgxq {daemon['version']} on {daemon['host']}, up {duration(time.time() - daemon['started_at'])}")
    held = data.get("hold")
    if held:
        print(f"HOLD     {held['reason']} (until {time.strftime('%H:%M', time.localtime(held['until']))}, "
              f"{duration(held['until'] - time.time())} left; by {held.get('by') or 'admin'})")
    for booked in data.get("reservations") or []:
        start = time.strftime("%a %H:%M", time.localtime(booked["start"]))
        end = time.strftime("%H:%M", time.localtime(booked["end"]))
        when = "RESERVED" if booked["start"] <= time.time() else "RESERVED LATER"
        print(f"{when:<8} for {booked['owner']} {start} to {end}: {booked['reason']}")
    running = data.get("running_all") or ([data["running"]] if data["running"] else [])
    if not running:
        print("RUNNING  none (box is empty)")
    for job in running:
        note = progress.text(job)
        print(f"RUNNING  {describe(job)} running {duration(job['run_s'])} lane={job.get('kind') or 'gpu'}"
              + (f" [{note}]" if note else ""))
    for job in data["queued"]:
        eta = "" if job.get("eta_s") is None else f" eta ~{duration(job['eta_s'])}"
        print(f"QUEUED   {describe(job)} position {job['position']} waiting {duration(job['queue_wait_s'])}{eta}")
    for job in data["recent"]:
        print(f"{job['state'].upper():8} {describe(job)} run {duration(job['run_s'])}"
              f" wait {duration(job['queue_wait_s'])} exit {job['exit_code']}")
        if job["state"] == "failed" and job.get("reason_tail"):
            last = job["reason_tail"].strip().splitlines()[-1:] or [""]
            print(f"         last output: {last[0][:160]}")
    return 0


def _mark(ok) -> str:
    return "ok  " if ok else "FAIL"


def cmd_doctor(args) -> int:
    data = api("GET", "/v1/doctor")
    if args.json:
        print(json.dumps(data, indent=2))
        return 0 if data["ok"] else 1
    for check in data["checks"]:
        print(f"{_mark(check['ok'])} {check['name']:<28} {check['detail']}")
    print(f"lanes: gpu={data['lanes']['gpu']} light={data['lanes']['light']} bench={data['lanes']['bench']}")
    if data["pins"]:
        print("pinned: " + ", ".join(f"{p['model']} @ {p['url']}" for p in data["pins"]))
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
    head = f"{job['state'].upper()} #{job['id']} {job.get('label') or job['argv'][0]}"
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
    if job["state"] != "done":
        if job.get("reason"):
            lines.append(f"  reason: {str(job['reason'])[:240]}")
        tail_lines = (job.get("reason_tail") or "").strip().splitlines()
        if tail_lines:
            lines.append(f"  last output: {tail_lines[-1][:200]}")
    return lines


def cmd_last(args) -> int:
    require_capabilities({"last": "dgxq last"})
    query = f"limit={max(1, args.limit)}&finished=1"
    if not args.all:
        query += "&owner=" + urllib.parse.quote(default_owner())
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
        out.append(f"benchmarks: {b['valid']} of {b['total']} valid")
        for item in b["invalid"]:
            out.append(f"  INVALID #{item['id']} {item.get('label') or ''}: " + "; ".join(item["reasons"]))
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
    if d["attention"]:
        out.append("needs a look:")
        for a in d["attention"]:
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
        query += "&owner=" + urllib.parse.quote(default_owner())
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
    body = {"model": args.model, "owner": args.owner or default_owner()}
    if args.url:
        body["url"] = args.url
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
        print("key,jobs,failed,gpu_hours,light_hours,measured_hours,energy_kwh,net_kwh,avg_wait_s")
        for r in data["rows"]:
            print(",".join(str(r[k] if r[k] is not None else "") for k in
                           ("key", "jobs", "failed", "gpu_hours", "light_hours", "measured_hours", "energy_kwh",
                            "net_kwh", "avg_wait_s")))
    else:
        print("\n".join(render_usage(data, args.rate)))
    return 0


def cmd_reserve(args) -> int:
    require_capabilities({"reserve": "dgxq reserve"})
    if args.release is not None:
        result = api("POST", "/v1/reserve", {"action": "release", "id": args.release})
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
            print(f"#{r['id']:<4} {state:<6} {start} to {end}  {r['owner']}: {r['reason']}")
        return 0
    from . import reservations
    try:
        seconds = reservations.parse_duration(args.duration)
        start_in = reservations.parse_duration(args.start_in) if args.start_in else 0.0
    except ValueError as exc:
        die(str(exc), EX_USAGE)
    if not args.reason:
        die("--reason is required: it is shown to everyone who asks for the box", EX_USAGE)
    body = {"seconds": seconds, "start_in": start_in, "reason": args.reason}
    if args.owner:
        body["owner"] = args.owner
    else:
        body["owner"] = default_owner()
    booking = api("POST", "/v1/reserve", body)
    start = time.strftime("%a %H:%M", time.localtime(booking["start"]))
    end = time.strftime("%a %H:%M", time.localtime(booking["end"]))
    print(f"reservation #{booking['id']}: {booking['owner']} from {start} to {end}. Release it with "
          f"`dgxq reserve --release {booking['id']}` when you are done.")
    return 0


def cmd_stacks(args) -> int:
    require_capabilities({"stack": "dgxq stacks"})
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
    require_capabilities(needs)

    local = is_local(base_url())
    checkout = None
    if args.requirements and not args.checkout:
        die("--requirements names a file inside a --checkout")
    if args.checkout:
        from . import workspace
        try:
            checkout = workspace.parse_spec(args.checkout)
            workspace.check_subdir(args.cwd)
        except ValueError as exc:
            die(str(exc))
        here = os.path.expanduser(checkout["repo"])
        if local and "://" not in here and ":" not in here and os.path.isdir(here):
            checkout["repo"] = os.path.abspath(here)

    stack = None
    if args.needs_stack:
        if not args.stack_project:
            die("--needs-stack needs --stack-project NAME")
        stack = {"file": args.needs_stack, "project": args.stack_project, "wait": args.stack_wait}
    elif args.stack_project:
        die("--stack-project only applies with --needs-stack")

    env = {k: os.environ[k] for k in FORWARD_ENV if k in os.environ} if local else {}
    for pair in args.env or []:
        if "=" not in pair:
            die(f"--env expects KEY=VALUE, got {pair!r}")
        k, v = pair.split("=", 1)
        env[k] = v

    cwd = args.cwd if args.checkout else (
        os.path.abspath(args.cwd) if (args.cwd and local) else (args.cwd or (os.getcwd() if local else None)))
    session_cfg: dict = {}
    if args.idle is not None:
        session_cfg["idle_s"] = args.idle
    if args.ttl is not None:
        session_cfg["ttl_s"] = args.ttl

    body = {
        "argv": ["dgxq-session"],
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
        "kind": "gpu",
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
            return 1
        time.sleep(0.3)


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
    while True:
        chunk = api("GET", f"/v1/sessions/{args.id}/steps/{step_id}/logs?offset={offset}")
        if chunk["data"]:
            sys.stdout.write(chunk["data"])
            sys.stdout.flush()
            offset = chunk["next"]
        if chunk["terminal"]:
            break
        time.sleep(0.15)
    final = api("GET", f"/v1/sessions/{args.id}/steps/{step_id}")
    if args.json:
        print(json.dumps(final, indent=2))
    if final.get("reason") and final["state"] != "done":
        print(f"dgxq: step {final['seq']} {final['state']}: {final['reason']}", file=sys.stderr)
    if final["state"] == "done":
        return 0
    rc = final.get("exit_code")
    return int(rc) if rc not in (None, 0) else 1


def cmd_session_end(args) -> int:
    require_capabilities({"session": "dgxq session"})
    res = api("POST", f"/v1/sessions/{args.id}/end", {})
    if args.no_wait or res["state"] in ("done", "failed", "cancelled", "lost"):
        if args.json:
            print(json.dumps(res, indent=2))
        else:
            print(f"session #{args.id}: {res['state']}")
        return 0
    while True:
        current = api("GET", f"/v1/sessions/{args.id}")
        if current["state"] in ("done", "failed", "cancelled", "lost"):
            if args.json:
                print(json.dumps(current, indent=2))
            else:
                arts = api("GET", f"/v1/jobs/{args.id}/artifacts")["artifacts"]
                extra = f", {len(arts)} artifact(s) saved (`dgxq artifacts {args.id}`)" if arts else ""
                print(f"session #{args.id}: {current['state']}{extra}")
            return 0
        time.sleep(0.25)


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
        steps = len(row.get("steps") or [])
        stack_name = (row.get("stack") or {}).get("project") or "-"
        print(f"#{row['id']:<6} {row['state']:<10} {row['label'] or '-':<24} stack={stack_name:<18} "
              f"steps={steps} owner={row.get('owner') or 'anon'}")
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
        print(f"limits: idle={row['session'].get('idle_s')}s ttl={row['session'].get('ttl_s')}s")
    if row.get("reason"):
        print(f"reason: {row['reason']}")
    for step in row.get("steps") or []:
        print(f"  step {step['seq']:03d} [{step['state']:<9}] exit={step['exit_code']}  {' '.join(step['argv'])}")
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
    from . import stages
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


def _finished_job(job_id: int) -> dict:
    return api("GET", f"/v1/jobs/{job_id}")


def cmd_report(args) -> int:
    from . import report
    job = _finished_job(args.id)
    if args.json:
        print(json.dumps(report.summary(job), indent=2))
    else:
        print(report.render(job), end="")
    return 0


def cmd_compare(args) -> int:
    from . import report
    result = report.compare(_finished_job(args.a), _finished_job(args.b))
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print(report.render_compare(result), end="")
    return 0


def cmd_history(args) -> int:
    from . import report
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


def cmd_pin(args) -> int:
    body = {"model": args.model, "action": "unpin" if args.unpin else "pin"}
    if args.url:
        body["url"] = args.url
    result = api("POST", "/v1/pins", body)
    print(("unpinned " if args.unpin else "pinned ") + f"{result['model']} at {result['url']}")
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


def cmd_control(args) -> int:
    result = api("POST", "/v1/control", {"action": args.action})
    state = result["control"]
    print(f"queue {state}" + (" (running jobs finish; nothing new starts)" if state == "draining" else ""))
    if args.action == "drain" and args.wait:
        deadline = time.time() + args.timeout
        while time.time() < deadline:
            status = api("GET", "/v1/status")
            running = status.get("running_all") or []
            if not running:
                print("drained: the box is empty")
                return 0
            print(f"waiting: {len(running)} running ({', '.join(str(j['id']) for j in running)})")
            time.sleep(min(10.0, max(1.0, deadline - time.time())))
        print("timed out waiting for the box to drain", file=sys.stderr)
        return 1
    return 0


def cmd_ack_boot(args) -> int:
    result = api("POST", "/v1/boot/ack", {})
    print("quarantine cleared" if result["cleared"] else "no quarantine was active")
    return 0


def cmd_serve(args) -> int:
    from .server import serve
    bind = [a.strip() for a in (args.bind or os.environ.get("DGXQ_BIND") or "127.0.0.1").split(",") if a.strip()]
    port = int(args.port or os.environ.get("DGXQ_PORT") or 7878)
    serve(bind, port)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="dgxq", description="Shared job queue for the DGX Spark.")
    parser.add_argument("--target", default=os.environ.get("DGXQ_TARGET"), metavar="NAME",
                        help="which machine's queue to use (see dgxq targets). Goes before the command: "
                             "dgxq --target hiren run ... Default: DGXQ_TARGET, else the usual URL and token")
    sub = parser.add_subparsers(dest="cmd", required=True)

    def add_submit(name: str, help_text: str):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("-l", "--label", help="short name for the job")
        p.add_argument("--project", help="project name (default: git repo or directory name)")
        p.add_argument("--owner", help="who submitted it (default: user@host)")
        p.add_argument("--priority", type=int, default=0, help="higher runs first (default 0)")
        p.add_argument("--timeout", type=float, help="kill the job after this many seconds (default per lane)")
        p.add_argument("--stall-timeout", type=float, dest="stall_timeout",
                       help="kill the job when its log has been silent this many seconds")
        p.add_argument("--timed", action="store_true",
                       help="sample nvidia-smi power during the job (labelled shared unless --bench)")
        lane = p.add_mutually_exclusive_group()
        lane.add_argument("--bench", action="store_true",
                          help="strict benchmark: runs alone on an empty box, implies --timed, result isolation=strict")
        lane.add_argument("--no-gpu", action="store_true",
                          help="non-GPU work (for example pytest): may run alongside a GPU job, never alongside a bench")
        p.add_argument("--model", help="Ollama model the job needs; its loaded state is recorded and restored")
        p.add_argument("--allow-noisy", action="store_true",
                       help="bench only: run even if the box is not quiet, and mark the result invalid")
        p.add_argument("--bench-wait", type=float, default=None,
                       help="bench only: seconds to wait for a quiet box before failing (default 600)")
        p.add_argument("--expect-count", type=int, default=None,
                       help="bench only: result.json in $DGXQ_JOB_DIR must report this count, or the bench is invalid")
        p.add_argument("--require-input", action="append", metavar="PATH[:SHA256]",
                       help="refuse the job unless this file exists (and matches the sha256 when given); repeatable")
        p.add_argument("--idem", metavar="KEY", help="idempotency key: a retried submit returns the same job")
        p.add_argument("--lease", type=float, metavar="SECONDS",
                       help="client lease: the job is cancelled if nobody heartbeats for this long. "
                            "`run` heartbeats while attached; a detached submit must call `dgxq heartbeat`")
        p.add_argument("--max-wait", type=float, dest="max_wait", metavar="SECONDS",
                       help="cancel the job if it is still queued after this many seconds")
        p.add_argument("--keep-warm", type=float, dest="keep_warm", metavar="SECONDS",
                       help="leave --model resident this long after the job ends, so the next job on it "
                            "does not reload it (default: unload at once)")
        p.add_argument("--checkout", metavar="REPO@REF|REPO#PR",
                       help="run in a clean checkout of this commit (a path or URL the Spark can read; REF is a sha, "
                            "branch or tag; REPO#12 is pull request 12). --cwd becomes a path inside it")
        p.add_argument("--requirements", metavar="FILE",
                       help="with --checkout: a requirements file inside it; its virtualenv is built once and reused")
        p.add_argument("--needs-stack", metavar="COMPOSE_FILE",
                       help="bring this compose file up before the job (healthy: `up -d --wait`) and take it down "
                            "after, but only if dgxq started it and no other job needs it. With --checkout the "
                            "file is a path inside the checkout; otherwise relative to --cwd")
        p.add_argument("--stack-project", metavar="NAME", help="the compose project name for --needs-stack")
        p.add_argument("--stack-wait", type=float, default=300.0, metavar="S",
                       help="seconds to wait for the stack to be healthy (default 300)")
        p.add_argument("--collect", action="append", metavar="CONTAINER:PATH",
                       help="copy this file out of a container into $DGXQ_JOB_DIR/collected/ before teardown; repeatable")
        p.add_argument("--check", action="store_true",
                       help="preflight at submit time: refuse the job now if its directory, command, inputs, model, "
                            "compose file or repository are not there, instead of failing after the queue wait")
        p.add_argument("--dry-run", action="store_true", dest="dry_run",
                       help="run the --check preflight, print the result, and queue nothing")
        p.add_argument("--notify", action="store_true",
                       help="send the webhook (DGXQ_WEBHOOK_URL on the daemon) when this job ends, "
                            "whether it succeeded, failed or was lost")
        p.add_argument("--after", action="append", metavar="ID[,ID]",
                       help="start only after these jobs finish successfully; cancelled if one fails")
        p.add_argument("--json", action="store_true", help="print the job record as JSON instead of its id")
        p.add_argument("--resumable", action="store_true",
                       help="if the job is lost to a daemon restart or host reset, requeue it at the front "
                            "(the job must checkpoint itself; read $DGXQ_ATTEMPT)")
        p.add_argument("--max-attempts", type=int, default=None, dest="max_attempts",
                       help="total attempts for a resumable job (default 3)")
        p.add_argument("--ollama-url", help="Ollama base URL on the Spark (default http://127.0.0.1:11434)")
        p.add_argument("--cwd", help="working directory on the Spark (default: current directory when local)")
        p.add_argument("-e", "--env", action="append", help="KEY=VALUE for the job, repeatable")
        p.add_argument("--shell", action="store_true", help="run the command through bash -lc")
        p.add_argument("--wait", action="store_true", help="stream logs and exit with the job's exit code")
        p.add_argument("command", nargs=argparse.REMAINDER, help="-- command and arguments")
        return p

    add_submit("submit", "queue a job and print its id").set_defaults(func=cmd_submit)
    p = sub.add_parser("list", help="recent and current jobs, filterable")
    p.add_argument("--state", help="queued, running, done, failed, cancelled or lost")
    p.add_argument("--match", help="only jobs whose label, command, or project contains this text")
    p.add_argument("-n", "--limit", type=int, default=20)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_list)
    p = sub.add_parser("search", help="find jobs by label, command, or project text")
    p.add_argument("match", metavar="text")
    p.add_argument("-n", "--limit", type=int, default=20)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_list, state=None)
    p = sub.add_parser("artifacts", help="files a job left in $DGXQ_JOB_DIR (including captured container logs)")
    p.add_argument("id", type=int)
    p.add_argument("--cat", metavar="PATH", help="read and print one artifact file (e.g. containers/api.log)")
    p.add_argument("--out", metavar="FILE", help="with --cat: write the artifact to this local file")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_artifacts)
    add_submit("run", "queue a job, stream its output, exit with its exit code").set_defaults(
        func=lambda a: cmd_submit(a, wait=True))

    p = sub.add_parser("wait", help="wait for a job and stream its output")
    p.add_argument("id", type=int)
    p.add_argument("-q", "--quiet", action="store_true", help="do not stream output")
    p.set_defaults(func=cmd_wait)

    p = sub.add_parser("logs", help="print a job's output")
    p.add_argument("id", type=int)
    p.add_argument("-f", "--follow", action="store_true")
    p.set_defaults(func=cmd_logs)

    p = sub.add_parser("show", help="print a job record as JSON, including power metrics")
    p.add_argument("id", type=int)
    p.set_defaults(func=cmd_show)

    p = sub.add_parser("cancel", help="cancel a queued or running job")
    p.add_argument("id", type=int)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_cancel)

    p = sub.add_parser("status", help="show the running job, the queue, and recent jobs")
    p.add_argument("--json", action="store_true")
    p.add_argument("--brief", action="store_true",
                   help="one line; exit code is the free/busy code (see dgxq free)")
    p.add_argument("--all", action="store_true", help="one line per registered target (see dgxq targets)")
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("targets", help="the machines running a dgxq daemon: list, add, remove")
    p.add_argument("action", nargs="?", choices=("list", "add", "remove"), default="list")
    p.add_argument("name", nargs="?")
    p.add_argument("url", nargs="?")
    p.add_argument("--token-file", help="file holding this target's token (the token itself is never stored)")
    p.add_argument("--token-env", help="environment variable holding this target's token")
    p.add_argument("--note")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_targets)

    p = sub.add_parser("free", help="is the GPU free? exit 0 free, 20 busy, 21 foreign GPU use, 22 held, 23 unknown")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_free)

    p = sub.add_parser("wait-free", help="wait until the GPU is free (exit 0), or 124 after --timeout")
    p.add_argument("--timeout", type=float, default=3600.0, help="seconds (default 3600)")
    p.add_argument("--interval", type=float, default=10.0, help="seconds between checks (default 10)")
    p.add_argument("-q", "--quiet", action="store_true", help="print only 'free' at the end")
    p.set_defaults(func=cmd_wait_free)

    p = sub.add_parser("doctor", help="check the box: GPU, memory, Ollama residency, queue lanes, pins")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_doctor)

    p = sub.add_parser("events", help="recent daemon events: unloads, alerts, adoption, retention")
    p.add_argument("--limit", type=int, default=30)
    p.add_argument("--all", action="store_true",
                   help="include routine job_finished and queue_empty events (hidden by default)")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_events)

    p = sub.add_parser("last", help="what happened to my last finished job: outcome, time, power, bench verdict")
    p.add_argument("-n", "--limit", type=int, default=1, help="how many recent jobs (default 1)")
    p.add_argument("--all", action="store_true", help="any owner, not only me")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_last)

    p = sub.add_parser("stage", help="inside a job: mark the start of a stage (load, decode ...) for the job report")
    p.add_argument("name")
    p.add_argument("--file", help="stage file (default: $DGXQ_STAGE_FILE, set for every job)")
    p.set_defaults(func=cmd_stage)

    p = sub.add_parser("report", help="a finished job as markdown: time, power, energy, stages, validity, cleanup")
    p.add_argument("id", type=int)
    p.add_argument("--json", action="store_true", help="the numbers only, as JSON")
    p.set_defaults(func=cmd_report)

    p = sub.add_parser("compare", help="two jobs side by side: time, power, energy, RAM and per-stage change")
    p.add_argument("a", type=int, metavar="A")
    p.add_argument("b", type=int, metavar="B")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_compare)

    p = sub.add_parser("history", help="every run of one label, with the latest against the median")
    p.add_argument("label")
    p.add_argument("-n", "--limit", type=int, default=10)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_history)

    p = sub.add_parser("digest", help="what happened while you were away: outcomes, failures, benches, alerts")
    p.add_argument("--since", default="12h",
                   help="window: 90m, 8h, 2d, or `last` for since you last ran this with --mark (default 12h)")
    p.add_argument("--mark", action="store_true", help="remember now, so `--since last` starts here next time")
    p.add_argument("--mine", action="store_true", help="only my jobs; alerts about the box are always shown")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_digest)

    p = sub.add_parser("models", help="installed and resident models, and every GPU process by runtime")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_models)

    p = sub.add_parser("fit", help="would this model fit in the memory free now? exit 0 yes, 1 no, 66 not installed")
    p.add_argument("model")
    p.add_argument("--extra-mb", type=float, default=0.0, help="room to add for context (KV cache)")
    p.add_argument("--url", help="one Ollama endpoint (default: the first that has the model)")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_fit)

    p = sub.add_parser("pull", help="download a model into Ollama as a queued no-GPU job, and follow it")
    p.add_argument("model")
    p.add_argument("--url", help="which Ollama endpoint (default: the first)")
    p.add_argument("--owner")
    p.add_argument("--no-wait", action="store_true", help="queue it and print the job id")
    p.set_defaults(func=cmd_pull)

    p = sub.add_parser("usage", help="GPU-hours and energy by project, owner, label, kind or model")
    p.add_argument("--since", default="7d", help="window: 90m, 8h, 7d, 4w (default 7d)")
    p.add_argument("--by", default="project", choices=("project", "owner", "label", "kind", "model"))
    p.add_argument("--rate", type=float, help="price per kWh, to show a cost")
    p.add_argument("--json", action="store_true")
    p.add_argument("--csv", action="store_true")
    p.set_defaults(func=cmd_usage)

    p = sub.add_parser("progress", help="inside a job: report how far along it is (shown in status, drives the ETA)")
    p.add_argument("percent", nargs="?", type=float, help="0 to 100")
    p.add_argument("-m", "--message", help="what it is doing, up to 120 characters")
    p.add_argument("--done", type=float, help="items finished (with --total, gives the percent)")
    p.add_argument("--total", type=float)
    p.add_argument("--file", help=argparse.SUPPRESS)
    p.set_defaults(func=cmd_progress)

    p = sub.add_parser("reserve", help="book the GPU for a window: others' gpu and bench jobs wait, yours run")
    p.add_argument("--for", dest="duration", metavar="DURATION", help="how long: 90m, 2h, 1d")
    p.add_argument("--in", dest="start_in", metavar="DELAY", help="start later: 30m, 4h (default now)")
    p.add_argument("--reason", help="why, shown to everyone who asks for the box")
    p.add_argument("--owner", help="whose jobs may run in it (default you; only the admin can book for someone else)")
    p.add_argument("--release", type=int, metavar="ID", help="end a reservation early")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_reserve)

    p = sub.add_parser("stacks", help="compose stacks dgxq brought up for jobs, and who still needs them")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_stacks)

    sp = sub.add_parser("session", help="queued multi-step workflow session (keeps stack/containers up between steps)")
    ssub = sp.add_subparsers(dest="session_cmd", required=True)

    p = ssub.add_parser("start", help="queue a session (brings up --needs-stack once, auto-closes on idle/TTL)")
    p.add_argument("-l", "--label", help="short name for the session")
    p.add_argument("--project", help="project name")
    p.add_argument("--owner", help="who owns the session (default: user@host)")
    p.add_argument("--priority", type=int, default=0, help="higher runs first (default 0)")
    p.add_argument("--cwd", help="working directory on the Spark")
    p.add_argument("-e", "--env", action="append", help="KEY=VALUE, repeatable")
    p.add_argument("--model", help="Ollama model the session needs")
    p.add_argument("--ollama-url", help="Ollama URL on the Spark")
    p.add_argument("--checkout", metavar="REPO@REF|REPO#PR", help="clean checkout for the session")
    p.add_argument("--requirements", metavar="FILE", help="requirements file inside --checkout")
    p.add_argument("--needs-stack", metavar="COMPOSE_FILE", help="compose file to bring up for the session")
    p.add_argument("--stack-project", metavar="NAME", help="compose project name for --needs-stack")
    p.add_argument("--stack-wait", type=float, default=300.0, metavar="S", help="seconds to wait for stack health")
    p.add_argument("--collect", action="append", metavar="CONTAINER:PATH",
                   help="copy this file out of a container before teardown; repeatable")
    p.add_argument("--idle", type=parse_duration, metavar="DURATION",
                   help="close automatically after this long without an exec (e.g. 3m, 180s; default 3m)")
    p.add_argument("--ttl", type=parse_duration, metavar="DURATION",
                   help="maximum lifetime of the session (e.g. 20m, 1h; default 20m)")
    p.add_argument("--check", action="store_true", help="preflight before queueing")
    p.add_argument("--dry-run", action="store_true", help="run preflight and exit without queueing")
    p.add_argument("--wait", action="store_true", help="wait until the session is open and stack is ready")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_session_start)

    p = ssub.add_parser("exec", help="run one command inside an open session and stream its output")
    p.add_argument("id", type=int, help="session id")
    p.add_argument("--cwd", help="override working directory for this step")
    p.add_argument("-e", "--env", action="append", help="KEY=VALUE, repeatable")
    p.add_argument("--timeout", type=float, help="timeout for this step in seconds (default 600)")
    p.add_argument("--shell", action="store_true", help="run through bash -lc")
    p.add_argument("--no-wait", action="store_true", help="queue the step and print its step id")
    p.add_argument("--json", action="store_true")
    p.add_argument("command", nargs="*")
    p.set_defaults(func=cmd_session_exec)

    p = ssub.add_parser("end", help="close an open session and tear down its stack/containers (saving logs)")
    p.add_argument("id", type=int, help="session id")
    p.add_argument("--no-wait", action="store_true", help="return immediately without waiting for teardown")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_session_end)

    p = ssub.add_parser("list", help="list recent and open sessions")
    p.add_argument("-n", "--limit", type=int, default=20)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_session_list)

    p = ssub.add_parser("show", help="show one session and its steps")
    p.add_argument("id", type=int, help="session id")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_session_show)

    p = sub.add_parser("pin", help="keep a model resident: the janitor will not unload it")
    p.add_argument("model")
    p.add_argument("--url", help="Ollama URL (default: the first configured endpoint)")
    p.set_defaults(func=cmd_pin, unpin=False)

    p = sub.add_parser("unpin", help="let the janitor unload a model again")
    p.add_argument("model")
    p.add_argument("--url")
    p.set_defaults(func=cmd_pin, unpin=True)

    p = sub.add_parser("pins", help="list pinned models")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_pins)

    for action, text in (("pause", "stop starting new jobs; running jobs continue"),
                         ("drain", "stop starting new jobs, finish what runs (use --wait before a deploy)"),
                         ("resume", "start new jobs again")):
        p = sub.add_parser(action, help=text)
        p.set_defaults(func=cmd_control, action=action)
        if action == "drain":
            p.add_argument("--wait", action="store_true", help="block until nothing is running")
            p.add_argument("--timeout", type=float, default=3600.0, help="seconds to wait with --wait (default 3600)")

    p = sub.add_parser("heartbeat", help="renew a job's client lease (submit --lease)")
    p.add_argument("id", type=int)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_heartbeat)

    p = sub.add_parser("owner", help="per-owner tokens (admin only): add, list, revoke")
    p.add_argument("action", choices=("add", "list", "revoke"))
    p.add_argument("name", nargs="?")
    p.set_defaults(func=cmd_owner)

    p = sub.add_parser("hold", help="a person has the box: agent starts wait, queued jobs are kept")
    p.add_argument("--for", dest="duration", type=parse_duration, metavar="DURATION",
                   help="how long, e.g. 45m, 3h, 2d (a bare number is minutes)")
    p.add_argument("--reason", help="shown in status to anyone who asks for the box")
    p.add_argument("--release", action="store_true", help="end the hold now")
    p.set_defaults(func=cmd_hold)

    p = sub.add_parser("stop-all", help="cancel every queued and running job")
    p.add_argument("--cleanup", action="store_true",
                   help="wait for running jobs to stop, then unload models and stop stray containers")
    p.add_argument("--timeout", type=float, default=45.0, help="seconds to wait for running jobs (default 45)")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_stop_all)

    p = sub.add_parser("ack-boot", help="clear a crash-loop quarantine after checking the host by hand")
    p.set_defaults(func=cmd_ack_boot)

    p = sub.add_parser("serve", help="run the daemon (used by systemd)")
    p.add_argument("--bind", help="comma separated addresses (default 127.0.0.1)")
    p.add_argument("--port", help="port (default 7878)")
    p.set_defaults(func=cmd_serve)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    global ACTIVE_TARGET
    ACTIVE_TARGET = args.target or None
    try:
        return args.func(args) or 0
    except KeyboardInterrupt:
        return 130
