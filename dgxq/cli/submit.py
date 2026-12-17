"""Job submission, waiting, log streaming, heartbeats, cancellation, and in-job progress/stage markers."""

from __future__ import annotations

import base64
import json
import os
import re
import sys
import threading
import time
from pathlib import Path

from .. import presets, progress, staging, triage
from . import local_checkout
from .client import (
    EX_NOINPUT,
    EX_NOPERM,
    EX_TEMPFAIL,
    EX_USAGE,
    call_api as api,
    call_base_url as base_url,
    default_actor,
    default_owner,
    default_project,
    FORWARD_ENV,
    describe,
    die,
    duration,
    exit_code_for,
    is_local,
    print_notes,
    require_capabilities,
    resolve_workspace_and_stack,
    teardown_note,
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
    if getattr(args, "after_any", None):
        needs["after-any"] = "--after-any"
    if getattr(args, "strict_after", False):
        needs["strict-after"] = "--strict-after"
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
    if getattr(args, "stack_recreate", False):
        needs["stack-recreate"] = "--stack-recreate"
    if getattr(args, "allow_partial_stack", False):
        needs["stack-lifecycle"] = "--allow-partial-stack"
    if getattr(args, "stack_build", False):
        needs["stack-no-build"] = "--stack-build"
    if getattr(args, "collect", None):
        needs["collect"] = "--collect"
    if args.check or args.dry_run:
        needs["check"] = "--check" if args.check else "--dry-run"
    if getattr(args, "_staged_files", None):
        needs["staging"] = "--script/--stage"
    if getattr(args, "checkout_local", None) is not None:
        needs["checkout-local"] = "--checkout-local"
    if getattr(args, "stack_env_file", None):
        needs["stack-env"] = "--stack-env-file"
    if getattr(args, "bench_fail_fast", False):
        needs["bench-fail-fast"] = "--bench-fail-fast"
    if getattr(args, "bench_cool_below", None) is not None:
        needs["bench-cool"] = "--bench-cool-below"
    if getattr(args, "require_manifest", None):
        needs["manifest"] = "--require-manifest"
    if getattr(args, "no_crash_loop_guard", False):
        needs["crash-loop-guard"] = "--no-crash-loop-guard"
    if getattr(args, "override_breaker", False):
        needs["label-breaker"] = "--override-breaker"
    if getattr(args, "bakeoff", False):
        needs["bakeoff"] = "--bakeoff"
    if any(getattr(args, k, None) is not None for k in (
            "mem_floor_mb", "run_mem_floor_mb", "stack_mem_floor_mb", "max_mem_mb")):
        needs["mem-flags"] = "--mem-floor-mb/--run-mem-floor-mb/--stack-mem-floor-mb/--max-mem-mb"
    if getattr(args, "actor", None):
        needs["actor"] = "--actor"
    # GPU/bench submits need the one-inflight gate; old daemons would silently thrash.
    if kind in ("gpu", "bench") and getattr(args, "label", None):
        needs["label-inflight"] = "-l/--label"
    return needs


LONG_JOB_S = 600  # a job that may run longer than this notifies when it ends, unless it opts out


def _wants_notify(args, kind: str) -> bool:
    """Notify when asked, and by default for every bench and for any job with a timeout over ten minutes."""
    if getattr(args, "no_notify", False):
        return False
    if args.notify:
        return True
    return kind == "bench" or (args.timeout or 0) > LONG_JOB_S


def _read_local(path: str, what: str, max_bytes: int | None = None) -> bytes:
    limit = staging.limit_bytes() if max_bytes is None else max_bytes
    try:
        with open(path, "rb") as handle:
            data = handle.read(limit + 1)
    except OSError as exc:
        die(f"{what}: cannot read {path}: {exc}", EX_NOINPUT)
    if len(data) > limit:
        die(f"{what}: {path} is larger than the daemon takes ({limit // (1024 * 1024)} MB); "
            "fetch big inputs on the Spark instead")
    return data


def _daemon_stage_limit_bytes() -> int:
    """Ask the daemon for its advertised stage_max_mb so client-side size checks match the server's real cap."""
    local_limit = staging.limit_bytes()
    try:
        daemon = api("GET", "/v1/status").get("daemon") or {}
        mb = daemon.get("stage_max_mb")
        if isinstance(mb, (int, float)) and not isinstance(mb, bool) and mb >= 1:
            return int(float(mb) * 1024 * 1024)
    except SystemExit:
        pass
    except Exception:
        pass
    return local_limit


def _staged_files(args, max_bytes: int | None = None) -> tuple[list[dict], list[str], str | None]:
    """Files named by --script and --stage, read here so the job never depends on a copy in /tmp on the Spark.
    Returns (files as {name, data (bytes), mode}, default command for --script when none given, default label)."""
    files: list[dict] = []
    default_command: list[str] = []
    script_label: str | None = None
    limit = staging.limit_bytes() if max_bytes is None else max_bytes
    if args.script:
        if args.script == "-":
            if not args.command or args.command == ["--"]:
                die("--script - reads the script from stdin, so give the command that runs it: "
                    "dgxq submit --script - -- bash {staged}/script")
            data = sys.stdin.buffer.read(limit + 1)
            if len(data) > limit:
                die(f"--script -: stdin is larger than the daemon takes ({limit // (1024 * 1024)} MB)")
            files.append({"name": "script", "data": data, "mode": "x"})
            script_label = "script"
        else:
            name = os.path.basename(args.script)
            if not staging.NAME_OK.match(name) or name in staging.RESERVED:
                die(f"--script: the file name {name!r} must be plain: letters, digits, . _ + -")
            files.append({"name": name, "data": _read_local(args.script, "--script", limit), "mode": "x"})
            target = "{staged}/" + name
            interpreter = {".py": ["python3"], ".sh": ["bash"]}.get(os.path.splitext(name)[1], [])
            default_command = [*interpreter, target]
            script_label = name
    for item in args.stage or []:
        # If the literal string exists as a path (e.g. contains a colon in a directory name), do not split it.
        if os.path.exists(item):
            path, rel = item, os.path.basename(item)
        else:
            path, sep, rel = item.rpartition(":")
            if not sep:
                path, rel = item, os.path.basename(item)
        if not staging.NAME_OK.match(rel) or rel in staging.RESERVED:
            die(f"--stage: the name {rel!r} must be plain: letters, digits, . _ + - (no slashes)")
        if any(f["name"] == rel for f in files):
            die(f"--stage: {rel!r} is given twice")
        mode = "x" if os.access(path, os.X_OK) else ""
        files.append({"name": rel, "data": _read_local(path, "--stage", limit), "mode": mode})
    if len(files) > staging.MAX_FILES:
        die(f"--script and --stage include {len(files)} files, more than the daemon takes ({staging.MAX_FILES})")
    total = sum(len(f["data"]) for f in files)
    if total > limit:
        die(f"--script and --stage total {total // (1024 * 1024)} MB, more than the daemon takes "
            f"({limit // (1024 * 1024)} MB); fetch big inputs on the Spark instead")
    return files, default_command, script_label


def cmd_submit(args, wait: bool = False) -> int:
    command = list(args.command)
    if command and command[0] == "--":
        command = command[1:]
    need_stage_limit = bool(args.script or args.stage or args.checkout_local is not None)
    stage_limit = _daemon_stage_limit_bytes() if need_stage_limit else staging.limit_bytes()
    files, default_command, script_label = _staged_files(args, max_bytes=stage_limit)
    if not command:
        if not default_command:
            die("no command given. Usage: dgxq submit [options] -- <command>")
        command = default_command
    if args.shell or len(command) == 1 and re.search(r"\s", command[0]):
        command = ["bash", "-lc", " ".join(command)]
    if len(command) >= 2 and command[-1] == "--json" and not args.json:
        print("dgxq: note: trailing '--json' appeared after '--' and was passed to the job command; "
              "put --json before '--' to request JSON output from dgxq", file=sys.stderr)
    if args.bench and args.no_gpu:
        die("--bench and --no-gpu are different lanes; pick one")
    if args.checkout and args.checkout_local is not None:
        die("--checkout and --checkout-local both choose the code; pick one")
    if args.allow_dirty and args.checkout_local is None:
        die("--allow-dirty goes with --checkout-local")
    if args.bench_fail_fast and not args.bench:
        die("--bench-fail-fast only applies to --bench")
    if args.bench_fail_fast and args.bench_wait is not None:
        die("--bench-fail-fast and --bench-wait disagree: fail-fast does not wait; drop one")
    if not args.bench and (args.allow_noisy or args.bench_wait is not None or args.expect_count is not None):
        die("--allow-noisy, --bench-wait and --expect-count only apply to --bench jobs")
    if args.bench and args.resumable:
        die("--resumable does not apply to --bench jobs: a bench never resumes")
    if args.max_attempts is not None and not args.resumable:
        die("--max-attempts only applies with --resumable")
    if args.keep_warm and not args.model:
        die("--keep-warm keeps a model resident, so it needs --model")
    try:
        filled = presets.apply(args)
    except ValueError as exc:
        die(str(exc))
    if filled and not args.json:
        print(f"dgxq: preset {args.preset} filled {', '.join(filled)}", file=sys.stderr)

    local = is_local(base_url())
    require_inputs = []
    for spec in args.require_input or []:
        path, sep, digest = spec.rpartition(":")
        if sep and len(digest) == 64:
            spec = f"{os.path.abspath(path)}:{digest}" if local else spec
        elif local:
            spec = os.path.abspath(spec)
        require_inputs.append(spec)
    require_manifest = None
    if args.require_manifest:
        manifest = os.path.abspath(args.require_manifest) if local else args.require_manifest
        root = args.manifest_root or ""
        if root and local:
            root = os.path.abspath(root)
        require_manifest = {"manifest": manifest, "root": root}
    kind = "bench" if args.bench else "light" if args.no_gpu else "gpu"
    checkout_local = None
    if args.checkout_local is not None:
        checkout_local, local_files, summary = local_checkout.build(
            args.checkout_local, args.allow_dirty, max_bytes=stage_limit)
        if summary["dirty"] and kind == "bench" and not args.allow_dirty:
            die("a bench needs a clean tree: commit your changes, or pass --allow-dirty (the result is then marked "
                "invalid). Nothing was queued.")
        files = [*files, *local_files]
        if len(files) > staging.MAX_FILES:
            die(f"staged files plus --checkout-local exceed {staging.MAX_FILES} files")
        total = sum(len(f["data"]) for f in files)
        if total > stage_limit:
            die(f"staged files plus --checkout-local total {total // (1024 * 1024)} MB, more than the daemon takes "
                f"({stage_limit // (1024 * 1024)} MB)")
        if not args.json:
            state = "uncommitted changes included" if summary["dirty"] else "clean"
            shallow_tag = ", shallow snapshot" if summary.get("shallow") else ""
            print(f"dgxq: checkout-local {summary['name']} at {summary['sha'][:12]} ({state}{shallow_tag})",
                  file=sys.stderr)
            if summary["untracked"]:
                print(f"dgxq: note: {len(summary['untracked'])} untracked file(s) were not uploaded; "
                      "git add them to include them", file=sys.stderr)
    args._staged_files = files
    require_capabilities(_needs(args, kind))

    checkout, stack, cwd, env = resolve_workspace_and_stack(args, local=local, checkout_local=checkout_local)
    after_ids = []
    for chunk in args.after or []:
        for item in chunk.split(","):
            if item.strip():
                if not item.strip().isdigit():
                    die(f"--after takes job ids, got {item!r}")
                after_ids.append(int(item))
    after_any_ids = []
    for chunk in getattr(args, "after_any", None) or []:
        for item in chunk.split(","):
            if item.strip():
                if not item.strip().isdigit():
                    die(f"--after-any takes job ids, got {item!r}")
                after_any_ids.append(int(item))
    if after_ids and kind in ("gpu", "bench") and not getattr(args, "strict_after", False):
        die("hard --after on a GPU/bench job needs --strict-after "
            "(overnight fleets: use --after-any so one failure does not cancel the chain)", 2)
    default_label = (
        script_label
        or (command[2].split()[0] if command[:2] == ["bash", "-lc"] and command[2].split()
            else os.path.basename(command[0]))
    )
    body = {
        "after_ids": after_ids or None,
        "after_any_ids": after_any_ids or None,
        "argv": command,
        "cwd": cwd,
        "env": env,
        "label": args.label or default_label,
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
        "require_manifest": require_manifest,
        "model": args.model,
        "keep_warm": args.keep_warm,
        "notify": _wants_notify(args, kind),
        "ollama_url": args.ollama_url,
        "collect": args.collect or None,
        "check": not getattr(args, "no_check", False),  # preflight by default: a refusal now beats one after the wait
        "dry_run": bool(args.dry_run),
        "bench_fail_fast": bool(args.bench_fail_fast),
        "bench_cool_below_c": getattr(args, "bench_cool_below", None),
        "crash_loop_guard": not getattr(args, "no_crash_loop_guard", False),
        "override_breaker": bool(getattr(args, "override_breaker", False)),
        "strict_after": bool(getattr(args, "strict_after", False)),
        "bakeoff": bool(getattr(args, "bakeoff", False)),
    }
    act = getattr(args, "actor", None) or default_actor()
    if act:
        body["actor"] = act
    for key in ("mem_floor_mb", "run_mem_floor_mb", "stack_mem_floor_mb", "max_mem_mb"):
        val = getattr(args, key, None)
        if val is not None:
            body[key] = val
    if getattr(args, "force", False):
        body["force"] = True
    if files:
        body["files"] = [{"name": f["name"], "data": base64.b64encode(f["data"]).decode("ascii"),
                          "mode": f.get("mode", "")} for f in files]
    if args.dry_run:
        result = api("POST", "/v1/jobs", body)
        if args.json:
            print(json.dumps(result, indent=2))
        elif result["ok"]:
            print("dgxq: preflight ok: nothing in the way (nothing was queued)")
            print_notes(result)
        else:
            print("dgxq: preflight found problems (nothing was queued):", file=sys.stderr)
            for problem in result["problems"]:
                print(f"  - {problem}", file=sys.stderr)
        return 0 if result["ok"] else EX_USAGE
    job = api("POST", "/v1/jobs", body)
    status = api("GET", "/v1/status")
    ahead = len(status["queued"]) - 1 + len(status.get("running_all") or [])
    print(f"dgxq: queued {describe(job)}; {max(ahead, 0)} ahead", file=sys.stderr)
    print_notes(job)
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
    beat_timeout = max(2.0, min(15.0, lease / 3))

    def beat_once() -> None:
        try:
            api("POST", f"/v1/jobs/{job_id}/heartbeat", {}, timeout=beat_timeout)
        except SystemExit as exc:
            if exc.code in (EX_NOINPUT, EX_NOPERM, EX_USAGE):
                stop.set()

    def beat() -> None:
        while not stop.is_set():
            beat_once()
            if stop.wait(interval):
                return

    # Beat immediately so a short lease cannot expire before the first interval tick.
    beat_once()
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


def _print_job_summary(job: dict) -> None:
    from .. import disk as disk_mod
    job_id = job["id"]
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
    note = teardown_note(job)
    if note:
        print(f"dgxq: note: {note}", file=sys.stderr)
    bench = job.get("metrics", {}).get("bench")
    if bench:
        verdict = "valid" if bench.get("valid") else "INVALID: " + "; ".join(bench.get("invalid_reasons", []))
        print(f"dgxq: bench {verdict} (isolation={job.get('isolation')})", file=sys.stderr)
    for line in disk_mod.footer_lines(job):
        print(line, file=sys.stderr)


def follow(job_id: int, show_logs: bool, slice_s: float | None = None, offset: int = 0) -> int:
    announced = False
    delay = 0.25
    deadline = time.monotonic() + slice_s if slice_s else None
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
            if deadline is not None and time.monotonic() >= deadline and job["state"] not in ("done", "failed", "cancelled", "lost"):
                break
        if job["state"] in ("done", "failed", "cancelled", "lost"):
            # Final drain so EOF bytes that landed after the last poll are not dropped.
            if show_logs:
                for _ in range(8):
                    chunk = api("GET", f"/v1/jobs/{job_id}/logs?offset={offset}")
                    if chunk["data"]:
                        sys.stdout.write(chunk["data"])
                        sys.stdout.flush()
                    if chunk["next"] == offset:
                        break
                    offset = chunk["next"]
            job = api("GET", f"/v1/jobs/{job_id}")
            _print_job_summary(job)
            return exit_code_for(job)
        if deadline is not None and time.monotonic() >= deadline:
            print(f"dgxq: #{job_id} is {job['state']} after {slice_s:g}s; still running. Wait again with "
                  f"`dgxq wait {job_id} --slice {slice_s:g}`, or read it with `dgxq logs {job_id}`", file=sys.stderr)
            return EX_TEMPFAIL
        delay = 0.25 if got_data else min(1.0, delay * 1.5)
        sleep_s = delay if deadline is None else min(delay, max(0.02, deadline - time.monotonic()))
        time.sleep(sleep_s)


def follow_many(job_ids: list[int], slice_s: float | None = None) -> int:
    """Wait for multiple jobs concurrently; report each as it finishes and return non-zero if any failed."""
    ordered = list(dict.fromkeys(job_ids))
    pending = list(ordered)
    finished: dict[int, dict] = {}
    delay = 0.25
    deadline = time.monotonic() + slice_s if slice_s else None
    while pending:
        still_pending: list[int] = []
        any_done = False
        for jid in pending:
            job = api("GET", f"/v1/jobs/{jid}")
            if job["state"] in ("done", "failed", "cancelled", "lost"):
                finished[jid] = job
                _print_job_summary(job)
                any_done = True
            else:
                still_pending.append(jid)
        pending = still_pending
        if not pending:
            break
        if deadline is not None and time.monotonic() >= deadline:
            left = " ".join(str(i) for i in pending)
            print(f"dgxq: still active after {slice_s:g}s: {', '.join(f'#{i}' for i in pending)}. "
                  f"Wait again with `dgxq wait {left} --slice {slice_s:g}`", file=sys.stderr)
            return EX_TEMPFAIL
        delay = 0.25 if any_done else min(1.0, delay * 1.5)
        sleep_s = delay if deadline is None else min(delay, max(0.02, deadline - time.monotonic()))
        time.sleep(sleep_s)
    for jid in ordered:
        rc = exit_code_for(finished[jid])
        if rc != 0:
            return rc
    return 0


def cmd_wait(args) -> int:
    """Wait for one or more jobs. With --slice, wait at most that long and exit 75 (still running) so a caller can
    poll again without holding one long shell call open."""
    ids = args.id if isinstance(args.id, list) else [args.id]
    if len(ids) == 1:
        return follow(ids[0], show_logs=not args.quiet, slice_s=args.slice)
    return follow_many(ids, slice_s=args.slice)


def cmd_logs(args) -> int:
    tail = getattr(args, "tail", None)
    if tail is not None and tail < 0:
        die("--tail must be 0 or more", EX_USAGE)
    if tail is not None:
        chunk = api("GET", f"/v1/jobs/{args.id}/logs?tail={tail}")
        if chunk.get("tail_applied"):
            if chunk["data"]:
                sys.stdout.write(chunk["data"])
                sys.stdout.flush()
            if args.follow and not chunk.get("terminal"):
                return follow(args.id, show_logs=True, offset=chunk["next"])
            return 0
        # Fallback for older daemons that ignore ?tail=N.
        buf = [chunk["data"]] if chunk.get("data") else []
        offset = chunk["next"]
        cap = chunk.get("size") if isinstance(chunk.get("size"), int) else None
        while cap is None or offset < cap:
            more = api("GET", f"/v1/jobs/{args.id}/logs?offset={offset}")
            if more["data"]:
                buf.append(more["data"])
            nxt = more["next"]
            if nxt == offset:
                break
            offset = nxt
        lines = "".join(buf).splitlines(keepends=True)
        out = "".join(lines[-tail:]) if tail > 0 else ""
        if out:
            sys.stdout.write(out)
            sys.stdout.flush()
        if args.follow and not chunk.get("terminal"):
            return follow(args.id, show_logs=True, offset=offset)
        return 0
    if args.follow:
        return follow(args.id, show_logs=True)
    offset = 0
    cap: int | None = None
    while True:
        chunk = api("GET", f"/v1/jobs/{args.id}/logs?offset={offset}")
        if cap is None and isinstance(chunk.get("size"), int):
            cap = chunk["size"]
        data = chunk["data"]
        if data:
            sys.stdout.write(data)
        nxt = chunk["next"]
        if nxt == offset or (cap is not None and nxt >= cap):
            return 0
        offset = nxt


def cmd_forget(args) -> int:
    """Remove bulky on-disk data for finished jobs; keep the slim DB row unless --purge-row."""
    require_capabilities({"forget": "dgxq forget"})
    ids = list(args.id or [])
    mine = bool(getattr(args, "mine", False))
    if mine and ids:
        die("give job ids, or --mine (not both)", EX_USAGE)
    if not mine and not ids:
        die("give one or more finished job ids, or --mine --older-than DURATION", EX_USAGE)
    body: dict = {
        "purge_row": bool(getattr(args, "purge_row", False)),
        "force": bool(getattr(args, "force", False)),
        "dry_run": bool(getattr(args, "dry_run", False)),
        "i_pulled": bool(getattr(args, "i_pulled", False)),
    }
    if mine:
        body["mine"] = True
        if getattr(args, "older_than", None) is not None:
            body["older_than_s"] = args.older_than
        if getattr(args, "match", None):
            body["match"] = args.match
    else:
        body["ids"] = ids
    result = api("POST", "/v1/jobs/forget", body)
    rows = result.get("forgotten") or []
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        if not rows:
            print("no matching finished jobs")
        for row in rows:
            if row.get("error"):
                print(f"#{row['id']}: error: {row['error']}")
                continue
            action = row.get("action") or "?"
            mb = row.get("bytes_mb")
            extra = f" ({mb} MB)" if mb is not None else ""
            label = f" {row['label']}" if row.get("label") else ""
            print(f"#{row['id']}{label}: {action}{extra}")
        if result.get("bytes_freed_mb") and not body.get("dry_run"):
            print(f"freed {result['bytes_freed_mb']} MB")
        elif body.get("dry_run"):
            would = sum(r.get("bytes") or 0 for r in rows if not r.get("error"))
            print(f"dry-run: would free ~{round(would / (1024 * 1024), 3)} MB across {result.get('count', 0)} job(s)")
    return 0 if all(not r.get("error") for r in rows) else 1


def cmd_cancel(args) -> int:
    ids = list(args.id or [])
    reason = getattr(args, "reason", None)
    force = bool(getattr(args, "force", False))
    act = getattr(args, "actor", None) or default_actor()
    cancel_all = bool(getattr(args, "all", False))
    if getattr(args, "mine", False) or getattr(args, "queued", False) or cancel_all:
        if not getattr(args, "queued", False) or (not getattr(args, "mine", False) and not cancel_all):
            die("use --mine --queued (my queued backlog) or --all --queued (admin: all queued)", EX_USAGE)
        require_capabilities({"bulk-cancel": "dgxq cancel --mine --queued"})
        body: dict = {"mine_queued": True}
        if cancel_all:
            body["all"] = True
        else:
            body["owner"] = getattr(args, "owner", None) or default_owner()
            if act:
                body["actor"] = act
        if getattr(args, "match", None):
            body["match"] = args.match
        if reason:
            body["reason"] = reason
        if force:
            body["force"] = True
        if act and "actor" not in body:
            body["actor"] = act
        result = api("POST", "/v1/jobs/cancel", body)
        rows = result.get("cancelled") or []
        if args.json:
            print(json.dumps(result))
        else:
            if not rows:
                print("no matching queued jobs")
            for row in rows:
                if row.get("error"):
                    print(f"#{row['id']}: error: {row['error']}")
                else:
                    print(f"#{row['id']}: {row['state']}")
        return 0 if all(not r.get("error") for r in rows) else 1
    if not ids:
        die("give one or more job ids, or --mine --queued", EX_USAGE)
    cbody: dict = {}
    if reason:
        cbody["reason"] = reason
    if force:
        cbody["force"] = True
    if act:
        cbody["actor"] = act
    if len(ids) == 1:
        result = api("POST", f"/v1/jobs/{ids[0]}/cancel", cbody) if cbody else api("POST", f"/v1/jobs/{ids[0]}/cancel")
        if args.json:
            print(json.dumps(result))
        else:
            print(f"#{result['id']}: {result['state']}")
        return 0
    require_capabilities({"bulk-cancel": "dgxq cancel ID [ID ...]"})
    cbody["ids"] = ids
    result = api("POST", "/v1/jobs/cancel", cbody)
    rows = result.get("cancelled") or []
    if args.json:
        print(json.dumps(result))
    else:
        for row in rows:
            if row.get("error"):
                print(f"#{row['id']}: error: {row['error']}")
            else:
                print(f"#{row['id']}: {row['state']}")
    return 0 if all(not r.get("error") for r in rows) else 1


def _job_id_or_current(args) -> int:
    """The job to change: the one named, or the job this command runs inside ($DGXQ_JOB_ID), so an agent can ask
    for more time for its own job without knowing its id."""
    if args.id is not None:
        return args.id
    current = os.environ.get("DGXQ_JOB_ID", "")
    if current.isdigit():
        return int(current)
    die("give a job id (not inside a dgxq job, so there is no current job to change)", EX_USAGE)


def _print_amend(result: dict, args) -> None:
    if args.json:
        print(json.dumps(result))
        return
    job = result["job"]
    if not result["changed"]:
        print(f"#{result['id']}: already as asked, nothing changed")
        return
    for name, change in result["changes"].items():
        old, new = change["from"], change["to"]
        if name == "priority":
            line = f"#{result['id']}: priority {old} -> {new}"
            if job.get("position"):
                line += f" (queue position {job['position']})"
        else:
            line = f"#{result['id']}: {name.replace('_', ' ')} {duration(old) if old is not None else 'none'} -> {duration(new)}"
            if name == "timeout" and job.get("timeout_remaining_s") is not None:
                line += f", {duration(job['timeout_remaining_s'])} left"
        print(line)


def cmd_extend(args) -> int:
    """Ask for more time for a job that is queued or running. The worker picks the new limit up within a second."""
    require_capabilities({"amend": "dgxq extend"})
    body: dict = {}
    if args.by is not None:
        body["extend_by"] = args.by
    if args.to is not None:
        body["timeout"] = args.to
    if args.max_wait is not None:
        body["max_wait"] = args.max_wait
    if not body:
        die("say how much time: --by DURATION (add), --to DURATION (a new total), or --max-wait DURATION (queued job)",
            EX_USAGE)
    if args.reason:
        body["reason"] = args.reason
    if args.force:
        body["force"] = True
    job_id = _job_id_or_current(args)
    _print_amend(api("POST", f"/v1/jobs/{job_id}/amend", body), args)
    return 0


def cmd_priority(args) -> int:
    """Change the priority of a queued job: a new value, or --by to move it up or down from where it is."""
    require_capabilities({"amend": "dgxq priority"})
    if (args.value is None) == (args.by is None):
        die("give a new priority (dgxq priority ID 3) or a change (dgxq priority ID --by 2), not both and not neither",
            EX_USAGE)
    body: dict = {"priority": args.value} if args.value is not None else {"bump": args.by}
    if args.reason:
        body["reason"] = args.reason
    if args.force:
        body["force"] = True
    _print_amend(api("POST", f"/v1/jobs/{args.id}/amend", body), args)
    return 0


def cmd_progress(args) -> int:
    """Tell the queue how far this job is. Like `stage`, it does nothing outside a job, so a script can call it
    unconditionally and run unchanged on a laptop."""
    checkpoints = list(getattr(args, "checkpoint", None) or [])
    if checkpoints:
        ckpt_path = os.environ.get("DGXQ_CHECKPOINT")
        if not ckpt_path:
            # Fall back next to progress file's job dir when tests pass --file.
            prog = args.file or os.environ.get("DGXQ_PROGRESS")
            if prog:
                ckpt_path = str(Path(prog).with_name("checkpoint.json"))
        if not ckpt_path:
            print("dgxq progress: not inside a dgxq job (DGXQ_CHECKPOINT is not set); nothing recorded",
                  file=sys.stderr)
            return 0
        updates = {}
        for item in checkpoints:
            key, sep, value = item.partition("=")
            if not sep or not key:
                die(f"bad --checkpoint value {item!r}, expected KEY=VALUE")
            updates[key] = value
        try:
            progress.write_checkpoint(ckpt_path, updates)
        except OSError as exc:
            print(f"dgxq progress: cannot write checkpoint {ckpt_path}: {exc}", file=sys.stderr)
            return 1
        if args.percent is None and args.done is None and not args.message:
            return 0
    path = args.file or os.environ.get("DGXQ_PROGRESS")
    if not path:
        print("dgxq progress: not inside a dgxq job (DGXQ_PROGRESS is not set); nothing recorded", file=sys.stderr)
        return 0
    if args.percent is None and args.done is None and not args.message and not checkpoints:
        die("give a percent, --done and --total, --message, or --checkpoint KEY=VALUE")
    if (args.done is None) != (args.total is None):
        die("--done and --total go together")
    if args.percent is None and args.done is None and not args.message:
        return 0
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


def _parse_env_pairs(items: list[str] | None) -> dict[str, str]:
    given: dict[str, str] = {}
    for item in items or []:
        key, sep, value = item.partition("=")
        if not sep or not key:
            die(f"bad -e value {item!r}, expected KEY=VALUE")
        given[key] = value
    return given


def cmd_retry(args) -> int:
    """Resubmit an earlier job. Daemons with `retry-v2` clone every submitted flag and non-secret env var
    server-side (still requiring -e or --unset-env for secret-named vars) and accept per-retry overrides.

    With `--mine --failed`, retries the latest failed job per label in the window (capability `bulk-retry`).
    """
    daemon = api("GET", "/v1/status")["daemon"]
    caps = set(daemon.get("capabilities") or [])
    if "retry" not in caps:
        require_capabilities({"retry": "dgxq retry"})

    mine = bool(getattr(args, "mine", False))
    failed = bool(getattr(args, "failed", False))
    if mine or failed:
        if not mine or not failed:
            die("--mine and --failed go together (retry my recent failures)", EX_USAGE)
        if args.id is not None:
            die("give a job id, or --mine --failed (not both)", EX_USAGE)
        require_capabilities({"bulk-retry": "dgxq retry --mine --failed"})
        body: dict = {
            "mine": True,
            "failed": True,
            "dry_run": bool(getattr(args, "dry_run", False)),
            "override_breaker": bool(getattr(args, "override_breaker", False)),
            "since_s": float(getattr(args, "since", None) or 12 * 3600.0),
        }
        if getattr(args, "match", None):
            body["match"] = args.match
        result = api("POST", "/v1/jobs/retry", body)
        rows = result.get("retried") or []
        if args.json:
            print(json.dumps(result, indent=2))
        else:
            if not rows:
                print("no matching failed jobs")
            for row in rows:
                label = f" {row['label']}" if row.get("label") else ""
                if row.get("error"):
                    print(f"#{row['id']}{label}: error: {row['error']}")
                elif row.get("action") == "would_retry":
                    print(f"#{row['id']}{label}: would retry")
                else:
                    print(f"#{row['id']}{label}: retried as #{row.get('new_id')}")
            if body.get("dry_run"):
                print(f"dry-run: {result.get('count', 0)} job(s)")
        return 0 if all(not r.get("error") for r in rows) else 1

    if args.id is None:
        die("give a job id, or --mine --failed", EX_USAGE)

    given = _parse_env_pairs(args.env)
    unset_env = list(getattr(args, "unset_env", None) or [])
    after_ids = list(getattr(args, "after", None) or [])
    after_any_ids = list(getattr(args, "after_any", None) or [])
    needs_stack = getattr(args, "needs_stack", None)
    stack_override = None
    if needs_stack:
        stack_override = {"compose": needs_stack}
        if getattr(args, "stack_project", None):
            stack_override["project"] = args.stack_project
        if getattr(args, "stack_wait", None) is not None:
            stack_override["wait_s"] = args.stack_wait
        if getattr(args, "stack_env_file", None):
            stack_override["env_file"] = args.stack_env_file
    elif getattr(args, "stack_project", None) or getattr(args, "stack_wait", None) is not None or getattr(args, "stack_env_file", None):
        die("--stack-project / --stack-wait / --stack-env-file require --needs-stack")

    if "retry-v2" in caps:
        overrides: dict = {"owner": default_owner()}
        if args.label:
            overrides["label"] = args.label
        if given:
            overrides["env"] = given
        if unset_env:
            overrides["unset_env"] = unset_env
        if getattr(args, "timeout", None) is not None:
            overrides["timeout"] = args.timeout
        if getattr(args, "stall_timeout", None) is not None:
            overrides["stall_timeout"] = args.stall_timeout
        if getattr(args, "priority", None) is not None:
            overrides["priority"] = args.priority
        if after_ids:
            overrides["after_ids"] = after_ids
        if after_any_ids:
            overrides["after_any_ids"] = after_any_ids
        if stack_override is not None:
            overrides["stack"] = stack_override
        if getattr(args, "allow_noisy", None):
            overrides["allow_noisy"] = True
        if getattr(args, "bench_wait", None) is not None:
            overrides["bench_wait"] = args.bench_wait
        if getattr(args, "bench_cool_below", None) is not None:
            overrides["bench_cool_below_c"] = args.bench_cool_below
        if getattr(args, "bench_fail_fast", None):
            overrides["bench_fail_fast"] = True
        if getattr(args, "no_crash_loop_guard", False):
            overrides["crash_loop_guard"] = False
        if getattr(args, "override_breaker", False):
            overrides["override_breaker"] = True
        if getattr(args, "no_check", False):
            overrides["check"] = False
        if getattr(args, "dry_run", False):
            overrides["dry_run"] = True

        result = api("POST", f"/v1/jobs/{args.id}/retry", overrides)
        if overrides.get("dry_run"):
            if args.json:
                print(json.dumps(result))
            elif result["ok"]:
                print(f"dgxq: retry dry-run of #{args.id} ok (nothing was queued)", file=sys.stderr)
                for note in result.get("notes") or []:
                    print(f"dgxq: note: {note}", file=sys.stderr)
            else:
                print(f"dgxq: retry dry-run of #{args.id} found problems (nothing was queued):", file=sys.stderr)
                for problem in result["problems"]:
                    print(f"  - {problem}", file=sys.stderr)
            return 0 if result["ok"] else EX_USAGE
        job = result
    else:
        # Backward-compatible path for < 0.8.0 daemons.
        old = api("GET", f"/v1/jobs/{args.id}")
        if old.get("session"):
            die(f"#{args.id} was a workflow session; start a new one with `dgxq session start`")
        if is_local(base_url()):
            for name in old.get("env_names") or []:
                if name not in given and name not in unset_env and name in FORWARD_ENV and name in os.environ:
                    given[name] = os.environ[name]
        missing = [name for name in old.get("env_names") or [] if name not in given and name not in unset_env]
        if missing:
            die(f"#{args.id} had environment variables {', '.join(missing)}. The queue never keeps their values, so pass "
                "each one again: -e NAME=VALUE")
        body = {
            "argv": old["argv"], "cwd": old.get("cwd"), "env": given,
            "label": args.label or old.get("label"), "project": old.get("project"),
            "owner": default_owner(),
            "priority": args.priority if getattr(args, "priority", None) is not None else (old.get("priority") or 0),
            "timeout": args.timeout if getattr(args, "timeout", None) is not None else old.get("timeout"),
            "stall_timeout": args.stall_timeout if getattr(args, "stall_timeout", None) is not None else old.get("stall_timeout"),
            "timed": bool(old.get("timed")), "kind": old.get("kind") or "gpu",
            "allow_noisy": bool(getattr(args, "allow_noisy", None) or old.get("allow_noisy")),
            "bench_wait": args.bench_wait if getattr(args, "bench_wait", None) is not None else old.get("bench_wait"),
            "expect_count": old.get("expect_count"), "require_inputs": old.get("require_inputs") or [],
            "require_manifest": old.get("require_manifest") or None,
            "model": old.get("model"), "keep_warm": old.get("keep_warm") or None,
            "ollama_url": old.get("ollama_url"), "checkout": old.get("checkout") or None,
            "requirements": old.get("requirements"), "stack": stack_override or old.get("stack") or None,
            "collect": old.get("collect") or None, "notify": bool(old.get("notify")),
            "resumable": bool(old.get("resumable")),
            "max_attempts": old.get("max_attempts") if old.get("resumable") else None,
            "check": not getattr(args, "no_check", False), "retry_of": args.id,
            "bench_fail_fast": bool(getattr(args, "bench_fail_fast", None) or old.get("bench_fail_fast")),
        }
        if after_ids:
            body["after_ids"] = after_ids
        job = api("POST", "/v1/jobs", body)

    print(f"dgxq: retry of #{args.id} queued as #{job['id']}", file=sys.stderr)
    print_notes(job)
    if args.wait:
        return follow(job["id"], show_logs=True)
    if args.json:
        print(json.dumps(job))
    else:
        print(job["id"])
    return 0

