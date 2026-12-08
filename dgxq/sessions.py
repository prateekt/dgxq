"""Queued workflow sessions: hold a GPU slot (and optional compose stack) across multiple interactive agent commands,
with strict idle and TTL caps so a forgotten or crashed agent never leaks the box.

A session is a normal `gpu` job in the queue (`job["session"] = {idle_s, ttl_s}`), so it shares the GPU lane,
fairness, bench barrier, holds, reservations, stack leases, container ownership, artifact capture, and reaping.
"""

from __future__ import annotations

import json
import math
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

from . import common, stages, sysinfo

DEFAULT_IDLE_S = 180.0
DEFAULT_TTL_S = 1200.0
DEFAULT_STEP_TIMEOUT_S = 600.0
DEFAULT_MAX_IDLE_S = 900.0
DEFAULT_MAX_TTL_S = 3600.0
# A held session stays until its agent releases it. It has no idle close, only a hard lifetime so a crashed agent
# cannot keep a stack for ever, and it runs in the light lane so the GPU and the rest of the queue keep moving.
DEFAULT_HOLD_TTL_S = 4 * 3600.0
DEFAULT_HOLD_MAX_TTL_S = 12 * 3600.0
DEFAULT_HOLD_MAX_ACTIVE = 2
HOLD_WARN_S = 600.0  # an event this long before a held session expires, so what is inside can be extracted first
_ENV_KEY = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_PROTECTED_ENV_PREFIX = "DGXQ_"
RUNNER = Path(__file__).with_name("runner.py")


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, str(default)))
    except ValueError:
        return default


def limits() -> tuple[float, float, float, float]:
    """(min_idle_s, max_idle_s, min_ttl_s, max_ttl_s)."""
    return (
        max(0.1, _env_float("DGXQ_SESSION_MIN_IDLE_S", 10.0)),
        max(10.0, _env_float("DGXQ_SESSION_MAX_IDLE_S", DEFAULT_MAX_IDLE_S)),
        max(0.2, _env_float("DGXQ_SESSION_MIN_TTL_S", 30.0)),
        max(30.0, _env_float("DGXQ_SESSION_MAX_TTL_S", DEFAULT_MAX_TTL_S)),
    )


def hold_limits() -> tuple[float, int]:
    """(longest hold in seconds, held sessions one owner may have open)."""
    return (
        max(60.0, _env_float("DGXQ_SESSION_HOLD_MAX_S", DEFAULT_HOLD_MAX_TTL_S)),
        max(1, int(_env_float("DGXQ_SESSION_HOLD_MAX_ACTIVE", DEFAULT_HOLD_MAX_ACTIVE))),
    )


def is_hold(job_or_spec) -> bool:
    """True for a held session's job record or its session spec."""
    spec = job_or_spec.get("session") if "session" in job_or_spec else job_or_spec
    return bool(isinstance(spec, dict) and spec.get("hold"))


def _validate_hold(spec: dict) -> dict:
    if "idle_s" in spec:
        raise ValueError("a held session has no idle limit: it stays until released or until ttl_s")
    reason = spec.get("reason")
    if not isinstance(reason, str) or not reason.strip() or len(reason.strip()) > 200:
        raise ValueError("a held session needs a reason of 1 to 200 characters, so a person can tell why it is held")
    _, _, min_ttl, _ = limits()
    max_ttl, _ = hold_limits()
    ttl = spec.get("ttl_s", min(DEFAULT_HOLD_TTL_S, max_ttl))
    if (isinstance(ttl, bool) or not isinstance(ttl, (int, float))
            or not math.isfinite(float(ttl)) or not (min_ttl <= float(ttl) <= max_ttl)):
        raise ValueError(f"a held session ttl_s must be between {min_ttl:g} and {max_ttl:g} seconds")
    return {"idle_s": float(ttl), "ttl_s": float(ttl), "hold": True, "reason": reason.strip()}


def validate_session(spec) -> dict:
    """Validate a session spec (`{idle_s, ttl_s}`, or a held one with `hold` and `reason`). Raises ValueError."""
    if not isinstance(spec, dict):
        raise ValueError("session must be an object")
    if "hold" in spec and not isinstance(spec["hold"], bool):
        raise ValueError("session hold must be true or false")
    if spec.get("hold"):
        return _validate_hold(spec)
    if "reason" in spec:
        raise ValueError("a reason is only for a held session (--hold)")
    min_idle, max_idle, min_ttl, max_ttl = limits()
    ttl = spec.get("ttl_s", DEFAULT_TTL_S)
    idle = spec.get("idle_s", DEFAULT_IDLE_S)
    if (isinstance(ttl, bool) or not isinstance(ttl, (int, float))
            or not math.isfinite(float(ttl)) or not (min_ttl <= float(ttl) <= max_ttl)):
        raise ValueError(f"session ttl_s must be between {min_ttl:g} and {max_ttl:g} seconds")
    if (isinstance(idle, bool) or not isinstance(idle, (int, float))
            or not math.isfinite(float(idle)) or not (min_idle <= float(idle) <= max_idle)):
        raise ValueError(f"session idle_s must be between {min_idle:g} and {max_idle:g} seconds")
    ttl_f = float(ttl)
    idle_f = float(idle)
    if "idle_s" not in spec and idle_f > ttl_f:
        idle_f = ttl_f
    if idle_f > ttl_f:
        raise ValueError(f"session idle_s ({idle_f:g}s) cannot exceed ttl_s ({ttl_f:g}s)")
    return {"idle_s": idle_f, "ttl_s": ttl_f}


def validate_step(body: dict) -> dict:
    """Validate a `POST /v1/sessions/<id>/exec` request."""
    if not isinstance(body, dict):
        raise ValueError("body must be a JSON object")
    argv = body.get("argv")
    if not isinstance(argv, list) or not argv or len(argv) > 256:
        raise ValueError("argv must be a non-empty list of strings")
    if not all(isinstance(a, str) and "\0" not in a for a in argv):
        raise ValueError("argv entries must be strings without NUL bytes")
    cwd = body.get("cwd")
    if cwd is not None and (not isinstance(cwd, str) or "\0" in cwd):
        raise ValueError("cwd must be a string")
    env = body.get("env") or {}
    if not isinstance(env, dict) or not all(
        isinstance(k, str) and _ENV_KEY.match(k) and not k.startswith("DGXQ_")
        and isinstance(v, str) and "\0" not in v
        for k, v in env.items()
    ):
        raise ValueError("env must be a string-to-string object with valid non-DGXQ variable names")
    timeout = body.get("timeout")
    if timeout is not None:
        if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
                or not math.isfinite(float(timeout)) or float(timeout) <= 0):
            raise ValueError("timeout must be a positive number")
        timeout = float(timeout)
    return {"argv": argv, "cwd": cwd, "env": env, "timeout": timeout}


def _kill_group(proc: subprocess.Popen, grace_s: float = 3.0) -> bool:
    """Stop a step's process group. Returns True if the process exited cleanly, False if it survived SIGKILL."""
    pid = proc.pid
    try:
        os.killpg(pid, signal.SIGTERM)
    except OSError:
        return True
    try:
        proc.wait(timeout=grace_s)
        try:
            os.killpg(pid, signal.SIGKILL)  # clean up any straggler children that ignored SIGTERM
        except OSError:
            pass
        return True
    except subprocess.TimeoutExpired:
        pass
    try:
        os.killpg(pid, signal.SIGKILL)
    except OSError:
        return True
    try:
        proc.wait(timeout=5.0)
        return True
    except subprocess.TimeoutExpired:
        return False


def _append_line(path: Path, line: str) -> None:
    try:
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(line.rstrip("\n") + "\n")
    except OSError:
        pass


def _read_exit(path: Path) -> dict | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _resolve_step_cwd(step_cwd: str | None, default_cwd: str | None) -> str | None:
    base = os.path.expanduser(default_cwd) if default_cwd else None
    if not step_cwd:
        return base
    expanded = os.path.expanduser(step_cwd)
    if not os.path.isabs(expanded) and base:
        return str(Path(base) / expanded)
    return expanded


def _run_step(worker, job: dict, step: dict, job_dir: Path, env: dict, default_cwd: str | None,
              session_log: Path, ttl_deadline: float, wake) -> float:
    """Execute one session step via runner.py (no preexec_fn in the multi-threaded daemon).
    Returns seconds spent thermally paused during this step so the caller can extend ttl_deadline."""
    job_id = job["id"]
    step_id = step["id"]
    seq = step["seq"]
    kind = job.get("kind") or "gpu"
    steps_dir = job_dir / "steps"
    steps_dir.mkdir(parents=True, exist_ok=True)
    step_log = steps_dir / f"step-{seq:03d}.log"
    step_exit = steps_dir / f"step-{seq:03d}.exit.json"
    step_exit.unlink(missing_ok=True)
    worker.store.start_session_step(step_id, str(step_log))

    step_cwd = _resolve_step_cwd(step.get("cwd"), default_cwd)
    if step_cwd and not Path(step_cwd).is_dir():
        msg = f"cwd does not exist: {step_cwd}"
        step_log.write_text(msg + "\n", encoding="utf-8")
        worker.store.finish_session_step(step_id, "failed", 1, msg)
        _append_line(session_log, f"[step {seq:03d}] failed (cwd missing): {step_cwd}")
        return 0.0

    # Prevent step env from overwriting dgxq tracking variables (DGXQ_RUN_ID, DGXQ_JOB_DIR, etc.).
    user_step_env = {k: v for k, v in (step.get("env") or {}).items() if not k.startswith(_PROTECTED_ENV_PREFIX)}
    step_env = {**env, **user_step_env,
                "DGXQ_SESSION_ID": str(job_id), "DGXQ_STEP_ID": str(step_id), "DGXQ_STEP_SEQ": str(seq)}
    t0 = time.monotonic()
    cmd_preview = " ".join(step["argv"])[:120]
    _append_line(session_log, f"[step {seq:03d}] start: {cmd_preview}")

    try:
        with open(step_log, "wb") as handle:
            # Launch via runner.py so child oom_score_adj and DGXQ_JOB_UMASK are set inside a fresh
            # single-threaded process, avoiding preexec_fn fork() deadlock risk inside the daemon.
            proc = subprocess.Popen(
                [sys.executable, str(RUNNER), str(step_exit), "--", *step["argv"]],
                cwd=step_cwd, env=step_env,
                stdin=subprocess.DEVNULL, stdout=handle, stderr=subprocess.STDOUT,
                start_new_session=True,
            )
    except OSError as exc:
        msg = f"could not start command: {exc}"
        step_log.write_text(msg + "\n", encoding="utf-8")
        worker.store.finish_session_step(step_id, "failed", 127, msg)
        _append_line(session_log, f"[step {seq:03d}] failed (exit 127): {msg}")
        return 0.0

    step_limit = step.get("timeout") or DEFAULT_STEP_TIMEOUT_S
    step_deadline = min(ttl_deadline, t0 + float(step_limit))
    stall_s = job.get("stall_timeout")
    max_log = _env_float("DGXQ_LOG_MAX_MB", 512) * 1024 * 1024
    from . import common as _common
    run_floor = _common.run_mem_floor_mb(job)
    run_floor_hold_s = _common.run_mem_floor_hold_s(job)
    run_floor_grace_s = _common.run_mem_floor_grace_s()
    low_mem_since: float | None = None
    mem_pressure_warned = False
    log_seen = None
    log_changed = t0
    stall_hold = t0
    paused_added = 0.0
    step_state = "done"
    step_reason = None
    killed = False
    try:
        while proc.poll() is None:
            wake.clear()
            now_m = time.monotonic()
            resumed = worker.thermal.tick(job_id, proc.pid, kind=kind)
            if resumed:
                paused_added += resumed
                ttl_deadline += resumed
                step_deadline = min(ttl_deadline, step_deadline + resumed)
                stall_hold = now_m + (stall_s or 0)
                log_changed = now_m
            paused = worker.thermal.is_paused(job_id)
            if worker.stopping.is_set():
                # End this step; the session itself hands off so the next daemon keeps the hold open.
                worker.thermal.release(job_id)
                killed = True
                step_state, step_reason = "lost", "daemon stopped"
                break
            if worker.store.is_cancel_requested(job_id):
                worker.thermal.release(job_id)
                killed = True
                step_state, step_reason = "cancelled", "session cancelled"
                break
            if worker.store.session_end_requested(job_id):
                worker.thermal.release(job_id)
                killed = True
                step_state, step_reason = "cancelled", "session ended"
                break
            if not paused and now_m >= step_deadline:
                worker.thermal.release(job_id)
                killed = True
                step_state = "failed"
                step_reason = "session TTL reached" if now_m >= ttl_deadline else f"step timed out after {step_limit:g}s"
                break
            if stall_s and not paused and now_m > stall_hold and (now_m - log_changed) > stall_s:
                worker.thermal.release(job_id)
                killed = True
                step_state, step_reason = "failed", f"stalled: no output for {stall_s:.0f}s"
                break
            try:
                st = step_log.stat()
                if st.st_size > max_log:
                    worker.thermal.release(job_id)
                    killed = True
                    step_state, step_reason = "failed", f"step log size cap exceeded ({max_log / 1048576:.0f} MB)"
                    break
                seen = (st.st_size, st.st_mtime_ns)
                if seen != log_seen:
                    log_seen, log_changed = seen, now_m
            except OSError:
                pass
            if run_floor > 0:
                avail = sysinfo.mem_available_mb()
                if avail is not None and avail < run_floor:
                    in_grace = (now_m - t0) < run_floor_grace_s
                    if in_grace:
                        low_mem_since = None
                        if not mem_pressure_warned:
                            mem_pressure_warned = True
                            worker.store.add_event(
                                "warn", "memory_pressure",
                                f"session #{job_id} step {seq}: {avail:.0f} MB available below floor "
                                f"{run_floor:.0f} MB during startup grace",
                                {"job": job_id, "step": step_id, "available_mb": avail, "floor_mb": run_floor})
                    elif low_mem_since is None:
                        low_mem_since = now_m
                    elif now_m - low_mem_since >= run_floor_hold_s:
                        worker.thermal.release(job_id)
                        killed = True
                        step_state = "failed"
                        step_reason = f"memory watchdog: {avail:.0f} MB available, floor {run_floor:.0f} MB"
                        break
                else:
                    low_mem_since = None
            wake.wait(0.1)
    finally:
        worker.thermal.release(job_id)
    if killed:
        if not _kill_group(proc):
            if kind != "light":
                worker.quarantined = True
            worker.store.add_event(
                "alert", "stuck_process",
                f"session #{job_id} step {seq} pid {proc.pid} ignored SIGKILL"
                + ("; GPU lane quarantined" if kind != "light" else ""),
                {"job": job_id, "step": step_id, "pid": proc.pid, "kind": kind},
            )
    try:
        rc = proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        if not _kill_group(proc, grace_s=0.5) and kind != "light":
            worker.quarantined = True
        rc = proc.poll()
    rec = _read_exit(step_exit)
    if step_state == "done" and rc != 0:
        step_state = "failed"
        if rec and rec.get("error"):
            step_reason = rec["error"]
    worker.store.finish_session_step(step_id, step_state, rc, step_reason)
    elapsed = time.monotonic() - t0
    _append_line(session_log, f"[step {seq:03d}] {step_state} exit={rc} ({elapsed:.1f}s)")
    return paused_added


def run_session(worker, job: dict, job_dir: Path, env: dict, cwd: str | None,
                log_path: Path) -> tuple[int | None, str, str | None]:
    """Keep the session open, run submitted steps one by one, and close cleanly on end, cancel, idle, or TTL."""
    job_id = job["id"]
    cfg = job["session"]
    hold = bool(cfg.get("hold"))
    idle_s = float(cfg["idle_s"])
    ttl_s = float(cfg["ttl_s"])
    stage_path = env.get("DGXQ_STAGE_FILE")
    warned_expiry = False
    t_start = time.monotonic()
    ttl_deadline = t_start + ttl_s
    last_active = t_start
    last_active_wall = worker.store.clock()
    steps_ran = 0
    wake = worker.session_wake.event_for(job_id) if hasattr(worker.session_wake, "event_for") else worker.session_wake

    def mark(name: str) -> None:
        """A stage mark, so `dgxq report` shows the time (and power, when sampled) of every step and of the holds
        between them. Never lets a full disk stop the session."""
        if stage_path:
            try:
                stages.mark(name, stage_path)
            except OSError:
                pass

    def publish(state: str, active_step=None, idle_left: float | None = None):
        ttl_left = max(0.0, ttl_deadline - time.monotonic())
        info = {
            "ready": state == "open",
            "state": state,
            "idle_s": None if hold else idle_s,
            "ttl_s": ttl_s,
            "steps": steps_ran,
            "active_step": active_step,
            "last_active_at": last_active_wall if state == "open" else None,
            "idle_left_s": None if hold else (
                round(max(0.0, idle_left), 1) if idle_left is not None else round(idle_s, 1)),
            "ttl_left_s": round(ttl_left, 1),
        }
        if hold:
            info["hold"] = True
            info["reason"] = cfg.get("reason")
        worker.store.merge_metrics(job_id, session=info)

    publish("open", idle_left=idle_s)
    if hold:
        _append_line(log_path, f"[session #{job_id}] held until released (ttl={ttl_s:g}s): {cfg.get('reason')}")
    else:
        _append_line(log_path, f"[session #{job_id}] open (idle={idle_s:g}s, ttl={ttl_s:g}s)")
    mark("held" if hold else "open")
    last_publish = time.monotonic()

    try:
        while True:
            wake.clear()
            if worker.stopping.is_set():
                # Leave the session running: the next daemon adopts it (queued steps stay queued).
                publish("open", idle_left=idle_s if not hold else None)
                _append_line(log_path, f"[session #{job_id}] handed off across daemon stop")
                return None, "handoff", None
            if worker.store.is_cancel_requested(job_id):
                worker.store.cancel_pending_session_steps(job_id, "session cancelled")
                publish("cancelled")
                _append_line(log_path, f"[session #{job_id}] cancelled")
                return None, "cancelled", worker.store.cancel_reason(job_id)
            if worker.store.session_end_requested(job_id):
                worker.store.cancel_pending_session_steps(job_id, "session ended")
                publish("closed")
                _append_line(log_path, f"[session #{job_id}] closed by request ({steps_ran} step(s))")
                return 0, "done", None

            now_m = time.monotonic()
            if now_m >= ttl_deadline:
                worker.store.cancel_pending_session_steps(job_id, "session TTL reached")
                publish("ttl_expired")
                msg = f"session TTL reached ({ttl_s:g}s)"
                _append_line(log_path, f"[session #{job_id}] {msg}")
                worker.store.add_event("info", "session_ttl_closed", f"session #{job_id} {msg}", {"job": job_id, "steps": steps_ran})
                return None, "failed", msg

            if hold and not warned_expiry and ttl_deadline - now_m <= min(HOLD_WARN_S, ttl_s / 2):
                warned_expiry = True
                left = max(0, int(ttl_deadline - now_m))
                worker.store.add_event(
                    "warn", "hold_expiring",
                    f"held session #{job_id} ({job.get('owner') or 'anon'}) ends in {left // 60} min "
                    f"and its containers are removed then: extract what you need now",
                    {"job": job_id, "ttl_left_s": left})

            # A benchmark owns the box while it runs: a held session keeps what it has but starts no new step.
            with worker.lock:
                bench_active = "bench" in worker.active.values()
            if hold and bench_active:
                if now_m - last_publish >= 5.0:
                    publish("open", idle_left=idle_s)
                    last_publish = now_m
                wake.wait(0.5)
                continue

            step = worker.store.next_session_step(job_id)
            if step is not None:
                last_active_wall = worker.store.clock()
                publish("open", active_step={"id": step["id"], "seq": step["seq"], "argv": step["argv"]})
                first = os.path.basename(step["argv"][0]) if step.get("argv") else "step"
                mark(f"step-{step['seq']:03d} {first}")
                paused_added = _run_step(worker, job, step, job_dir, env, cwd, log_path, ttl_deadline, wake)
                ttl_deadline += paused_added
                steps_ran += 1
                last_active = time.monotonic()
                last_active_wall = worker.store.clock()
                mark("held" if hold else "open")
                publish("open", active_step=None, idle_left=idle_s)
                last_publish = last_active
                continue

            idle_for = now_m - last_active
            if not hold and idle_for >= idle_s:
                msg = f"session closed after {idle_s:g}s idle"
                publish("idle_closed", idle_left=0.0)
                worker.store.cancel_pending_session_steps(job_id, msg)
                _append_line(log_path, f"[session #{job_id}] {msg} ({steps_ran} step(s))")
                worker.store.add_event("info", "session_idle_closed", f"session #{job_id} {msg}",
                                       {"job": job_id, "steps": steps_ran})
                return 0, "done", msg

            if now_m - last_publish >= 5.0:
                publish("open", idle_left=idle_s - idle_for)
                last_publish = now_m

            if hold:
                wait_for = min(0.2, max(0.02, ttl_deadline - now_m))
            else:
                wait_for = min(0.2, max(0.02, min(idle_s - idle_for, ttl_deadline - now_m)))
            wake.wait(wait_for)
    finally:
        if hasattr(worker.session_wake, "discard"):
            worker.session_wake.discard(job_id)
