"""Queued workflow sessions: hold a GPU slot (and optional compose stack) across multiple interactive agent commands,
with strict idle and TTL caps so a forgotten or crashed agent never leaks the box.

A session is a normal `gpu` job in the queue (`job["session"] = {idle_s, ttl_s}`), so it shares the GPU lane,
fairness, bench barrier, holds, reservations, stack leases, container ownership, artifact capture, and reaping.
"""

from __future__ import annotations

import os
import signal
import subprocess
import time
from pathlib import Path

DEFAULT_IDLE_S = 180.0
DEFAULT_TTL_S = 1200.0
DEFAULT_STEP_TIMEOUT_S = 600.0
DEFAULT_MAX_IDLE_S = 900.0
DEFAULT_MAX_TTL_S = 3600.0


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


def validate_session(spec) -> dict:
    """Validate a session spec (`{idle_s, ttl_s}`). Raises ValueError on bad bounds."""
    if not isinstance(spec, dict):
        raise ValueError("session must be an object")
    min_idle, max_idle, min_ttl, max_ttl = limits()
    ttl = spec.get("ttl_s", DEFAULT_TTL_S)
    idle = spec.get("idle_s", DEFAULT_IDLE_S)
    if isinstance(ttl, bool) or not isinstance(ttl, (int, float)) or not (min_ttl <= float(ttl) <= max_ttl):
        raise ValueError(f"session ttl_s must be between {min_ttl:g} and {max_ttl:g} seconds")
    if isinstance(idle, bool) or not isinstance(idle, (int, float)) or not (min_idle <= float(idle) <= max_idle):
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
        isinstance(k, str) and isinstance(v, str) and "\0" not in k and "\0" not in v for k, v in env.items()
    ):
        raise ValueError("env must be a string-to-string object")
    timeout = body.get("timeout")
    if timeout is not None:
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
            raise ValueError("timeout must be a positive number")
        timeout = float(timeout)
    return {"argv": argv, "cwd": cwd, "env": env, "timeout": timeout}


def _kill_group(pid: int, grace_s: float = 3.0) -> None:
    try:
        os.killpg(pid, signal.SIGTERM)
    except OSError:
        return
    end = time.monotonic() + grace_s
    while time.monotonic() < end:
        try:
            os.killpg(pid, 0)
        except OSError:
            return
        time.sleep(0.1)
    try:
        os.killpg(pid, signal.SIGKILL)
    except OSError:
        pass


def _append_line(path: Path, line: str) -> None:
    try:
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(line.rstrip("\n") + "\n")
    except OSError:
        pass


def _run_step(worker, job: dict, step: dict, job_dir: Path, env: dict, default_cwd: str | None,
              session_log: Path, ttl_deadline: float) -> None:
    job_id = job["id"]
    step_id = step["id"]
    seq = step["seq"]
    steps_dir = job_dir / "steps"
    steps_dir.mkdir(parents=True, exist_ok=True)
    step_log = steps_dir / f"step-{seq:03d}.log"
    worker.store.start_session_step(step_id, str(step_log))

    step_cwd = step.get("cwd") or default_cwd
    if step_cwd and not Path(step_cwd).is_dir():
        msg = f"cwd does not exist: {step_cwd}"
        step_log.write_text(msg + "\n", encoding="utf-8")
        worker.store.finish_session_step(step_id, "failed", 1, msg)
        _append_line(session_log, f"[step {seq:03d}] failed (cwd missing): {step_cwd}")
        return

    step_env = {**env, **(step.get("env") or {}),
                "DGXQ_SESSION_ID": str(job_id), "DGXQ_STEP_ID": str(step_id), "DGXQ_STEP_SEQ": str(seq)}
    t0 = time.monotonic()
    cmd_preview = " ".join(step["argv"])[:120]
    _append_line(session_log, f"[step {seq:03d}] start: {cmd_preview}")

    try:
        with open(step_log, "wb") as handle:
            proc = subprocess.Popen(
                step["argv"], cwd=step_cwd, env=step_env,
                stdout=handle, stderr=subprocess.STDOUT, start_new_session=True,
            )
    except OSError as exc:
        msg = f"could not start command: {exc}"
        step_log.write_text(msg + "\n", encoding="utf-8")
        worker.store.finish_session_step(step_id, "failed", 127, msg)
        _append_line(session_log, f"[step {seq:03d}] failed (exit 127): {msg}")
        return

    step_limit = step.get("timeout") or DEFAULT_STEP_TIMEOUT_S
    step_deadline = min(ttl_deadline, t0 + float(step_limit))
    step_state = "done"
    step_reason = None
    while proc.poll() is None:
        if worker.stopping.is_set():
            _kill_group(proc.pid)
            step_state, step_reason = "lost", "daemon stopped"
            break
        if worker.store.is_cancel_requested(job_id):
            _kill_group(proc.pid)
            step_state, step_reason = "cancelled", "session cancelled"
            break
        if worker.store.session_end_requested(job_id):
            _kill_group(proc.pid)
            step_state, step_reason = "cancelled", "session ended"
            break
        now_m = time.monotonic()
        if now_m >= step_deadline:
            _kill_group(proc.pid)
            step_state = "failed"
            step_reason = "session TTL reached" if now_m >= ttl_deadline else f"step timed out after {step_limit:g}s"
            break
        worker.session_wake.wait(0.1)
        worker.session_wake.clear()
    try:
        rc = proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        _kill_group(proc.pid, grace_s=0.5)
        rc = proc.poll()
    if step_state == "done" and rc != 0:
        step_state = "failed"
    worker.store.finish_session_step(step_id, step_state, rc, step_reason)
    elapsed = time.monotonic() - t0
    _append_line(session_log, f"[step {seq:03d}] {step_state} exit={rc} ({elapsed:.1f}s)")


def run_session(worker, job: dict, job_dir: Path, env: dict, cwd: str | None,
                log_path: Path) -> tuple[int | None, str, str | None]:
    """Keep the session open, run submitted steps one by one, and close cleanly on end, cancel, idle, or TTL."""
    job_id = job["id"]
    cfg = job["session"]
    idle_s = float(cfg["idle_s"])
    ttl_s = float(cfg["ttl_s"])
    t_start = time.monotonic()
    ttl_deadline = t_start + ttl_s
    last_active = t_start
    steps_ran = 0

    def publish(state: str, active_step=None, idle_left: float | None = None):
        now_wall = worker.store.clock()
        ttl_left = max(0.0, ttl_deadline - time.monotonic())
        info = {
            "ready": state == "open",
            "state": state,
            "idle_s": idle_s,
            "ttl_s": ttl_s,
            "steps": steps_ran,
            "active_step": active_step,
            "last_active_at": now_wall if active_step is not None or state == "open" else None,
            "idle_left_s": round(max(0.0, idle_left), 1) if idle_left is not None else round(idle_s, 1),
            "ttl_left_s": round(ttl_left, 1),
        }
        worker.store.merge_metrics(job_id, session=info)

    publish("open", idle_left=idle_s)
    _append_line(log_path, f"[session #{job_id}] open (idle={idle_s:g}s, ttl={ttl_s:g}s)")
    last_publish = time.monotonic()

    while True:
        if worker.stopping.is_set():
            worker.store.cancel_pending_session_steps(job_id, "daemon stopped")
            publish("lost")
            _append_line(log_path, f"[session #{job_id}] lost: daemon stopped")
            return None, "lost", "daemon stopped while session was open"
        if worker.store.is_cancel_requested(job_id):
            worker.store.cancel_pending_session_steps(job_id, "session cancelled")
            publish("cancelled")
            _append_line(log_path, f"[session #{job_id}] cancelled")
            return None, "cancelled", "cancelled by request"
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

        step = worker.store.next_session_step(job_id)
        if step is not None:
            publish("open", active_step={"id": step["id"], "seq": step["seq"], "argv": step["argv"]})
            _run_step(worker, job, step, job_dir, env, cwd, log_path, ttl_deadline)
            steps_ran += 1
            last_active = time.monotonic()
            publish("open", active_step=None, idle_left=idle_s)
            last_publish = last_active
            continue

        idle_for = now_m - last_active
        if idle_for >= idle_s:
            publish("idle_closed", idle_left=0.0)
            msg = f"session closed after {idle_s:g}s idle"
            _append_line(log_path, f"[session #{job_id}] {msg} ({steps_ran} step(s))")
            worker.store.add_event("info", "session_idle_closed", f"session #{job_id} {msg}",
                                   {"job": job_id, "steps": steps_ran})
            return 0, "done", msg

        if now_m - last_publish >= 5.0:
            publish("open", idle_left=idle_s - idle_for)
            last_publish = now_m

        wait_for = min(0.2, max(0.02, min(idle_s - idle_for, ttl_deadline - now_m)))
        worker.session_wake.wait(wait_for)
        worker.session_wake.clear()
