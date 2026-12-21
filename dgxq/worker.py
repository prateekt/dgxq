"""Job execution with three lanes.

- bench: strict isolation. Runs alone. A queued bench is a barrier: nothing behind it starts until it has
  run, and nothing runs alongside it.
- gpu (default): one at a time, exclusive use of the GPU.
- light (--no-gpu): up to DGXQ_LIGHT_CONCURRENCY at a time (default 2), may overlap a gpu job and a
  stack-disjoint bench (same compose project still blocked).

Every job runs in its own process group in its own thread. Each job gets: a snapshot of what was resident
before it started, admission checks (GPU health, memory, disk), a monitor loop (timeout, cancel, stall, log
size, memory watchdog), and a reaper pass when it ends, whatever the outcome.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

from . import (breaker, capture, common, docker, ergonomics, models, notify, preflight, progress, provenance,
               reservations, runtimes, sessions, stacks, stages, staging, workspace)
from .bootguard import BootGuard
from .thermal import ThermalGuard
from . import ollama, power, reaper, sysinfo
from .bench import BenchRun, check_inputs, is_ollama
from .store import Store

TERM_GRACE_S = 10.0
KILL_WAIT_S = 15.0
TAIL_LINES = 20
RUNNER = Path(__file__).with_name("runner.py")
DEFAULT_TIMEOUT_S = {"bench": 14400.0, "light": 3600.0, "gpu": 0.0}  # 0 means no limit


def log(message: str) -> None:
    print(f"[dgxq {time.strftime('%H:%M:%S')}] {message}", file=sys.stderr, flush=True)


_scope_fallback_logged = False


def start_job_runner(job_id: int, exit_path: Path, argv: list, *, cwd, env: dict, logfile,
                     max_mem_mb: int | None = None) -> subprocess.Popen:
    """Start runner.py for a job, preferring a transient user scope so job RSS leaves dgxq.service.

    systemd-run --user --scope puts the process tree in dgxq-job-ID.scope (avoids the ~30G unit peak
    and leftover cgroup PIDs that contributed to #1596/#1597). Falls back to a plain Popen with a new
    session when systemd-run is missing or refuses. Set DGXQ_JOB_SCOPE=0 to force the fallback.
    """
    global _scope_fallback_logged
    runner_cmd = [sys.executable, str(RUNNER), str(exit_path), "--", *argv]
    use_scope = os.environ.get("DGXQ_JOB_SCOPE", "1").strip() not in ("0", "false", "no")
    if use_scope and shutil.which("systemd-run"):
        scope_unit = f"dgxq-job-{int(job_id)}.scope"
        scope_cmd = [
            "systemd-run", "--user", "--scope", "--collect", "--quiet",
            f"--unit={scope_unit}",
        ]
        cap = max_mem_mb
        if cap is None:
            default_cap = int(_env_float("DGXQ_DEFAULT_JOB_MEMORY_MAX_MB", 0) or 0)
            if default_cap > 0:
                cap = default_cap
        if cap is not None and int(cap) > 0:
            scope_cmd.extend(["-p", f"MemoryMax={int(cap)}M"])
            swap_raw = os.environ.get("DGXQ_JOB_MEMORY_SWAP_MAX_MB")
            if swap_raw is not None and swap_raw.strip() != "":
                try:
                    swap_cap = int(float(swap_raw))
                    scope_cmd.extend(["-p", f"MemorySwapMax={max(0, swap_cap)}M"])
                except ValueError:
                    pass
        scope_cmd.extend(["--", *runner_cmd])
        try:
            return subprocess.Popen(
                scope_cmd, cwd=cwd or None, env=env, stdin=subprocess.DEVNULL,
                stdout=logfile, stderr=subprocess.STDOUT, start_new_session=True)
        except OSError as exc:
            if not _scope_fallback_logged:
                _scope_fallback_logged = True
                log(f"systemd-run --scope unavailable ({exc!r}); jobs start in the daemon session")
    elif use_scope and not _scope_fallback_logged:
        _scope_fallback_logged = True
        log("systemd-run not on PATH; jobs start in the daemon session")
    return subprocess.Popen(
        runner_cmd, cwd=cwd or None, env=env, stdin=subprocess.DEVNULL,
        stdout=logfile, stderr=subprocess.STDOUT, start_new_session=True)


def _env_float(name, default):
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return float(default)


def _proc_stat_fields(pid: int) -> list[str] | None:
    try:
        stat = (sysinfo.proc_root() / str(pid) / "stat").read_text()
    except OSError:
        return None
    parts = stat.rsplit(")", 1)
    if len(parts) < 2:
        return None
    return parts[1].split()


def proc_start(pid: int) -> str | None:
    """Process start time from /proc, used to tell a live job from a recycled PID."""
    return common.proc_start(pid)


def proc_state(pid: int) -> str | None:
    fields = _proc_stat_fields(pid)
    return fields[0] if fields else None


def pid_alive(pid: int, start: str | None) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    fields = _proc_stat_fields(pid)
    if fields:
        if fields[0] == "Z":  # exited, not yet reaped by its parent: as good as gone
            return False
        current = fields[19] if len(fields) > 19 else None
        return start is None or current is None or current == start
    return True


def read_exit(path) -> dict | None:
    """The record runner.py left for a job, or None if it has not finished (or never wrote one)."""
    if not path:
        return None
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None


LIMIT_RECHECK_S = 1.0  # how often a running job's time limit is re-read, so an extension takes effect at once


def timeout_warn_s(limit: float) -> float:
    """How long before its limit a running job is warned about: a tenth of the limit, at least
    DGXQ_TIMEOUT_WARN_S (default 15 min), never more than half of it."""
    return min(limit / 2.0, max(_env_float("DGXQ_TIMEOUT_WARN_S", 900.0), limit / 10.0))


def default_timeout(kind: str) -> float | None:
    """Seconds, or None for no limit. A job's own --timeout always wins over this."""
    name = {"bench": "DGXQ_TIMEOUT_BENCH_S", "light": "DGXQ_TIMEOUT_LIGHT_S", "gpu": "DGXQ_TIMEOUT_GPU_S"}.get(kind)
    value = _env_float(name, DEFAULT_TIMEOUT_S.get(kind, 0.0)) if name else 0.0
    return value or None


class AdoptedProc:
    """A job process that an earlier daemon started. It is not our child, so its status comes from the exit file.

    poll() returns the exit code once the process is gone. If the process ended without leaving a record
    (killed with the runner, or the host rebooted), the code is -1 and exit_known is False.
    """

    def __init__(self, pid: int, start: str | None, exit_file: str | None):
        self.pid = pid
        self.start = start
        self.exit_file = exit_file
        self.returncode = None
        self.exit_known = False
        self.record: dict = {}

    def poll(self):
        if self.returncode is not None:
            return self.returncode
        if pid_alive(self.pid, self.start):
            return None
        rec = read_exit(self.exit_file)
        if rec is not None and rec.get("exit_code") is not None:
            self.exit_known = True
            self.record = rec
            self.returncode = int(rec["exit_code"])
        else:
            self.returncode = -1
        return self.returncode

    def wait(self, timeout=None):
        end = None if timeout is None else time.monotonic() + timeout
        while True:
            rc = self.poll()
            if rc is not None:
                return rc
            if end is not None and time.monotonic() >= end:
                raise subprocess.TimeoutExpired(f"pid {self.pid}", timeout)
            time.sleep(0.2)


def kill_group(pgid: int, sig: int) -> None:
    try:
        os.killpg(pgid, sig)
    except (ProcessLookupError, PermissionError):
        pass


def tail(path: Path, lines: int = TAIL_LINES, max_bytes: int = 64 * 1024) -> str:
    try:
        with open(path, "rb") as handle:
            handle.seek(0, os.SEEK_END)
            size = handle.tell()
            handle.seek(max(0, size - max_bytes))
            data = handle.read(max_bytes).decode("utf-8", errors="replace")
    except OSError:
        return ""
    return "\n".join(data.splitlines()[-lines:])


class _SessionWakeHub:
    """Broadcast-compatible wake handle: setting it wakes all sessions, while per-session
    events (`event_for(job_id)`) allow waking one session without spurious wakeups across peers."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._events: dict[int, threading.Event] = {}
        self._global = threading.Event()

    def event_for(self, job_id: int) -> threading.Event:
        with self._lock:
            ev = self._events.get(job_id)
            if ev is None:
                ev = threading.Event()
                self._events[job_id] = ev
            return ev

    def discard(self, job_id: int) -> None:
        with self._lock:
            self._events.pop(job_id, None)

    def wake(self, job_id: int | None = None) -> None:
        if job_id is None:
            self.set()
            return
        with self._lock:
            ev = self._events.get(job_id)
        if ev is not None:
            ev.set()

    def set(self) -> None:
        self._global.set()
        with self._lock:
            events = list(self._events.values())
        for ev in events:
            ev.set()

    def clear(self) -> None:
        self._global.clear()

    def is_set(self) -> bool:
        return self._global.is_set()

    def wait(self, timeout: float | None = None) -> bool:
        return self._global.wait(timeout)


def _crash_loop_restarts(job: dict) -> int:
    """Restart threshold before the container crash-loop watchdog auto-fails a running job (0 = disabled)."""
    if job.get("crash_loop_guard") is False:
        return 0
    return max(0, int(_env_float("DGXQ_CRASH_LOOP_RESTARTS", 8)))


def _crash_loop_poll_s() -> float:
    return max(1.0, _env_float("DGXQ_CRASH_LOOP_POLL_S", 15.0))


def _stall_warn_s() -> float:
    return max(0.0, _env_float("DGXQ_STALL_WARN_S", 1200.0))


class Worker(threading.Thread):
    def __init__(self, store: Store, log_dir, poll_s: float = 0.5, janitor=None):
        super().__init__(daemon=True, name="dgxq-worker")
        self.store = store
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.poll_s = poll_s
        self.janitor = janitor
        self.coord_lock = getattr(janitor, "coord_lock", None) or threading.RLock()
        if janitor is not None and getattr(janitor, "coord_lock", None) is not self.coord_lock:
            janitor.coord_lock = self.coord_lock
        self.wake = threading.Event()
        self.session_wake = _SessionWakeHub()
        self.stopping = threading.Event()
        self.last_tick = time.monotonic()
        self._notify_at = 0.0
        self.input_details: dict = {}  # job id -> checked inputs, from admission to the start of the run
        self.quarantined = False
        self.thermal = ThermalGuard(store, self.log_dir.parent / "telemetry" / "thermal.jsonl",
                                    containers=self._job_containers)
        self.boot = BootGuard(store)
        self.boot_report: dict = {}
        self.inherited = False
        self.clean_notes: dict = {}  # clean-slate results from admission, merged into the job's metrics at start
        self.light_cap = max(1, int(_env_float("DGXQ_LIGHT_CONCURRENCY", 2)))
        # Held sessions (a stack kept for hours until its agent releases it) have their own slots, so they never
        # use up the light lane that every agent's quick checks and tests depend on.
        self.hold_cap = max(1, int(_env_float("DGXQ_HOLD_CONCURRENCY", 3)))
        self.lock = threading.Lock()
        self.active: dict[int, str] = {}  # job_id -> kind, for every job whose thread is alive
        self.threads: dict[int, threading.Thread] = {}

    def wake_session(self, job_id: int | None = None) -> None:
        self.session_wake.wake(job_id)

    def log_path(self, job_id: int) -> Path:
        return self.log_dir / f"{job_id}.log"

    # -- recovery -----------------------------------------------------

    def reconcile(self) -> None:
        """Recover jobs a previous daemon left running.

        - Still running, started through the runner, not a bench: adopt it and wait for its exit record.
        - Finished while the daemon was down: finish it from its exit record.
        - Anything else (old-style process, bench, no record): stop any survivor and mark it lost.
        Reaping happens after every decision, so no stale job looks like a live neighbour.
        """
        stale = self.store.running()
        adopt, finished, lost, resume_sessions = [], [], [], []
        for job in stale:
            if job.get("session"):
                # Sessions have no host pid/exit_file; resume the open loop instead of marking lost.
                resume_sessions.append(job)
                continue
            alive = bool(job["pid"]) and pid_alive(job["pid"], job["pid_start"])
            rec = read_exit(job.get("exit_file"))
            if alive and job.get("exit_file") and job["kind"] != "bench":
                adopt.append(job)
            elif not alive and rec is not None and rec.get("exit_code") is not None:
                finished.append((job, rec))
            else:
                lost.append(job)
        host_reset = bool(self.boot_report.get("host_reset"))
        requeued = set()
        for job in lost:
            pid = job["pid"]
            if pid and pid_alive(pid, job["pid_start"]):
                log(f"job {job['id']}: survivor from previous daemon, killing group {pid}")
                kill_group(pid, signal.SIGTERM)
                time.sleep(1)
                kill_group(pid, signal.SIGKILL)
            cause = "host reset while job was running" if host_reset else "daemon restarted while job was running"
            if self._can_requeue(job):
                self.store.requeue(job["id"], cause)
                requeued.add(job["id"])
                self.store.add_event("warn", "job_requeued",
                                     f"job {job['id']} requeued after {cause} (attempt {job['attempts'] + 2} "
                                     f"of {job['max_attempts']})", {"job": job["id"]})
                continue
            self.store.finish(job["id"], "lost", None, cause)
            self.store.add_event("alert", "job_lost", f"job {job['id']} lost: {cause}", {"job": job["id"]})
        for job, rec in finished:
            code = rec.get("exit_code")
            state = "done" if code == 0 else "failed"
            reason = rec.get("error") or "finished while dgxq was down"
            self.store.finish(job["id"], state, code, None if code == 0 else reason,
                              reason_tail=tail(self.log_path(job["id"])) if code else None,
                              ended_at=rec.get("ended") or self.store.clock())
            self.store.add_event("info", "job_recovered", f"job {job['id']} finished while dgxq was down: {state}",
                                 {"job": job["id"], "exit_code": code})
        for job in lost + [j for j, _ in finished]:
            # The group was already handled above for survivors, and after downtime the pid may belong to someone
            # else, so reap by run id only.
            self.reap_after(job, job.get("snapshot") or {"models": {}, "containers": [], "docker": False},
                            group=False)
            label = "requeued" if job["id"] in requeued else (
                "marked lost" if job in lost else "finished while down")
            log(f"job {job['id']}: {label}")
        for job in adopt:
            log(f"job {job['id']}: adopting running pid {job['pid']} from previous daemon")
            if proc_state(job["pid"]) == "T":
                self.thermal.note_adopted_stopped(job["id"], job["pid"])
            self.store.add_event("info", "job_adopted", f"job {job['id']} adopted after daemon restart",
                                 {"job": job["id"]})
            with self.lock:
                self._start_thread(job, self._run_adopted, f"dgxq-adopt-{job['id']}")
        for job in resume_sessions:
            log(f"job {job['id']}: resuming session after daemon restart")
            self.store.add_event("info", "session_resumed",
                                 f"session {job['id']} resumed after daemon restart",
                                 {"job": job["id"]})
            with self.lock:
                self._start_thread(job, self._run_session_resume, f"dgxq-session-{job['id']}")
        if hasattr(self.store, "reconcile_session_steps"):
            self.store.reconcile_session_steps()
        # Unclean-boot clarity for digest/doctor: recovered vs lost in one line (pull if pinned).
        if self.boot_report.get("unclean") or self.boot_report.get("host_reset"):
            lost_ids = [j["id"] for j in lost if j["id"] not in requeued]
            recovered_ids = [j["id"] for j, _ in finished]
            adopted_ids = [j["id"] for j in adopt] + [j["id"] for j in resume_sessions]
            self.store.add_event(
                "alert" if lost_ids else "info",
                "unclean_boot_summary",
                (f"boot handoff: recovered {len(recovered_ids)}, adopted {len(adopted_ids)}, "
                 f"requeued {len(requeued)}, lost {len(lost_ids)}"
                 + ("; pull artifacts if pinned before forget" if lost_ids or recovered_ids else "")),
                {"recovered": recovered_ids, "adopted": adopted_ids,
                 "requeued": sorted(requeued), "lost": lost_ids,
                 "unclean": bool(self.boot_report.get("unclean")),
                 "host_reset": bool(self.boot_report.get("host_reset"))},
            )

    def _can_requeue(self, job) -> bool:
        """A resumable job goes back in the queue after a loss, up to max_attempts total. Bench never resumes:
        its quiet-box precondition does not survive a restart."""
        return (not self.stopping.is_set() and bool(job["resumable"]) and job["kind"] != "bench"
                and job["attempts"] + 1 < job["max_attempts"])

    def _job_containers(self, job_id: int) -> list[str]:
        """Running containers of the compose stack dgxq started for this job (never a pre-existing or shared stack)."""
        if os.environ.get("DGXQ_THERMAL_PAUSE_CONTAINERS", "1") == "0":
            return []
        job = self.store.get(job_id) or {}
        stack = job.get("stack")
        if not stack or not stack.get("project"):
            return []
        if not stacks.is_owned_by_dgxq(self.home, stack["project"]):
            return []
        return [row["id"] for row in docker.project_containers(stack["project"]) if row.get("running")]

    # -- scheduling -----------------------------------------------------

    def schedule(self) -> list[int]:
        """Start every queued job the lanes allow, in queue order. Returns the ids started."""
        started = []
        if self.store.control_state() != "open":
            return started  # paused or draining: running jobs keep going, nothing new starts
        if self.store.hold() is not None:
            return started  # a person has the box: agents queue behind the hold
        boot_quarantined = self.boot.quarantine() is not None
        now = self.store.clock()
        queued = self.store.queued()
        if not queued:
            return started
        # Pre-launch thermal gate: probe OUTSIDE coord_lock/lock so slow nvidia-smi or thermal.jsonl fsync
        # never starves the janitor or HTTP requests.
        needs_thermal = any(j["kind"] in ("bench", "gpu") for j in queued) and not boot_quarantined
        thermal_hold = self.thermal.start_blocked() if needs_thermal else False
        booked = reservations.active(self.store, now) is not None or reservations.upcoming(self.store, now) is not None
        history = self.store.recent_run_times(limit=200) if booked else None
        with self.coord_lock, self.lock:
            busy = dict(self.active)
            for job in self.store.queued():
                kind = job["kind"]
                held = kind == "light" and sessions.is_hold(job)
                if job["after_ids"] or job.get("after_any_ids"):
                    state, why = ergonomics.dependency_state(self.store, job)
                    if state == "blocked":
                        self.store.finish(job["id"], "cancelled", None, why, ended_at=self.store.clock())
                        self.store.add_event("warn", "dependency_blocked", f"job {job['id']}: {why}")
                        continue
                    if state == "waiting":
                        continue
                stack = job.get("stack") or {}
                project = stack.get("project") if isinstance(stack, dict) else None
                if project:
                    broken_by = breaker.stack_broken_by(self.store, project)
                    if broken_by is not None:
                        why = f"stack_cascade: {project} failed on job {broken_by}"
                        self.store.request_cancel(job["id"], force=True, reason=why)
                        continue
                if kind in ("bench", "gpu") and boot_quarantined:
                    continue  # crash loop: GPU and bench wait for `dgxq ack-boot`; light work still runs
                if thermal_hold and kind in ("bench", "gpu"):
                    if kind == "bench":
                        break  # a bench is a barrier: nothing queued behind it starts while it waits for the box
                    continue
                if booked and kind in ("gpu", "bench"):
                    est = ergonomics.run_estimate(self.store, job["label"], kind, history=history)
                    if est is None:
                        if job.get("session") and job["session"].get("ttl_s"):
                            est = float(job["session"]["ttl_s"])
                        elif job.get("timeout"):
                            est = float(job["timeout"])
                    if reservations.blocks(self.store, job, now, est):
                        continue
                if kind == "bench":
                    if self.quarantined:
                        continue  # GPU lane is quarantined: let light/hold jobs keep running
                    # Barrier: a bench starts only on an empty box, and nothing queued behind it starts first.
                    # A held session is not work the bench waits for: its own quiet-box check decides whether the
                    # held stack or its steps make the run invalid, so a long hold never stalls the whole queue.
                    if any(k != "hold" for k in busy.values()):
                        break
                    if self._start(job):
                        started.append(job["id"])
                    break
                if "bench" in busy.values():
                    # Stack-disjoint light (and holds) may run during a bench; same-project light and
                    # every GPU/bench stay blocked. Continue scanning so lights behind a queued GPU can start.
                    if kind != "light":
                        continue
                    bench_projects = set()
                    for jid, lane in busy.items():
                        if lane != "bench":
                            continue
                        bj = self.store.get(jid) or {}
                        bp = (bj.get("stack") or {}).get("project") if isinstance(bj.get("stack"), dict) else None
                        if bp:
                            bench_projects.add(bp)
                    if project and project in bench_projects:
                        continue
                if held:
                    if sum(1 for k in busy.values() if k == "hold") >= self.hold_cap:
                        continue
                    kind = "hold"
                elif kind == "light":
                    if sum(1 for k in busy.values() if k == "light") >= self.light_cap:
                        continue
                else:  # gpu, and anything unrecognized runs on the exclusive lane
                    if "gpu" in busy.values() or self.quarantined:
                        continue
                    kind = "gpu"
                if self._start(job):
                    busy[job["id"]] = kind
                    started.append(job["id"])
        return started

    def _start(self, job: dict) -> bool:
        """Claim a queued job and run it in its own thread. Caller holds self.lock."""
        # Re-check under the schedule lock so a drain that landed after schedule()'s open snapshot
        # cannot still claim (drain race).
        if self.store.control_state() != "open":
            return False
        if not self.store.claim(job["id"]):
            return False  # cancelled or started elsewhere
        self._start_thread(job, self._run_job, f"dgxq-job-{job['id']}")
        return True

    def _start_thread(self, job: dict, target, name: str) -> None:
        """Register a job as active and run target(job) in its own thread. Caller holds self.lock."""
        self.active[job["id"]] = ("hold" if job.get("kind") == "light" and sessions.is_hold(job)
                                  else job["kind"] or "gpu")
        thread = threading.Thread(target=target, args=(job,), daemon=True, name=name)
        self.threads[job["id"]] = thread
        thread.start()

    def _run_job(self, job: dict) -> None:
        try:
            self.execute(job)
        except Exception as exc:  # never let one job stop the queue
            log(f"job {job['id']}: worker error: {exc!r}")
            self.store.finish(job["id"], "failed", None, f"worker error: {exc!r}")
        finally:
            with self.lock:
                self.active.pop(job["id"], None)
                self.threads.pop(job["id"], None)
            self.wake.set()

    # -- main loop ----------------------------------------------------

    def inherit_from(self, old: "Worker") -> None:
        """Take over a worker whose thread died. Its job threads are still running and still own their jobs, so this
        worker shares their bookkeeping, lock, and control events and does not reconcile them as stale."""
        self.lock = old.lock
        self.coord_lock = old.coord_lock
        self.active = old.active
        self.threads = old.threads
        self.thermal = old.thermal
        self.stopping = old.stopping
        self.wake = old.wake
        self.session_wake = old.session_wake
        self.input_details = old.input_details
        self.clean_notes = old.clean_notes
        self.quarantined = old.quarantined
        self.boot_report = old.boot_report
        self.inherited = True

    def run(self) -> None:
        if not self.inherited:
            self.boot_report = self.boot.start()
            self.reconcile()
        while not self.stopping.is_set():
            self.wake.clear()
            self.last_tick = time.monotonic()
            try:
                self.store.expire_leases()
                self.schedule()
                self.thermal.refresh_if_stale()
                self._notify_tick()
            except Exception as exc:  # the scheduler must survive a bad row or a store hiccup
                log(f"scheduler error: {exc!r}")
                self.store.add_event("alert", "scheduler_error", f"scheduler error: {exc!r}")
            # Keep the normal poll when work is active or queued; back off when the box is completely idle.
            # self.wake.set() still wakes immediately on every submit, cancel, or control change.
            if self.store.running() or self.store.queued():
                wait_s = self.poll_s
            else:
                wait_s = min(5.0, self.poll_s * 10)
            self.wake.wait(wait_s)
        self.drain()
        self.boot.mark_clean_stop()

    def _notify_tick(self) -> None:
        """Time-based notifications (a hold about to lapse, a queue that is not moving), checked every few seconds."""
        now = time.monotonic()
        if now - self._notify_at < _env_float("DGXQ_NOTIFY_TICK_S", 10):
            return
        self._notify_at = now
        try:
            notify.tick(self.store, quarantined=self.quarantined or (self.boot.quarantine() is not None))
        except Exception as exc:  # a notification check must never stop the scheduler
            log(f"notify tick error: {exc!r}")

    def drain(self, timeout: float = TERM_GRACE_S + KILL_WAIT_S) -> None:
        """Wait for job threads after a stop using a single shared deadline across all threads."""
        with self.lock:
            threads = list(self.threads.values())
        deadline = time.monotonic() + timeout
        for thread in threads:
            remaining = max(0.0, deadline - time.monotonic())
            thread.join(remaining)

    def stop(self) -> None:
        self.stopping.set()
        self.wake.set()
        self.session_wake.set()

    # -- admission ------------------------------------------------------

    def admit(self, job) -> tuple[bool, str | None]:
        """Checks before a job may use the box. Returns (ok, reason)."""
        if os.environ.get("DGXQ_GPU_PREFLIGHT", "1") == "1" and job["kind"] in ("gpu", "bench"):
            ok, why = sysinfo.gpu_health()
            if not ok:
                return False, f"gpu health preflight failed: {why}"
        # Bench jobs do their own, stricter unload in preflight and record it as part of the validity evidence.
        if job["kind"] == "gpu" and reaper.clean_slate_enabled():
            cleaned = reaper.clean_slate(self.store, job)
            if cleaned["unloaded"] or cleaned["unload_failed"]:
                with self.lock:
                    self.clean_notes[job["id"]] = cleaned
                if cleaned["unloaded"]:
                    names = ", ".join(m["model"] for m in cleaned["unloaded"])
                    self.store.add_event("info", "clean_slate", f"unloaded {names} before job {job['id']} started",
                                         {"job": job["id"], **cleaned})
        host_floor = _env_float("DGXQ_MEM_FLOOR_MB", 0)
        if job.get("mem_floor_mb") is not None:
            floor = float(job["mem_floor_mb"])
        elif job.get("kind") == "light" and not job.get("model"):
            if "DGXQ_LIGHT_MEM_FLOOR_MB" in os.environ:
                floor = _env_float("DGXQ_LIGHT_MEM_FLOOR_MB", 512)
            else:
                floor = min(host_floor, 512.0) if host_floor > 0 else 0.0
        else:
            floor = host_floor
        if floor > 0:
            avail = sysinfo.mem_available_mb()
            if avail is not None and avail < floor and self.janitor is not None:
                self.janitor.sweep(force=True, ignore_job=job["id"])
                avail = sysinfo.mem_available_mb()
            if avail is not None and avail < floor:
                return False, (f"memory admission: {avail:.0f} MB available, floor {floor:.0f} MB; "
                               f"resident: {self._resident_summary()}")
        from . import hostdisk
        disk_why = hostdisk.admit_refusal(self.log_dir)
        if disk_why:
            return False, disk_why
        if job["model"]:
            fit = self._fit_check(job)
            if fit:
                return False, fit
        if job["require_inputs"] and job["kind"] != "bench":  # a bench checks its own, as part of its preflight
            ok, why, details = check_inputs(job["require_inputs"])
            if not ok:
                return False, why
            with self.lock:
                self.input_details[job["id"]] = details
        if job.get("require_manifest"):
            missing = preflight.manifest_problems(job["require_manifest"], job.get("cwd"), job.get("checkout"))
            if missing:
                return False, "preflight check: " + missing[0]
        if job["check_only"] and not job.get("checkout"):  # a checkout is made after admission
            cwd = os.path.expanduser(job["cwd"]) if job.get("cwd") else None
            if cwd and not Path(cwd).is_dir():
                return False, f"preflight check: cwd does not exist: {job['cwd']}"
            if not job.get("session"):
                argv = list(job["argv"] or [])
                if argv and job.get("staged"):
                    try:
                        sdir = staging.directory(self.home, job["staged"])
                        argv = staging.expand(argv, str(sdir))
                    except staging.StageError as exc:
                        return False, f"preflight check: staging: {exc}"
                cmd = os.path.expanduser(argv[0]) if argv else ""
                path_env = (job.get("env") or {}).get("PATH") or os.environ.get("PATH")
                rel_in_cwd = bool(cmd and cwd and "/" in cmd and (Path(cwd) / cmd).exists())
                if not cmd or (not os.path.exists(cmd) and not rel_in_cwd and not _which(cmd, path_env)):
                    return False, f"preflight check: command not found: {argv[0] if argv else ''}"
        return True, None

    # -- one job --------------------------------------------------------

    @staticmethod
    def _fit_check(job) -> str | None:
        """Refuse a model that cannot fit in what is available now. A model already resident needs no room."""
        return models.admission_refusal(job["model"], job.get("ollama_url"))

    @staticmethod
    def _resident_summary() -> str:
        parts = []
        for url in ollama.endpoints():
            names = ollama.resident(url)
            parts.append(f"{url} " + ("unreachable" if names is None else (", ".join(names) or "none")))
        return "; ".join(parts) or "no Ollama endpoints"

    @property
    def home(self) -> Path:
        return self.log_dir.parent

    def job_dir(self, job_id: int) -> Path:
        return self.log_dir.parent / "jobs" / str(job_id)

    def _stop_wanted(self, job_id: int):
        """Truthy when compose/up should abort. Returns a reason string for daemon stop so stack failures
        are not mistaken for broken stacks; True for an explicit job cancel."""
        if self.store.is_cancel_requested(job_id):
            return True
        if self.stopping.is_set():
            return "daemon stopping"
        return False

    def execute(self, job: dict) -> None:
        job_id = job["id"]
        if job.get("cwd"):
            job = {**job, "cwd": os.path.expanduser(job["cwd"])}
        phases = {}
        t0 = time.monotonic()
        ok, reason = self.admit(job)
        phases["admission_s"] = round(time.monotonic() - t0, 3)
        with self.lock:
            inputs = self.input_details.pop(job_id, [])
        if not ok:
            with self.lock:
                self.clean_notes.pop(job_id, None)
            self.store.finish(job_id, "failed", None, reason, ended_at=self.store.clock())
            self.store.add_event("warn", "admission_refused", f"job {job_id} refused: {reason}", {"job": job_id})
            log(f"job {job_id} refused: {reason}")
            return

        job_dir = self.job_dir(job_id)
        job_dir.mkdir(parents=True, exist_ok=True)
        self.store.update(job_id, job_dir=str(job_dir))
        staged_dir = None
        if job.get("staged"):
            try:
                staged_dir = staging.directory(self.home, job["staged"])
            except staging.StageError as exc:
                self.store.finish(job_id, "failed", None, f"staging: {exc}", ended_at=self.store.clock())
                with self.lock:
                    self.clean_notes.pop(job_id, None)
                return
            job = {**job, "argv": staging.expand(job["argv"], str(staged_dir))}
        ws = None
        if job.get("checkout"):
            ws, job = self._setup_workspace(job, phases)
            if ws is None:
                with self.lock:
                    self.clean_notes.pop(job_id, None)
                return
        # Post-checkout / post-staging: re-check command, imports, require-inputs in the real tree
        # before claiming the GPU lane (catches ModuleNotFound / bad cwd that submit skipped).
        if job.get("checkout") or job.get("staged"):
            try:
                post = dict(job)
                post["checkout"] = None  # force path checks against the real cwd now
                problems = preflight.check(post, store=self.store)
                if problems:
                    reason = "preflight check: " + problems[0]
                    self.store.update(job_id, tag="setup_failure")
                    self.store.finish(job_id, "failed", None, reason, ended_at=self.store.clock())
                    with self.lock:
                        self.clean_notes.pop(job_id, None)
                    log(f"job {job_id} {reason}")
                    return
            except Exception as exc:
                log(f"job {job_id}: post-setup preflight error: {exc!r}")
        stack = None
        if job.get("stack"):
            stack = self._acquire_stack(job, ws, phases)
            if stack is None:
                with self.lock:
                    self.clean_notes.pop(job_id, None)
                return  # the job is finished; its worktree stays for inspection until the sweep
            # Prevent double-loading huge models across host + stack Ollama (#2180/#2248): when
            # --model is given without --ollama-url on a stack that runs Ollama, target the stack's
            # Ollama instead of warming a duplicate copy on host 127.0.0.1:11434.
            if job.get("model") and not job.get("ollama_url"):
                stack_ollama = stacks.ollama_url_for_project(job["stack"]["project"])
                if stack_ollama:
                    job = {**job, "ollama_url": stack_ollama}
                    self.store.update(job_id, ollama_url=stack_ollama)
                    log(f"job {job_id}: routed --model {job['model']} to stack Ollama {stack_ollama}")
        snap = reaper.snapshot(self.store, job.get("ollama_url"))
        self.store.update(job_id, snapshot=snap)
        loaded = {}
        snap_models = snap.get("models") or {}
        for url in ollama.endpoints(job.get("ollama_url")):
            if not job["model"]:
                loaded[url] = None
            else:
                names = snap_models.get(url)
                loaded[url] = None if names is None else any(ollama._same(n, job["model"]) for n in names)
        run_id = f"{job_id}-{uuid.uuid4().hex[:12]}"  # unique per execution; children inherit it
        metrics = {"phases": phases, "loaded_at_start": loaded, "run_id": run_id}
        if ws is not None:
            metrics["workspace"] = ws
        if stack is not None:
            metrics["stack"] = stack
        with self.lock:
            notes = self.clean_notes.pop(job_id, None)
        if notes:
            metrics["clean_slate"] = notes
        if job["model"]:
            metrics["model"] = {"name": job["model"], "loaded_at_start": loaded}
        self.store.set_metrics(job_id, metrics)

        # Strip daemon-only secrets before inheriting the environment into jobs.
        env = {k: v for k, v in os.environ.items()
               if k not in ("DGXQ_WEBHOOK_URL", "DGXQ_TOKEN", "DGXQ_TOKEN_FILE", "DGXQ_GITHUB_TOKEN_FILE")}
        env.update(job["env"])
        if ws is not None:
            env = workspace.job_env(ws, env)
        env["DGXQ_JOB_ID"] = str(job_id)
        env["DGXQ_RUN_ID"] = run_id
        env["DGXQ_LABEL"] = job["label"] or ""
        env["DGXQ_PROJECT"] = job["project"] or ""
        env["DGXQ_JOB_DIR"] = str(job_dir)
        if staged_dir is not None:
            env["DGXQ_STAGED_DIR"] = str(staged_dir)
            env["DGXQ_STAGED"] = str(staged_dir)
        env["DGXQ_STAGE_FILE"] = str(job_dir / "stages.jsonl")
        env["DGXQ_PROGRESS"] = str(job_dir / "progress.json")
        env["DGXQ_CHECKPOINT"] = str(job_dir / "checkpoint.json")
        env["DGXQ_ATTEMPT"] = str(job["attempts"] + 1)
        log_path = self.log_path(job_id)
        exit_path = job_dir / "exit.json"
        exit_path.unlink(missing_ok=True)
        if not job.get("session"):
            self.store.update(job_id, exit_file=str(exit_path))

        state, reason, exit_code = "failed", "worker error", None
        run_info = {}
        proc = None
        sampler = None
        bench = None
        ended_at = None
        run_s = 0.0
        try:
            if job["kind"] != "bench":
                self._record_provenance(job, inputs)  # before power sampling starts, so it is not in the numbers
            if job["kind"] == "bench":
                bench = BenchRun(self.store, job, job_dir, lambda: self._stop_wanted(job_id))
                bench.start()
                t_pre = time.monotonic()
                try:
                    pre_ok, pre_reason = bench.preflight()
                except Exception as exc:  # a broken preflight fails the job cleanly, it never leaves a recorder running
                    pre_ok, pre_reason = False, f"bench preflight error: {exc!r}"
                phases["preflight_s"] = round(time.monotonic() - t_pre, 3)
                if not pre_ok:
                    state = "cancelled" if self.store.is_cancel_requested(job_id) else "failed"
                    reason = pre_reason
                    ended_at = self.store.clock()
                else:
                    self._record_provenance(job, bench.report.get("inputs") or [])
            elif job["timed"]:
                run_info["power_limit_query"] = power.power_limit_probe()
                run_info["power_cap_changed_by_dgxq"] = False
                sampler = power.PowerSampler()
                sampler.start()

            if ended_at is None and job.get("session"):
                run_started = time.monotonic()
                self.store.update(job_id, run_started_at=self.store.clock())
                try:
                    exit_code, state, reason = sessions.run_session(
                        self, job, job_dir, env, job["cwd"] or None, log_path)
                finally:
                    ended_at = self.store.clock()
                run_s = time.monotonic() - run_started
                phases["run_s"] = round(run_s, 3)
                if state == "handoff":
                    # Leave the session job running; the next daemon resumes run_session.
                    self._handed_off(job_id, None)
                    return

            if ended_at is None:
                run_started = time.monotonic()
                try:
                    with open(log_path, "ab") as logfile:
                        try:
                            # The runner records the exit status, so a restarted daemon can adopt this job.
                            # Prefer a transient user scope so job RSS is not dgxq.service's 30G peak.
                            proc = start_job_runner(
                                job_id, exit_path, job["argv"],
                                cwd=job["cwd"] or None, env=env, logfile=logfile,
                                max_mem_mb=job.get("max_mem_mb"))
                        except OSError as exc:
                            logfile.write(f"dgxq: cannot start job: {exc}\n".encode())
                            exit_code, state, reason = 127, "failed", f"cannot start: {exc}"
                    if proc is not None:
                        self.store.set_pid(job_id, proc.pid, proc_start(proc.pid))
                        self.store.update(job_id, run_started_at=self.store.clock())
                        if bench is not None:
                            bench.begin_run(proc.pid, run_id=run_id)
                            run_info["bench_run"] = bench
                        log(f"job {job_id} started pid {proc.pid}: {job['label']}")
                        exit_code, state, reason = self.wait_for(job, proc, run_info, snap=snap, run_id=run_id)
                        rec = read_exit(exit_path)
                        if rec and rec.get("error") and state == "failed":
                            reason = rec["error"]
                finally:
                    # The job's end is when its process ends. Unload and reap time are recorded separately.
                    ended_at = self.store.clock()
                    if proc is not None and proc.poll() is None and state != "handoff":
                        self.terminate(proc)
                if state == "handoff":
                    self._handed_off(job_id, proc.pid)
                    return
                run_s = time.monotonic() - run_started
                phases["run_s"] = round(run_s, 3)
        finally:
            if sampler is not None and "power" not in run_info:
                run_info["power"] = sampler.finish()
                run_info["_samples"] = sampler.samples  # consumed by _finalize, never stored
            if bench is not None:
                bench.close()

        self._finalize(job, snap, state, reason, exit_code, ended_at, phases, run_info, bench, run_s,
                       log_path, keep_warm=(state == "done"))

    def _finalize(self, job, snap, state, reason, exit_code, ended_at, phases, run_info, bench, run_s,
                  log_path, keep_warm: bool) -> None:
        """The one end path for every job: keep-warm, reap, verdict, finish. Used by normal and adopted jobs."""
        job_id = job["id"]
        if keep_warm and job["keep_warm"] and job["model"]:
            until = self.store.clock() + job["keep_warm"]
            for url in ollama.endpoints(job.get("ollama_url")):
                reaper.set_keep_warm(self.store, url, job["model"], until)

        self._add_stages(job, snap, ended_at, run_info, bench)
        reap_t0 = time.monotonic()
        stack_capture = None
        stack_ollama_urls: set[str] = set()
        fresh_job = self.store.get(job_id) or job
        if job.get("stack"):
            try:
                stack_ollama_urls = set(stacks.ollama_urls_for_project(job["stack"]["project"]))
            except Exception:
                stack_ollama_urls = set()
        if job.get("stack") and fresh_job.get("job_dir"):
            try:
                stack_rows = docker.project_containers(job["stack"]["project"])
                if stack_rows:
                    stack_capture = capture.capture_containers(
                        fresh_job["job_dir"], stack_rows, collect=job.get("collect") or ())
            except Exception as exc:
                log(f"job {job_id}: stack capture failed: {exc!r}")
        actions = self.reap_after(job, snap)
        if stack_capture:
            prev = actions.get("captured") or {}
            merged = {
                "captured": list(dict.fromkeys([*stack_capture.get("captured", []), *prev.get("captured", [])])),
            }
            collected = [*stack_capture.get("collected", []), *prev.get("collected", [])]
            errors = [*stack_capture.get("collect_errors", []), *prev.get("collect_errors", [])]
            if collected:
                merged["collected"] = collected
            if errors:
                merged["collect_errors"] = errors
            actions["captured"] = merged
        phases["reaper_s"] = round(time.monotonic() - reap_t0, 3)
        paused_s = self.thermal.pop_total(job_id)
        run_info.pop("bench_run", None)  # live BenchRun object — never persist
        if bench is not None:
            report = bench.finish(state, exit_code)
            if paused_s > 0:
                report["valid"] = False
                report["invalid_reasons"] = [*report.get("invalid_reasons", []),
                                             f"thermal_limited: paused {paused_s:.0f}s above the thermal mark"]
            if ((job.get("checkout") or {}).get("local") or {}).get("patch_sha256"):
                # --allow-dirty: the uncommitted changes ran, so no commit names this number
                report["valid"] = False
                report["invalid_reasons"] = [*report.get("invalid_reasons", []),
                                             "dirty_checkout: uncommitted changes were applied (--allow-dirty)"]
            report["timings"] = {**report.get("timings", {}), **{k: phases[k] for k in phases
                                                                    if k in ("preflight_s", "run_s", "reaper_s")}}
            run_info["bench"] = report
            run_info["power"] = bench.power_view()
            log(f"job {job_id} bench valid={report['valid']}"
                + ("" if report["valid"] else f": {'; '.join(report['invalid_reasons'])}"))
            # Promote result/progress/checkpoint into job_dir and pin expensive outputs (0.21).
            try:
                from . import disk as disk_mod
                disk_mod.promote_bench_artifacts(job, Path(job.get("job_dir") or self.job_dir(job_id)), report)
                disk_mod.maybe_pin_job(self.store, job, report, run_s=phases.get("run_s") or run_s)
            except Exception as exc:
                log(f"job {job_id}: artifact pin/promote failed: {exc!r}")
        if job.get("stack"):
            actions["stack"] = self._release_stack(job)
            # When dgxq just tore the stack down cleanly, an earlier unload_failed on that
            # stack's own container Ollama (e.g. mid-request cancel/abort) is already gone.
            # Keep RAM / stray-GPU residue checks intact so real leaks still mark stack dirty.
            if (actions["stack"] or {}).get("action") == "stopped" and actions.get("unload_failed") and stack_ollama_urls:
                cleared, remaining = [], []
                for entry in actions["unload_failed"]:
                    url = (entry.get("url") or "").rstrip("/")
                    if url and url in stack_ollama_urls:
                        cleared.append(entry)
                    else:
                        remaining.append(entry)
                if cleared:
                    actions["unload_failed"] = remaining
                    actions["unload_cleared_by_teardown"] = cleared
        actions["residue"] = self._residue(job, snap, actions)
        self.store.merge_metrics(job_id, reaper=actions, phases=phases, cleanup=actions["residue"], **run_info)
        # Unload failure or huge RAM residue leaves the next same-project admit to die on NVML / CPU
        # fallback (#1077→#1079). Mark sticky broken so submit/claim refuses until recreate/unblock.
        self._mark_stack_dirty_after_residue(job, actions)

        if state == "failed" and exit_code not in (None, 0) and run_s < _env_float("DGXQ_SETUP_FAIL_S", 3):
            self.store.update(job_id, tag="setup_failure")
        self.store.finish(job_id, state, exit_code, reason,
                          reason_tail=tail(log_path) if state != "done" else None, ended_at=ended_at)
        log(f"job {job_id} {state} exit={exit_code} {reason or ''}".rstrip())
        # Bake-off / ephemeral pull: reclaim unprotected models this job used.
        try:
            from . import reclaim, usage_ledger
            fresh = self.store.get(job_id) or job
            models = usage_ledger.models_from_job(fresh)
            if models and not fresh.get("bakeoff"):
                usage_ledger.record_job_models(self.store, fresh, models)
            if fresh.get("bakeoff") or (str(fresh.get("label") or "").startswith("pull:")
                                        and not fresh.get("keep_model")):
                if models:
                    self.store.merge_metrics(job_id, models_used=models)
                report = reclaim.reclaim_after_job(self.store, fresh, home=self.home)
                if report and not report.get("skipped"):
                    self.store.merge_metrics(job_id, reclaim_bakeoff=report)
                    deleted = [i.get("model") for i in report.get("deleted") or [] if i.get("model")]
                    self.store.add_event(
                        "info", "reclaim_bakeoff",
                        f"job {job_id}: bakeoff reclaim removed {len(deleted)} model(s)"
                        + (f": {', '.join(deleted[:5])}" if deleted else ""),
                        {"job": job_id, "deleted": deleted[:20],
                         "kept": [i.get("model") for i in report.get("kept") or [] if i.get("model")][:20]})
        except Exception as exc:
            log(f"job {job_id}: bakeoff reclaim failed: {exc!r}")

    def _acquire_stack(self, job, ws, phases):
        """Bring up the compose stack the job asked for, before its snapshot, so its containers are part of the
        baseline and the reaper never mistakes them for the job's own. Returns what was done, or None after failing
        the job."""
        job_id = job["id"]
        base = Path(ws["cwd"]) if ws else (Path(os.path.expanduser(job["cwd"])) if job.get("cwd") else None)
        job_stack_floor = job.get("stack_mem_floor_mb")
        try:
            info = stacks.acquire(self.home, self.store, job_id, job["stack"], base,
                                  stop_wanted=lambda: self._stop_wanted(job_id),
                                  mem_floor_mb=float(job_stack_floor) if job_stack_floor is not None else None)
        except stacks.StackError as exc:
            stacks.release(self.home, self.store, job["stack"]["project"], exclude_job=job_id)
            if self.store.is_cancel_requested(job_id):
                self.store.finish(job_id, "cancelled", None, self.store.cancel_reason(job_id),
                                  ended_at=self.store.clock())
                return None
            # Daemon stop/activate mid compose-up is not a sticky stack failure: put the job back on the
            # queue so the next daemon retries acquire, and do not cascade-cancel the fleet.
            detail = str(exc)
            if self.stopping.is_set() or "daemon stopping" in detail.lower():
                self.store.requeue(job_id, "daemon stopped during stack acquire")
                self.store.add_event(
                    "info", "stack_acquire_interrupted",
                    f"job {job_id}: stack acquire interrupted by daemon stop; requeued",
                    {"job": job_id, "detail": detail[:300]})
                log(f"job {job_id}: stack acquire interrupted by daemon stop; requeued")
                return None
            reason = f"stack: {exc}"
            # Preserve container log evidence before compose down wipes it (#1831).
            try:
                jd = Path(job.get("job_dir") or self.job_dir(job_id))
                rows = docker.project_containers(job["stack"]["project"])
                if rows:
                    capture.capture_containers(jd, rows, collect=())
            except Exception:
                pass
            self.store.update(job_id, tag="setup_failure")
            self.store.finish(job_id, "failed", None, reason, reason_tail=str(exc)[-2000:],
                              ended_at=self.store.clock())
            self.store.add_event("warn", "stack_failed", f"job {job_id}: {reason}"[:300], {"job": job_id})
            project = job["stack"]["project"]
            if stacks.is_mismatch_error(exc):
                # Caller-side env_file/compose mismatch: the running stack is healthy; do not break or cascade.
                log(f"job {job_id} {reason} (stack mismatch; not marking broken)")
                return None
            breaker.mark_stack_broken(self.store, project, job_id)
            config_class = stacks.is_config_class_error(str(exc))
            breaker.cancel_queued_for_stack(
                self.store, project, job_id,
                same_owner_only=config_class, owner=job.get("owner"))
            log(f"job {job_id} {reason}")
            return None
        breaker.clear_stack_broken(self.store, info["project"])
        phases["stack_s"] = info["up_s"]
        # Post-up RAM check: stack RSS can drop avail below the SPARK_SAFETY-class floor (#1784).
        eff_stack_floor = (float(job_stack_floor) if job_stack_floor is not None
                           else common.env_float("DGXQ_STACK_COLD_START_FLOOR_MB", 12288.0))
        post_mem = stacks.cold_start_mem_refusal(
            info["project"], recreate=False,
            already_up=not info.get("started_now"),
            floor_mb=eff_stack_floor)
        # After we just started it, re-check with recreate=True semantics (floor always applies).
        if info.get("started_now") or info.get("recreated"):
            floor = eff_stack_floor
            if floor > 0:
                avail = sysinfo.mem_available_mb()
                if avail is not None and avail < floor:
                    post_mem = (f"stack post-up memory: {avail:.0f} MB available < "
                                f"{floor:.0f} MB floor for {info['project']}")
        if post_mem and (info.get("started_now") or info.get("recreated")):
            stacks.release(self.home, self.store, info["project"], exclude_job=job_id)
            reason = f"stack: {post_mem}"
            self.store.update(job_id, tag="setup_failure")
            self.store.finish(job_id, "failed", None, reason, ended_at=self.store.clock())
            breaker.mark_stack_broken(self.store, info["project"], job_id)
            log(f"job {job_id} {reason}")
            return None
        if info.get("partial"):
            down = info.get("partial_down") or []
            detail = f" ({', '.join(down[:6])})" if down else ""
            self.store.add_event(
                "warn", "stack_partial",
                f"job {job_id}: stack {info['project']} is partly running; reusing existing containers{detail}",
                {"job": job_id, "project": info["project"], "partial_down": down},
            )
        # Refuse silent CPU fallback inside the stack's Ollama before the job burns GPU-queue time.
        # One owned-stack auto-recreate when NVML is dead and the job did not already ask for recreate;
        # if NVML is still dead after that, fail fast with the recreate hint rather than CPU for hours.
        if job.get("kind") in ("gpu", "bench") or job.get("model"):
            gpu_problems = stacks.ollama_gpu_problems(info["project"], job.get("ollama_url"))
            if gpu_problems and not info.get("recreated") and info.get("owned"):
                self.store.add_event(
                    "warn", "stack_nvml_recreate",
                    f"job {job_id}: NVML/GPU unhealthy after acquire; auto-recreating {info['project']} once",
                    {"job": job_id, "project": info["project"], "problems": gpu_problems[:4]})
                log(f"job {job_id}: auto-recreating stack {info['project']} after NVML/GPU problems")
                stacks.release(self.home, self.store, info["project"], exclude_job=job_id)
                retry_stack = {**job["stack"], "recreate": True}
                try:
                    info = stacks.acquire(self.home, self.store, job_id, retry_stack, base,
                                          stop_wanted=lambda: self._stop_wanted(job_id))
                except stacks.StackError as exc:
                    reason = f"stack: auto-recreate after NVML failed: {exc}"
                    self.store.update(job_id, tag="setup_failure")
                    self.store.finish(job_id, "failed", None, reason, reason_tail=str(exc)[-2000:],
                                      ended_at=self.store.clock())
                    self.store.add_event("warn", "stack_nvml", f"job {job_id}: {reason}"[:300],
                                         {"job": job_id})
                    breaker.mark_stack_broken(self.store, job["stack"]["project"], job_id)
                    breaker.cancel_queued_for_stack(self.store, job["stack"]["project"], job_id)
                    log(f"job {job_id} {reason}")
                    return None
                breaker.clear_stack_broken(self.store, info["project"])
                phases["stack_s"] = round(float(phases.get("stack_s") or 0) + float(info.get("up_s") or 0), 2)
                gpu_problems = stacks.ollama_gpu_problems(info["project"], job.get("ollama_url"))
            if gpu_problems:
                reason = "stack: " + "; ".join(gpu_problems)
                stacks.release(self.home, self.store, info["project"], exclude_job=job_id)
                self.store.update(job_id, tag="setup_failure")
                self.store.finish(job_id, "failed", None, reason, reason_tail=reason[-2000:],
                                  ended_at=self.store.clock())
                self.store.add_event("warn", "stack_nvml", f"job {job_id}: {reason}"[:300], {"job": job_id})
                breaker.mark_stack_broken(self.store, info["project"], job_id)
                breaker.cancel_queued_for_stack(self.store, info["project"], job_id)
                log(f"job {job_id} {reason}")
                return None
        if self.store.is_cancel_requested(job_id):
            stacks.release(self.home, self.store, info["project"], exclude_job=job_id)
            self.store.finish(job_id, "cancelled", None, self.store.cancel_reason(job_id),
                              ended_at=self.store.clock())
            return None
        return info

    def _setup_workspace(self, job, phases):
        """Check out the requested commit and build or reuse its virtualenv, before the job's snapshot and any
        measurement. Returns (workspace info, job with its cwd inside the checkout), or (None, job) after finishing
        a job that could not be set up."""
        job_id = job["id"]
        try:
            ws = workspace.prepare(self.home, job_id, job["checkout"], job.get("requirements"), job.get("cwd"))
        except workspace.WorkspaceError as exc:
            workspace.remove_work(self.home, job_id)
            reason = f"workspace: {exc}"
            self.store.update(job_id, tag="setup_failure")
            self.store.finish(job_id, "failed", None, reason, reason_tail=str(exc)[-2000:],
                              ended_at=self.store.clock())
            self.store.add_event("warn", "workspace_failed", f"job {job_id}: {reason}"[:300], {"job": job_id})
            log(f"job {job_id} {reason}")
            return None, job
        phases["setup_s"] = ws["setup_s"]
        if self.store.is_cancel_requested(job_id):
            self.store.finish(job_id, "cancelled", None, self.store.cancel_reason(job_id), ended_at=self.store.clock())
            return None, job
        return ws, {**job, "cwd": ws["cwd"]}

    def _release_stack(self, job) -> dict:
        project = job["stack"]["project"]
        try:
            result = stacks.release(self.home, self.store, project, exclude_job=job["id"])
        except Exception as exc:  # a stuck docker must not stop the job from being recorded as finished
            result = {"project": project, "action": "failed", "why": repr(exc)}
        if result["action"] == "failed":
            self.store.add_event("warn", "stack_teardown_failed", f"stack {project}: {result['why']}"[:300],
                                 {"job": job["id"]})
        return result

    def _record_provenance(self, job, inputs) -> None:
        """What this result is made from. Never blocks a job: a part that cannot be read is simply absent."""
        try:
            record = provenance.collect(job, inputs)
            if job.get("staged"):
                record["staged"] = (job["staged"] or {}).get("files") or []
            if (job.get("checkout") or {}).get("local") is not None:
                record["checkout_local"] = (job["checkout"] or {}).get("local")
            self.store.merge_metrics(job["id"], provenance=record)
        except Exception as exc:
            log(f"job {job['id']}: provenance failed: {exc!r}")

    def _add_stages(self, job, snap, ended_at, run_info, bench) -> None:
        """Turn the job's stage marks into per-stage time, power and RAM. Absent marks mean no stages, and a failure
        here is logged, never allowed to block finishing the job."""
        samples = run_info.pop("_samples", None)
        try:
            job_dir = job.get("job_dir") or str(self.job_dir(job["id"]))
            marks = stages.read_marks(Path(job_dir) / "stages.jsonl")
            if not marks:
                return
            fresh = self.store.get(job["id"]) or job
            start = fresh.get("run_started_at") or fresh.get("started_at")
            if not start or not ended_at:
                return
            if samples is None and bench is not None:
                samples = stages.read_jsonl_samples(bench.recorder.path, "run")
            run_info["stages"] = stages.compute(marks, samples or [], start, ended_at,
                                                (snap or {}).get("ram_mb"))
        except Exception as exc:
            log(f"job {job['id']}: stage report failed: {exc!r}")

    def _handed_off(self, job_id: int, pid) -> None:
        """The daemon is stopping and the job keeps running; the next daemon adopts it."""
        log(f"job {job_id}: daemon stopping, leaving pid {pid} running for the next daemon to adopt")
        self.store.add_event("info", "job_handed_off", f"job {job_id} left running across a daemon stop",
                             {"job": job_id, "pid": pid})

    def _run_session_resume(self, job: dict) -> None:
        """Resume an open session after activate/restart without re-admitting or re-acquiring the stack."""
        job_id = job["id"]
        try:
            fresh = self.store.get(job_id) or job
            job_dir = Path(fresh.get("job_dir") or self.job_dir(job_id))
            job_dir.mkdir(parents=True, exist_ok=True)
            log_path = self.log_path(job_id)
            self.store.lose_running_session_steps(job_id, "daemon restarted")
            env = {k: v for k, v in os.environ.items()
                   if k not in ("DGXQ_WEBHOOK_URL", "DGXQ_TOKEN", "DGXQ_TOKEN_FILE", "DGXQ_GITHUB_TOKEN_FILE")}
            env.update(fresh.get("env") or {})
            env["DGXQ_JOB_ID"] = str(job_id)
            env["DGXQ_LABEL"] = fresh.get("label") or ""
            env["DGXQ_PROJECT"] = fresh.get("project") or ""
            env["DGXQ_JOB_DIR"] = str(job_dir)
            env["DGXQ_STAGE_FILE"] = str(job_dir / "stages.jsonl")
            env["DGXQ_PROGRESS"] = str(job_dir / "progress.json")
            env["DGXQ_CHECKPOINT"] = str(job_dir / "checkpoint.json")
            cwd = os.path.expanduser(fresh["cwd"]) if fresh.get("cwd") else None
            exit_code, state, reason = sessions.run_session(
                self, fresh, job_dir, env, cwd, log_path)
            if state == "handoff":
                self._handed_off(job_id, None)
                return
            ended_at = self.store.clock()
            snap = fresh.get("snapshot") or {"models": {}, "containers": [], "docker": False}
            self._finalize(fresh, snap, state, reason, exit_code, ended_at, {"resumed": True}, {}, None, 0.0,
                           log_path, keep_warm=(state == "done"))
        except Exception as exc:
            log(f"job {job_id}: session resume error: {exc!r}")
            self.store.finish(job_id, "failed", None, f"session resume error: {exc!r}")
        finally:
            with self.lock:
                self.active.pop(job_id, None)
                self.threads.pop(job_id, None)
            self.wake.set()

    def _run_adopted(self, job: dict) -> None:
        """Wait for a job a previous daemon started, then finish it like any other job."""
        job_id = job["id"]
        t0 = time.monotonic()
        phases = {"adopted": True}
        info = {}
        # The job has been running since before this daemon started: its timeout and its paused time carry on from
        # where the previous daemon left them, rather than starting again from adoption.
        elapsed = max(0.0, self.store.clock() - job["run_started_at"]) if job.get("run_started_at") else (
            max(0.0, self.store.clock() - job["started_at"]) if job.get("started_at") else 0.0)
        prior_paused = float(job.get("paused_s") or 0.0)
        self.thermal.seed(job_id, prior_paused)
        try:
            proc = AdoptedProc(job["pid"], job["pid_start"], job.get("exit_file"))
            exit_code, state, reason = self.wait_for(
                job, proc, info, elapsed_s=elapsed, prior_paused_s=prior_paused,
                snap=job.get("snapshot"), run_id=(job.get("metrics") or {}).get("run_id"))
            if state == "handoff":
                self._handed_off(job_id, job["pid"])
                return
            ended_at = self.store.clock()
            if not proc.exit_known and state != "cancelled":
                if self.store.is_cancel_requested(job_id):
                    state, reason = "cancelled", self.store.cancel_reason(job_id)
                else:
                    state, reason = "lost", "daemon restarted; the job ended while dgxq was down and left no exit record"
                exit_code = None
            elif state == "failed" and proc.record.get("error"):
                reason = proc.record["error"]
            run_s = elapsed + (time.monotonic() - t0)  # the whole run, including the part before the restart
            phases["run_s"] = round(run_s, 3)
            self._finalize(job, job.get("snapshot") or {"models": {}, "containers": [], "docker": False},
                           state, reason, exit_code, ended_at, phases, info, None, run_s,
                           self.log_path(job_id), keep_warm=False)
        except Exception as exc:
            log(f"job {job_id}: adopted job error: {exc!r}")
            self.store.finish(job_id, "lost", None, f"adopted job error: {exc!r}")
        finally:
            with self.lock:
                self.active.pop(job_id, None)
                self.threads.pop(job_id, None)
            self.wake.set()

    def _residue(self, job, snap, actions) -> dict:
        """Check that the box really is back to how the job found it, and say so loudly when it is not.

        RAM is judged only when nothing else is running (otherwise it is noise), and not when the job asked to keep
        its model warm or pinned it. A GPU process that nobody can tie to a job is reported, never killed.
        """
        residue = {}
        problems = []
        alone = not [j for j in self.store.running() if j["id"] != job["id"]]
        start = (snap or {}).get("ram_mb")
        kept = bool(job["model"]) and (bool(job["keep_warm"]) or any(
            reaper.is_pinned(self.store, url, job["model"]) for url in ollama.endpoints(job.get("ollama_url"))))
        # After a stack teardown in the same cleanup path, take one extra sample so residue is not
        # judged while containers are still dying.
        if job.get("stack") and actions.get("stack"):
            time.sleep(0.5)
        end = sysinfo.mem_available_mb()
        settle_s = reaper.residue_settle_s(job)
        if start is not None and end is not None and alone and not kept:
            settle_until = time.monotonic() + settle_s
            while start - end > reaper.residual_ram_mb() and time.monotonic() < settle_until:
                time.sleep(0.25)  # the kernel can take a few seconds to hand memory back after an unload
                end = sysinfo.mem_available_mb() or end
        if start is not None and end is not None:
            residue["ram"] = {"start_mb": round(start), "end_mb": round(end), "delta_mb": round(start - end),
                             "settle_s": settle_s}
            if alone and not kept and start - end > reaper.residual_ram_mb():
                problems.append(f"{start - end:.0f} MB less RAM available than before the job")
        if alone:
            known = set((snap or {}).get("gpu_pids") or [])
            stray = [h for h in (runtimes.holders(self.store) or [])
                     if h["pid"] not in known and h["runtime"] != "ollama" and not is_ollama(h["name"])]
            if stray:
                residue["gpu_processes"] = [{k: h[k] for k in ("pid", "name", "mb", "runtime", "model")}
                                            for h in stray]
                problems.append("GPU process(es) not from any job: " + ", ".join(runtimes.describe(h) for h in stray))
        if actions.get("unload_failed"):
            failed = ", ".join(m["model"] for m in actions["unload_failed"])
            problems.append("could not unload " + failed)
            residue["unload_hint"] = ("container Ollama may still be stopping; check `dgxq models` and "
                                      "`dgxq stacks`, then unload or recreate the stack")
        if problems:
            residue["problems"] = problems
            self.store.add_event("alert", "residue_left", f"job {job['id']} left residue: " + "; ".join(problems),
                                 {"job": job["id"], **residue})
        return residue

    def _mark_stack_dirty_after_residue(self, job, actions) -> None:
        """Sticky-break the compose project when cleanup left unload failure or large RAM residue."""
        stack = job.get("stack") or {}
        project = stack.get("project")
        if not project:
            return
        residue = actions.get("residue") or {}
        dirty = bool(actions.get("unload_failed"))
        ram = residue.get("ram") or {}
        delta = ram.get("delta_mb")
        if delta is not None and float(delta) > reaper.residual_ram_mb():
            dirty = True
        if residue.get("problems"):
            dirty = True
        if not dirty:
            return
        breaker.mark_stack_broken(self.store, project, job["id"])
        detail = "; ".join(residue.get("problems") or ["cleanup left the stack dirty"])
        self.store.add_event(
            "warn", "stack_dirty",
            f"job {job['id']}: marked stack {project} broken after cleanup ({detail})"[:300],
            {"job": job["id"], "project": project, "problems": residue.get("problems") or []})
        log(f"job {job['id']}: stack {project} marked broken after dirty cleanup")

    def reap_after(self, job, snap, group=True) -> dict:
        try:
            # Reload: the copy captured at queue time has no started_at, and reaping needs the real one.
            fresh = self.store.get(job["id"]) or job
            return reaper.reap(self.store, fresh, snap, group=group)
        except Exception as exc:
            self.store.add_event("alert", "reap_error", f"reap failed for job {job['id']}: {exc!r}",
                                 {"job": job["id"]})
            return {"error": repr(exc)}

    def _check_crash_loop(self, job: dict, snap: dict | None, run_id: str | None,
                          warned: set[str], limit: int) -> tuple[str | None, dict | None]:
        """Inspect containers created/restarted since this job started for crash-restart loops.

        Emits a one-shot `container_crash_loop` alert at 3 restarts (with log tail) and returns
        `(reason, info)` once any container hits `limit` restarts (when `limit > 0`)."""
        if not (snap and snap.get("docker")) and not job.get("stack"):
            return None, None
        job_id = job["id"]
        before_running = (snap or {}).get("containers") or []
        before_all = (snap or {}).get("all_containers") or before_running
        others = [j for j in self.store.running() if j["id"] != job_id]
        other_run_ids = {
            (j.get("metrics") or {}).get("run_id")
            for j in others if (j.get("metrics") or {}).get("run_id")
        }
        other_starts = [j["started_at"] for j in others if j.get("started_at")]
        my_project = (job.get("stack") or {}).get("project")
        rows = docker.container_restart_states()
        for row in rows:
            cid = row.get("id") or ""
            if not cid:
                continue
            restarts = int(row.get("restart_count") or 0)
            if restarts < 3:
                continue
            if not (row.get("restarting") or str(row.get("status") or "").lower() == "restarting"
                    or row.get("exit_code") not in (None, 0)):
                continue
            c_run_id = row.get("run_id")
            if c_run_id and c_run_id in other_run_ids:
                continue
            mine_by_run_id = bool(run_id and c_run_id == run_id)
            in_my_stack = bool(my_project and row.get("project") == my_project)
            created_after = not any(cid.startswith(b) or b.startswith(cid) for b in before_all)
            restarted_after = not any(cid.startswith(b) or b.startswith(cid) for b in before_running)
            if not (mine_by_run_id or in_my_stack or created_after or restarted_after):
                continue
            # Do not blame a container held by another job's stack or created after a neighbour started.
            if not (mine_by_run_id or in_my_stack):
                if row.get("project") and self.store.stack_holders(row["project"], exclude=job_id):
                    continue
                began = row.get("started") or row.get("created")
                if other_starts and (began is None or any(began >= s - 1 for s in other_starts)):
                    continue
            name = row.get("name") or cid[:12]
            exit_code = row.get("exit_code")
            if cid not in warned:
                warned.add(cid)
                tail_text = (docker.logs(cid, tail=8) or "").strip()
                last_line = tail_text.splitlines()[-1] if tail_text else ""
                detail = {
                    "job": job_id, "container": name, "container_id": cid[:12],
                    "restart_count": restarts, "exit_code": exit_code,
                    "status": row.get("status"), "log_tail": tail_text[-600:],
                }
                msg = (f"job #{job_id}: container {name} is crash-looping "
                       f"({restarts} restarts, exit {exit_code})"
                       + (f": {last_line[:160]}" if last_line else ""))
                self.store.add_event("alert", "container_crash_loop", msg, detail)
                self.store.merge_metrics(job_id, crash_loop=detail)
            if limit > 0 and restarts >= limit:
                tail_text = (docker.logs(cid, tail=8) or "").strip()
                last_line = tail_text.splitlines()[-1] if tail_text else ""
                detail = {
                    "container": name, "container_id": cid[:12],
                    "restart_count": restarts, "exit_code": exit_code,
                    "status": row.get("status"), "log_tail": tail_text[-1000:],
                }
                reason = (f"container crash-loop: {name} restarted {restarts} times (exit {exit_code})"
                          + (f" — {last_line[:180]}" if last_line else ""))
                return reason, detail
        return None, None

    def _warn_silent(self, job_id: int, silent_s: float) -> None:
        fresh = self.store.get(job_id) or {"id": job_id}
        label = fresh.get("label") or (fresh["argv"][0] if fresh.get("argv") else "job")
        self.store.add_event(
            "warn", "job_silent",
            f"job #{job_id} {label} has produced no output or progress for {common.format_duration(silent_s)} "
            f"(not killed; set --stall-timeout to auto-stop silent runs)",
            {"job": job_id, "label": fresh.get("label"), "owner": fresh.get("owner"),
             "silent_s": round(silent_s, 1)})

    def wait_for(self, job: dict, proc: subprocess.Popen, info: dict, elapsed_s: float = 0.0,
                 prior_paused_s: float = 0.0, snap: dict | None = None, run_id: str | None = None):
        """Monitor a running job until it exits or a watchdog stops it. Returns (exit_code, state, reason).

        elapsed_s and prior_paused_s are for an adopted job: the time it already ran, and the time it was already
        thermally paused, before this daemon took over. Both count toward its timeout."""
        job_id = job["id"]
        limit = job["timeout"] or default_timeout(job["kind"])
        # The limit can change while the job runs (`dgxq extend`), so the deadline is rebuilt from the base time, the
        # limit now in force, and the time spent thermally paused, instead of being fixed once.
        limit_base = time.monotonic() - max(0.0, elapsed_s)
        paused_total = max(0.0, prior_paused_s)
        deadline = limit_base + limit + paused_total if limit else None
        limit_checked, warned_limit = limit_base, None
        self._publish_limit(job_id, limit)
        stall_s = job["stall_timeout"]
        silent_warn_s = _stall_warn_s()
        silent_warned = False
        crash_limit = _crash_loop_restarts(job)
        crash_poll_s = _crash_loop_poll_s()
        crash_checked = time.monotonic()
        crash_warned: set[str] = set()
        log_path = self.log_path(job_id)
        max_log = _env_float("DGXQ_LOG_MAX_MB", 512) * 1024 * 1024
        run_floor = common.run_mem_floor_mb(job)
        run_floor_hold_s = common.run_mem_floor_hold_s(job)
        run_floor_grace_s = common.run_mem_floor_grace_s()
        started = time.monotonic()
        progress_state = {"path": self.job_dir(job_id) / "progress.json", "mtime": None, "wrote": 0.0}
        scrape_state = {"offset": 0, "wrote": 0.0}
        plateau_state = {"key": None, "since": None, "warned": False}
        stall_hold = started  # no stall check before this time: a thermal resume restarts the idle clock
        log_seen, log_changed = None, started  # idle time is measured on the monotonic clock, not file mtimes
        low_mem_since: float | None = None
        mem_pressure_warned = False
        low_disk_since: float | None = None
        disk_pressure_warned = False
        disk_floor_hold_s = _env_float("DGXQ_DISK_RUN_FLOOR_HOLD_S", 30.0)
        disk_floor_grace_s = _env_float("DGXQ_DISK_RUN_FLOOR_GRACE_S", 120.0)
        stop_reason = None
        rc = None
        try:
            while True:
                # Feed systemd WatchdogSec: supervise only sends WATCHDOG=1 while last_tick is fresh.
                # Job threads spend minutes in wait_for; without this the main scheduler tick can go
                # stale under load and the unit is SIGABRT'd (#1596/#1597).
                self.last_tick = time.monotonic()
                rc = proc.poll()
                if rc is not None:
                    break
                now = time.monotonic()
                resumed = self.thermal.tick(job_id, proc.pid, kind=job.get("kind") or "gpu")
                if resumed:
                    paused_total += resumed  # paused time does not count against the timeout
                    stall_hold = now + (stall_s or 0)
                    log_changed = now
                if now - limit_checked >= LIMIT_RECHECK_S:
                    limit_checked = now
                    fresh = self._current_limit(job)
                    if fresh != limit:
                        limit, warned_limit = fresh, None
                        self._publish_limit(job_id, limit)
                deadline = limit_base + limit + paused_total if limit else None
                paused = self.thermal.is_paused(job_id)
                if deadline and not paused and warned_limit != limit and deadline - now <= timeout_warn_s(limit):
                    warned_limit = limit
                    self._warn_timeout(job_id, limit, deadline - now)
                if self.store.is_cancel_requested(job_id):
                    stop_reason = ("cancelled", self.store.cancel_reason(job_id))
                elif deadline and now > deadline and not paused:
                    stop_reason = ("failed", f"timeout after {limit:g}s")
                elif self.stopping.is_set() and job["kind"] != "bench":
                    # A restart or deploy is not a reason to kill a job. The runner records its exit, so the next daemon
                    # adopts the process. The job stays `running` in the store; nothing is reaped until it really ends.
                    self.thermal.release(job_id)  # a thermally paused job must not stay frozen with nobody watching
                    return None, "handoff", None
                elif self.stopping.is_set():
                    stop_reason = ("lost", "daemon stopped while a bench was running (a bench cannot be adopted)")
                elif (stall_s and not paused and now > stall_hold and now - started > stall_s
                      and (now - log_changed) > stall_s):
                    # Quiet GPU/bench compute: util≥5% with draw≥40W is activity (harness idle
                    # util must not suppress stall). Progress/log already refresh log_changed.
                    busy_gpu = False
                    if (job.get("kind") or "gpu") in ("gpu", "bench"):
                        tel = sysinfo.gpu_telemetry() or {}
                        if (tel.get("util") or 0) >= 5 and (tel.get("power_w") or 0) >= 40:
                            busy_gpu = True
                            log_changed = now
                    if not busy_gpu:
                        stop_reason = ("failed", f"stalled: no output for {stall_s:.0f}s")
                elif self._log_size(log_path) > max_log:
                    stop_reason = ("failed", f"log size cap exceeded ({max_log / 1048576:.0f} MB)")
                elif not paused and now - crash_checked >= crash_poll_s:
                    crash_checked = now
                    cl_reason, cl_detail = self._check_crash_loop(job, snap, run_id, crash_warned, crash_limit)
                    if cl_reason:
                        info["crash_loop"] = cl_detail
                        stop_reason = ("failed", cl_reason)
                # Bench hard contamination: abort mid-run so hours are not burned after already doomed (#1806).
                if stop_reason is None and not paused:
                    bench_run = info.get("bench_run")
                    abort = bench_run.contamination_abort() if bench_run is not None else None
                    if abort:
                        info["contamination_abort"] = abort
                        stop_reason = ("failed", f"bench contamination abort: {abort}")
                # Memory watchdog skips while thermally paused (SIGSTOP holds RSS; avail is misleading).
                if stop_reason is None and run_floor > 0 and not paused:
                    avail = sysinfo.mem_available_mb()
                    if avail is not None and avail < run_floor:
                        in_grace = (now - started) < run_floor_grace_s
                        if in_grace:
                            low_mem_since = None
                            if not mem_pressure_warned:
                                mem_pressure_warned = True
                                self.store.add_event(
                                    "warn", "memory_pressure",
                                    f"job {job_id}: {avail:.0f} MB available below floor {run_floor:.0f} MB "
                                    f"during startup grace ({run_floor_grace_s:g}s)",
                                    {"job": job_id, "available_mb": avail, "floor_mb": run_floor})
                        elif low_mem_since is None:
                            low_mem_since = now
                        elif now - low_mem_since >= run_floor_hold_s:
                            info["memory_watchdog"] = {"available_mb": avail, "floor_mb": run_floor,
                                                       "hold_s": run_floor_hold_s, "grace_s": run_floor_grace_s}
                            stop_reason = ("failed",
                                           f"memory watchdog: {avail:.0f} MB available, floor {run_floor:.0f} MB")
                    else:
                        low_mem_since = None
                elif paused:
                    low_mem_since = None
                # Disk watchdog: same grace/hold pattern as memory (host ENOSPC / near-full root).
                if stop_reason is None and not paused:
                    from . import hostdisk
                    disk_path = getattr(self, "log_dir", None) or getattr(self, "home", None) or "."
                    tripped, disk_free, disk_floor = hostdisk.run_watchdog_trip(disk_path)
                    if tripped:
                        in_grace = (now - started) < disk_floor_grace_s
                        if in_grace:
                            low_disk_since = None
                            if not disk_pressure_warned:
                                disk_pressure_warned = True
                                free_txt = "unknown" if disk_free is None else f"{disk_free:.0f}"
                                self.store.add_event(
                                    "warn", "disk_pressure",
                                    f"job {job_id}: {free_txt} MB free below disk run floor "
                                    f"{disk_floor:.0f} MB during startup grace ({disk_floor_grace_s:g}s)",
                                    {"job": job_id, "free_mb": disk_free, "floor_mb": disk_floor})
                        elif low_disk_since is None:
                            low_disk_since = now
                        elif now - low_disk_since >= disk_floor_hold_s:
                            info["disk_watchdog"] = {"free_mb": disk_free, "floor_mb": disk_floor,
                                                     "hold_s": disk_floor_hold_s, "grace_s": disk_floor_grace_s}
                            free_txt = "unknown" if disk_free is None else f"{disk_free:.0f}"
                            stop_reason = ("failed",
                                           f"disk watchdog: {free_txt} MB free, floor {disk_floor:.0f} MB")
                    else:
                        low_disk_since = None
                elif paused:
                    low_disk_since = None
                if stop_reason:
                    self.thermal.release(job_id)  # a stopped group cannot act on SIGTERM until it continues
                    self.terminate(proc)
                    rc = proc.poll()
                    break
                explicit_progress = self._poll_progress(job_id, progress_state)
                if explicit_progress:
                    log_changed = time.monotonic()
                elif self._scrape_progress(job_id, log_path, scrape_state):
                    log_changed = time.monotonic()
                elif self._scrape_result_progress(job_id, progress_state):
                    log_changed = time.monotonic()
                seen = self._log_stamp(log_path)
                if seen != log_seen:
                    log_seen, log_changed = seen, time.monotonic()
                self._check_progress_plateau(job_id, plateau_state, now, log_changed=log_changed)
                if (not silent_warned and silent_warn_s > 0 and not paused
                        and now > stall_hold and (now - log_changed) >= silent_warn_s):
                    # Same busy-GPU rule as the stall kill.
                    busy_gpu = False
                    if (job.get("kind") or "gpu") in ("gpu", "bench"):
                        tel = sysinfo.gpu_telemetry() or {}
                        if (tel.get("util") or 0) >= 5 and (tel.get("power_w") or 0) >= 40:
                            busy_gpu = True
                            log_changed = now
                    if not busy_gpu:
                        silent_warned = True
                        self._warn_silent(job_id, now - log_changed)
                try:
                    proc.wait(timeout=0.25)  # returns the moment the job exits; the timeout is the watchdog tick
                except subprocess.TimeoutExpired:
                    pass
        finally:
            self.thermal.release(job_id)
        if stop_reason is None:
            return rc, ("done" if rc == 0 else "failed"), None
        state, reason = stop_reason
        return rc, state, reason

    def _current_limit(self, job: dict):
        """The time limit now in force for a running job: its own timeout column (which `dgxq extend` rewrites),
        else the lane default. Falls back to the limit it started with if the record cannot be read."""
        try:
            raw = self.store.timeout_of(job["id"])
        except Exception:
            raw = job.get("timeout")
        return raw or default_timeout(job["kind"])

    def _publish_limit(self, job_id: int, limit) -> None:
        """Record the limit being enforced, so status and `dgxq extend` can show and reason about it."""
        if limit:
            self.store.merge_metrics(job_id, timeout={"limit_s": float(limit)})

    def _warn_timeout(self, job_id: int, limit: float, left: float) -> None:
        """Tell whoever watches the events (and the webhook, if it listens for this kind) that a job is about to be
        stopped by its time limit, while there is still time to ask for more. Once for each limit value."""
        fresh = self.store.get(job_id) or {"id": job_id}
        label = fresh.get("label") or (fresh["argv"][0] if fresh.get("argv") else "job")
        fmt = common.format_duration
        note = progress.text(fresh)
        self.store.add_event(
            "warn", "timeout_expiring",
            f"job #{job_id} {label} will be stopped by its {fmt(limit)} time limit in {fmt(left)}"
            + (f" ({note})" if note else "") + f". To give it more time: dgxq extend {job_id} --by 2h",
            {"job": job_id, "label": fresh.get("label"), "owner": fresh.get("owner"), "limit_s": limit,
             "remaining_s": round(left, 1), "progress": fresh.get("progress") or None})

    def _check_progress_plateau(self, job_id, state, now_mono: float, *, log_changed: float | None = None) -> None:
        """Warn once when percent/done stops moving for DGXQ_PROGRESS_PLATEAU_S (default 30m). Does not kill."""
        try:
            plateau_s = float(os.environ.get("DGXQ_PROGRESS_PLATEAU_S", "1800") or 1800)
        except ValueError:
            plateau_s = 1800.0
        if plateau_s <= 0 or state.get("warned"):
            return
        job = self.store.get(job_id) or {}
        report = job.get("progress") or {}
        key = None
        completed = False
        if report.get("done") is not None and report.get("total") is not None:
            done_v, total_v = report.get("done"), report.get("total")
            key = ("done", done_v, total_v)
            try:
                completed = float(total_v) > 0 and float(done_v) >= float(total_v)
            except (TypeError, ValueError):
                pass
        elif report.get("percent") is not None:
            pct_v = report.get("percent")
            key = ("pct", pct_v)
            try:
                completed = float(pct_v) >= 100.0
            except (TypeError, ValueError):
                pass
        elif report.get("success") is not None and report.get("registered") is not None:
            succ_v, reg_v = report.get("success"), report.get("registered")
            key = ("mvp", succ_v, reg_v)
            try:
                completed = float(reg_v) > 0 and float(succ_v) >= float(reg_v)
            except (TypeError, ValueError):
                pass
        if key is None or completed:
            state["key"], state["since"] = None, None
            return
        if state.get("key") != key:
            state["key"], state["since"] = key, now_mono
            return
        since = state.get("since")
        if since is None or (now_mono - since) < plateau_s:
            return
        if ((job.get("kind") or "gpu") in ("gpu", "bench")
                and log_changed is not None and (now_mono - log_changed) < plateau_s):
            tel = sysinfo.gpu_telemetry() or {}
            if (tel.get("util") or 0) >= 5 and (tel.get("power_w") or 0) >= 40:
                return
        state["warned"] = True
        label = job.get("label") or "job"

        def _fmt(v):
            if isinstance(v, float) and v.is_integer():
                return str(int(v))
            return str(v)

        if key[0] in ("done", "mvp") and len(key) == 3:
            detail = f"{key[0]}={_fmt(key[1])}/{_fmt(key[2])}"
        elif key[0] == "pct" and len(key) == 2:
            detail = f"pct={_fmt(key[1])}%"
        else:
            detail = f"{key[0]}={key[1:]}" if len(key) > 1 else str(key)
        self.store.add_event(
            "warn", "progress_plateau",
            f"job #{job_id} {label} progress unchanged for {plateau_s:.0f}s ({detail})",
            {"job": job_id, "label": job.get("label"), "progress": report, "plateau_s": plateau_s})

    def _poll_progress(self, job_id, state) -> bool:
        """Copy the job's progress file into the store when it changes, at most once a second. Returns True if a new
        progress report was written, so stall detection counts progress updates as activity."""
        try:
            mtime = state["path"].stat().st_mtime_ns
            if mtime == state["mtime"] or time.monotonic() - state["wrote"] < 1.0:
                return False
            report = progress.parse(state["path"].read_text(errors="replace")[:4000], self.store.clock())
            if not report:
                return False
            # Only advance mtime/rate-limit after a successful parse so a corrupt write does not
            # suppress the next valid report within the 1s window.
            state["mtime"] = mtime
            state["wrote"] = time.monotonic()
            self.store.update(job_id, progress=report)
            return True
        except (OSError, ValueError):
            pass
        return False

    def _scrape_progress(self, job_id, log_path, state) -> bool:
        """Pull nested JSON progress from stdout when the job never wrote $DGXQ_PROGRESS. Rate-limited."""
        if time.monotonic() - state["wrote"] < 2.0:
            return False
        report, state["offset"] = progress.scrape_log(log_path, state["offset"], self.store.clock())
        if not report:
            return False
        state["wrote"] = time.monotonic()
        self.store.update(job_id, progress=report)
        return True

    def _scrape_result_progress(self, job_id, state) -> bool:
        """Best-effort progress from result.json / arm summary dirs when $DGXQ_PROGRESS is unused."""
        if time.monotonic() - state.get("result_scrape", 0.0) < 15.0:
            return False
        state["result_scrape"] = time.monotonic()
        # Prefer explicit progress file; do not overwrite a fresher write.
        if state.get("mtime") is not None:
            return False
        job_dir = self.job_dir(job_id)
        report = progress.from_result_artifacts(job_dir, self.store.clock())
        if not report:
            return False
        state["wrote"] = time.monotonic()
        self.store.update(job_id, progress=report)
        return True

    @staticmethod
    def _log_size(path: Path) -> int:
        try:
            return path.stat().st_size
        except OSError:
            return 0

    @staticmethod
    def _log_stamp(path: Path):
        """Size and mtime of the log. Only a change matters; the value is never compared with the wall clock, so a
        clock that steps cannot make a busy job look stalled or a stalled one look busy."""
        try:
            info = path.stat()
            return info.st_size, info.st_mtime_ns
        except OSError:
            return None

    def terminate(self, proc: subprocess.Popen) -> int | None:
        """Stop the whole process group: TERM, a grace period, then KILL. Quarantine if it will not die."""
        pgid = proc.pid
        if isinstance(proc, AdoptedProc) and not pid_alive(proc.pid, proc.start):
            return proc.poll()
        kill_group(pgid, signal.SIGTERM)
        try:
            rc = proc.wait(timeout=TERM_GRACE_S)
        except subprocess.TimeoutExpired:
            if isinstance(proc, AdoptedProc) and not pid_alive(proc.pid, proc.start):
                return proc.poll()
            kill_group(pgid, signal.SIGKILL)
            try:
                rc = proc.wait(timeout=KILL_WAIT_S)
            except subprocess.TimeoutExpired:
                self.quarantined = True
                self.store.add_event("alert", "stuck_process",
                                     f"pid {pgid} did not exit after SIGKILL; GPU lane quarantined",
                                     {"pid": pgid})
                return None
        if not isinstance(proc, AdoptedProc):
            kill_group(pgid, signal.SIGKILL)  # stragglers that ignored TERM
        return rc


def _which(name: str, path: str | None = None) -> str | None:
    import shutil
    return shutil.which(name, path=path)
