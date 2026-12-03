"""Job execution: one job at a time for now (lanes come in the next phase).

Every job runs in its own process group. Each job gets: a snapshot of what was resident before it
started, admission checks (GPU health, memory, disk), a monitor loop (timeout, cancel, stall, log
size, memory watchdog), and a reaper pass when it ends, whatever the outcome.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

from . import docker, ollama, power, reaper, sysinfo
from .store import Store

TERM_GRACE_S = 10.0
KILL_WAIT_S = 15.0
TAIL_LINES = 20


def log(message: str) -> None:
    print(f"[dgxq {time.strftime('%H:%M:%S')}] {message}", file=sys.stderr, flush=True)


def _env_float(name, default):
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return float(default)


def proc_start(pid: int) -> str | None:
    """Process start time from /proc, used to tell a live job from a recycled PID."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return None
    return stat.rsplit(")", 1)[1].split()[19]


def pid_alive(pid: int, start: str | None) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    current = proc_start(pid)
    return start is None or current is None or current == start


def kill_group(pgid: int, sig: int) -> None:
    try:
        os.killpg(pgid, sig)
    except (ProcessLookupError, PermissionError):
        pass


def tail(path: Path, lines: int = TAIL_LINES) -> str:
    try:
        data = path.read_bytes()[-64 * 1024:].decode("utf-8", errors="replace")
    except OSError:
        return ""
    return "\n".join(data.splitlines()[-lines:])


class Worker(threading.Thread):
    def __init__(self, store: Store, log_dir, poll_s: float = 0.5, janitor=None):
        super().__init__(daemon=True, name="dgxq-worker")
        self.store = store
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.poll_s = poll_s
        self.janitor = janitor
        self.wake = threading.Event()
        self.stopping = threading.Event()
        self.last_tick = time.monotonic()
        self.quarantined = False
        self.current_id = None

    def log_path(self, job_id: int) -> Path:
        return self.log_dir / f"{job_id}.log"

    # -- recovery -----------------------------------------------------

    def reconcile(self) -> None:
        """A job left running by a previous daemon is lost. Stop any survivor, then reap what it left."""
        for job in self.store.running():
            pid = job["pid"]
            if pid and pid_alive(pid, job["pid_start"]):
                log(f"job {job['id']}: survivor from previous daemon, killing group {pid}")
                kill_group(pid, signal.SIGTERM)
                time.sleep(1)
                kill_group(pid, signal.SIGKILL)
            self.store.finish(job["id"], "lost", None, "daemon restarted while job was running")
            self.store.add_event("alert", "job_lost", f"job {job['id']} lost: daemon restarted",
                                 {"job": job["id"]})
            self.reap_after(job, job.get("snapshot") or {"models": {}, "containers": [], "docker": False})
            log(f"job {job['id']}: marked lost")

    # -- main loop ----------------------------------------------------

    def run(self) -> None:
        self.reconcile()
        while not self.stopping.is_set():
            self.last_tick = time.monotonic()
            queued = self.store.queued()
            if not queued:
                self.wake.wait(self.poll_s)
                self.wake.clear()
                continue
            job = queued[0]
            if not self.store.claim(job["id"]):
                continue
            try:
                self.execute(job)
            except Exception as exc:  # never let one job stop the queue
                log(f"job {job['id']}: worker error: {exc!r}")
                self.store.finish(job["id"], "failed", None, f"worker error: {exc!r}")

    def stop(self) -> None:
        self.stopping.set()
        self.wake.set()

    # -- admission ------------------------------------------------------

    def admit(self, job) -> tuple[bool, str | None]:
        """Checks before a job may use the box. Returns (ok, reason)."""
        if os.environ.get("DGXQ_GPU_PREFLIGHT", "1") == "1" and job["kind"] in ("gpu", "bench"):
            ok, why = sysinfo.gpu_health()
            if not ok:
                return False, f"gpu health preflight failed: {why}"
        floor = job["mem_floor_mb"] if job["mem_floor_mb"] is not None else _env_float("DGXQ_MEM_FLOOR_MB", 0)
        if floor > 0:
            avail = sysinfo.mem_available_mb()
            if avail is not None and avail < floor and self.janitor is not None:
                self.janitor.sweep(force=True)
                avail = sysinfo.mem_available_mb()
            if avail is not None and avail < floor:
                return False, f"memory admission: {avail:.0f} MB available, floor {floor:.0f} MB"
        min_free = _env_float("DGXQ_DISK_MIN_FREE_MB", 1024)
        free = sysinfo.free_disk_mb(self.log_dir)
        if min_free > 0 and free is not None and free < min_free:
            return False, f"disk admission: {free:.0f} MB free, need {min_free:.0f} MB"
        if job["check_only"]:
            cwd = job["cwd"]
            if cwd and not Path(cwd).is_dir():
                return False, f"preflight check: cwd does not exist: {cwd}"
            if not job["argv"] or (not os.path.exists(job["argv"][0]) and not _which(job["argv"][0])):
                return False, f"preflight check: command not found: {job['argv'][0] if job['argv'] else ''}"
        return True, None

    # -- one job --------------------------------------------------------

    def execute(self, job: dict) -> None:
        job_id = job["id"]
        self.current_id = job_id
        phases = {}
        t0 = time.monotonic()
        ok, reason = self.admit(job)
        phases["admission_s"] = round(time.monotonic() - t0, 3)
        if not ok:
            self.store.finish(job_id, "failed", None, reason, ended_at=self.store.clock())
            self.store.add_event("warn", "admission_refused", f"job {job_id} refused: {reason}", {"job": job_id})
            log(f"job {job_id} refused: {reason}")
            self.current_id = None
            return

        snap = reaper.snapshot(self.store, job.get("ollama_url"))
        self.store.update(job_id, snapshot=snap)
        loaded = {}
        for url in ollama.endpoints(job.get("ollama_url")):
            loaded[url] = ollama.is_loaded(url, job["model"]) if job["model"] else None
        metrics = {"phases": phases, "loaded_at_start": loaded}
        if job["model"]:
            metrics["model"] = {"name": job["model"], "loaded_at_start": loaded}
        self.store.set_metrics(job_id, metrics)

        env = os.environ.copy()
        env.update(job["env"])
        env["DGXQ_JOB_ID"] = str(job_id)
        env["DGXQ_LABEL"] = job["label"] or ""
        env["DGXQ_PROJECT"] = job["project"] or ""
        log_path = self.log_path(job_id)

        state, reason, exit_code = "failed", "worker error", None
        run_info = {}
        proc = None
        sampler = None
        run_started = time.monotonic()
        ended_at = None
        if job["timed"]:
            run_info["power_limit_query"] = power.power_limit_probe()
            run_info["power_cap_changed_by_dgxq"] = False
            sampler = power.PowerSampler()
            sampler.start()
        try:
            with open(log_path, "ab") as logfile:
                try:
                    proc = subprocess.Popen(
                        job["argv"], cwd=job["cwd"] or None, env=env, stdin=subprocess.DEVNULL,
                        stdout=logfile, stderr=subprocess.STDOUT, start_new_session=True)
                except OSError as exc:
                    logfile.write(f"dgxq: cannot start job: {exc}\n".encode())
                    exit_code, state, reason = 127, "failed", f"cannot start: {exc}"
            if proc is not None:
                self.store.set_pid(job_id, proc.pid, proc_start(proc.pid))
                log(f"job {job_id} started pid {proc.pid}: {job['label']}")
                exit_code, state, reason = self.wait_for(job, proc, run_info)
        finally:
            # The job's end is when its process ends. Unload and reap time are recorded separately.
            ended_at = self.store.clock()
            if proc is not None and proc.poll() is None:
                self.terminate(proc)
            if sampler is not None:
                run_info["power"] = sampler.finish()
        run_s = time.monotonic() - run_started
        phases["run_s"] = round(run_s, 3)

        if job["keep_warm"] and job["model"]:
            until = self.store.clock() + job["keep_warm"]
            for url in ollama.endpoints(job.get("ollama_url")):
                reaper.set_keep_warm(self.store, url, job["model"], until)

        reap_t0 = time.monotonic()
        actions = self.reap_after(job, snap)
        phases["reaper_s"] = round(time.monotonic() - reap_t0, 3)
        self.store.merge_metrics(job_id, reaper=actions, phases=phases, **run_info)

        if state == "failed" and exit_code not in (None, 0) and run_s < _env_float("DGXQ_SETUP_FAIL_S", 3):
            self.store.update(job_id, tag="setup_failure")
        self.store.finish(job_id, state, exit_code, reason,
                          reason_tail=tail(log_path) if state != "done" else None, ended_at=ended_at)
        log(f"job {job_id} {state} exit={exit_code} {reason or ''}".rstrip())
        self.current_id = None

    def reap_after(self, job, snap) -> dict:
        try:
            # Reload: the copy captured at queue time has no started_at, and reaping needs the real one.
            fresh = self.store.get(job["id"]) or job
            return reaper.reap(self.store, fresh, snap)
        except Exception as exc:
            self.store.add_event("alert", "reap_error", f"reap failed for job {job['id']}: {exc!r}",
                                 {"job": job["id"]})
            return {"error": repr(exc)}

    def wait_for(self, job: dict, proc: subprocess.Popen, info: dict):
        """Monitor a running job until it exits or a watchdog stops it. Returns (exit_code, state, reason)."""
        job_id = job["id"]
        deadline = time.monotonic() + job["timeout"] if job["timeout"] else None
        stall_s = job["stall_timeout"]
        log_path = self.log_path(job_id)
        max_log = _env_float("DGXQ_LOG_MAX_MB", 512) * 1024 * 1024
        run_floor = _env_float("DGXQ_RUN_MEM_FLOOR_MB", 0)
        started = time.monotonic()
        low_mem_checks = 0
        stop_reason = None
        rc = None
        while True:
            rc = proc.poll()
            if rc is not None:
                break
            now = time.monotonic()
            if self.store.is_cancel_requested(job_id):
                stop_reason = ("cancelled", "cancelled by request")
            elif deadline and now > deadline:
                stop_reason = ("failed", f"timeout after {job['timeout']}s")
            elif self.stopping.is_set():
                stop_reason = ("lost", "daemon stopped while job was running")
            elif stall_s and now - started > stall_s and self._log_idle(log_path) > stall_s:
                stop_reason = ("failed", f"stalled: no output for {stall_s:.0f}s")
            elif self._log_size(log_path) > max_log:
                stop_reason = ("failed", f"log size cap exceeded ({max_log / 1048576:.0f} MB)")
            elif run_floor > 0:
                avail = sysinfo.mem_available_mb()
                low_mem_checks = low_mem_checks + 1 if avail is not None and avail < run_floor else 0
                if low_mem_checks >= 2:
                    info["memory_watchdog"] = {"available_mb": avail, "floor_mb": run_floor}
                    stop_reason = ("failed", f"memory watchdog: {avail:.0f} MB available, floor {run_floor:.0f} MB")
            if stop_reason:
                self.terminate(proc)
                rc = proc.poll()
                break
            time.sleep(0.25)
        if stop_reason is None:
            return rc, ("done" if rc == 0 else "failed"), None
        state, reason = stop_reason
        return rc, state, reason

    @staticmethod
    def _log_size(path: Path) -> int:
        try:
            return path.stat().st_size
        except OSError:
            return 0

    @staticmethod
    def _log_idle(path: Path) -> float:
        try:
            return time.time() - path.stat().st_mtime
        except OSError:
            return 0.0

    def terminate(self, proc: subprocess.Popen) -> int | None:
        """Stop the whole process group: TERM, a grace period, then KILL. Quarantine if it will not die."""
        pgid = proc.pid
        kill_group(pgid, signal.SIGTERM)
        try:
            rc = proc.wait(timeout=TERM_GRACE_S)
        except subprocess.TimeoutExpired:
            kill_group(pgid, signal.SIGKILL)
            try:
                rc = proc.wait(timeout=KILL_WAIT_S)
            except subprocess.TimeoutExpired:
                self.quarantined = True
                self.store.add_event("alert", "stuck_process",
                                     f"pid {pgid} did not exit after SIGKILL; GPU lane quarantined",
                                     {"pid": pgid})
                return None
        kill_group(pgid, signal.SIGKILL)  # stragglers that ignored TERM
        return rc


def _which(name: str) -> str | None:
    import shutil
    return shutil.which(name)
