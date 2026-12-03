"""Single-slot worker: runs one job at a time in its own process group."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

from . import ollama, power
from .store import Store

TERM_GRACE_S = 10.0


def log(message: str) -> None:
    print(f"[dgxq {time.strftime('%H:%M:%S')}] {message}", file=sys.stderr, flush=True)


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


class Worker(threading.Thread):
    def __init__(self, store: Store, log_dir: str | Path, poll_s: float = 0.5):
        super().__init__(daemon=True, name="dgxq-worker")
        self.store = store
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.poll_s = poll_s
        self.wake = threading.Event()
        self.stopping = threading.Event()

    def log_path(self, job_id: int) -> Path:
        return self.log_dir / f"{job_id}.log"

    # -- recovery ------------------------------------------------------

    def reconcile(self) -> None:
        """A job left running by a previous daemon is lost. Kill any survivor so the slot is free."""
        for job in self.store.running():
            pid = job["pid"]
            if pid and pid_alive(pid, job["pid_start"]):
                log(f"job {job['id']}: survivor from previous daemon, killing group {pid}")
                kill_group(pid, signal.SIGTERM)
                time.sleep(1)
                kill_group(pid, signal.SIGKILL)
            self.store.finish(job["id"], "lost", None, "daemon restarted while job was running")
            log(f"job {job['id']}: marked lost")

    # -- main loop -----------------------------------------------------

    def run(self) -> None:
        self.reconcile()
        while not self.stopping.is_set():
            job = self.store.next_queued()
            if job is None:
                self.wake.wait(self.poll_s)
                self.wake.clear()
                continue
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

    # -- one job -------------------------------------------------------

    def execute(self, job: dict) -> None:
        job_id = job["id"]
        env = os.environ.copy()
        env.update(job["env"])
        env["DGXQ_JOB_ID"] = str(job_id)
        env["DGXQ_LABEL"] = job["label"] or ""
        env["DGXQ_PROJECT"] = job["project"] or ""
        metrics: dict = {}

        model_url = job["ollama_url"] or os.environ.get("DGXQ_OLLAMA_URL") or ollama.DEFAULT_URL
        loaded_at_start = None
        if job["model"]:
            loaded_at_start = ollama.is_loaded(model_url, job["model"])
            metrics["model"] = {
                "name": job["model"],
                "ollama_url": model_url,
                "loaded_at_start": loaded_at_start if loaded_at_start is not None else "unknown",
            }

        sampler = None
        if job["timed"]:
            metrics["power_limit_query"] = power.power_limit_probe()
            metrics["power_cap_changed_by_dgxq"] = False
            sampler = power.PowerSampler()
            sampler.start()

        reason = None
        exit_code = None
        state = "failed"
        try:
            with open(self.log_path(job_id), "ab") as logfile:
                try:
                    proc = subprocess.Popen(
                        job["argv"], cwd=job["cwd"] or None, env=env, stdin=subprocess.DEVNULL,
                        stdout=logfile, stderr=subprocess.STDOUT, start_new_session=True,
                    )
                except OSError as exc:
                    logfile.write(f"dgxq: cannot start job: {exc}\n".encode())
                    exit_code, reason = 127, f"cannot start: {exc}"
                    proc = None
            if proc is not None:
                self.store.set_pid(job_id, proc.pid, proc_start(proc.pid))
                log(f"job {job_id} started pid {proc.pid}: {job['label']}")
                exit_code, state, reason = self.wait_for(job, proc)
        finally:
            if sampler is not None:
                metrics["power"] = sampler.finish()
            if job["model"] and loaded_at_start is False:
                now_loaded = ollama.is_loaded(model_url, job["model"])
                restored = None
                if now_loaded:
                    restored = ollama.unload(model_url, job["model"])
                metrics["model"]["restored_to_unloaded"] = restored
            if metrics:
                self.store.set_metrics(job_id, metrics)
        self.store.finish(job_id, state, exit_code, reason)
        log(f"job {job_id} {state} exit={exit_code} {reason or ''}".rstrip())

    def wait_for(self, job: dict, proc: subprocess.Popen) -> tuple[int | None, str, str | None]:
        job_id = job["id"]
        deadline = time.time() + job["timeout"] if job["timeout"] else None
        stop_reason = None
        while True:
            rc = proc.poll()
            if rc is not None:
                break
            if self.store.is_cancel_requested(job_id):
                stop_reason = "cancelled"
            elif deadline and time.time() > deadline:
                stop_reason = "timeout"
            elif self.stopping.is_set():
                stop_reason = "daemon stopped"
            if stop_reason:
                rc = self.terminate(proc)
                break
            time.sleep(0.25)
        if stop_reason == "cancelled":
            return rc, "cancelled", "cancelled by request"
        if stop_reason == "timeout":
            return rc, "failed", f"timeout after {job['timeout']}s"
        if stop_reason == "daemon stopped":
            return rc, "lost", "daemon stopped while job was running"
        return rc, ("done" if rc == 0 else "failed"), None

    @staticmethod
    def terminate(proc: subprocess.Popen) -> int | None:
        """Stop the whole process group: TERM, a grace period, then KILL."""
        pgid = proc.pid
        kill_group(pgid, signal.SIGTERM)
        try:
            rc = proc.wait(timeout=TERM_GRACE_S)
        except subprocess.TimeoutExpired:
            kill_group(pgid, signal.SIGKILL)
            rc = proc.wait()
        kill_group(pgid, signal.SIGKILL)  # stragglers that ignored TERM
        return rc
