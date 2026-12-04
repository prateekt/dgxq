"""Restart resilience: the runner's exit record, adoption of live jobs, recovery of finished jobs, timeouts.

These tests play the daemon's role by starting a job the same way the worker does (through runner.py), then
starting a fresh Worker as if the daemon had been restarted.
"""

import json
import os
import signal
import subprocess
import sys
import time
import unittest
from pathlib import Path

from dgxq import worker as workermod
from dgxq.server import validate_submission
from dgxq.worker import RUNNER, AdoptedProc, Worker, default_timeout, pid_alive, proc_start
from support.base import QueueBase, wait_for

PY = sys.executable


LAUNCHER = (
    "import json,subprocess,sys\n"
    "p=subprocess.Popen(json.loads(sys.argv[1]),start_new_session=True,stdin=subprocess.DEVNULL,"
    "stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)\n"
    "print(p.pid)\n"
)


def start_like_worker(job_dir: Path, argv):
    """Start a job the way Worker.execute does: through the runner, in its own session.

    The launcher exits straight away, so the runner is an orphan, as it would be after a daemon restart:
    init (or launchd) adopts it and reaps it. Returns (pid, exit_path).
    """
    job_dir.mkdir(parents=True, exist_ok=True)
    exit_path = job_dir / "exit.json"
    exit_path.unlink(missing_ok=True)
    out = subprocess.run([PY, "-c", LAUNCHER, json.dumps([PY, str(RUNNER), str(exit_path), "--", *argv])],
                         capture_output=True, text=True, check=True, timeout=30)
    return int(out.stdout.strip()), exit_path


def wait_gone(pid, timeout=30):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if not pid_alive(pid, None):
            return True
        time.sleep(0.1)
    raise AssertionError(f"pid {pid} still alive")


def kill_if_alive(pid):
    try:
        os.killpg(pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass


class RunnerRecordTest(QueueBase):
    def test_exit_code_is_recorded_and_reason_is_empty_on_success(self):
        self.start()
        job = self.done(self.submit(["sh", "-c", "exit 0"]))
        self.assertEqual(job["state"], "done")
        record = json.loads((Path(job["job_dir"]) / "exit.json").read_text())
        self.assertEqual(record["exit_code"], 0)
        self.assertIsNone(job["reason"])

    def test_failure_exit_code_is_kept_as_is(self):
        self.start()
        job = self.done(self.submit(["sh", "-c", "exit 7"]))
        self.assertEqual(job["exit_code"], 7)
        self.assertEqual(json.loads((Path(job["job_dir"]) / "exit.json").read_text())["exit_code"], 7)

    def test_missing_command_reports_cannot_start_as_the_reason(self):
        self.start()
        job = self.done(self.submit(["/no/such/binary"]))
        self.assertEqual(job["exit_code"], 127)
        self.assertIn("cannot start", job["reason"])

    def test_runner_reraises_the_child_signal_so_the_status_matches_no_wrapper(self):
        exit_path = Path(self.box.root) / "sig" / "exit.json"
        exit_path.parent.mkdir(parents=True)
        proc = subprocess.run([PY, str(RUNNER), str(exit_path), "--", "sh", "-c", "kill -TERM $$"],
                              capture_output=True, timeout=20)
        self.assertEqual(proc.returncode, -signal.SIGTERM)
        self.assertEqual(json.loads(exit_path.read_text())["exit_code"], -signal.SIGTERM)

    def test_runner_usage_error_is_reported(self):
        proc = subprocess.run([PY, str(RUNNER)], capture_output=True, text=True, timeout=20)
        self.assertEqual(proc.returncode, 2)
        self.assertIn("usage", proc.stderr)


class AdoptionTest(QueueBase):
    def queue_running(self, argv, kind="gpu", label="adopt"):
        """A job the previous daemon claimed and started, as the store would have it."""
        job_id = self.store.submit(argv=argv, label=label, kind=kind)
        job_dir = Path(self.box.home) / "jobs" / str(job_id)
        pid, exit_path = start_like_worker(job_dir, argv)
        self.store.claim(job_id)
        self.store.set_pid(job_id, pid, proc_start(pid))
        self.store.update(job_id, exit_file=str(exit_path), job_dir=str(job_dir),
                          run_started_at=self.store.clock())
        self.addCleanup(lambda: kill_if_alive(pid))
        return job_id, pid

    def restart_daemon(self):
        """A fresh worker on the same store, as after a restart. The old one is gone; its jobs are not."""
        self.worker = Worker(self.store, Path(self.box.home) / "logs", poll_s=0.05)
        self.start()

    def stop_daemon_gracefully(self):
        """What `systemctl restart` does: SIGTERM, the daemon stops cleanly and exits."""
        self.worker.stop()
        self.worker.join(timeout=30)
        self.assertFalse(self.worker.is_alive())

    def test_graceful_stop_leaves_the_job_running_and_the_next_daemon_finishes_it(self):
        # Found on the real Spark: a normal restart killed the running job and marked it lost.
        self.start()
        job_id = self.submit(["sh", "-c", "sleep 2; echo survived; exit 0"], kind="gpu", label="restart-me")
        job = wait_for(lambda: (j := self.store.get(job_id))["state"] == "running" and j["pid"] and j)
        pid = job["pid"]
        self.stop_daemon_gracefully()
        after = self.store.get(job_id)
        self.assertEqual(after["state"], "running", {k: after.get(k) for k in ("state", "reason")})
        self.assertTrue(pid_alive(pid, after["pid_start"]), "the job process must survive the daemon stopping")
        self.assertIn("job_handed_off", [e["kind"] for e in self.store.events()])
        self.assertNotIn("reaper", after["metrics"], "a job that is still running must not be reaped")
        self.restart_daemon()
        final = self.done(job_id, timeout=30)
        self.assertEqual(final["state"], "done", {k: final.get(k) for k in ("state", "reason", "exit_code")})
        self.assertEqual(final["exit_code"], 0)
        self.assertTrue(final["metrics"]["phases"]["adopted"])
        self.assertIn("survived", Path(self.box.home, "logs", f"{job_id}.log").read_text())

    def test_a_job_can_be_handed_over_twice(self):
        self.start()
        job_id = self.submit(["sh", "-c", "sleep 3; exit 0"], kind="gpu", label="two-restarts")
        wait_for(lambda: (j := self.store.get(job_id))["state"] == "running" and j["pid"])
        self.stop_daemon_gracefully()
        self.restart_daemon()
        wait_for(lambda: "job_adopted" in [e["kind"] for e in self.store.events()])
        self.stop_daemon_gracefully()
        self.assertEqual(self.store.get(job_id)["state"], "running")
        self.restart_daemon()
        self.assertEqual(self.done(job_id, timeout=30)["state"], "done")

    def test_live_job_is_adopted_and_finished_from_its_exit_record(self):
        job_id, pid = self.queue_running(["sh", "-c", "sleep 1.2; exit 0"])
        self.assertTrue(pid_alive(pid, self.store.get(job_id)["pid_start"]))
        self.restart_daemon()
        job = self.done(job_id, timeout=30)
        self.assertEqual(job["state"], "done", job)
        self.assertEqual(job["exit_code"], 0)
        self.assertIn("job_adopted", [e["kind"] for e in self.store.events()])
        self.assertTrue(job["metrics"]["phases"]["adopted"])
        wait_gone(pid)

    def test_adopted_job_exit_code_comes_from_the_record(self):
        job_id, pid = self.queue_running(["sh", "-c", "sleep 1.0; exit 5"])
        self.restart_daemon()
        job = self.done(job_id, timeout=30)
        self.assertEqual(job["state"], "failed")
        self.assertEqual(job["exit_code"], 5)
        wait_gone(pid)

    def test_adopted_job_can_be_cancelled(self):
        job_id, pid = self.queue_running(["sleep", "60"])
        self.restart_daemon()
        wait_for(lambda: self.store.get(job_id)["state"] == "running")
        self.assertEqual(self.store.request_cancel(job_id), "cancelling")
        job = self.done(job_id, timeout=30)
        self.assertEqual(job["state"], "cancelled")
        wait_gone(pid)

    def test_job_that_finished_while_daemon_was_down_is_finished_from_its_record(self):
        job_id = self.store.submit(argv=["sh", "-c", "exit 4"], label="down")
        job_dir = Path(self.box.home) / "jobs" / str(job_id)
        pid, exit_path = start_like_worker(job_dir, ["sh", "-c", "exit 4"])
        wait_gone(pid)
        self.store.claim(job_id)
        self.store.set_pid(job_id, pid, proc_start(pid))
        self.store.update(job_id, exit_file=str(exit_path), job_dir=str(job_dir))
        self.restart_daemon()
        job = self.done(job_id, timeout=20)
        self.assertEqual(job["state"], "failed")
        self.assertEqual(job["exit_code"], 4)
        # the event is written just after the state, so wait for it rather than race it
        wait_for(lambda: "job_recovered" in [e["kind"] for e in self.store.events()])

    def test_running_job_with_no_record_and_dead_process_is_lost(self):
        job_id = self.store.submit(argv=["sleep", "60"], label="killed-group")
        job_dir = Path(self.box.home) / "jobs" / str(job_id)
        pid, exit_path = start_like_worker(job_dir, ["sleep", "60"])
        self.store.claim(job_id)
        self.store.set_pid(job_id, pid, proc_start(pid))
        self.store.update(job_id, exit_file=str(exit_path), job_dir=str(job_dir))
        os.killpg(pid, signal.SIGKILL)  # runner and child die with no record written
        wait_gone(pid)
        self.restart_daemon()
        job = self.done(job_id, timeout=20)
        self.assertEqual(job["state"], "lost")

    def test_bench_running_across_a_restart_is_stopped_not_adopted(self):
        argv = ["sleep", "60"]
        job_id = self.store.submit(argv=argv, label="bench-restart", kind="bench")
        job_dir = Path(self.box.home) / "jobs" / str(job_id)
        pid, exit_path = start_like_worker(job_dir, argv)
        self.addCleanup(lambda: kill_if_alive(pid))
        self.store.claim(job_id)
        self.store.set_pid(job_id, pid, proc_start(pid))
        self.store.update(job_id, exit_file=str(exit_path), job_dir=str(job_dir))
        self.restart_daemon()
        job = self.done(job_id, timeout=20)
        self.assertEqual(job["state"], "lost")
        self.assertIn("job_lost", [e["kind"] for e in self.store.events()])
        wait_gone(pid)

    def test_adopted_proc_without_record_reports_unknown_exit(self):
        pid, _ = start_like_worker(Path(self.box.root) / "gone", ["true"])
        wait_gone(pid)
        adopted = AdoptedProc(pid, None, str(Path(self.box.root) / "missing.json"))
        self.assertEqual(adopted.poll(), -1)
        self.assertFalse(adopted.exit_known)


class TimeoutAndStallTest(QueueBase):
    def test_light_lane_default_timeout_applies_when_job_sets_none(self):
        self.box.set_env({"DGXQ_TIMEOUT_LIGHT_S": "1"})
        self.start()
        job = self.done(self.submit(["sleep", "30"], kind="light"))
        self.assertEqual(job["state"], "failed")
        self.assertIn("timeout after 1s", job["reason"])

    def test_a_job_timeout_overrides_the_kind_default(self):
        self.box.set_env({"DGXQ_TIMEOUT_LIGHT_S": "0.5"})
        self.start()
        job = self.done(self.submit(["sleep", "1.5"], kind="light", timeout=10))
        self.assertEqual(job["state"], "done")

    def test_default_timeouts_by_kind(self):
        self.box.set_env({"DGXQ_TIMEOUT_BENCH_S": "120", "DGXQ_TIMEOUT_GPU_S": "0"})
        self.assertEqual(default_timeout("bench"), 120.0)
        self.assertIsNone(default_timeout("gpu"))
        self.assertEqual(default_timeout("light"), 3600.0)

    def test_stall_timeout_is_recorded_on_the_job_and_validated(self):
        self.start()
        job = self.done(self.submit(["sleep", "30"], stall_timeout=1.0))
        self.assertEqual(job["stall_timeout"], 1.0)
        self.assertIn("stalled", job["reason"])
        with self.assertRaises(ValueError):
            validate_submission({"argv": ["true"], "stall_timeout": 0})
        self.assertEqual(validate_submission({"argv": ["true"], "stall_timeout": 2.5})["stall_timeout"], 2.5)


@unittest.skipUnless(Path("/proc/self/stat").exists(), "zombie state is read from /proc (Linux, the Spark)")
class ProcessHelpersTest(QueueBase):
    def test_zombie_is_not_alive(self):
        proc = subprocess.Popen(["true"])
        for _ in range(100):
            if workermod.proc_state(proc.pid) == "Z":
                break
            time.sleep(0.05)
        try:
            self.assertFalse(pid_alive(proc.pid, None))
        finally:
            proc.wait(timeout=10)


if __name__ == "__main__":
    unittest.main()
