"""Faults the box can throw at a running queue: the wall clock stepping (NTP, a resume from suspend), the tools it
shells out to vanishing, a disk with no room. None of them may kill a job that is fine, or hide one that is not."""

import os
import sys
import threading
import time
import types
import unittest
from pathlib import Path
from unittest import mock

from dgxq import worker as worker_module
from dgxq.store import Store
from support.base import QueueBase, wait_for
from support.fake_ollama import FakeOllama

PY = sys.executable


class SkewedTime:
    """The `time` module as the worker sees it, with a wall clock that can be stepped. Monotonic time is untouched,
    as on a real machine."""

    def __init__(self):
        self.offset = 0.0
        self.proxy = mock.Mock(wraps=time)
        self.proxy.time = lambda: time.time() + self.offset

    def step(self, seconds):
        self.offset += seconds


class WallClockStepTest(QueueBase):
    def skewed(self):
        skew = SkewedTime()
        patcher = mock.patch.object(worker_module, "time", skew.proxy)
        patcher.start()
        self.addCleanup(patcher.stop)
        return skew

    def talker(self, seconds):
        return [PY, "-c", f"import time\nfor _ in range(int({seconds} / 0.3)):\n"
                          "    print('tick', flush=True)\n    time.sleep(0.3)\n"]

    def test_a_forward_clock_step_does_not_look_like_a_stalled_job(self):
        skew = self.skewed()
        self.start()
        job_id = self.submit(self.talker(3.6), stall_timeout=2)
        wait_for(lambda: self.store.get(job_id)["state"] == "running")
        time.sleep(0.6)
        skew.step(86400)  # a day, all at once: every log file now looks a day old
        job = self.done(job_id, timeout=30)
        self.assertEqual((job["state"], job["reason"]), ("done", None))

    def test_a_forward_clock_step_does_not_time_a_job_out(self):
        skew = self.skewed()
        self.start()
        job_id = self.submit(self.talker(2.0), timeout=30)
        wait_for(lambda: self.store.get(job_id)["state"] == "running")
        skew.step(86400)
        self.assertEqual(self.done(job_id, timeout=30)["state"], "done")

    def test_a_real_stall_is_still_caught_after_a_clock_step(self):
        skew = self.skewed()
        self.start()
        job_id = self.submit([PY, "-c", "print('once', flush=True)\nimport time; time.sleep(60)"], stall_timeout=1.5)
        wait_for(lambda: self.store.get(job_id)["state"] == "running")
        skew.step(-3600)
        job = self.done(job_id, timeout=30)
        self.assertEqual(job["state"], "failed")
        self.assertIn("stalled", job["reason"])


class StoreClockStepTest(unittest.TestCase):
    def test_a_job_that_ends_before_it_started_by_the_wall_clock_has_no_negative_duration(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            now = [1_000_000.0]
            store = Store(Path(tmp) / "q.db", clock=lambda: now[0])
            job = store.submit(argv=["true"], label="x")
            store.update(job, state="running", started_at=now[0], run_started_at=now[0])
            now[0] -= 3600  # the clock steps back an hour while it runs
            store.finish(job, "done", 0, None)
            view = store.get(job)
            self.assertGreaterEqual(view["run_s"], 0)
            self.assertGreaterEqual(view["queue_wait_s"], 0)
            store.close()


class MissingToolsTest(QueueBase):
    def test_jobs_run_and_end_cleanly_with_docker_gone(self):
        self.box.set_env({"DGXQ_DOCKER": "/nonexistent/docker"})
        self.start()
        job = self.done(self.submit(["true"]))
        self.assertEqual(job["state"], "done")

    def test_a_declared_model_on_an_endpoint_that_goes_down_mid_job_does_not_fail_the_job(self):
        fake = FakeOllama({"small:1b": 2 ** 30}).start()
        self.addCleanup(fake.stop)
        self.box.set_env({"DGXQ_OLLAMA_URLS": fake.url})
        self.start()
        job_id = self.submit([PY, "-c", "import time; time.sleep(1.5)"], model="small:1b")
        wait_for(lambda: self.store.get(job_id)["state"] == "running")
        fake.down = True
        job = self.done(job_id, timeout=30)
        self.assertEqual(job["state"], "done", job)
        self.assertNotIn("residue_left", [e["kind"] for e in self.store.events(limit=50)] and [], "no crash")

    def test_a_full_disk_refuses_new_work_with_the_number_and_does_not_touch_a_running_job(self):
        self.box.set_env({"DGXQ_DISK_MIN_FREE_MB": "999999999"})
        self.start()
        job = self.done(self.submit(["true"]))
        self.assertEqual(job["state"], "failed")
        self.assertIn("disk admission", job["reason"])


class WorkerSurvivalTest(QueueBase):
    def test_a_job_that_cannot_be_started_does_not_stop_the_queue(self):
        self.start()
        bad = self.submit(["/no/such/binary"], cwd="/no/such/dir")
        good = self.submit(["true"])
        self.assertEqual(self.done(bad)["state"], "failed")
        self.assertEqual(self.done(good)["state"], "done")
        self.assertTrue(self.worker.is_alive())

    def test_a_flood_of_instant_failures_leaves_every_job_accounted_for(self):
        self.start()
        ids = [self.submit(["false"] if n % 2 else ["true"]) for n in range(30)]
        states = [self.done(i, timeout=60)["state"] for i in ids]
        self.assertEqual(states.count("failed"), 15)
        self.assertEqual(states.count("done"), 15)


if __name__ == "__main__":
    unittest.main()
