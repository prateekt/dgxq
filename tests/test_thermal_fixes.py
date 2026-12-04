"""Thermal fixes: a pause is a warning until it lasts, paused time is flushed while it happens, adopted jobs keep their
timeout and pause, a hot box does not start GPU or bench work, and a job's own containers pause with it."""

from __future__ import annotations

import subprocess
import time
import unittest
from pathlib import Path
from unittest import mock

from dgxq.thermal import ThermalGuard
from dgxq.worker import Worker
from support.base import QueueBase, wait_for


class Clock:
    def __init__(self, now=100.0):
        self.now = now

    def __call__(self):
        return self.now


class GuardUnitTest(QueueBase):
    def make(self, temps, clock=None, **kw):
        values = iter(temps)
        clock = clock or Clock(100.0)
        guard = ThermalGuard(self.store, Path(self.box.home) / "telemetry.jsonl", high=90, low=75, interval=0,
                             read=lambda: next(values), clock=clock, **kw)
        return guard, clock

    def job(self):
        return self.store.submit(argv=["sleep", "1"], label="hot")

    def events(self, kind):
        return [e for e in self.store.events(limit=500) if e["kind"] == kind]

    def test_the_first_pause_is_a_warning_and_a_long_one_escalates_once(self):
        self.box.set_env({"DGXQ_THERMAL_FLUSH_S": "1000"})
        job_id = self.job()
        guard, clock = self.make([95, 95, 95, 95])
        guard.alert_s = 180.0
        with mock.patch("dgxq.thermal._signal_group"):
            guard.tick(job_id, 4242)
            clock.now += 10
            guard.tick(job_id, 4242)
            pauses = self.events("thermal_pause")
            self.assertEqual([e["severity"] for e in pauses], ["warn"])
            self.assertEqual(self.events("thermal_pause_sustained"), [])
            clock.now += 200
            guard.tick(job_id, 4242)
            clock.now += 5
            guard.tick(job_id, 4242)
        sustained = self.events("thermal_pause_sustained")
        self.assertEqual([e["severity"] for e in sustained], ["alert"])  # once, not on every tick
        self.assertEqual(len(self.events("thermal_pause")), 1)

    def test_a_paused_job_flushes_its_time_so_far_to_the_store(self):
        self.box.set_env({"DGXQ_THERMAL_FLUSH_S": "30"})
        job_id = self.job()
        guard, clock = self.make([95, 95, 95])
        with mock.patch("dgxq.thermal._signal_group"):
            guard.tick(job_id, 4242)           # paused at t=100
            clock.now += 40
            guard.tick(job_id, 4242)           # still hot: flush the 40 s so far
        self.assertAlmostEqual(self.store.get(job_id)["paused_s"], 40.0, delta=0.01)

    def test_an_adopted_job_keeps_the_pause_it_already_had(self):
        job_id = self.job()
        guard, clock = self.make([60])
        guard.seed(job_id, 120.0)
        with mock.patch("dgxq.thermal._signal_group"):
            guard.note_adopted_stopped(job_id, 4242)
            clock.now += 10
            resumed = guard.tick(job_id, 4242)  # cooled, so it resumes after 10 s more
        self.assertEqual(resumed, 10.0)
        self.assertEqual(guard.pop_total(job_id), 130.0)
        self.assertEqual(self.store.get(job_id)["paused_s"], 130.0)

    def test_job_containers_pause_with_the_job_and_unpause_on_resume(self):
        job_id = self.job()
        guard, clock = self.make([95, 60], containers=lambda jid: ["c1", "c2"] if jid == job_id else [])
        with mock.patch("dgxq.thermal._signal_group"), \
                mock.patch("dgxq.thermal.docker.pause", return_value=True) as pause, \
                mock.patch("dgxq.thermal.docker.unpause", return_value=True) as unpause:
            guard.tick(job_id, 4242)
            clock.now += 3
            guard.tick(job_id, 4242)
        pause.assert_called_once_with(["c1", "c2"])
        unpause.assert_called_once_with(["c1", "c2"])

    def test_a_container_that_will_not_pause_is_reported_and_the_host_still_pauses(self):
        job_id = self.job()
        guard, _ = self.make([95], containers=lambda jid: ["c1"])
        with mock.patch("dgxq.thermal._signal_group") as signal_group, \
                mock.patch("dgxq.thermal.docker.pause", return_value=False):
            guard.tick(job_id, 4242)
        signal_group.assert_called_once()
        self.assertTrue(guard.is_paused(job_id))
        self.assertEqual(len(self.events("thermal_container_pause_failed")), 1)

    def test_the_start_gate_closes_at_high_and_reopens_only_below_low(self):
        guard, _ = self.make([95, 80, 74])
        self.assertTrue(guard.start_blocked())   # 95 C: closed
        self.assertTrue(guard.start_blocked())   # 80 C: between the marks, still closed (no flapping)
        self.assertFalse(guard.start_blocked())  # 74 C: below low, open
        self.assertEqual([e["severity"] for e in self.events("thermal_start_hold")], ["warn"])
        self.assertEqual(len(self.events("thermal_start_resume")), 1)

    def test_no_sensor_never_blocks_a_start(self):
        guard, _ = self.make([None])
        self.assertFalse(guard.start_blocked())


class ThermalWorkerTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.worker.thermal.interval = 0.05
        self.box.smi_state["temp_c"] = 60
        self.box.save_smi()

    def hot(self, celsius):
        self.box.thermal(celsius)
        self.box.smi_state["temp_c"] = celsius
        self.box.save_smi()

    def test_a_gpu_job_waits_for_the_box_to_cool_before_it_starts(self):
        self.hot(95)
        self.start()
        job_id = self.submit(["true"], kind="gpu", label="cold-start")
        time.sleep(0.8)
        self.assertEqual(self.store.get(job_id)["state"], "queued")
        self.hot(60)
        self.assertEqual(self.done(job_id)["state"], "done")

    def test_an_adopted_job_is_timed_from_when_it_started_not_from_adoption(self):
        job_id = self.store.submit(argv=["sleep", "30"], label="adopt", timeout=2.0)
        proc = subprocess.Popen(["sleep", "30"], start_new_session=True)
        self.addCleanup(lambda: proc.poll() is None and proc.kill())
        job = self.store.get(job_id)
        t0 = time.monotonic()
        code, state, reason = self.worker.wait_for(job, proc, {}, elapsed_s=1.9)
        self.assertLess(time.monotonic() - t0, 5.0)
        self.assertEqual(state, "failed")
        self.assertIn("timeout", reason)

    def test_the_pre_launch_gate_is_read_only_when_a_gpu_or_bench_job_waits(self):
        with mock.patch.object(self.worker.thermal, "start_blocked", return_value=False) as gate:
            self.worker.schedule()  # nothing queued: no thermal read at all
            gate.assert_not_called()
        job_id = self.store.submit(argv=["true"], label="g", kind="gpu")
        with mock.patch.object(self.worker.thermal, "start_blocked", return_value=True) as gate:
            self.assertEqual(self.worker.schedule(), [])  # gate closed: the job is held, not started
            gate.assert_called_once()
        self.assertEqual(self.store.get(job_id)["state"], "queued")

    def test_the_job_resolver_names_only_containers_of_its_own_stack(self):
        self.box.add_container("mine-web-1", project="mine", running=True)
        self.box.add_container("mine-db-1", project="mine", running=False)
        job_id = self.store.submit(argv=["true"], label="stack", stack={"file": "c.yaml", "project": "mine"})
        plain = self.store.submit(argv=["true"], label="plain")
        ids = self.worker._job_containers(job_id)
        self.assertEqual(len(ids), 1)  # the running one; the stopped db is not paused
        self.assertTrue(ids[0].startswith("id-mine-web-1"), ids)
        self.assertEqual(self.worker._job_containers(plain), [])
        with mock.patch.dict("os.environ", {"DGXQ_THERMAL_PAUSE_CONTAINERS": "0"}):
            self.assertEqual(self.worker._job_containers(job_id), [])


if __name__ == "__main__":
    unittest.main()
