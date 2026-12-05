"""Thermal guard: modes (gate/pause/monitor/off), separate GPU/ACPI thresholds, sustain debounce,
light-lane exemption, ineffective-pause auto-release, stack ownership, status/doctor/metrics visibility,
paused time flushing, adopted jobs, and pre-launch start gating."""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import subprocess
import time
import unittest
from pathlib import Path
from unittest import mock

from dgxq import doctor, ergonomics, stacks
from dgxq.cli import inspect as cli_inspect
from dgxq.thermal import ThermalGuard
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
        kw.setdefault("mode", "pause")
        kw.setdefault("sustain_s", 0.0)
        guard = ThermalGuard(self.store, Path(self.box.home) / "telemetry.jsonl", high=90, low=75, interval=0,
                             read=lambda: next(values), clock=clock, **kw)
        return guard, clock

    def make_split(self, readings, clock=None, **kw):
        values = iter(readings)
        clock = clock or Clock(100.0)
        with mock.patch.dict(os.environ, {}, clear=False):
            for key in ("DGXQ_THERMAL_HIGH_C", "DGXQ_THERMAL_LOW_C",
                        "DGXQ_GPU_THERMAL_HIGH_C", "DGXQ_GPU_THERMAL_LOW_C",
                        "DGXQ_CPU_THERMAL_HIGH_C", "DGXQ_CPU_THERMAL_LOW_C",
                        "DGXQ_THERMAL_MODE", "DGXQ_THERMAL_SUSTAIN_S",
                        "DGXQ_THERMAL_INEFFECTIVE_S", "DGXQ_THERMAL_COOL_DROP_C"):
                os.environ.pop(key, None)
            guard = ThermalGuard(self.store, Path(self.box.home) / "telemetry.jsonl",
                                 interval=0, read=lambda: next(values), clock=clock, **kw)
        return guard, clock

    def job(self, kind="gpu"):
        return self.store.submit(argv=["sleep", "1"], label="hot", kind=kind)

    def events(self, kind):
        return [e for e in self.store.events(limit=500) if e["kind"] == kind]

    def test_default_mode_is_gate_and_never_sigstops_running_jobs(self):
        job_id = self.job()
        guard, _ = self.make_split([{"gpu_c": 90.0, "acpi_c": 60.0}, {"gpu_c": 90.0, "acpi_c": 60.0}], sustain_s=0.0)
        self.assertEqual(guard.mode, "gate")
        with mock.patch("dgxq.thermal._signal_group") as sig:
            guard.tick(job_id, 4242, kind="gpu")
            self.assertFalse(guard.is_paused(job_id))
            sig.assert_not_called()
            self.assertTrue(guard.start_blocked())
        snap = guard.snapshot()
        self.assertEqual(snap["mode"], "gate")
        self.assertTrue(snap["start_gate_closed"])
        self.assertEqual(snap["hot_sources"], ["gpu"])

    def test_invalid_mode_raises_loudly(self):
        with self.assertRaises(ValueError):
            ThermalGuard(self.store, Path(self.box.home) / "t.jsonl", mode="bogus")

    def test_monitor_mode_alerts_without_blocking_or_pausing(self):
        job_id = self.job()
        guard, _ = self.make_split(
            [{"gpu_c": 90.0, "acpi_c": 50.0}, {"gpu_c": 90.0, "acpi_c": 50.0}, {"gpu_c": 65.0, "acpi_c": 50.0}],
            mode="monitor", sustain_s=0.0,
        )
        with mock.patch("dgxq.thermal._signal_group") as sig:
            guard.tick(job_id, 4242, kind="gpu")
            self.assertFalse(guard.is_paused(job_id))
            self.assertFalse(guard.start_blocked())
            guard.tick(job_id, 4242, kind="gpu")
            sig.assert_not_called()
        self.assertEqual(len(self.events("thermal_hot")), 1)
        self.assertEqual(len(self.events("thermal_cool")), 1)

    def test_off_mode_records_telemetry_without_alerts_or_gating(self):
        job_id = self.job()
        guard, _ = self.make_split([{"gpu_c": 95.0, "acpi_c": 102.0}, {"gpu_c": 95.0, "acpi_c": 102.0}],
                                   mode="off", sustain_s=0.0)
        with mock.patch("dgxq.thermal._signal_group") as sig:
            guard.tick(job_id, 4242, kind="gpu")
            self.assertFalse(guard.start_blocked())
            sig.assert_not_called()
        self.assertEqual(guard.last_gpu_c, 95.0)
        self.assertEqual(guard.last_acpi_c, 102.0)
        self.assertEqual(self.events("thermal_hot"), [])
        self.assertEqual(self.events("thermal_start_hold"), [])

    def test_separate_gpu_and_acpi_thresholds_prevent_false_gpu_attribution(self):
        # acpi=95 C, gpu=53 C must NOT trip (defaults: GPU 85/72 C, ACPI 98/82 C).
        guard, _ = self.make_split([
            {"gpu_c": 53.0, "acpi_c": 95.0},
            {"gpu_c": 86.0, "acpi_c": 55.0},
            {"gpu_c": 72.0, "acpi_c": 55.0},
            {"gpu_c": 54.0, "acpi_c": 99.0},
            {"gpu_c": 54.0, "acpi_c": 82.0},
        ], mode="gate", sustain_s=0.0)
        self.assertFalse(guard.start_blocked())
        self.assertEqual(guard.hot_sources, set())

        # GPU 86 C trips gpu, names gpu and acpi context, clears at 72 C.
        self.assertTrue(guard.start_blocked())
        self.assertEqual(guard.hot_sources, {"gpu"})
        hot_msg = self.events("thermal_hot")[0]["message"]
        self.assertIn("gpu 86 C >= 85 C", hot_msg)
        self.assertIn("acpi 55 C", hot_msg)
        self.assertFalse(guard.start_blocked())

        # ACPI 99 C trips acpi, names acpi and gpu context, clears at 82 C.
        self.assertTrue(guard.start_blocked())
        self.assertEqual(guard.hot_sources, {"acpi"})
        hot_msg2 = self.events("thermal_hot")[0]["message"]
        self.assertIn("acpi 99 C >= 98 C", hot_msg2)
        self.assertIn("gpu 54 C", hot_msg2)
        self.assertFalse(guard.start_blocked())

    def test_sustain_debounce_ignores_brief_spikes_and_trips_after_window(self):
        clock = Clock(100.0)
        guard, _ = self.make_split([
            {"gpu_c": 53.0, "acpi_c": 99.0},  # t=100: spike starts
            {"gpu_c": 53.0, "acpi_c": 90.0},  # t=105: drops -> timer resets
            {"gpu_c": 53.0, "acpi_c": 99.0},  # t=110: sustained heat starts
            {"gpu_c": 53.0, "acpi_c": 99.0},  # t=120: 10 s < 15 s
            {"gpu_c": 53.0, "acpi_c": 99.0},  # t=125: 15 s >= 15 s -> trips!
        ], clock=clock, mode="gate", sustain_s=15.0)
        self.assertFalse(guard.start_blocked())
        clock.now = 105.0
        self.assertFalse(guard.start_blocked())
        clock.now = 110.0
        self.assertFalse(guard.start_blocked())
        clock.now = 120.0
        self.assertFalse(guard.start_blocked())
        clock.now = 125.0
        self.assertTrue(guard.start_blocked())
        self.assertEqual(guard.hot_sources, {"acpi"})

    def test_pause_mode_never_sigstops_light_jobs(self):
        light_id = self.job(kind="light")
        gpu_id = self.job(kind="gpu")
        guard, _ = self.make_split([{"gpu_c": 92.0, "acpi_c": 55.0}, {"gpu_c": 92.0, "acpi_c": 55.0}],
                                   mode="pause", sustain_s=0.0)
        with mock.patch("dgxq.thermal._signal_group") as sig:
            guard.tick(light_id, 1111, kind="light")
            self.assertFalse(guard.is_paused(light_id))
            sig.assert_not_called()
            guard.tick(gpu_id, 2222, kind="gpu")
            self.assertTrue(guard.is_paused(gpu_id))
            self.assertEqual(sig.call_count, 1)

    def test_ineffective_pause_auto_releases_and_exempts_until_cooled(self):
        clock = Clock(100.0)
        job_id = self.job(kind="gpu")
        guard, _ = self.make_split([
            {"gpu_c": 53.0, "acpi_c": 99.0},  # t=100: pauses job
            {"gpu_c": 53.0, "acpi_c": 98.5},  # t=130: 30s < 60s -> stays paused
            {"gpu_c": 53.0, "acpi_c": 98.5},  # t=165: 65s >= 60s, drop 0.5 < 3.0 -> auto-release!
            {"gpu_c": 53.0, "acpi_c": 99.0},  # t=170: still same hot episode -> stays exempt
            {"gpu_c": 53.0, "acpi_c": 80.0},  # t=180: cooled -> episode clears
            {"gpu_c": 53.0, "acpi_c": 99.0},  # t=190: new hot episode -> eligible again
        ], clock=clock, mode="pause", sustain_s=0.0, ineffective_s=60.0, cool_drop_c=3.0)
        with mock.patch("dgxq.thermal._signal_group") as sig:
            guard.tick(job_id, 4242, kind="gpu")
            self.assertTrue(guard.is_paused(job_id))
            clock.now = 130.0
            guard.tick(job_id, 4242, kind="gpu")
            self.assertTrue(guard.is_paused(job_id))
            clock.now = 165.0
            resumed = guard.tick(job_id, 4242, kind="gpu")
            self.assertEqual(resumed, 65.0)
            self.assertFalse(guard.is_paused(job_id))
            ineff = self.events("thermal_pause_ineffective")
            self.assertEqual(len(ineff), 1)
            self.assertEqual(ineff[0]["severity"], "alert")
            # Still hot in the same episode: does not re-pause.
            clock.now = 170.0
            guard.tick(job_id, 4242, kind="gpu")
            self.assertFalse(guard.is_paused(job_id))
            # Cools down, then a brand-new episode starts: pauses again.
            clock.now = 180.0
            guard.tick(job_id, 4242, kind="gpu")
            clock.now = 190.0
            guard.tick(job_id, 4242, kind="gpu")
            self.assertTrue(guard.is_paused(job_id))
            self.assertEqual(sig.call_count, 3)  # STOP, CONT, STOP

    def test_effective_pause_that_cools_stays_paused_past_ineffective_window(self):
        clock = Clock(100.0)
        job_id = self.job(kind="gpu")
        guard, _ = self.make_split([
            {"gpu_c": 90.0, "acpi_c": 55.0},  # t=100: pauses at gpu=90 C
            {"gpu_c": 85.0, "acpi_c": 55.0},  # t=165: dropped 5 C >= 3 C -> pause is working, keep paused
        ], clock=clock, mode="pause", sustain_s=0.0, ineffective_s=60.0, cool_drop_c=3.0)
        with mock.patch("dgxq.thermal._signal_group"):
            guard.tick(job_id, 4242, kind="gpu")
            clock.now = 165.0
            guard.tick(job_id, 4242, kind="gpu")
        self.assertTrue(guard.is_paused(job_id))
        self.assertEqual(self.events("thermal_pause_ineffective"), [])

    def test_the_first_pause_is_a_warning_and_a_long_one_escalates_once(self):
        self.box.set_env({"DGXQ_THERMAL_FLUSH_S": "1000"})
        job_id = self.job()
        guard, clock = self.make([95, 95, 95, 95], ineffective_s=0.0)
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
        guard, clock = self.make([95, 95, 95], ineffective_s=0.0)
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
        guard, _ = self.make([95, 80, 74], mode="gate")
        self.assertTrue(guard.start_blocked())   # 95 C: closed
        self.assertTrue(guard.start_blocked())   # 80 C: between the marks, still closed (no flapping)
        self.assertFalse(guard.start_blocked())  # 74 C: below low, open
        self.assertEqual([e["severity"] for e in self.events("thermal_start_hold")], ["warn"])
        self.assertEqual(len(self.events("thermal_start_resume")), 1)

    def test_no_sensor_never_blocks_a_start(self):
        guard, _ = self.make([None])
        self.assertFalse(guard.start_blocked())


class ThermalVisibilityTest(QueueBase):
    def test_status_cli_shows_thermal_banner_and_paused_badge(self):
        payload = {
            "daemon": {"version": "0.6.0", "host": "spark-a75c", "started_at": time.time() - 120},
            "control": "open",
            "boot_quarantine": None,
            "quarantined": False,
            "reservations": [],
            "thermal": {
                "mode": "pause",
                "gpu_c": 53.0,
                "acpi_c": 99.0,
                "temp_c": 99.0,
                "hot_sources": ["acpi"],
                "start_gate_closed": True,
                "paused_jobs": [7],
            },
            "running_all": [{
                "id": 7, "label": "eval", "owner": "u", "kind": "gpu",
                "priority": 5, "run_s": 42, "timeout_remaining_s": 300,
            }],
            "running": None,
            "queued": [],
            "recent": [],
        }
        buf = io.StringIO()
        args = argparse.Namespace(json=False, brief=False, all=False)
        with mock.patch.object(cli_inspect, "api", return_value=payload), \
                contextlib.redirect_stdout(buf):
            rc = cli_inspect.cmd_status(args)
        self.assertEqual(rc, 0)
        out = buf.getvalue()
        self.assertIn("THERMAL", out)
        self.assertIn("gpu=53 C", out)
        self.assertIn("acpi=99 C", out)
        self.assertIn("mode=pause", out)
        self.assertIn("new GPU/bench starts held", out)
        self.assertIn("[THERMALLY PAUSED]", out)

    def test_doctor_reports_split_sensors_mode_and_off_advisory(self):
        # Clear harness legacy overrides so real defaults (GPU 85/72, ACPI 98/82, mode=gate) apply.
        with mock.patch.dict(os.environ, {}, clear=False):
            for key in ("DGXQ_THERMAL_HIGH_C", "DGXQ_THERMAL_LOW_C", "DGXQ_THERMAL_MODE"):
                os.environ.pop(key, None)
            self.worker.thermal = ThermalGuard(
                self.store, Path(self.box.home) / "telemetry.jsonl", interval=0,
                read=lambda: {"gpu_c": 53.0, "acpi_c": 95.0}, sustain_s=0.0,
            )
            checks = {c["name"]: c for c in doctor.report(self.store, self.box.home, self.worker)["checks"]}
            th = checks["thermal"]
            self.assertTrue(th["ok"], th)
            self.assertIn("gpu=53 C (high 85)", th["detail"])
            self.assertIn("acpi=95 C (high 98)", th["detail"])
            self.assertIn("mode=gate", th["detail"])

            # Now push GPU over 85 -> doctor fails.
            self.worker.thermal.read = lambda: {"gpu_c": 86.0, "acpi_c": 55.0}
            checks_hot = {c["name"]: c for c in doctor.report(self.store, self.box.home, self.worker)["checks"]}
            self.assertFalse(checks_hot["thermal"]["ok"])

            # Mode=off is reported as an explicit advisory note.
            self.worker.thermal.mode = "off"
            checks_off = {c["name"]: c for c in doctor.report(self.store, self.box.home, self.worker)["checks"]}
            self.assertTrue(checks_off["thermal"]["ok"])
            self.assertTrue(checks_off["thermal"].get("advisory"))
            self.assertIn("mode=off", checks_off["thermal"]["detail"])

    def test_prometheus_metrics_export_separate_gpu_and_acpi_temperatures(self):
        self.worker.thermal.last_temp = 95.0
        self.worker.thermal.last_gpu_c = 53.0
        self.worker.thermal.last_acpi_c = 95.0
        text = ergonomics.prometheus(self.store, self.worker)
        self.assertIn("dgxq_temperature_celsius 95.0", text)
        self.assertIn("dgxq_gpu_temperature_celsius 53.0", text)
        self.assertIn("dgxq_acpi_temperature_celsius 95.0", text)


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

    def test_light_job_runs_to_completion_without_pause_even_in_pause_mode(self):
        self.worker.thermal.mode = "pause"
        self.worker.thermal.sustain_s = 0.0
        self.hot(95)
        self.start()
        job_id = self.submit(["sh", "-c", "sleep 0.3; echo ok"], kind="light", label="light-hot")
        done = self.done(job_id, timeout=15)
        self.assertEqual(done["state"], "done")
        self.assertEqual(done["paused_s"], 0.0)
        self.assertEqual([e for e in self.store.events() if e["kind"] == "thermal_pause"], [])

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

    def test_the_job_resolver_names_only_containers_of_its_own_dgxq_started_stack(self):
        self.box.add_container("mine-web-1", project="mine", running=True)
        self.box.add_container("mine-db-1", project="mine", running=False)
        self.box.add_container("shared-ollama-1", project="shared", running=True)
        job_id = self.store.submit(argv=["true"], label="stack", stack={"file": "c.yaml", "project": "mine"})
        shared_id = self.store.submit(argv=["true"], label="shared", stack={"file": "c.yaml", "project": "shared"})
        plain = self.store.submit(argv=["true"], label="plain")

        # Without stack ownership state (pre-existing stack), nothing is paused.
        self.assertEqual(self.worker._job_containers(job_id), [])

        # Explicitly pre-existing stack (started_by_dgxq=False) is never paused.
        stacks._write_state(self.box.home, "shared", {"started_by_dgxq": False, "file": "c.yaml"})
        self.assertFalse(stacks.is_owned_by_dgxq(self.box.home, "shared"))
        self.assertEqual(self.worker._job_containers(shared_id), [])

        # Stack started by dgxq (started_by_dgxq=True): running containers are returned, stopped ones are not.
        stacks._write_state(self.box.home, "mine", {"started_by_dgxq": True, "file": "c.yaml"})
        self.assertTrue(stacks.is_owned_by_dgxq(self.box.home, "mine"))
        ids = self.worker._job_containers(job_id)
        self.assertEqual(len(ids), 1)  # the running one; the stopped db is not paused
        self.assertTrue(ids[0].startswith("id-mine-web-1"), ids)
        self.assertEqual(self.worker._job_containers(plain), [])
        with mock.patch.dict("os.environ", {"DGXQ_THERMAL_PAUSE_CONTAINERS": "0"}):
            self.assertEqual(self.worker._job_containers(job_id), [])


if __name__ == "__main__":
    unittest.main()
