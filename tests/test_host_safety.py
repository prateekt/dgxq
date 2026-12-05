"""Host safety: thermal guard, unclean-boot quarantine, resumable requeue, stack refusal, and memory refusal text.

Each mechanism is tested as a unit with a fake clock or fake sensor, and then live against a real job where the
behaviour depends on a real process being stopped and continued.
"""

import contextlib
import io
import json
import os
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dgxq import bench, cli, doctor, durable, guardrails
from dgxq.bootguard import WINDOW_S, BootGuard
from dgxq.reaper import Janitor
from dgxq.server import Context, Handler, validate_submission
from dgxq.store import Store
from dgxq.thermal import ThermalGuard
from support.base import QueueBase, wait_for
from support.fake_ollama import FakeOllama


class Clock:
    def __init__(self, now=1000.0):
        self.now = now

    def __call__(self):
        return self.now


class DurableTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="dgxq-dur-")
        self.path = Path(self.dir) / "sub" / "log.jsonl"

    def test_append_then_read_round_trip(self):
        durable.append_jsonl(self.path, {"a": 1})
        durable.append_jsonl(self.path, {"b": [2, 3]})
        self.assertEqual(durable.read_jsonl(self.path), [{"a": 1}, {"b": [2, 3]}])

    def test_a_torn_last_line_is_skipped_not_fatal(self):
        durable.append_jsonl(self.path, {"ok": True})
        with open(self.path, "a") as handle:
            handle.write('{"half": ')  # what a kill -9 in mid-write leaves behind
        self.assertEqual(durable.read_jsonl(self.path), [{"ok": True}])

    def test_every_append_is_fsynced(self):
        with mock.patch("dgxq.durable.os.fsync") as fsync:
            durable.append_jsonl(self.path, {"x": 1})
            durable.append_jsonl(self.path, {"x": 2})
        self.assertEqual(fsync.call_count, 2)

    def test_missing_file_reads_as_empty(self):
        self.assertEqual(durable.read_jsonl(self.path), [])


class ThermalUnitTest(QueueBase):
    def make(self, temps, **kw):
        values = iter(temps)
        clock = Clock(100.0)
        kw.setdefault("mode", "pause")
        kw.setdefault("sustain_s", 0.0)
        guard = ThermalGuard(self.store, Path(self.box.home) / "telemetry.jsonl", high=90, low=75,
                             interval=0, read=lambda: next(values), clock=clock, **kw)
        return guard, clock

    def job(self):
        return self.store.submit(argv=["sleep", "1"], label="therm")

    def test_pauses_at_high_and_holds_until_low(self):
        job_id = self.job()
        guard, clock = self.make([95, 85, 80, 74])
        self.assertEqual(guard.tick(job_id, 999999), 0.0)
        self.assertTrue(guard.is_paused(job_id))
        clock.now += 1
        self.assertEqual(guard.tick(job_id, 999999), 0.0)  # 85: between marks, still paused (hysteresis)
        self.assertTrue(guard.is_paused(job_id))
        clock.now += 1
        self.assertEqual(guard.tick(job_id, 999999), 0.0)  # 80: still paused
        clock.now += 3
        self.assertAlmostEqual(guard.tick(job_id, 999999), 5.0)  # 74: resumes; paused 5 s in total
        self.assertFalse(guard.is_paused(job_id))
        self.assertEqual(self.store.get(job_id)["paused_s"], 5.0)
        self.assertEqual(self.store.get(job_id)["metrics"]["thermal"]["paused_s"], 5.0)

    def test_every_reading_is_written_and_fsynced_to_telemetry(self):
        job_id = self.job()
        guard, _ = self.make([95, 60])
        guard.tick(job_id, 999999)
        guard.tick(job_id, 999999)
        rows = durable.read_jsonl(guard.telemetry)
        self.assertEqual([r["temp_c"] for r in rows], [95, 60])
        self.assertEqual(rows[0]["paused"], [])
        self.assertEqual(rows[1]["paused"], [job_id])

    def test_a_missing_sensor_never_pauses_and_warns_once(self):
        job_id = self.job()
        guard, clock = self.make([None, None])
        guard.tick(job_id, 999999)
        clock.now += 1
        guard.tick(job_id, 999999)
        self.assertFalse(guard.is_paused(job_id))
        kinds = [e["kind"] for e in self.store.events()]
        self.assertEqual(kinds.count("thermal_sensor_missing"), 1)

    def test_rate_limit_skips_reads_inside_the_interval(self):
        job_id = self.job()
        reads = []
        guard = ThermalGuard(self.store, Path(self.box.home) / "t.jsonl", high=90, low=75, interval=5,
                             read=lambda: reads.append(1) or 50, clock=Clock(0.0))
        guard.tick(job_id, 999999)
        guard.tick(job_id, 999999)
        self.assertEqual(len(reads), 1)

    def test_low_mark_must_be_below_high(self):
        with self.assertRaises(ValueError):
            ThermalGuard(self.store, Path(self.box.home) / "t.jsonl", high=70, low=80, read=lambda: 1)

    def test_release_resumes_without_waiting_for_cool_down(self):
        job_id = self.job()
        guard, clock = self.make([95])
        guard.tick(job_id, 999999)
        clock.now += 2
        self.assertAlmostEqual(guard.release(job_id), 2.0)
        self.assertFalse(guard.is_paused(job_id))
        self.assertEqual(guard.release(job_id), 0.0)


class ThermalLiveTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.worker.thermal.mode = "pause"
        self.worker.thermal.sustain_s = 0.0
        self.worker.thermal.interval = 0.1
        self.start()

    def hot(self, celsius):
        self.box.thermal(celsius)
        self.box.smi_state["temp_c"] = celsius
        self.box.save_smi()

    def state_of(self, pid):
        out = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True).stdout
        return out.strip()

    def test_a_hot_job_is_stopped_then_finishes_after_cooling(self):
        job_id = self.submit(["sh", "-c", "echo start; sleep 2; echo end"], label="hot")
        job = wait_for(lambda: (j := self.store.get(job_id))["state"] == "running" and j["pid"] and j)
        self.hot(95)
        wait_for(lambda: self.worker.thermal.is_paused(job_id))
        time.sleep(1.0)
        self.assertIn("T", self.state_of(job["pid"]))  # stopped
        self.assertEqual(self.store.get(job_id)["state"], "running")
        self.hot(60)
        done = self.done(job_id)
        self.assertEqual(done["state"], "done")
        self.assertGreaterEqual(done["paused_s"], 0.8)
        self.assertIn("end", (self.worker.log_path(job_id)).read_text())
        kinds = [e["kind"] for e in self.store.events()]
        self.assertIn("thermal_pause", kinds)
        self.assertIn("thermal_resume", kinds)

    def test_cancel_while_paused_ends_the_job_instead_of_hanging(self):
        job_id = self.submit(["sh", "-c", "sleep 30"], label="hot2")
        job = wait_for(lambda: (j := self.store.get(job_id))["state"] == "running" and j["pid"] and j)
        self.hot(95)
        wait_for(lambda: self.worker.thermal.is_paused(job_id))
        self.store.request_cancel(job_id)
        self.worker.wake.set()
        done = self.done(job_id, timeout=30)
        self.assertEqual(done["state"], "cancelled")
        self.assertFalse(self.worker.thermal.is_paused(job_id))
        self.assertIsNone(self.state_of(job["pid"]) or None)

    def test_timeout_does_not_count_time_spent_paused(self):
        job_id = self.submit(["sh", "-c", "sleep 1.5; echo end"], label="timed", timeout=2.0)
        wait_for(lambda: (j := self.store.get(job_id))["state"] == "running" and j["pid"] and j)
        self.hot(95)
        wait_for(lambda: self.worker.thermal.is_paused(job_id))
        time.sleep(2.5)  # longer than the timeout, but all of it paused
        self.hot(60)
        done = self.done(job_id)
        self.assertEqual(done["state"], "done", done.get("reason"))


class BootGuardTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.clock = Clock(1_000_000.0)
        self.boot = "boot-a"
        self.guard = BootGuard(self.store, boot_id=lambda: self.boot, clock=self.clock)

    def reboot(self, boot_id):
        self.boot = boot_id
        return self.guard.start()

    def test_first_start_records_the_boot_without_a_reset(self):
        report = self.guard.start()
        self.assertFalse(report["host_reset"])
        self.assertEqual(self.store.kv_get("boot_id"), "boot-a")

    def test_daemon_restart_on_the_same_boot_is_not_a_reset(self):
        self.guard.start()
        self.clock.now += 60
        report = self.guard.start()
        self.assertFalse(report["host_reset"])
        self.assertFalse(report["unclean"])

    def test_clean_stop_then_new_boot_is_a_reset_but_not_unclean(self):
        self.guard.start()
        self.guard.mark_clean_stop()
        report = self.reboot("boot-b")
        self.assertTrue(report["host_reset"])
        self.assertFalse(report["unclean"])
        self.assertIsNone(report["quarantine"])

    def test_one_unclean_reset_is_recorded_but_does_not_quarantine(self):
        self.guard.start()
        report = self.reboot("boot-b")
        self.assertTrue(report["unclean"])
        self.assertIsNone(report["quarantine"])
        self.assertIn("unclean_boot", [e["kind"] for e in self.store.events()])

    def test_two_unclean_resets_in_a_day_quarantine_until_acknowledged(self):
        self.guard.start()
        self.reboot("boot-b")
        report = self.reboot("boot-c")
        self.assertIsNotNone(report["quarantine"])
        self.assertEqual(report["quarantine"]["resets_24h"], 2)
        self.assertTrue(self.guard.ack())
        self.assertIsNone(self.guard.quarantine())
        self.assertFalse(self.guard.ack())  # nothing left to clear

    def test_resets_older_than_a_day_do_not_count(self):
        self.guard.start()
        self.reboot("boot-b")
        self.clock.now += WINDOW_S + 10
        report = self.reboot("boot-c")
        self.assertIsNone(report["quarantine"])

    def test_crash_loop_refuses_gpu_and_bench_but_light_still_runs(self):
        self.guard.start()
        self.reboot("boot-b")
        self.reboot("boot-c")
        gpu = self.submit(["true"], label="gpu-wait")
        light = self.submit(["true"], label="light-go", kind="light")
        self.start()
        self.done(light)
        time.sleep(0.3)
        self.assertEqual(self.store.get(gpu)["state"], "queued")
        self.worker.boot.ack()
        self.worker.wake.set()
        self.assertEqual(self.done(gpu)["state"], "done")


class RequeueTest(QueueBase):
    def stale_job(self, **fields):
        job_id = self.store.submit(argv=["sleep", "5"], label="rq", **fields)
        self.store.claim(job_id)  # running, with no pid: the daemon that owned it is gone
        return job_id

    def test_a_resumable_job_is_requeued_at_the_front_after_a_daemon_restart(self):
        job_id = self.stale_job(resumable=True, max_attempts=3)
        self.worker.reconcile()
        job = self.store.get(job_id)
        self.assertEqual(job["state"], "queued")
        self.assertEqual(job["front"], 1)
        self.assertEqual(job["attempts"], 1)
        self.assertIn("daemon restarted", job["reason"])
        self.assertIn("job_requeued", [e["kind"] for e in self.store.events()])

    def test_after_max_attempts_the_job_is_lost(self):
        job_id = self.stale_job(resumable=True, max_attempts=2)
        self.worker.reconcile()  # attempt 1 -> requeued
        self.store.claim(job_id)
        self.worker.reconcile()  # attempt 2 of 2 -> lost
        self.assertEqual(self.store.get(job_id)["state"], "lost")

    def test_a_host_reset_is_named_as_the_cause(self):
        job_id = self.stale_job(resumable=True, max_attempts=2)
        self.worker.boot_report = {"host_reset": True}
        self.worker.reconcile()
        self.assertIn("host reset", self.store.get(job_id)["reason"])

    def test_a_non_resumable_job_is_lost_as_before(self):
        job_id = self.stale_job()
        self.worker.reconcile()
        self.assertEqual(self.store.get(job_id)["state"], "lost")

    def test_bench_is_never_requeued(self):
        job_id = self.stale_job(resumable=True, max_attempts=3, kind="bench")
        job = self.store.get(job_id)
        self.assertFalse(self.worker._can_requeue(job))
        self.worker.reconcile()
        self.assertEqual(self.store.get(job_id)["state"], "lost")

    def test_requeue_only_moves_running_jobs(self):
        job_id = self.store.submit(argv=["true"], label="q")
        self.assertFalse(self.store.requeue(job_id, "x"))


class ValidationTest(unittest.TestCase):
    def test_resumable_defaults_to_three_attempts_and_plain_jobs_to_one(self):
        clean = validate_submission({"argv": ["true"], "resumable": True})
        self.assertEqual((clean["resumable"], clean["max_attempts"]), (True, 3))
        plain = validate_submission({"argv": ["true"]})
        self.assertEqual((plain["resumable"], plain["max_attempts"]), (False, 1))

    def test_bad_resume_settings_are_refused(self):
        bad = [
            {"argv": ["true"], "resumable": "yes"},
            {"argv": ["true"], "resumable": True, "max_attempts": 0},
            {"argv": ["true"], "resumable": True, "max_attempts": 11},
            {"argv": ["true"], "max_attempts": 2},
            {"argv": ["true"], "resumable": True, "kind": "bench"},
        ]
        for body in bad:
            with self.subTest(body=body), self.assertRaises(ValueError):
                validate_submission(body)


class StackRefusalTest(QueueBase):
    def test_a_second_compose_stack_makes_the_box_not_quiet(self):
        self.box.add_container("privacy-api-1", image="akube/api:dev", project="plato-privacy")
        offenders = bench.other_stacks()
        self.assertEqual(len(offenders), 1)
        self.assertIn("plato-privacy", offenders[0])
        self.assertTrue(any("other stack" in o for o in bench.quiet_check(max_load=1000)))

    def test_the_stack_under_test_is_allowed_by_name(self):
        self.box.add_container("privacy-api-1", image="akube/api:dev", project="plato-privacy")
        self.box.set_env({"DGXQ_BENCH_ALLOW_PROJECTS": "plato-privacy"})
        self.assertEqual(bench.other_stacks(), [])

    def test_an_ollama_container_is_the_model_host_not_a_stack(self):
        self.box.add_container("ollama", image="ollama/ollama:latest", project="ollama-host")
        self.assertEqual(bench.other_stacks(), [])

    def test_stopped_containers_do_not_count(self):
        self.box.add_container("old-api", image="akube/api:dev", project="old", running=False)
        self.assertEqual(bench.other_stacks(), [])


class MemoryRefusalTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.fake = FakeOllama().start()
        self.addCleanup(self.fake.stop)
        self.box.set_env({"DGXQ_OLLAMA_URLS": self.fake.url})

    def test_refusal_names_what_is_resident_on_every_endpoint(self):
        # An idle model would be unloaded first (clean slate); a pinned one stays and is named in the refusal.
        self.fake.resident["qwen3.5:122b"] = 80 * 2**30
        from dgxq import reaper
        reaper.pin(self.store, self.fake.url, "qwen3.5:122b")
        self.box.meminfo(available_mb=1000)
        job_id = self.store.submit(argv=["true"], label="m", mem_floor_mb=8000)
        ok, reason = self.worker.admit(self.store.get(job_id))
        self.assertFalse(ok)
        self.assertIn("memory admission: 1000 MB available, floor 8000 MB", reason)
        self.assertIn("qwen3.5:122b", reason)
        self.assertIn(self.fake.url, reason)


class ReadinessTest(QueueBase):
    def test_doctor_reports_boot_thermal_and_recommendations(self):
        report = doctor.report(self.store, self.box.home, worker=self.worker)
        names = {c["name"] for c in report["checks"]}
        self.assertIn("boot", names)
        self.assertIn("thermal", names)
        self.assertEqual(report["recommendations"], guardrails.recommendations())

    def test_hot_box_fails_the_thermal_check(self):
        self.box.thermal(95)
        self.box.smi_state["temp_c"] = 95
        self.box.save_smi()
        report = doctor.report(self.store, self.box.home, worker=self.worker)
        thermal = [c for c in report["checks"] if c["name"] == "thermal"][0]
        self.assertFalse(thermal["ok"])

    def test_recommendations_are_advice_with_text_and_command(self):
        items = guardrails.recommendations()
        self.assertGreaterEqual(len(items), 3)
        for item in items:
            self.assertTrue(item["id"] and item["text"] and item["command"])


class HttpAndCliTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.token = "host-safety-token"
        self.start()
        ctx = Context(self.store, self.worker, self.token, ["127.0.0.1"], janitor=None,
                      home=self.box.home)
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.ctx = ctx
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        self.addCleanup(server.server_close)
        self.base = f"http://127.0.0.1:{server.server_address[1]}"
        self.box.set_env({"DGXQ_URL": self.base, "DGXQ_TOKEN": self.token})

    def run_cli(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                code = cli.main(list(argv))
            except SystemExit as exc:
                code = exc.code
        return code, out.getvalue(), err.getvalue()

    def test_submit_flags_reach_the_store(self):
        code, out, _ = self.run_cli("submit", "--resumable", "--max-attempts", "2", "-l", "rs", "--",
                                    "sleep", "0.01")
        self.assertEqual(code, 0)
        job = self.store.get(int(out.strip()))
        self.assertTrue(job["resumable"])
        self.assertEqual(job["max_attempts"], 2)

    def test_max_attempts_without_resumable_is_refused_by_the_cli(self):
        code, _, err = self.run_cli("submit", "--max-attempts", "2", "--", "true")
        self.assertEqual(code, 2)
        self.assertIn("only applies with --resumable", err)

    def test_resumable_bench_is_refused_by_the_cli(self):
        code, _, err = self.run_cli("submit", "--bench", "--resumable", "--", "true")
        self.assertEqual(code, 2)
        self.assertIn("never resumes", err)

    def test_ack_boot_clears_quarantine_over_http(self):
        self.store.kv_set("boot_quarantine", json.dumps({"since": 1, "resets_24h": 2}))
        code, out, _ = self.run_cli("ack-boot")
        self.assertEqual(code, 0)
        self.assertIn("quarantine cleared", out)
        self.assertIsNone(self.worker.boot.quarantine())
        code, out, _ = self.run_cli("ack-boot")
        self.assertIn("no quarantine was active", out)


if __name__ == "__main__":
    unittest.main()
