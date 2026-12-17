"""Strict bench protocol: preflight, baselines, contamination, validity and the verdict.

Every scenario runs the real worker against the fake nvidia-smi, fake docker and fake Ollama in the sandbox.
"""

import hashlib
import json
import os
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from dgxq import bench as benchmod
from dgxq import sysinfo
from dgxq.server import validate_submission
from support.base import QueueBase, wait_for
from support.fake_ollama import FakeOllama

PY = sys.executable


class BenchBase(QueueBase):
    def setUp(self):
        super().setUp()
        self.fake = FakeOllama().start()
        self.addCleanup(self.fake.stop)
        self.box.set_env({
            "DGXQ_OLLAMA_URLS": self.fake.url,
            "DGXQ_BASELINE_S": "0.3",
            "DGXQ_BENCH_SAMPLE_S": "0.1",
            "DGXQ_BENCH_WAIT_S": "1.0",
        })
        self.box.smi_state.update({"power_w": 30.0, "util": 80, "apps": [], "throttle": "0x0"})
        self.box.save_smi()

    def bench(self, argv, **kw):
        kw.setdefault("label", "bench")
        kw.setdefault("kind", "bench")
        return self.submit(argv, **kw)

    def set_apps(self, apps):
        self.box.smi_state["apps"] = apps
        self.box.save_smi()

    def read_jsonl(self, job):
        path = Path(job["metrics"]["bench"]["metrics_file"])
        return [json.loads(line) for line in path.read_text().splitlines()]


class BenchTest(BenchBase):
    def test_clean_bench_is_valid_and_records_every_phase(self):
        self.start()
        job = self.done(self.bench(["sleep", "0.8"], model="small:1b"))
        self.assertEqual(job["state"], "done")
        self.assertEqual(job["isolation"], "strict")
        bench = job["metrics"]["bench"]
        self.assertTrue(bench["valid"], bench["invalid_reasons"])
        phases = bench["phases"]
        for name in ("baseline_unloaded", "baseline_resident", "run", "postflight"):
            self.assertIn(name, phases)
            self.assertGreaterEqual(phases[name]["samples"], 1, name)
        self.assertEqual(job["metrics"]["power"]["avg_busy_power_w"], 30.0)
        self.assertEqual(bench["run"]["avg_power_w"], 30.0)
        # run time excludes preflight and baselines, which both come before the process starts
        span = job["ended_at"] - job["started_at"]
        self.assertLess(job["run_s"], span - 0.3)
        self.assertGreater(job["run_s"], 0.7)
        self.assertEqual(self.fake.resident, {})  # the declared model was unloaded at the end, as before

    def test_model_is_warmed_for_the_resident_baseline_then_unloaded_after(self):
        self.start()
        job = self.done(self.bench(["sleep", "0.5"], model="small:1b"))
        self.assertEqual(job["state"], "done")
        self.assertIn("baseline_resident", job["metrics"]["bench"]["phases"])
        self.assertEqual(self.fake.resident, {})
        self.assertEqual(job["metrics"]["reaper"]["unloaded"][0]["model"], "small:1b")

    def test_other_models_are_unloaded_before_the_bench(self):
        self.fake.resident["other:1b"] = 2**30
        self.start()
        job = self.done(self.bench(["sleep", "0.3"]))
        self.assertEqual(job["metrics"]["bench"]["unloaded_for_bench"], [{"url": self.fake.url, "model": "other:1b"}])
        self.assertTrue(job["metrics"]["bench"]["valid"])
        self.assertEqual(self.fake.resident, {})

    def test_unreachable_ollama_fails_the_bench_instead_of_guessing(self):
        self.box.set_env({"DGXQ_OLLAMA_URLS": "http://127.0.0.1:1"})
        self.start()
        job = self.done(self.bench(["sleep", "0.3"]))
        self.assertEqual(job["state"], "failed")
        self.assertIn("unreachable", job["reason"])
        self.assertIsNone(job["pid"])  # the job never started

    def test_foreign_gpu_process_blocks_the_bench_and_names_the_offender(self):
        # With --bench-wait given, the bench waits for the box before it gives up (no dgxq job would free it, so
        # without the flag it now fails at once; see BenchFailFastTest in test_v07_features).
        self.set_apps([[4242, "python", 3000]])
        self.start()
        job = self.done(self.bench(["sleep", "0.3"], bench_wait=1.0))
        self.assertEqual(job["state"], "failed")
        self.assertIn("box not quiet", job["reason"])
        self.assertIn("foreign GPU process python (pid 4242)", job["reason"])
        self.assertIsNone(job["pid"])
        bench = job["metrics"]["bench"]
        self.assertFalse(bench["valid"])
        self.assertGreater(bench["quiet"]["waited_s"], 0.5)  # it waited for the box before giving up
        # A refused run was not "allowed by --allow-noisy"; saying so would mislead.
        self.assertFalse(any("allow-noisy" in r for r in bench["invalid_reasons"]), bench["invalid_reasons"])

    def test_a_bench_cannot_be_handed_over_so_a_stop_ends_it_as_lost_and_invalid(self):
        # Unlike a normal job, a bench's quiet-box precondition does not survive a restart.
        self.start()
        job_id = self.bench(["sleep", "30"])
        wait_for(lambda: self.store.get(job_id)["pid"])
        self.worker.stop()
        self.worker.join(timeout=30)
        job = self.store.get(job_id)
        self.assertEqual(job["state"], "lost", {k: job.get(k) for k in ("state", "reason")})
        self.assertIn("bench", job["reason"])
        self.assertFalse(job["metrics"]["bench"]["valid"])

    def test_ollama_gpu_process_is_not_an_intruder(self):
        self.set_apps([[77, "ollama_runner", 9000]])
        self.start()
        job = self.done(self.bench(["sleep", "0.3"]))
        self.assertEqual(job["state"], "done")
        self.assertTrue(job["metrics"]["bench"]["valid"])

    def test_allow_noisy_runs_but_marks_invalid(self):
        self.set_apps([[4242, "python", 3000]])
        self.start()
        job = self.done(self.bench(["sleep", "0.3"], allow_noisy=True))
        self.assertEqual(job["state"], "done")
        bench = job["metrics"]["bench"]
        self.assertFalse(bench["valid"])
        self.assertTrue(any("not quiet" in r for r in bench["invalid_reasons"]))
        self.assertTrue(any("allowed by --allow-noisy" in r for r in bench["invalid_reasons"]))

    def test_intruder_during_run_aborts_doomed_bench(self):
        # 0.21: hard contamination aborts mid-run so multi-hour benches do not keep burning.
        self.box.set_env({"DGXQ_BENCH_SAMPLE_S": "0.2"})
        self.start()
        job_id = self.bench(["sleep", "2"])
        # `running` starts at claim, before preflight. The job's process exists only once the measured run begins,
        # which is when an intruder counts as contamination rather than as a box that was never quiet.
        wait_for(lambda: self.store.get(job_id)["pid"])
        self.set_apps([[9999, "stray-trainer", 4000]])
        job = self.done(job_id)
        self.assertEqual(job["state"], "failed", {k: job.get(k) for k in ("state", "reason", "exit_code", "metrics")})
        self.assertIn("contamination abort", job.get("reason") or "")
        bench = job["metrics"]["bench"]
        self.assertFalse(bench["valid"])
        kinds = [c["kind"] for c in bench["contamination"]]
        self.assertIn("foreign_gpu_process", kinds)
        self.assertTrue(any("stray-trainer" in r for r in bench["invalid_reasons"]))

    def test_throttling_marks_contaminated(self):
        self.box.smi_state["throttle"] = "0x0000000000000020"  # SwThermalSlowdown
        self.box.save_smi()
        self.start()
        job = self.done(self.bench(["sleep", "0.4"]))
        bench = job["metrics"]["bench"]
        self.assertFalse(bench["valid"])
        self.assertIn("gpu_throttled", [c["kind"] for c in bench["contamination"]])

    def test_sw_power_cap_does_not_invalidate_bench(self):
        self.box.smi_state["throttle"] = "0x0000000000000004"  # SwPowerCap
        self.box.save_smi()
        self.start()
        job = self.done(self.bench(["sleep", "0.4"]))
        bench = job["metrics"]["bench"]
        self.assertTrue(bench["valid"], bench["invalid_reasons"])
        self.assertNotIn("gpu_throttled", [c["kind"] for c in bench["contamination"]])

    def test_stack_gpu_process_not_flagged_foreign_during_baseline_unloaded(self):
        self.set_apps([[8888, "python", 500]])
        with mock.patch("dgxq.bench.stacks.pids_in_projects",
                        side_effect=lambda pids, projects: set(pids) if "plato-privacy" in projects else set()):
            self.start()
            job_id = self.store.submit(
                argv=["sleep", "0.4"], label="bench", kind="bench", timed=True,
                stack={"file": "/tmp/fake.yaml", "project": "plato-privacy"},
            )
            with mock.patch("dgxq.worker.stacks.acquire",
                            return_value={"project": "plato-privacy", "file": "/tmp/fake.yaml",
                                          "started_now": False, "owned": False, "partial": False, "up_s": 0.0}):
                job = self.done(job_id)
        bench = job["metrics"]["bench"]
        self.assertTrue(bench["valid"], bench["invalid_reasons"])
        self.assertFalse(bench["phases"]["baseline_unloaded"]["foreign_any"])

    def test_swap_growth_requires_pressure_or_hard_limit_and_skips_postflight(self):
        from dgxq.bench import Recorder
        rec = Recorder(Path(self.box.root) / "swap_test.jsonl")
        try:
            rec.phase = "baseline_unloaded"
            rec._check({"swap_mb": 3000.0, "mem_avail_mb": 100000.0, "throttled": False, "foreign_apps": []})
            # Mild cold-page reclaim with 20 GB free RAM should not contaminate.
            rec.phase = "run"
            rec._check({"swap_mb": 3600.0, "mem_avail_mb": 20000.0, "throttled": False, "foreign_apps": []})
            self.assertEqual(rec.contamination, [])
            # Postflight inherits end-of-run swap watermark and must not flag swap_growth.
            rec.phase = "postflight"
            rec._check({"swap_mb": 6000.0, "mem_avail_mb": 2000.0, "throttled": False, "foreign_apps": []})
            self.assertEqual(rec.contamination, [])
            # Swap growth under low available RAM (< 8 GB) flags swap_growth.
            rec.phase = "run"
            rec._check({"swap_mb": 3600.0, "mem_avail_mb": 4000.0, "throttled": False, "foreign_apps": []})
            self.assertEqual([c["kind"] for c in rec.contamination], ["swap_growth"])
        finally:
            rec.stop()

        rec2 = Recorder(Path(self.box.root) / "swap_hard_test.jsonl")
        try:
            rec2.phase = "baseline_unloaded"
            rec2._check({"swap_mb": 3000.0, "mem_avail_mb": 100000.0, "throttled": False, "foreign_apps": []})
            # Swap growth above hard limit (> 2048 MB) flags even when mem_avail recovered,
            # but 0.22 does not mid-run-abort on swap alone (122B load on GB10).
            rec2.phase = "run"
            rec2._check({"swap_mb": 5500.0, "mem_avail_mb": 30000.0, "throttled": False, "foreign_apps": []})
            self.assertEqual([c["kind"] for c in rec2.contamination], ["swap_growth"])
            self.assertIsNone(rec2.abort_reason)
        finally:
            rec2.stop()

    def test_expect_count_matches_result_file(self):
        code = ("import json,os; json.dump({'count': 5}, open(os.path.join(os.environ['DGXQ_JOB_DIR'],"
                "'result.json'),'w'))")
        self.start()
        good = self.done(self.bench([PY, "-c", code], expect_count=5))
        self.assertTrue(good["metrics"]["bench"]["valid"], good["metrics"]["bench"]["invalid_reasons"])
        bad = self.done(self.bench([PY, "-c", code], expect_count=6))
        self.assertFalse(bad["metrics"]["bench"]["valid"])
        self.assertIn("expected count 6, job reported 5", bad["metrics"]["bench"]["invalid_reasons"])

    def test_expect_count_without_result_file_is_invalid(self):
        self.start()
        job = self.done(self.bench(["sleep", "0.2"], expect_count=3))
        self.assertFalse(job["metrics"]["bench"]["valid"])
        self.assertIn("expected count 3, job reported None", job["metrics"]["bench"]["invalid_reasons"])

    def test_missing_required_input_refuses_before_anything_runs(self):
        self.start()
        job = self.done(self.bench(["sleep", "0.2"], require_inputs=["/no/such/dataset.json"]))
        self.assertEqual(job["state"], "failed")
        self.assertIn("input validation", job["reason"])
        self.assertIsNone(job["pid"])

    def test_required_input_sha_must_match(self):
        data = Path(self.box.root) / "dataset.json"
        data.write_text('{"rows": 3}')
        digest = hashlib.sha256(data.read_bytes()).hexdigest()
        self.start()
        wrong = self.done(self.bench(["sleep", "0.2"], require_inputs=[f"{data}:{'0' * 64}"]))
        self.assertIn("sha256", wrong["reason"])
        right = self.done(self.bench(["sleep", "0.2"], require_inputs=[f"{data}:{digest}"]))
        self.assertEqual(right["state"], "done")
        self.assertTrue(right["metrics"]["bench"]["valid"])
        self.assertTrue(right["metrics"]["bench"]["inputs"][0]["ok"])

    def test_cancel_while_waiting_for_quiet_box_stops_cleanly(self):
        self.set_apps([[4242, "python", 3000]])
        self.start()
        job_id = self.bench(["sleep", "30"], bench_wait=30)
        wait_for(lambda: self.store.get(job_id)["state"] == "running")
        time.sleep(0.4)
        self.assertEqual(self.store.request_cancel(job_id), "cancelling")
        started = time.monotonic()
        job = self.done(job_id, timeout=15)
        self.assertLess(time.monotonic() - started, 10)
        self.assertEqual(job["state"], "cancelled")
        self.assertIsNone(job["pid"])

    def test_every_sample_is_a_fsynced_json_line_tagged_with_its_phase(self):
        self.start()
        job = self.done(self.bench(["sleep", "0.5"], model="small:1b"))
        lines = self.read_jsonl(job)
        self.assertTrue(lines)
        phases = {line["phase"] for line in lines}
        self.assertTrue({"preflight", "baseline_unloaded", "baseline_resident", "run"} <= phases, phases)
        for line in lines:
            self.assertIn("ts", line)
            self.assertIn("power_w", line)
            self.assertIn("swap_mb", line)

    def test_timed_non_bench_job_is_shared_and_not_validated(self):
        self.start()
        job = self.done(self.submit(["sleep", "0.3"], timed=True))
        self.assertEqual(job["isolation"], "shared")
        self.assertNotIn("bench", job["metrics"])


class BenchUnitTest(unittest.TestCase):
    def test_check_inputs_parses_path_and_digest(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "f.txt"
            path.write_text("abc")
            digest = hashlib.sha256(b"abc").hexdigest()
            ok, reason, details = benchmod.check_inputs([f"{path}:{digest}"])
            self.assertTrue(ok, reason)
            ok, reason, _ = benchmod.check_inputs([str(path)])
            self.assertTrue(ok)
            self.assertEqual(details[0]["path"], str(path))

    def test_quiet_check_flags_high_cpu_load(self):
        with mock.patch.object(sysinfo, "load_per_cpu", return_value=2.0), \
                mock.patch.object(sysinfo, "compute_apps", return_value=[]):
            offenders = benchmod.quiet_check()
        self.assertTrue(any("CPU load" in o for o in offenders))

    def test_quiet_check_unreadable_gpu_is_not_quiet(self):
        with mock.patch.object(sysinfo, "load_per_cpu", return_value=0.1), \
                mock.patch.object(sysinfo, "compute_apps", return_value=None):
            offenders = benchmod.quiet_check()
        self.assertTrue(any("unreadable" in o for o in offenders))

    def _rows(self, *specs):
        return [{"name": n, "image": img, "project": p, "running": True} for n, img, p in specs]

    def test_other_stack_is_one_offender_per_compose_project(self):
        rows = self._rows(*[(f"plato-privacy-svc{i}-1", "svc", "plato-privacy") for i in range(15)],
                          ("lone", "redis", None))
        with mock.patch.object(benchmod.docker, "running_ids", return_value=["x"]), \
                mock.patch.object(benchmod.docker, "inspect", return_value=rows):
            found = benchmod.other_stacks()
        self.assertEqual(found, ["other stack running: compose project plato-privacy (15 containers)",
                                 "other stack running: container lone (no compose project)"])

    def test_single_container_project_is_singular_and_ollama_is_not_a_stack(self):
        rows = self._rows(("a-1", "svc", "solo"), ("ollama", "ollama/ollama", None))
        with mock.patch.object(benchmod.docker, "running_ids", return_value=["x"]), \
                mock.patch.object(benchmod.docker, "inspect", return_value=rows):
            self.assertEqual(benchmod.other_stacks(),
                             ["other stack running: compose project solo (1 container)"])

    def test_allowed_project_is_not_an_offender(self):
        rows = self._rows(("a-1", "svc", "plato-privacy"), ("b-1", "svc", "other"))
        with mock.patch.dict(os.environ, {"DGXQ_BENCH_ALLOW_PROJECTS": "plato-privacy"}), \
                mock.patch.object(benchmod.docker, "running_ids", return_value=["x"]), \
                mock.patch.object(benchmod.docker, "inspect", return_value=rows):
            self.assertEqual(benchmod.other_stacks(),
                             ["other stack running: compose project other (1 container)"])

    def test_validation_rules_for_bench_options(self):
        with self.assertRaises(ValueError):
            validate_submission({"argv": ["true"], "allow_noisy": True})
        with self.assertRaises(ValueError):
            validate_submission({"argv": ["true"], "expect_count": -1})
        with self.assertRaises(ValueError):
            validate_submission({"argv": ["true"], "require_inputs": "x"})
        with self.assertRaises(ValueError):
            validate_submission({"argv": ["true"], "kind": "gpu", "bench_wait": 5})
        clean = validate_submission({"argv": ["true"], "kind": "bench", "allow_noisy": True, "bench_wait": 0})
        self.assertTrue(clean["allow_noisy"])
        self.assertEqual(clean["bench_wait"], 0)


class OwnedByJobTest(unittest.TestCase):
    """VLLM workers leave the job pgrp; ancestor walk still attributes them (#1164)."""

    def test_child_with_parent_run_id_is_owned(self):
        # child 9001 (own pgrp) → parent 1000 (job pgrp + DGXQ_RUN_ID)
        parents = {9001: 1000, 1000: 1}
        pgrps = {9001: 9001, 1000: 5555}
        run_ids = {1000: "run-abc"}

        def fake_ppid(pid):
            return parents.get(pid)

        def fake_pgrp(pid):
            return pgrps.get(pid)

        def fake_run_id(pid):
            return run_ids.get(pid)

        with mock.patch("dgxq.bench.runtimes.ppid_of", side_effect=fake_ppid), \
             mock.patch("dgxq.bench.pgrp_of", side_effect=fake_pgrp), \
             mock.patch("dgxq.bench.runtimes.run_id_of", side_effect=fake_run_id), \
             mock.patch("dgxq.bench.container_run_id_of", return_value=None):
            self.assertTrue(benchmod.owned_by_job(9001, job_pgid=5555, job_run_id="run-abc"))
            self.assertTrue(benchmod.owned_by_job(9001, job_pgid=None, job_run_id="run-abc"))
            self.assertFalse(benchmod.owned_by_job(9001, job_pgid=9999, job_run_id="other"))
            self.assertFalse(benchmod.owned_by_job(4242, job_pgid=5555, job_run_id="run-abc"))

    def test_docker_container_run_id_owns_enginecore(self):
        # EngineCore cleared its environ; parent chain is containerd, not the job.
        # Container Config.Env still has DGXQ_RUN_ID from `docker run -e`.
        with mock.patch("dgxq.bench.runtimes.ppid_of", return_value=1), \
             mock.patch("dgxq.bench.pgrp_of", return_value=9001), \
             mock.patch("dgxq.bench.runtimes.run_id_of", return_value=None), \
             mock.patch("dgxq.bench.container_run_id_of", return_value="run-docker"):
            self.assertTrue(benchmod.owned_by_job(9001, job_pgid=5555, job_run_id="run-docker"))
            self.assertFalse(benchmod.owned_by_job(9001, job_pgid=5555, job_run_id="other"))

    def test_recorder_skips_owned_worker_as_foreign(self):
        import tempfile
        parents = {9001: 1000, 1000: 1}
        pgrps = {9001: 9001, 1000: 5555}
        run_ids = {1000: "run-abc"}
        tel = {"power_w": 10.0, "util": 50.0, "temp_c": 40.0, "throttled": False}
        with tempfile.TemporaryDirectory() as tmp:
            rec = benchmod.Recorder(Path(tmp) / "m.jsonl", interval=60)
            rec.phase = "run"
            rec.job_pgid = 5555
            rec.job_run_id = "run-abc"
            try:
                with mock.patch.object(sysinfo, "gpu_telemetry", return_value=tel), \
                     mock.patch.object(sysinfo, "mem_and_swap_mb", return_value=(100000.0, 0.0)), \
                     mock.patch.object(sysinfo, "compute_apps", return_value=[(9001, "VLLM::EngineCore", 1000.0)]), \
                     mock.patch("dgxq.bench.stacks.pids_in_projects", return_value=set()), \
                     mock.patch("dgxq.bench.is_ollama", return_value=False), \
                     mock.patch("dgxq.bench.runtimes.ppid_of", side_effect=lambda p: parents.get(p)), \
                     mock.patch("dgxq.bench.pgrp_of", side_effect=lambda p: pgrps.get(p)), \
                     mock.patch("dgxq.bench.runtimes.run_id_of", side_effect=lambda p: run_ids.get(p)):
                    sample = rec.sample()
                self.assertEqual(sample["foreign_apps"], [])
                # Unrelated GPU pid stays foreign (confirmed on 2nd consecutive sample per 0.23 grace).
                with mock.patch.object(sysinfo, "gpu_telemetry", return_value=tel), \
                     mock.patch.object(sysinfo, "mem_and_swap_mb", return_value=(100000.0, 0.0)), \
                     mock.patch.object(sysinfo, "compute_apps", return_value=[(4242, "other", 100.0)]), \
                     mock.patch("dgxq.bench.stacks.pids_in_projects", return_value=set()), \
                     mock.patch("dgxq.bench.is_ollama", return_value=False), \
                     mock.patch("dgxq.bench.runtimes.ppid_of", return_value=1), \
                     mock.patch("dgxq.bench.pgrp_of", return_value=4242), \
                     mock.patch("dgxq.bench.runtimes.run_id_of", return_value=None):
                    self.assertEqual(rec.sample()["foreign_apps"], [])
                    sample2 = rec.sample()
                self.assertEqual([a["pid"] for a in sample2["foreign_apps"]], [4242])
            finally:
                rec.stop()


if __name__ == "__main__":
    unittest.main()
