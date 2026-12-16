"""0.22 queue lessons: VLLM ownership, reason-from-tail, swap soft, progress advise."""

from __future__ import annotations

import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dgxq import progress, staging, store as storemod
from dgxq.bench import (
    HARD_CONTAMINATION_KINDS,
    Recorder,
    containers_with_run_id,
    is_vllm_engine_name,
    owned_by_job,
)
from dgxq import preflight


class VllmOwnershipTests(unittest.TestCase):
    def test_enginecore_name_match(self):
        self.assertTrue(is_vllm_engine_name("VLLM::EngineCore"))
        self.assertTrue(is_vllm_engine_name("EngineCore"))
        self.assertTrue(is_vllm_engine_name("vllm"))
        self.assertFalse(is_vllm_engine_name("python"))
        self.assertFalse(is_vllm_engine_name(None))

    def test_container_run_id_miss_not_permanently_cached(self):
        from dgxq import bench as benchmod
        benchmod._container_run_ids.clear()
        calls = {"n": 0}

        def fake_inspect(ids):
            calls["n"] += 1
            if calls["n"] == 1:
                return [{"id": "abc123def456", "run_id": None}]
            return [{"id": "abc123def456", "run_id": "run-later"}]

        with mock.patch("dgxq.bench.stacks.container_of", return_value="abc123def456"), \
             mock.patch("dgxq.bench.docker.inspect", side_effect=fake_inspect):
            self.assertIsNone(benchmod.container_run_id_of(9001))
            self.assertEqual(benchmod.container_run_id_of(9001), "run-later")
        self.assertEqual(calls["n"], 2)

    def test_enginecore_owned_via_job_containers_when_cgroup_misses(self):
        # Host-visible EngineCore: no cgroup, no ancestor run_id — still owned when job
        # has a live docker container with matching DGXQ_RUN_ID.
        with mock.patch("dgxq.bench.runtimes.ppid_of", return_value=1), \
             mock.patch("dgxq.bench.pgrp_of", return_value=9001), \
             mock.patch("dgxq.bench.runtimes.run_id_of", return_value=None), \
             mock.patch("dgxq.bench.stacks.container_of", return_value=None), \
             mock.patch("dgxq.bench.container_run_id_of", return_value=None):
            self.assertTrue(owned_by_job(
                9001, job_pgid=5555, job_run_id="run-docker",
                own_container_ids={"deadbeefcafe"}, proc_name="VLLM::EngineCore"))
            self.assertFalse(owned_by_job(
                9001, job_pgid=5555, job_run_id="run-docker",
                own_container_ids=set(), proc_name="VLLM::EngineCore"))
            self.assertFalse(owned_by_job(
                9001, job_pgid=5555, job_run_id="run-docker",
                own_container_ids={"deadbeefcafe"}, proc_name="other"))

    def test_recorder_skips_enginecore_with_matching_container(self):
        from dgxq import sysinfo
        tel = {"power_w": 10.0, "util": 50.0, "temp_c": 40.0, "throttled": False}
        with tempfile.TemporaryDirectory() as tmp:
            rec = Recorder(Path(tmp) / "m.jsonl", interval=60)
            rec.phase = "run"
            rec.job_pgid = 5555
            rec.job_run_id = "run-docker"
            try:
                with mock.patch.object(sysinfo, "gpu_telemetry", return_value=tel), \
                     mock.patch.object(sysinfo, "mem_and_swap_mb", return_value=(100000.0, 0.0)), \
                     mock.patch.object(sysinfo, "compute_apps",
                                       return_value=[(9001, "VLLM::EngineCore", 1000.0)]), \
                     mock.patch("dgxq.bench.stacks.pids_in_projects", return_value=set()), \
                     mock.patch("dgxq.bench.is_ollama", return_value=False), \
                     mock.patch("dgxq.bench.runtimes.ppid_of", return_value=1), \
                     mock.patch("dgxq.bench.pgrp_of", return_value=9001), \
                     mock.patch("dgxq.bench.runtimes.run_id_of", return_value=None), \
                     mock.patch("dgxq.bench.stacks.container_of", return_value=None), \
                     mock.patch("dgxq.bench.container_run_id_of", return_value=None), \
                     mock.patch("dgxq.bench.containers_with_run_id",
                                return_value={"aabbccddeeff"}):
                    sample = rec.sample()
                self.assertEqual(sample["foreign_apps"], [])
                self.assertIsNone(rec.abort_reason)
            finally:
                rec.stop()


class ReasonFromTailTests(unittest.TestCase):
    def test_prefers_exception_over_resource_tracker(self):
        tail = (
            "Traceback (most recent call last):\n"
            "  File \"run.py\", line 1\n"
            "KeyboardInterrupt: terminated\n"
            "warnings.warn('resource_tracker: There appear to be %d '\n"
        )
        picked = storemod._reason_from_tail(tail)
        self.assertIsNotNone(picked)
        self.assertIn("KeyboardInterrupt", picked)
        self.assertNotIn("resource_tracker", picked)

    def test_skips_userwarning_noise(self):
        tail = "UserWarning: something\nFileNotFoundError: missing.manifest\n"
        self.assertIn("FileNotFoundError", storemod._reason_from_tail(tail))


class SwapSoftTests(unittest.TestCase):
    def test_swap_not_hard_abort_kind(self):
        self.assertNotIn("swap_growth", HARD_CONTAMINATION_KINDS)

    def test_swap_flags_without_abort(self):
        with tempfile.TemporaryDirectory() as tmp:
            rec = Recorder(Path(tmp) / "swap.jsonl")
            try:
                rec.phase = "baseline_unloaded"
                rec._check({"swap_mb": 3000.0, "mem_avail_mb": 100000.0,
                            "throttled": False, "foreign_apps": []})
                rec.phase = "run"
                # Far past load grace (phase set directly → no grace clock).
                rec._check({"swap_mb": 5500.0, "mem_avail_mb": 30000.0,
                            "throttled": False, "foreign_apps": []})
                self.assertEqual([c["kind"] for c in rec.contamination], ["swap_growth"])
                self.assertIsNone(rec.abort_reason)
            finally:
                rec.stop()

    def test_swap_load_grace_skips_flag(self):
        import time
        with tempfile.TemporaryDirectory() as tmp:
            rec = Recorder(Path(tmp) / "grace.jsonl")
            try:
                rec.phase = "baseline_unloaded"
                rec._check({"swap_mb": 3000.0, "mem_avail_mb": 100000.0,
                            "throttled": False, "foreign_apps": []})
                rec.phase = "run"
                rec._run_phase_started = time.monotonic()
                with mock.patch.dict("os.environ", {"DGXQ_BENCH_SWAP_LOAD_GRACE_S": "600"}):
                    rec._check({"swap_mb": 5500.0, "mem_avail_mb": 2000.0,
                                "throttled": False, "foreign_apps": []})
                self.assertEqual(rec.contamination, [])
            finally:
                rec.stop()


class ProgressAdviseTests(unittest.TestCase):
    def test_expect_count_without_progress_writer(self):
        notes = preflight.advise({
            "kind": "bench",
            "argv": ["python3", "eval/run.py", "--expect-ish"],
            "expect_count": 347,
            "require_inputs": ["/data/manifest.json"],
        })
        self.assertTrue(any("DGXQ_PROGRESS" in n for n in notes), notes)

    def test_expect_count_with_progress_writer_skips_note(self):
        notes = preflight.advise({
            "kind": "bench",
            "argv": ["python3", "-c", "open(os.environ['DGXQ_PROGRESS'],'w')"],
            "expect_count": 10,
            "require_inputs": ["/data/m.json"],
        })
        self.assertFalse(any("DGXQ_PROGRESS" in n and "does not look" in n for n in notes), notes)

    def test_from_result_artifacts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "result.json").write_text(json.dumps({"count": 40, "total": 100}), encoding="utf-8")
            report = progress.from_result_artifacts(root, now=1000.0)
            self.assertIsNotNone(report)
            self.assertEqual(report.get("done"), 40.0)
            self.assertEqual(report.get("total"), 100.0)


class StagingTarTests(unittest.TestCase):
    def test_refuse_empty_file(self):
        with self.assertRaises(staging.StageError) as ctx:
            staging.validate_files([{"name": "empty.txt", "data": ""}])
        self.assertIn("empty", str(ctx.exception).lower())

    def test_refuse_empty_tar_named(self):
        import base64
        with self.assertRaises(staging.StageError):
            staging.validate_files([{
                "name": "payload.tar",
                "data": base64.b64encode(b"\x00" * 64).decode("ascii"),
            }])


class LocalImportResolveTests(unittest.TestCase):
    def test_missing_dotted_local_submodule(self):
        self.assertFalse(preflight._local_dotted_resolves(
            "pkg.missing_mod", [Path("/nonexistent/nowhere")]))


if __name__ == "__main__":
    unittest.main()
