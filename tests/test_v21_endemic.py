"""0.21 endemic fail-fast: SW thermal, count-match validity, artifact pin, label normalize."""

from __future__ import annotations

import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dgxq import breaker, disk
from dgxq.bench import Recorder, SW_THERMAL_MAX_PCT, _add, _new_acc


class SwThermalTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v21-sw-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_default_max_pct_is_five(self):
        self.assertEqual(SW_THERMAL_MAX_PCT, 5.0)

    def test_one_percent_sw_does_not_abort(self):
        rec = Recorder(self.tmp / "one.jsonl")
        try:
            rec.phase = "run"
            sample = {"swap_mb": 0.0, "mem_avail_mb": 100000.0, "throttled": True,
                      "throttle_mask": "0x20", "foreign_apps": [], "power_w": 50.0,
                      "util": 80.0, "temp_c": 70.0}
            cool = {**sample, "throttled": False, "throttle_mask": "0x0"}
            with mock.patch.dict("os.environ", {"DGXQ_BENCH_SW_THERMAL_MAX_PCT": "5"}):
                # ~1% SW: 1 hot + 99 cool
                _add(rec.acc.setdefault("run", _new_acc()), sample)
                rec._check(sample)
                for _ in range(99):
                    _add(rec.acc["run"], cool)
                    rec._check(cool)
                self.assertEqual(rec.contamination, [])
                self.assertIsNone(rec.abort_reason)
        finally:
            rec.stop()


class LabelNormalizeTests(unittest.TestCase):
    def test_strips_v2_r2_retry(self):
        self.assertEqual(breaker.normalize_label("mvp-fresh-v2"), "mvp-fresh")
        self.assertEqual(breaker.normalize_label("wc2200-347-v2-acc-r2"), "wc2200-347-v2-acc")
        self.assertEqual(breaker.normalize_label("foo-retry3"), "foo")
        self.assertTrue(breaker._labels_match("a-v2", "a-v3"))
        # Bare trailing digits are labels, not rename dodges (quota tests use q0/q1).
        self.assertEqual(breaker.normalize_label("q0"), "q0")
        self.assertFalse(breaker._labels_match("q0", "q1"))


class ArtifactPinTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v21-pin-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_pin_refusal_without_force(self):
        job = {
            "id": 1, "state": "failed", "label": "bench",
            "metrics": {"disk": {"pinned_until": 9e18, "pin_reason": "bench"}},
        }
        err = disk.pin_refusal(job, force=False)
        self.assertIsNotNone(err)
        self.assertIn("pinned", err)
        self.assertIsNone(disk.pin_refusal(job, force=True, i_pulled=True))

    def test_promote_result_json(self):
        cwd = self.tmp / "work"
        cwd.mkdir()
        (cwd / "result.json").write_text(json.dumps({"count": 3}), encoding="utf-8")
        job_dir = self.tmp / "job"
        job_dir.mkdir()
        job = {"cwd": str(cwd), "metrics": {}}
        promoted = disk.promote_bench_artifacts(job, job_dir)
        self.assertIn("result.json", promoted)
        self.assertTrue((job_dir / "result.json").is_file())


class CountMatchValidityTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v21-valid-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_exit1_count_match_stays_valid(self):
        from dgxq.bench import BenchRun
        from dgxq.store import Store

        job_dir = self.tmp / "j"
        job_dir.mkdir()
        (job_dir / "result.json").write_text(json.dumps({"count": 8}), encoding="utf-8")
        # Minimal store stub
        store = mock.Mock()
        job = {"expect_count": 8, "allow_noisy": False, "kind": "bench", "model": None,
               "stack": None, "require_inputs": [], "ollama_url": None}
        run = BenchRun(store, job, job_dir, lambda: False)
        # Seed one run sample so "no run samples" does not invalidate.
        run.recorder.phase = "run"
        sample = {"swap_mb": 0.0, "mem_avail_mb": 100000.0, "throttled": False,
                  "power_w": 40.0, "util": 50.0, "temp_c": 50.0, "foreign_apps": []}
        _add(run.recorder.acc.setdefault("run", _new_acc()), sample)
        report = run.finish("failed", 1)
        self.assertTrue(report["valid"], report.get("invalid_reasons"))
        self.assertEqual(report.get("observed_count"), 8)
        self.assertIn("job_exit", report)


if __name__ == "__main__":
    unittest.main()


class ContainerBlobContractTests(unittest.TestCase):
    def test_root_ollama_path_uses_blob_roots(self):
        from dgxq import stacks
        blob = "sha256-" + ("a" * 64)
        with mock.patch.object(stacks, "_blob_exists", return_value=True):
            self.assertTrue(stacks._container_or_host_file_ok(f"/root/.ollama/models/blobs/{blob}"))
        with mock.patch.object(stacks, "_blob_exists", return_value=False):
            self.assertFalse(stacks._container_or_host_file_ok(f"/root/.ollama/models/blobs/{blob}"))
        self.assertIsNone(stacks._container_or_host_file_ok("/root/.ollama/other"))
