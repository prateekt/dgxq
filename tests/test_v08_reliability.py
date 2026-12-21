"""Regression tests for the dgxq 0.8.0 Reliability and Efficiency release."""

from __future__ import annotations

import inspect
import json
import os
import shutil
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dgxq import (
    CAPABILITIES,
    __version__,
    bench,
    doctor,
    housekeeping,
    orphans,
    preflight,
    reaper,
    runtimes,
    staging,
    stacks,
    store as store_mod,
)
from dgxq.bench import Recorder
from dgxq.server import (
    NON_RETRYABLE_FIELDS,
    RETRYABLE_FIELDS,
    _is_secret_env,
    validate_submission,
)
from support.base import QueueBase
from test_ergonomics import HttpQueue


class RetryFieldsCompletenessTest(unittest.TestCase):
    def test_every_validate_submission_field_is_partitioned(self):
        clean = validate_submission({
            "argv": ["true"], "env": {"A": "1"}, "cwd": "/tmp", "timeout": 10, "priority": 1,
            "timed": True, "kind": "gpu", "crash_loop_guard": True, "check": True,
            "stall_timeout": 5, "lease_s": 30, "max_wait": 60, "keep_warm": 10,
            "after_ids": [1], "after_any_ids": [2], "idem_key": "k", "notify": True,
            "strict_after": True,
            "resumable": True, "max_attempts": 2, "retry_of": 9,
            "project": "p", "owner": "o", "label": "l", "model": None, "ollama_url": None,
            "allow_noisy": False, "bench_wait": None, "bench_cool_below_c": None,
            "expect_count": None, "require_inputs": [], "require_manifest": None,
            "bench_fail_fast": False, "collect": None, "requirements": None,
        })
        accounted = RETRYABLE_FIELDS | NON_RETRYABLE_FIELDS
        missing = set(clean) - accounted
        extra_overlap = RETRYABLE_FIELDS & NON_RETRYABLE_FIELDS
        self.assertFalse(missing, f"validate_submission fields not in RETRYABLE/NON_RETRYABLE: {sorted(missing)}")
        self.assertFalse(extra_overlap, f"fields in both sets: {sorted(extra_overlap)}")

    def test_secret_env_detection(self):
        self.assertTrue(_is_secret_env("SECRET_TOKEN_X", "1"))
        self.assertTrue(_is_secret_env("API_KEY", "abc"))
        self.assertTrue(_is_secret_env("OLLAMA_AUTH", "x"))
        self.assertFalse(_is_secret_env("OLLAMA_HOST", "127.0.0.1:11439"))
        self.assertFalse(_is_secret_env("NUM_CTX", "8192"))
        self.assertFalse(_is_secret_env("PYTHONPATH", "/tmp"))


class BenchThrottleAndCooldownTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v08-bench-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_sw_thermal_sustain_alone_does_not_flag(self):
        """0.21: SW 0x20 no longer hard-flags on a 3-sample streak; only pct threshold does."""
        from dgxq.bench import _add, _new_acc
        rec = Recorder(self.tmp / "sw.jsonl")
        try:
            rec.phase = "run"
            sample = {"swap_mb": 0.0, "mem_avail_mb": 100000.0, "throttled": True,
                      "throttle_mask": "0x20", "foreign_apps": [], "power_w": 50.0,
                      "util": 80.0, "temp_c": 70.0}
            with mock.patch.dict(os.environ, {"DGXQ_BENCH_SW_THERMAL_MAX_PCT": "50"}):
                for _ in range(5):
                    _add(rec.acc.setdefault("run", _new_acc()), sample)
                    rec._check(sample)
                self.assertEqual(rec.contamination, [])
                self.assertIsNone(rec.abort_reason)
        finally:
            rec.stop()

    def test_sw_thermal_pct_flags_hard(self):
        from dgxq.bench import _add, _new_acc
        rec = Recorder(self.tmp / "sw-pct.jsonl")
        try:
            rec.phase = "run"
            sample = {"swap_mb": 0.0, "mem_avail_mb": 100000.0, "throttled": True,
                      "throttle_mask": "0x20", "foreign_apps": [], "power_w": 50.0,
                      "util": 80.0, "temp_c": 70.0}
            with mock.patch.dict(os.environ, {"DGXQ_BENCH_SW_THERMAL_MAX_PCT": "5",
                                              "DGXQ_BENCH_SW_THERMAL_MIN_SAMPLES": "30"}):
                # Mid-run SW flag needs min_samples and pct >= threshold.
                for _ in range(40):
                    _add(rec.acc.setdefault("run", _new_acc()), sample)
                    rec._check(sample)
                self.assertIn("gpu_throttled", [c["kind"] for c in rec.contamination])
                self.assertIsNotNone(rec.abort_reason)
        finally:
            rec.stop()

    def test_hw_throttle_invalidates_immediately(self):
        # 0.24: HwPowerBrake (0x80) aborts immediately; transient 0x48/0x68 pulses use sustain/pct gate.
        rec = Recorder(self.tmp / "hw.jsonl")
        try:
            rec.phase = "run"
            sample = {"swap_mb": 0.0, "mem_avail_mb": 100000.0, "throttled": True,
                      "throttle_mask": "0x80", "foreign_apps": []}
            rec._check(sample)
            self.assertIn("gpu_throttled", [c["kind"] for c in rec.contamination])
            self.assertIsNotNone(rec.abort_reason)
        finally:
            rec.stop()

    def test_nodata_needs_three_consecutive_samples(self):
        # 0.19: [No data] (vanished or live) needs NODATA_FOREIGN_SAMPLES before foreign (#1509).
        from dgxq import sysinfo
        from dgxq.bench import NODATA_FOREIGN_SAMPLES
        rec = Recorder(self.tmp / "nodata.jsonl")
        try:
            rec.phase = "run"
            tel = {"power_w": 10.0, "util": 0.0, "temp_c": 40.0, "throttled": False, "throttle_mask": "0x0"}
            apps = [(4242, "[No data]", 1.0)]
            with mock.patch.object(sysinfo, "gpu_telemetry", return_value=tel), \
                 mock.patch.object(sysinfo, "mem_and_swap_mb", return_value=(100000.0, 0.0)), \
                 mock.patch.object(sysinfo, "compute_apps", return_value=apps), \
                 mock.patch("dgxq.bench.stacks.pids_in_projects", return_value=set()), \
                 mock.patch("dgxq.bench.runtimes.run_id_of", return_value=None), \
                 mock.patch("dgxq.bench.owned_by_job", return_value=False):
                for _ in range(NODATA_FOREIGN_SAMPLES - 1):
                    self.assertEqual(rec.sample()["foreign_apps"], [])
                self.assertTrue(any(a["pid"] == 4242 for a in rec.sample()["foreign_apps"]))
        finally:
            rec.stop()

    def test_result_count_reports_keys_when_count_missing(self):
        job_dir = self.tmp / "job"
        job_dir.mkdir()
        # No countable field and no items list → observed None, keys listed for triage.
        (job_dir / "result.json").write_text(json.dumps({"runs": 3, "ok": True}))
        br = bench.BenchRun.__new__(bench.BenchRun)
        br.job_dir = job_dir
        observed, result_keys = br._result_count_info()
        self.assertIsNone(observed)
        self.assertEqual(result_keys, ["ok", "runs"])
        keys_note = f" (result.json keys: {result_keys})" if observed is None and result_keys is not None else ""
        msg = f"expected count 14, job reported {observed}{keys_note}"
        self.assertIn("result.json keys: ['ok', 'runs']", msg)


class StagingAndStatusTest(HttpQueue):
    def test_stage_max_mb_default_and_status_advertisement(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("DGXQ_STAGE_MAX_MB", None)
            self.assertEqual(staging.limit_bytes(), 64 * 1024 * 1024)
        code, out, err = self.run_cli("status", "--json")
        self.assertEqual(code, 0, err)
        data = json.loads(out)
        self.assertIn("stage_max_mb", data["daemon"])
        self.assertGreaterEqual(data["daemon"]["stage_max_mb"], 1)
        self.assertIn("retry-v2", data["daemon"]["capabilities"])
        self.assertIn("bench-cool", data["daemon"]["capabilities"])
        self.assertIn("after-any", data["daemon"]["capabilities"])

    def test_status_human_shows_version(self):
        code, out, err = self.run_cli("status")
        self.assertEqual(code, 0, err)
        self.assertIn(f"dgxq {__version__}", out)

    def test_logs_tail_returns_last_lines(self):
        self.start()
        py = os.environ.get("PYTHON", "python3")
        job_id = self.submit([py, "-c", "print('one'); print('two'); print('three'); print('four')"],
                             label="tail")
        self.done(job_id)
        code, out, err = self.run_cli("logs", str(job_id), "--tail", "2")
        self.assertEqual(code, 0, err)
        lines = [ln for ln in out.splitlines() if ln.strip()]
        self.assertEqual(lines[-2:], ["three", "four"])

    def test_wait_accepts_multiple_ids(self):
        self.start()
        a = self.submit(["true"], label="a")
        b = self.submit(["true"], label="b")
        self.done(a)
        self.done(b)
        code, _, err = self.run_cli("wait", str(a), str(b), "--quiet")
        self.assertEqual(code, 0, err)


class SeamlessRetryTest(HttpQueue):
    def test_retry_carries_non_secret_env_and_requires_secrets(self):
        self.start()
        code, out, err = self.run_cli(
            "submit", "--json", "-l", "retry-env",
            "-e", "OLLAMA_HOST=127.0.0.1:11439", "-e", "SECRET_TOKEN_X=abc",
            "--", "true",
        )
        self.assertEqual(code, 0, err)
        first = json.loads(out)["id"]
        self.done(first)
        code, _, err = self.run_cli("retry", str(first), "--dry-run")
        self.assertNotEqual(code, 0)
        self.assertIn("SECRET_TOKEN_X", err)
        code, out, err = self.run_cli(
            "retry", str(first), "-e", "SECRET_TOKEN_X=xyz", "--json", "--dry-run",
        )
        self.assertEqual(code, 0, err)
        result = json.loads(out)
        self.assertTrue(result["ok"])
        self.assertTrue(result["dry_run"])

    def test_retry_override_timeout_and_label(self):
        self.start()
        code, out, err = self.run_cli("submit", "--json", "-l", "orig", "--timeout", "30", "--", "true")
        self.assertEqual(code, 0, err)
        first = json.loads(out)["id"]
        self.done(first)
        code, out, err = self.run_cli(
            "retry", str(first), "-l", "retry-label", "--timeout", "90s", "--json",
        )
        self.assertEqual(code, 0, err)
        second = json.loads(out)["id"]
        record = json.loads(self.run_cli("show", str(second))[1])
        self.assertEqual(record["retry_of"], first)
        self.assertEqual(record["label"], "retry-label")
        self.assertEqual(record["timeout"], 90.0)
        self.assertIsNotNone(record.get("submit_spec"))


class AfterAnyTest(HttpQueue):
    def test_after_any_waits_for_failure_without_cancelling(self):
        self.start()
        first = self.submit(["false"], label="fail-first")
        second = self.store.submit(argv=["true"], label="after-any", after_any_ids=[first])
        self.worker.wake.set()
        self.done(first)
        job = self.done(second)
        self.assertEqual(job["state"], "done", job.get("reason"))


class PreflightV08Test(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v08-pf-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_bash_lc_missing_script_refused(self):
        job = {"argv": ["bash", "-lc", f"cd {self.tmp} && python3 nope.py"], "cwd": str(self.tmp),
               "kind": "gpu", "env": {}, "checkout": None, "after_ids": None, "staged": None}
        problems = preflight.check(job)
        self.assertTrue(any("nope.py" in p for p in problems), problems)

    def test_staged_path_footgun(self):
        job = {
            "argv": ["bash", "-lc", "python3 $DGXQ_JOB_DIR/staged/script.py"],
            "cwd": str(self.tmp), "kind": "gpu", "env": {}, "checkout": None,
            "after_ids": None, "staged": {"dir": "staging/abc", "files": [{"name": "script.py"}]},
        }
        problems = preflight.check(job)
        self.assertTrue(any("staged" in p.lower() or "DGXQ_JOB_DIR" in p for p in problems), problems)

    def test_argparse_unknown_flag(self):
        script = self.tmp / "tool.py"
        script.write_text(
            "import argparse\n"
            "p = argparse.ArgumentParser()\n"
            "p.add_argument('--suite-name', required=True)\n"
            "p.parse_args()\n"
        )
        job = {"argv": ["python3", str(script), "--max-tokens", "10"], "cwd": str(self.tmp),
               "kind": "gpu", "env": {}, "checkout": None, "after_ids": None, "staged": None}
        problems = preflight.check(job)
        self.assertTrue(any("max-tokens" in p for p in problems), problems)


class OrphansCustomHostTest(QueueBase):
    def test_custom_ollama_host_is_queried(self):
        from support.fake_ollama import FakeOllama
        fake = FakeOllama({"m:1b": 2 ** 30}).start()
        self.addCleanup(fake.stop)
        fake.resident["m:1b"] = 1
        pid = 424242
        with mock.patch.object(runtimes, "ollama_host_of", return_value=fake.url), \
             mock.patch.object(orphans, "process_age_s", return_value=3600.0), \
             mock.patch.object(orphans, "in_container", return_value=False), \
             mock.patch.dict(os.environ, {"DGXQ_ORPHAN_GRACE_S": "300", "DGXQ_OLLAMA_URLS": "http://127.0.0.1:1"}):
            found = orphans.find([(pid, "/usr/lib/ollama/llama-server", 70000.0)],
                                 endpoints=["http://127.0.0.1:1"])
        self.assertEqual(found, [])


class HousekeepingCapsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v08-hk-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_jobs_and_staging_caps_and_thermal_rotation(self):
        home = self.tmp
        jobs = home / "jobs"
        staging_root = home / "staging"
        jobs.mkdir()
        staging_root.mkdir()
        for i in range(3):
            d = jobs / str(i + 1)
            d.mkdir()
            (d / "big.bin").write_bytes(b"x" * (400 * 1024))
            s = staging_root / (f"{i:032x}")
            s.mkdir()
            (s / "f").write_bytes(b"y" * (200 * 1024))
        thermal = home / "telemetry"
        thermal.mkdir()
        thermal_path = thermal / "thermal.jsonl"
        thermal_path.write_bytes(b'{"t":1}\n' * 200000)
        before = thermal_path.stat().st_size
        store = store_mod.Store(home / "queue.db")
        self.addCleanup(store.close)
        now = time.time()
        for i in range(3):
            jid = store.submit(argv=["true"], label=f"j{i}")
            store.claim(jid)
            store.finish(jid, "done", 0, None, ended_at=now - (i + 1) * 100)
        with mock.patch.dict(os.environ, {
            "DGXQ_JOBS_MAX_MB": "0.5",
            "DGXQ_STAGING_MAX_MB": "0.3",
            "DGXQ_THERMAL_LOG_MAX_MB": "0.1",
            "DGXQ_STAGING_RETRY_GRACE_H": "0",
            "DGXQ_LOG_RETENTION_DAYS": "0",
            "DGXQ_DB_RETENTION_DAYS": "90",
        }):
            report = housekeeping.run(store, home)
        self.assertTrue(
            report.get("jobs_evicted_mb") or report.get("staging_evicted_mb")
            or "telemetry/thermal.jsonl" in (report.get("rotated") or [])
            or thermal_path.stat().st_size < before,
            report,
        )


class WorkspaceUmaskTest(unittest.TestCase):
    def test_git_helper_accepts_umask(self):
        from dgxq import workspace
        sig = inspect.signature(workspace._git)
        self.assertIn("umask", sig.parameters)


class StackPartialTest(unittest.TestCase):
    def test_partial_down_services_lists_exited(self):
        rows = [
            {"Service": "api", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "rerank", "State": "exited", "Health": "", "ExitCode": 1},
        ]
        with mock.patch.object(stacks.docker, "compose_rows", return_value=rows):
            down = stacks._partial_down_services("proj", "/tmp/x.yaml")
        self.assertTrue(any("rerank" in d for d in down), down)


class ReaperDoctorWorkerPolishTest(unittest.TestCase):
    def test_processes_stopped_message_without_pids(self):
        src = inspect.getsource(reaper.reap)
        self.assertIn("stopped leftover process group", src)
        self.assertIn("sleep(0.1)", inspect.getsource(reaper.stop_job_processes))

    def test_doctor_nvml_hint(self):
        row = {"id": "abc", "name": "plato-privacy-ollama-1", "image": "ollama/ollama:latest"}
        with mock.patch("dgxq.docker.running_ids", return_value=["abc"]), \
             mock.patch("dgxq.docker.inspect", return_value=[row]), \
             mock.patch("dgxq.docker.exec_in", return_value=(False, "Failed to initialize NVML")):
            checks = doctor.container_gpu_checks()
        self.assertTrue(checks)
        self.assertIn("recreate container", checks[0]["detail"])

    def test_worker_idle_backoff_uses_longer_wait(self):
        from dgxq.worker import Worker
        src = inspect.getsource(Worker.run)
        self.assertIn("poll_s * 10", src)
        self.assertIn("min(5.0", src)


class CapabilitiesAdvertisedTest(unittest.TestCase):
    def test_new_capabilities_present(self):
        for name in ("bench-cool", "after-any", "retry-v2",
                     "stack-lifecycle", "stack-recreate", "bulk-cancel"):
            self.assertIn(name, CAPABILITIES)
