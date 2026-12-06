"""Regression tests for dgxq 0.11.0 failures-driven reliability cut."""

from __future__ import annotations

import json
import os
import time
import unittest
from pathlib import Path

from dgxq import CAPABILITIES, __version__, disk, housekeeping, notify, triage, workspace
from dgxq import staging
from support.base import QueueBase
from test_ergonomics import HttpQueue


class VersionTest(unittest.TestCase):
    def test_v11_capabilities_remain(self):
        # Version moves forward; 0.11 features must stay advertised.
        for name in ("forget", "disk"):
            self.assertIn(name, CAPABILITIES)
        self.assertGreaterEqual(tuple(int(x) for x in __version__.split(".")[:2]), (0, 11))


class ForgetStagingTest(QueueBase):
    def test_forget_discards_staging(self):
        home = Path(self.box.home)
        job_id = self.store.submit(argv=["true"], owner="alice", label="staged-job")
        self.store.claim(job_id)
        self.store.finish(job_id, "done", 0)
        b64 = __import__("base64").b64encode
        meta = staging.write(home, staging.validate_files(
            [{"name": "script.sh", "data": b64(b"echo hi").decode(), "mode": "x"}]))
        self.store.update(job_id, staged=meta)
        staged_dir = staging.directory(home, meta)
        self.assertTrue(staged_dir.is_dir())
        (home / "jobs" / str(job_id)).mkdir(parents=True)
        ((home / "jobs" / str(job_id) / "out")).write_text("x")
        result = disk.forget_job(home, self.store, job_id, owner="alice")
        self.assertEqual(result["action"], "forgotten")
        self.assertTrue(result.get("staging_removed"))
        self.assertFalse(staged_dir.exists())
        job = self.store.get(job_id)
        self.assertTrue(job["metrics"]["disk"]["artifacts_purged"])


class StagingAgeAndVenvCapTest(QueueBase):
    def test_staging_age_eviction(self):
        home = Path(self.box.home)
        b64 = __import__("base64").b64encode
        meta = staging.write(home, staging.validate_files([{"name": "f.txt", "data": b64(b"abc").decode()}]))
        path = staging.directory(home, meta)
        old = time.time() - 20 * 3600
        os.utime(path, (old, old))
        self.box.set_env({
            "DGXQ_STAGING_AGE_H": "12",
            "DGXQ_STAGING_MAX_MB": "0",  # size path off
            "DGXQ_JOBS_MAX_MB": "0",
            "DGXQ_LOG_RETENTION_DAYS": "30",
        })
        report = housekeeping.run(self.store, home)
        self.assertGreaterEqual(report.get("staging_aged") or report.get("staging_removed") or 0, 1)
        self.assertFalse(path.exists())

    def test_venv_ttl_default_and_cap_eviction(self):
        home = Path(self.box.home)
        venv_root = home / "venvs"
        venv_root.mkdir(parents=True)
        old = venv_root / "oldhash"
        old.mkdir()
        (old / ".dgxq-ok").write_text("ok")
        os.utime(old / ".dgxq-ok", (time.time() - 10 * 86400, time.time() - 10 * 86400))
        self.box.set_env({"DGXQ_VENV_TTL_S": str(7 * 86400), "DGXQ_VENVS_MAX_MB": "0"})
        report = workspace.sweep(home, self.store)
        self.assertGreaterEqual(report["venvs_removed"], 1)
        self.assertFalse(old.exists())

        big = venv_root / "bighash"
        big.mkdir()
        (big / ".dgxq-ok").write_text("ok")
        (big / "blob").write_bytes(b"x" * 200_000)
        small = venv_root / "smallhash"
        small.mkdir()
        (small / ".dgxq-ok").write_text("ok")
        (small / "blob").write_bytes(b"y" * 1000)
        self.box.set_env({"DGXQ_VENV_TTL_S": str(30 * 86400), "DGXQ_VENVS_MAX_MB": "0.05"})
        report = workspace.sweep(home, self.store)
        self.assertGreaterEqual(report.get("venvs_evicted") or 0, 1)


class TriageAndDigestTest(QueueBase):
    def test_new_triage_kinds(self):
        cases = [
            ("workspace: installing requirements failed:\nResolutionTooDeep: 200000",
             "workspace_resolution_too_deep"),
            ("workspace: building the virtualenv took longer than 1800s", "workspace_venv_timeout"),
            ("memory watchdog: 3886 MB available, floor 4096 MB", "memory_watchdog"),
            ("stack: bringing up stack plato-privacy failed (exit 1): "
             "error while interpolating x-airflow.environment.AIRFLOW__CORE__FERNET_KEY: required variable",
             "stack_env_missing"),
        ]
        for reason, kind in cases:
            job = {"state": "failed", "reason": reason, "reason_tail": "", "tag": "setup_failure"}
            item = triage.classify(job)
            self.assertIsNotNone(item, reason)
            self.assertEqual(item["kind"], kind, reason)

    def test_digest_triage_kinds_rollup(self):
        a = self.store.submit(argv=["true"], owner="alice", label="pip-fail")
        self.store.claim(a)
        self.store.finish(a, "failed", 1, reason="workspace: ResolutionTooDeep: 200000")
        b = self.store.submit(argv=["true"], owner="alice", label="mem")
        self.store.claim(b)
        self.store.finish(b, "failed", -15, reason="memory watchdog: 3000 MB available, floor 4096 MB")
        self.store.add_event("warn", "dependency_blocked", "job 9: dependency ended failed")
        report = notify.digest(self.store, self.store.clock() - 60, owner="alice")
        self.assertIn("triage_kinds", report)
        self.assertGreaterEqual(report["triage_kinds"].get("workspace_resolution_too_deep", 0), 1)
        self.assertGreaterEqual(report["triage_kinds"].get("memory_watchdog", 0), 1)
        self.assertGreaterEqual(report["triage_kinds"].get("event:dependency_blocked", 0), 1)


class DiskWarningSoftTest(unittest.TestCase):
    def test_tiny_jobs_warn_without_fake_size(self):
        job = {"id": 1, "state": "done", "metrics": {}}
        warn = disk.deletion_warning(job, bytes_on_disk=50)
        self.assertIsNotNone(warn)
        self.assertNotIn("MB on disk", warn)
        warn2 = disk.deletion_warning(job, bytes_on_disk=200_000)
        self.assertIn("MB on disk", warn2)


class DiskReportCapsTest(QueueBase):
    def test_usage_report_includes_venv_and_staging_caps(self):
        report = disk.usage_report(self.box.home, self.store, owner="alice")
        caps = report["caps"]
        self.assertIn("venv_ttl_s", caps)
        self.assertIn("venvs_max_mb", caps)
        self.assertIn("staging_age_h", caps)


class SkillContractTest(unittest.TestCase):
    def test_skill_mentions_digest_and_when_idle(self):
        root = Path(__file__).resolve().parents[1]
        skill = (root / "agent/skills/dgx-queue/SKILL.md").read_text()
        self.assertIn("digest --since", skill)
        self.assertIn("when-idle", skill)
        ops = (root / "docs/operators.md").read_text()
        self.assertIn("queued=0", ops)
        self.assertIn("forget", ops)


class ForgetHttpSmoke(HttpQueue):
    def test_disk_json_has_pressure_fields(self):
        status, body, _ = self.raw("GET", "/v1/disk")
        self.assertEqual(status, 200, body)
        data = json.loads(body)
        self.assertIn("venvs_mb", data["parts_mb"])
        self.assertIn("venv_ttl_s", data["caps"])


if __name__ == "__main__":
    unittest.main()
