"""Regression tests for dgxq 0.10.0 disk hygiene: forget, disk report, grace, size-cap eviction."""

from __future__ import annotations

import json
import os
import time
import unittest
from pathlib import Path
from dgxq import CAPABILITIES, __version__, auth, disk, housekeeping
from dgxq.cli import submit as submit_cli
from support.base import QueueBase
from test_ergonomics import HttpQueue


class VersionAndCapabilitiesTest(unittest.TestCase):
    def test_version_010_and_disk_capabilities(self):
        self.assertGreaterEqual(tuple(int(p) for p in __version__.split(".")[:2]), (0, 10))
        for name in ("forget", "disk"):
            self.assertIn(name, CAPABILITIES)


class ForgetUnitTest(QueueBase):
    def _finish_with_artifacts(self, owner="alice", label="big", size=4096):
        job_id = self.store.submit(argv=["true"], owner=owner, label=label)
        self.store.claim(job_id)
        self.store.finish(job_id, "done", 0)
        home = Path(self.box.home)
        job_dir = home / "jobs" / str(job_id)
        job_dir.mkdir(parents=True, exist_ok=True)
        (job_dir / "result.json").write_bytes(b"x" * size)
        (home / "logs").mkdir(parents=True, exist_ok=True)
        (home / "logs" / f"{job_id}.log").write_text("log line\n")
        self.store.update(job_id, job_dir=str(job_dir))
        return job_id

    def test_forget_own_keeps_row_removes_dirs(self):
        job_id = self._finish_with_artifacts()
        home = Path(self.box.home)
        result = disk.forget_job(home, self.store, job_id, owner="alice")
        self.assertEqual(result["action"], "forgotten")
        self.assertFalse((home / "jobs" / str(job_id)).exists())
        self.assertFalse((home / "logs" / f"{job_id}.log").exists())
        job = self.store.get(job_id)
        self.assertIsNotNone(job)
        self.assertTrue(job["metrics"]["disk"]["artifacts_purged"])
        self.assertIn("forgotten_at", job["metrics"]["disk"])

    def test_forget_refuses_other_owner(self):
        job_id = self._finish_with_artifacts(owner="bob")
        with self.assertRaises(PermissionError):
            disk.forget_job(self.box.home, self.store, job_id, owner="alice")

    def test_forget_refuses_running(self):
        job_id = self.store.submit(argv=["sleep", "1"], owner="alice")
        self.store.claim(job_id)
        with self.assertRaises(ValueError) as caught:
            disk.forget_job(self.box.home, self.store, job_id, owner="alice")
        self.assertIn("running", str(caught.exception))

    def test_forget_dry_run_bytes(self):
        job_id = self._finish_with_artifacts(size=8192)
        result = disk.forget_job(self.box.home, self.store, job_id, owner="alice", dry_run=True)
        self.assertEqual(result["action"], "would_forget")
        self.assertGreater(result["bytes"], 8000)
        self.assertTrue((Path(self.box.home) / "jobs" / str(job_id)).exists())

    def test_forget_blocks_after_dependency_without_force(self):
        done = self._finish_with_artifacts()
        waiter = self.store.submit(argv=["true"], owner="alice", after_ids=[done])
        self.assertEqual(self.store.get(waiter)["state"], "queued")
        with self.assertRaises(ValueError) as caught:
            disk.forget_job(self.box.home, self.store, done, owner="alice")
        self.assertIn("dependency", str(caught.exception))
        result = disk.forget_job(self.box.home, self.store, done, owner="alice", force=True)
        self.assertEqual(result["action"], "forgotten")

    def test_purge_row_deletes_history(self):
        job_id = self._finish_with_artifacts()
        disk.forget_job(self.box.home, self.store, job_id, owner="alice", purge_row=True)
        self.assertIsNone(self.store.get(job_id))


class HousekeepingGraceAndCapTest(QueueBase):
    def test_grace_protects_young_jobs_from_age_eviction(self):
        home = Path(self.box.home)
        job_id = self.store.submit(argv=["true"], owner="alice", label="young")
        self.store.claim(job_id)
        self.store.finish(job_id, "done", 0)
        job_dir = home / "jobs" / str(job_id)
        job_dir.mkdir(parents=True)
        (job_dir / "blob").write_bytes(b"y" * 1024)
        self.box.set_env({
            "DGXQ_LOG_RETENTION_DAYS": "0",
            "DGXQ_ARTIFACT_GRACE_H": "12",
            "DGXQ_JOBS_MAX_MB": "0",  # disable size cap for this case
        })
        report = housekeeping.run(self.store, home)
        self.assertEqual(report["job_dirs_removed"], 0)
        self.assertTrue(job_dir.exists())

    def test_age_evicts_past_grace(self):
        home = Path(self.box.home)
        job_id = self.store.submit(argv=["true"], owner="alice", label="old")
        self.store.claim(job_id)
        ended = time.time() - 2 * 86400
        self.store.finish(job_id, "done", 0, ended_at=ended)
        job_dir = home / "jobs" / str(job_id)
        job_dir.mkdir(parents=True)
        (job_dir / "blob").write_bytes(b"z" * 1024)
        os.utime(job_dir, (ended, ended))
        self.box.set_env({
            "DGXQ_LOG_RETENTION_DAYS": "1",
            "DGXQ_ARTIFACT_GRACE_H": "1",
            "DGXQ_JOBS_MAX_MB": "0",
        })
        report = housekeeping.run(self.store, home)
        self.assertGreaterEqual(report["job_dirs_removed"], 1)
        self.assertFalse(job_dir.exists())
        job = self.store.get(job_id)
        self.assertTrue(job["metrics"]["disk"]["artifacts_purged"])

    def test_size_cap_prefers_largest_past_grace(self):
        home = Path(self.box.home)
        jobs_root = home / "jobs"
        jobs_root.mkdir(parents=True, exist_ok=True)
        past = time.time() - 20 * 3600

        def make(label, size, ended):
            jid = self.store.submit(argv=["true"], owner="alice", label=label)
            self.store.claim(jid)
            self.store.finish(jid, "done", 0, ended_at=ended)
            path = jobs_root / str(jid)
            path.mkdir()
            (path / "blob").write_bytes(b"a" * size)
            os.utime(path, (ended, ended))
            return jid

        small = make("small", 50_000, past)
        large = make("large", 400_000, past)
        young = make("young", 10_000, time.time())
        self.box.set_env({
            "DGXQ_JOBS_MAX_MB": "0.3",  # ~300 KB: dropping large alone is enough
            "DGXQ_ARTIFACT_GRACE_H": "12",
            "DGXQ_LOG_RETENTION_DAYS": "30",  # age path should not fire
        })
        housekeeping.run(self.store, home)
        self.assertFalse((jobs_root / str(large)).exists(), "largest past-grace should go first")
        self.assertTrue((jobs_root / str(small)).exists())
        self.assertTrue((jobs_root / str(young)).exists(), "in-grace dirs survive when past-grace reclaim is enough")


class DiskReportAndFooterTest(QueueBase):
    def test_usage_report_shape(self):
        home = Path(self.box.home)
        report = disk.usage_report(home, self.store, owner="alice")
        for key in ("home", "free_mb", "parts_mb", "caps", "largest_jobs", "forget_hint", "warning"):
            self.assertIn(key, report)
        for part in ("jobs_mb", "logs_mb", "work_mb", "repos_mb", "staging_mb"):
            self.assertIn(part, report["parts_mb"])
        self.assertEqual(report["caps"]["log_retention_days"], disk.log_retention_days())
        self.assertIn("forget", report["forget_hint"])

    def test_deletion_warning_and_footer(self):
        job_id = self.store.submit(argv=["true"], owner="alice", label="done-job")
        self.store.claim(job_id)
        self.store.finish(job_id, "done", 0)
        job = self.store.get(job_id)
        home = Path(self.box.home)
        (home / "jobs" / str(job_id)).mkdir(parents=True)
        ((home / "jobs" / str(job_id) / "f")).write_bytes(b"x" * 2048)
        warn = disk.deletion_warning(job, home=home)
        self.assertIsNotNone(warn)
        self.assertIn("can be deleted", warn)
        self.assertIn(f"forget {job_id}", warn)
        lines = disk.footer_lines(job, home=home)
        self.assertTrue(lines)
        self.assertTrue(lines[0].startswith("dgxq:"))

    def test_attach_disk_fields_notes(self):
        job_id = self.store.submit(argv=["true"], owner="alice")
        self.store.claim(job_id)
        self.store.finish(job_id, "done", 0)
        home = Path(self.box.home)
        (home / "jobs" / str(job_id)).mkdir(parents=True)
        ((home / "jobs" / str(job_id) / "f")).write_text("hi")
        out = disk.attach_disk_fields(self.store.get(job_id), home)
        self.assertTrue(out["notes"])
        self.assertIn("can be deleted", out["notes"][0])
        self.assertGreater(out["metrics"]["disk"]["bytes_on_disk"], 0)


class ForgetAndDiskHttpTest(HttpQueue):
    def _owner_token(self, name="alice") -> str:
        return auth.create(self.box.home, name)

    def _finish_job(self, owner="alice", label="art", size=2048):
        job_id = self.store.submit(argv=["true"], owner=owner, label=label)
        self.store.claim(job_id)
        self.store.finish(job_id, "done", 0)
        home = Path(self.box.home)
        job_dir = home / "jobs" / str(job_id)
        job_dir.mkdir(parents=True, exist_ok=True)
        (job_dir / "out.bin").write_bytes(b"x" * size)
        (home / "logs").mkdir(parents=True, exist_ok=True)
        (home / "logs" / f"{job_id}.log").write_text("ok\n")
        return job_id

    def test_forget_api_and_cli(self):
        job_id = self._finish_job()
        status, body, _ = self.raw("POST", "/v1/jobs/forget", {"ids": [job_id]})
        self.assertEqual(status, 200, body)
        payload = json.loads(body)
        self.assertEqual(payload["forgotten"][0]["action"], "forgotten")
        self.assertFalse((Path(self.box.home) / "jobs" / str(job_id)).exists())
        status, body, _ = self.raw("GET", f"/v1/jobs/{job_id}")
        self.assertEqual(status, 200, body)
        job = json.loads(body)
        self.assertTrue(job["metrics"]["disk"]["artifacts_purged"])
        self.assertTrue(any("purged" in n or "already purged" in n for n in (job.get("notes") or [])))

        other = self._finish_job(label="cli-forget")
        code, out, err = self.run_cli("forget", str(other), "--dry-run")
        self.assertEqual(code, 0, err)
        self.assertIn("would_forget", out)
        code, out, err = self.run_cli("forget", str(other))
        self.assertEqual(code, 0, err)
        self.assertIn("forgotten", out)

    def test_forget_mine_and_owner_isolation(self):
        mine = self._finish_job(owner="alice", label="mine-old")
        theirs = self._finish_job(owner="bob", label="theirs")
        # Age mine so --older-than 0 matches; finish timestamps are ~now, so use tiny older_than.
        tok = self._owner_token("alice")
        status, body, _ = self.raw("POST", "/v1/jobs/forget",
                                   {"mine": True, "older_than_s": 0, "match": "mine"},
                                   token=tok)
        self.assertEqual(status, 200, body)
        rows = json.loads(body)["forgotten"]
        ids = {r["id"] for r in rows if not r.get("error")}
        self.assertIn(mine, ids)
        self.assertNotIn(theirs, ids)
        self.assertTrue((Path(self.box.home) / "jobs" / str(theirs)).exists())

        status, body, _ = self.raw("POST", "/v1/jobs/forget", {"ids": [theirs]}, token=tok)
        self.assertEqual(status, 200, body)
        self.assertIn("error", json.loads(body)["forgotten"][0])

    def test_disk_endpoint_and_status(self):
        self._finish_job(label="disk-job")
        status, body, _ = self.raw("GET", "/v1/disk")
        self.assertEqual(status, 200, body)
        data = json.loads(body)
        self.assertIn("parts_mb", data)
        self.assertIn("caps", data)
        status, body, _ = self.raw("GET", "/v1/status")
        self.assertEqual(status, 200, body)
        st = json.loads(body)
        self.assertIn("disk", st)
        self.assertIn("forget", st["disk"]["warning"])
        self.assertIn("forget", st["daemon"]["capabilities"])
        self.assertIn("disk", st["daemon"]["capabilities"])
        code, out, err = self.run_cli("disk", "--json")
        self.assertEqual(code, 0, err)
        self.assertIn("parts_mb", out)

    def test_print_job_summary_footer(self):
        import contextlib
        import io
        job_id = self._finish_job()
        job = disk.attach_disk_fields(self.store.get(job_id), self.box.home)
        err_io = io.StringIO()
        with contextlib.redirect_stderr(err_io):
            submit_cli._print_job_summary(job)
        text = err_io.getvalue()
        self.assertIn("can be deleted", text)
        self.assertIn(f"forget {job_id}", text)


class SkillAndRuleContractTest(unittest.TestCase):
    def test_skill_and_rule_mention_pull_then_forget(self):
        root = Path(__file__).resolve().parents[1]
        skill = (root / "agent/skills/dgx-queue/SKILL.md").read_text()
        rule = (root / "agent/rules/dgx-queue.mdc").read_text()
        for text in (skill, rule):
            self.assertIn("forget", text)
            self.assertIn("artifacts", text)
            self.assertTrue("pull" in text.lower() or "--pull" in text)
        self.assertIn("Clean up your own finished jobs", skill)
        self.assertIn("temporary", skill.lower())
        self.assertIn("dgxq forget", rule)
        self.assertIn("dgxq disk", skill)


if __name__ == "__main__":
    unittest.main()
