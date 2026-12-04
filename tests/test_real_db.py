"""Opt-in: open a copy of the real queue.db and make sure this code carries its history forward.

The fixture in test_upgrade.py is a synthetic v1 database. The Spark's own database has seen every release and every
kind of job, so before a deploy this is the closest thing to a rehearsal. It needs a copy of a backup, which can hold
job commands and environments, so the copy is never committed (tests/.tmp is ignored) and nothing here prints a job's
contents:

    scp dgx-spark:.local/state/dgxq/backups/queue-YYYYMMDD.db tests/.tmp/real-queue.db

Set DGXQ_REAL_DB to use another path. Without a copy, every test here is skipped.
"""

import os
import shutil
import sqlite3
import unittest
from pathlib import Path

from dgxq import housekeeping, notify, report, triage, usage
from dgxq.store import SCHEMA_VERSION, Store
from dgxq.worker import Worker
from support.base import QueueBase

COPY = Path(os.environ.get("DGXQ_REAL_DB") or Path(__file__).resolve().parent / ".tmp" / "real-queue.db")


@unittest.skipUnless(COPY.is_file(), f"no copy of the real queue at {COPY}")
class RealDatabaseTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.store.close()
        self.db_path = Path(self.box.home) / "queue.db"
        shutil.copyfile(COPY, self.db_path)
        raw = sqlite3.connect(self.db_path)
        self.before = {
            "version": raw.execute("PRAGMA user_version").fetchone()[0],
            "ids": [r[0] for r in raw.execute("SELECT id FROM jobs ORDER BY id")],
            "states": dict(raw.execute("SELECT id, state FROM jobs")),
            "labels": dict(raw.execute("SELECT id, label FROM jobs")),
        }
        raw.close()
        self.store = Store(self.db_path)
        self.addCleanup(self.store.close)
        self.worker = Worker(self.store, Path(self.box.home) / "logs", poll_s=0.05)

    def test_opening_it_upgrades_in_place_and_loses_no_job(self):
        raw = sqlite3.connect(self.db_path)
        self.addCleanup(raw.close)
        self.assertEqual(raw.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
        self.assertLessEqual(self.before["version"], SCHEMA_VERSION)
        self.assertTrue(self.store.integrity_ok())
        now = {j["id"]: j for j in self.store.all_jobs()}
        self.assertEqual(sorted(now), self.before["ids"], "every job is still there")
        for job_id, state in self.before["states"].items():
            if state in ("running", "queued"):
                continue  # a daemon start settles these, covered below
            self.assertEqual(now[job_id]["state"], state, f"job {job_id}")
            self.assertEqual(now[job_id]["label"], self.before["labels"][job_id])

    def test_every_job_can_be_viewed_reported_and_triaged(self):
        for job in self.store.all_jobs():
            self.assertGreaterEqual(job["run_s"] or 0, 0, f"job {job['id']}")
            self.assertGreaterEqual(job["queue_wait_s"], 0)
            self.assertIsInstance(report.render(job), str)
            self.assertIsInstance(report.summary(job), dict)
            found = triage.classify(job)
            self.assertTrue(found is None or {"kind", "summary", "hint"} <= set(found))

    def test_the_whole_history_feeds_digest_usage_and_retention_without_error(self):
        jobs = self.store.all_jobs()
        first = min(j["queued_at"] for j in jobs)
        last = max((j["ended_at"] or j["queued_at"]) for j in jobs) + 1
        digest = notify.digest(self.store, first - 1)
        self.assertEqual(digest["totals"]["jobs"], len([j for j in jobs if j["ended_at"] and j["ended_at"] >= first - 1]))
        for by in usage.GROUPS:
            usage.build(self.store, first - 1, last, by=by)
        self.assertIsInstance(housekeeping.run(self.store, self.box.home, now=last), dict)
        self.assertEqual([j["id"] for j in self.store.all_jobs()], self.before["ids"], "retention kept recent history")

    def test_a_second_open_changes_nothing_and_ids_continue(self):
        before = [dict(j) for j in self.store.all_jobs()]
        self.store.close()
        self.store = Store(self.db_path)
        self.assertEqual([dict(j) for j in self.store.all_jobs()][: len(before)], before)
        new_id = self.store.submit(argv=["true"], label="after-upgrade")
        self.assertGreater(new_id, max(self.before["ids"]))

    def test_a_new_daemon_settles_what_was_running_and_runs_new_work(self):
        self.start()
        job = self.done(self.submit(["true"], label="after-upgrade"))
        self.assertEqual(job["state"], "done")
        for job_id, state in self.before["states"].items():
            if state == "running":
                self.assertIn(self.store.get(job_id)["state"], ("lost", "done", "failed", "cancelled"),
                              f"job {job_id} was running in the backup and must be settled")


if __name__ == "__main__":
    unittest.main()
