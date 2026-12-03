"""The live queue.db was written by the first release. Deploying must keep its history and carry on from where the
old daemon stopped, with nothing re-run and nothing lost. This opens a database that release actually wrote."""

import shutil
import sqlite3
import unittest
from pathlib import Path

from support.base import QueueBase, wait_for
from dgxq.store import SCHEMA_VERSION, Store
from dgxq.worker import Worker

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "queue-v1.sqlite"


class UpgradeFromV1Test(QueueBase):
    def setUp(self):
        super().setUp()
        self.store.close()
        self.db_path = Path(self.box.home) / "queue.db"
        shutil.copyfile(FIXTURE, self.db_path)
        self.store = Store(self.db_path)
        self.addCleanup(self.store.close)
        self.worker = Worker(self.store, Path(self.box.home) / "logs", poll_s=0.05)

    def test_the_fixture_really_is_a_v1_database(self):
        raw = sqlite3.connect(FIXTURE)
        self.addCleanup(raw.close)
        self.assertEqual(raw.execute("PRAGMA user_version").fetchone()[0], 0)
        columns = {row[1] for row in raw.execute("PRAGMA table_info(jobs)")}
        self.assertNotIn("kind", columns)
        self.assertEqual(raw.execute("SELECT count(*) FROM jobs").fetchone()[0], 6)

    def test_opening_it_upgrades_the_schema_and_keeps_every_job(self):
        raw = sqlite3.connect(self.db_path)
        self.addCleanup(raw.close)
        self.assertEqual(raw.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
        self.assertTrue(self.store.integrity_ok())
        jobs = {j["id"]: j for j in (self.store.get(i) for i in range(1, 7))}
        self.assertEqual({j["label"] for j in jobs.values()},
                         {"old-bench", "old-eval", "old-cancelled", "old-lost",
                          "old-running-when-upgraded", "old-queued"})
        bench = jobs[1]
        self.assertEqual((bench["state"], bench["exit_code"], bench["model"], bench["cwd"]),
                         ("done", 0, "qwen3:8b", "/home/prateekt/plato"))
        self.assertEqual(bench["argv"], ["python3", "bench.py"])
        self.assertEqual(bench["env"], {"X": "1"})
        self.assertEqual(bench["metrics"]["avg_busy_power_w"], 70.2, "old power results stay readable")
        self.assertEqual((jobs[2]["state"], jobs[2]["exit_code"], jobs[2]["priority"]), ("failed", 3, 2))
        self.assertEqual(jobs[3]["state"], "cancelled")
        self.assertEqual(jobs[4]["state"], "lost")

    def test_old_jobs_get_the_defaults_a_new_job_would(self):
        for job_id in range(1, 7):
            job = self.store.get(job_id)
            self.assertEqual(job["kind"], "gpu", "every old job is a plain GPU job, not a bench")
            self.assertEqual(job["after_ids"], [])
            self.assertFalse(job["resumable"])

    def test_ids_continue_where_the_old_daemon_left_off(self):
        self.assertEqual(self.store.submit(argv=["true"], label="first-new"), 7)

    def test_the_old_running_job_is_marked_lost_and_the_old_queued_job_runs_once(self):
        self.start()
        queued = self.done(6, timeout=30)
        self.assertEqual(queued["state"], "done", queued)
        self.assertEqual(queued["exit_code"], 0)
        running = self.done(5, timeout=30)
        self.assertEqual(running["state"], "lost", "its process is gone; it is not re-run")
        for finished in (1, 2, 3, 4):
            self.assertEqual(self.store.get(finished)["state"], {1: "done", 2: "failed", 3: "cancelled", 4: "lost"}[finished])
        self.assertEqual(self.store.get(1)["metrics"]["avg_power_w"], 61.5)

    def test_a_second_open_changes_nothing(self):
        def rows():
            raw = sqlite3.connect(self.db_path)
            try:
                return raw.execute("SELECT * FROM jobs ORDER BY id").fetchall()
            finally:
                raw.close()

        before = rows()
        self.store.close()
        self.store = Store(self.db_path)
        self.addCleanup(self.store.close)
        self.assertEqual(rows(), before)
        self.assertEqual(len(before), 6)


if __name__ == "__main__":
    unittest.main()
