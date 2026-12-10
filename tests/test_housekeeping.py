"""Fairness, retention, doctor, pins and events: the queue's housekeeping and operator surface.

Also drives the real CLI against an in-process HTTP server, so the JSON output and exit codes are tested
the way an agent sees them.
"""

import contextlib
import io
import json
import os
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path

from dgxq import cli, doctor, fairness, housekeeping, reaper
from dgxq.reaper import Janitor
from dgxq.server import Context, Handler
from dgxq.store import Store
from support.base import QueueBase, wait_for
from support.fake_ollama import FakeOllama

DAY = 86400.0


class FairnessUnitTest(unittest.TestCase):
    def job(self, id, owner, priority=0, queued_at=1000.0, front=0):
        return {"id": id, "owner": owner, "priority": priority, "queued_at": queued_at, "front": front}

    def test_front_beats_priority(self):
        jobs = [self.job(1, "a", priority=9), self.job(2, "b", front=1)]
        self.assertEqual([j["id"] for j in fairness.order(jobs, 1000.0, {}, aging=0)], [2, 1])

    def test_higher_priority_first_without_aging(self):
        jobs = [self.job(1, "a", priority=0), self.job(2, "a", priority=5)]
        self.assertEqual([j["id"] for j in fairness.order(jobs, 1000.0, {}, aging=0)], [2, 1])

    def test_round_robin_prefers_owner_with_fewer_recent_starts(self):
        jobs = [self.job(1, "a"), self.job(2, "a"), self.job(3, "b")]
        ordered = [j["id"] for j in fairness.order(jobs, 1000.0, {"a": 4, "b": 1}, aging=0)]
        self.assertEqual(ordered, [3, 1, 2])

    def test_aging_lifts_a_long_waiting_low_priority_job_above_a_fresh_high_one(self):
        old_low = self.job(1, "a", priority=0, queued_at=0.0)
        fresh_high = self.job(2, "b", priority=1, queued_at=10 * 1800.0)
        ordered = [j["id"] for j in fairness.order([fresh_high, old_low], 10 * 1800.0 + 5, {}, aging=1800)]
        self.assertEqual(ordered[0], 1)

    def test_aging_is_whole_levels_so_owners_still_share_a_level(self):
        a = self.job(1, "a", queued_at=1000.0)
        b = self.job(2, "b", queued_at=1500.0)  # both wait less than one aging step
        ordered = [j["id"] for j in fairness.order([a, b], 2000.0, {"a": 3, "b": 0}, aging=1800)]
        self.assertEqual(ordered, [2, 1])


class FairnessLiveTest(QueueBase):
    def test_owner_round_robin_in_a_live_queue(self):
        self.start()
        blocker = self.submit(["sleep", "0.6"], owner="blocker", label="blocker")
        wait_for(lambda: self.store.get(blocker)["state"] == "running")
        a1 = self.submit(["sleep", "0.2"], owner="a", label="a1")
        a2 = self.submit(["sleep", "0.2"], owner="a", label="a2")
        a3 = self.submit(["sleep", "0.2"], owner="a", label="a3")
        b1 = self.submit(["sleep", "0.2"], owner="b", label="b1")
        jobs = {n: self.done(i) for n, i in [("a1", a1), ("a2", a2), ("a3", a3), ("b1", b1)]}
        self.assertLess(jobs["a1"]["started_at"], jobs["b1"]["started_at"])
        self.assertLess(jobs["b1"]["started_at"], jobs["a2"]["started_at"])  # b is not stuck behind all of a
        self.assertLess(jobs["b1"]["started_at"], jobs["a3"]["started_at"])


class StoreRetentionTest(unittest.TestCase):
    def setUp(self):
        import tempfile
        self.dir = tempfile.mkdtemp(prefix="dgxq-ret-")
        self.now = [1_000_000.0]
        self.store = Store(Path(self.dir) / "q.db", clock=lambda: self.now[0])

    def tearDown(self):
        self.store.close()

    def test_prune_removes_old_finished_jobs_and_keeps_running_and_queued(self):
        old = self.store.submit(argv=["true"])
        self.store.claim(old)
        self.store.finish(old, "done", 0, ended_at=self.now[0])
        running = self.store.submit(argv=["sleep", "1"])
        self.store.claim(running)
        queued = self.store.submit(argv=["true"])
        self.now[0] += 100 * DAY
        report = self.store.prune(self.now[0] - 90 * DAY)
        self.assertEqual(report["jobs"], 1)
        self.assertIsNone(self.store.get(old))
        self.assertEqual(self.store.get(running)["state"], "running")
        self.assertEqual(self.store.get(queued)["state"], "queued")

    def test_events_past_retention_are_pruned(self):
        self.store.add_event("info", "old", "old event")
        self.now[0] += 100 * DAY
        self.store.add_event("info", "new", "new event")
        report = self.store.prune(self.now[0] - 90 * DAY)
        self.assertEqual(report["events"], 1)
        self.assertEqual([e["kind"] for e in self.store.events()], ["new"])


class HousekeepingTest(QueueBase):
    def test_old_logs_of_finished_jobs_are_removed_and_running_logs_are_kept(self):
        self.box.set_env({"DGXQ_LOG_RETENTION_DAYS": "1"})
        home = Path(self.box.home)
        logs = home / "logs"
        logs.mkdir(parents=True, exist_ok=True)
        done_id = self.store.submit(argv=["true"])
        self.store.claim(done_id)
        self.store.finish(done_id, "done", 0)
        run_id = self.store.submit(argv=["sleep", "1"])
        self.store.claim(run_id)
        for job_id in (done_id, run_id):
            path = logs / f"{job_id}.log"
            path.write_text("x")
            old = time.time() - 3 * DAY
            os.utime(path, (old, old))
        report = housekeeping.run(self.store, home)
        self.assertEqual(report["logs_removed"], 1)
        self.assertFalse((logs / f"{done_id}.log").exists())
        self.assertTrue((logs / f"{run_id}.log").exists())

    def test_janitor_runs_housekeeping_on_its_interval_and_records_it(self):
        self.box.set_env({"DGXQ_LOG_RETENTION_DAYS": "1"})
        home = Path(self.box.home)
        (home / "logs").mkdir(parents=True, exist_ok=True)
        stale = home / "logs" / "999.log"
        stale.write_text("x")
        old = time.time() - 3 * DAY
        os.utime(stale, (old, old))
        janitor = Janitor(self.store, home=home, housekeeping_s=3600)
        self.assertIsNotNone(janitor.housekeep(force=True))
        self.assertFalse(stale.exists())
        self.assertIsNone(janitor.housekeep())  # not again within the interval
        self.assertIn("housekeeping", [e["kind"] for e in self.store.events()])

    def test_the_event_says_a_backup_was_made_and_never_that_one_was_removed(self):
        home = Path(self.box.home)
        janitor = Janitor(self.store, home=home, housekeeping_s=3600)
        report = janitor.housekeep(force=True)
        self.assertTrue(report["backup"])
        message = next(e["message"] for e in self.store.events() if e["kind"] == "housekeeping")
        self.assertIn(f"backed up the database to {report['backup']}", message)
        self.assertNotIn(f"removed {report['backup']}", message)
        self.assertTrue((home / "backups" / report["backup"]).exists(), "the backup it names is on disk")


class DoctorTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.fake = FakeOllama().start()
        self.addCleanup(self.fake.stop)
        self.box.set_env({"DGXQ_OLLAMA_URLS": self.fake.url})

    def test_report_covers_the_box_and_shows_residency(self):
        self.fake.resident["small:1b"] = 2**30
        self.box.meminfo(available_mb=50 * 1024)
        self.box.smi_state["apps"] = [[77, "ollama_runner", 900]]
        self.box.save_smi()
        report = doctor.report(self.store, self.box.home)
        names = {c["name"] for c in report["checks"]}
        for name in ("database", "gpu_health", "memory", "swap", "disk"):
            self.assertIn(name, names)
        self.assertEqual(report["resident"][self.fake.url], ["small:1b"])
        self.assertTrue(report["ok"])

    def test_unreachable_ollama_is_reported_not_hidden(self):
        self.box.set_env({"DGXQ_OLLAMA_URLS": "http://127.0.0.1:1"})
        report = doctor.report(self.store, self.box.home)
        failing = [c for c in report["checks"] if not c["ok"]]
        self.assertTrue(any("127.0.0.1:1" in c["name"] for c in failing))
        self.assertFalse(report["ok"])

    def test_foreign_gpu_user_is_listed(self):
        self.box.smi_state["apps"] = [[4242, "python", 3000]]
        self.box.save_smi()
        report = doctor.report(self.store, self.box.home)
        users = [c for c in report["checks"] if c["name"] == "gpu_users"][0]
        self.assertFalse(users["ok"])
        self.assertIn("python (pid 4242)", users["detail"])


class HttpSurfaceTest(QueueBase):
    """Events, pins and doctor over HTTP, and the CLI's JSON and exit codes against the same server."""

    def setUp(self):
        super().setUp()
        self.fake = FakeOllama().start()
        self.addCleanup(self.fake.stop)
        self.box.set_env({"DGXQ_OLLAMA_URLS": self.fake.url, "DGXQ_CONFIG_DIR": str(self.box.root / "config")})
        self.token = "test-token-value"
        self.janitor = Janitor(self.store, home=self.box.home)
        self.start()
        ctx = Context(self.store, self.worker, self.token, ["127.0.0.1"], janitor=self.janitor,
                      home=self.box.home)
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.ctx = ctx
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        self.addCleanup(server.server_close)
        self.base = f"http://127.0.0.1:{server.server_address[1]}"
        self.box.set_env({"DGXQ_URL": self.base, "DGXQ_TOKEN": self.token})

    def call(self, method, path, body=None):
        import urllib.request
        req = urllib.request.Request(self.base + path, method=method,
                                     headers={"Authorization": f"Bearer {self.token}",
                                              "Content-Type": "application/json"},
                                     data=json.dumps(body).encode() if body is not None else None)
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.load(resp)

    def run_cli(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                code = cli.main(list(argv))
            except SystemExit as exc:
                code = exc.code
        return code, out.getvalue(), err.getvalue()

    def test_pin_survives_the_janitor_and_unpin_releases_it(self):
        self.fake.resident["small:1b"] = 2**30
        self.box.set_env({"DGXQ_JANITOR_GRACE_S": "0"})
        code, out, _ = self.run_cli("pin", "small:1b")
        self.assertEqual(code, 0)
        self.assertIn("pinned small:1b", out)
        self.assertEqual(self.call("GET", "/v1/pins")["pins"][0]["model"], "small:1b")
        self.janitor.sweep()
        self.janitor.sweep()
        self.assertIn("small:1b", self.fake.resident)
        code, out, _ = self.run_cli("unpin", "small:1b")
        self.assertIn("unpinned", out)
        self.janitor.sweep()
        self.janitor.sweep()
        self.assertEqual(self.fake.resident, {})

    def test_events_show_janitor_activity(self):
        self.fake.resident["small:1b"] = 2**30
        self.box.set_env({"DGXQ_JANITOR_GRACE_S": "0"})
        self.janitor.sweep()
        self.janitor.sweep()
        code, out, _ = self.run_cli("events", "--json")
        self.assertEqual(code, 0)
        data = json.loads(out)
        self.assertIn("janitor_unload", [e["kind"] for e in data["events"]])

    def test_doctor_json_schema_and_exit_code(self):
        code, out, _ = self.run_cli("doctor", "--json")
        data = json.loads(out)
        for key in ("ok", "checks", "lanes", "resident", "pins", "holds"):
            self.assertIn(key, data)
        self.assertEqual(code == 0, data["ok"])

    def test_status_json_carries_lanes_and_running_list(self):
        code, out, _ = self.run_cli("status", "--json")
        data = json.loads(out)
        self.assertEqual(code, 0)
        self.assertIn("lanes", data)
        self.assertIn("running_all", data)

    def test_missing_token_exits_noperm_with_message(self):
        self.box.set_env({"DGXQ_TOKEN": "", "DGXQ_TOKEN_FILE": str(self.box.root / "nope")})
        code, _, err = self.run_cli("status")
        self.assertEqual(code, 77)  # EX_NOPERM
        self.assertIn("no token", err)

    def test_pin_without_model_is_rejected(self):
        import urllib.error
        with self.assertRaises(urllib.error.HTTPError) as caught:
            self.call("POST", "/v1/pins", {"action": "pin"})
        self.assertEqual(caught.exception.code, 400)
        caught.exception.close()


if __name__ == "__main__":
    unittest.main()
