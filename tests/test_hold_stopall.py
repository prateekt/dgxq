"""Phase 10 #1: a human hold (agent starts wait, queued jobs are kept, reason shown in status) and stop-all with cleanup.

The hold is the only thing that stops the queue from starting work on purpose, so it is tested against the real
scheduler and the real HTTP surface, including who may set it.
"""

import json
import time
import unittest

from dgxq import auth, cli
from dgxq.reaper import Janitor
from test_ergonomics import HttpQueue, ADMIN
from support.base import wait_for


class ParseDurationTest(unittest.TestCase):
    def test_units(self):
        self.assertEqual(cli.parse_duration("45s"), 45)
        self.assertEqual(cli.parse_duration("90m"), 5400)
        self.assertEqual(cli.parse_duration("3h"), 10800)
        self.assertEqual(cli.parse_duration("2d"), 172800)
        self.assertEqual(cli.parse_duration("30"), 1800, "a bare number is minutes")
        self.assertEqual(cli.parse_duration(" 1.5h "), 5400)

    def test_bad_durations_are_rejected(self):
        import argparse
        for bad in ("", "abc", "3x", "0h", "-2h"):
            with self.subTest(bad=bad), self.assertRaises(argparse.ArgumentTypeError):
                cli.parse_duration(bad)


class HoldSchedulerTest(HttpQueue):
    def test_a_hold_keeps_queued_jobs_waiting_until_released(self):
        self.start()
        self.store.set_hold("DONT MESS WITH IT", 3600, by="admin")
        job = self.submit(["true"], label="waits")
        time.sleep(0.4)
        self.assertEqual(self.store.get(job)["state"], "queued", "agents must queue behind a hold")
        self.assertTrue(self.store.release_hold())
        self.assertEqual(self.done(job)["state"], "done")

    def test_an_expired_hold_is_ignored(self):
        self.store.kv_set("hold", json.dumps({"reason": "old", "since": 0, "until": 1.0, "by": None}))
        self.assertIsNone(self.store.hold())
        self.start()
        self.assertEqual(self.done(self.submit(["true"], label="free"))["state"], "done")

    def test_a_hold_needs_a_reason(self):
        with self.assertRaises(ValueError):
            self.store.set_hold("   ", 60)

    def test_held_queue_still_accepts_submissions(self):
        self.store.set_hold("busy", 3600)
        code, out, _ = self.run_cli("submit", "-l", "later", "--", "true")
        self.assertEqual(code, 0)
        self.assertEqual(self.store.get(int(out))["state"], "queued")


class HoldApiTest(HttpQueue):
    def test_status_shows_the_reason(self):
        self.store.set_hold("DONT MESS WITH IT", 3600, by="admin")
        status, text, _ = self.raw("GET", "/v1/status")
        self.assertIn("DONT MESS WITH IT", text)
        code, out, _ = self.run_cli("status")
        self.assertIn("HOLD", out)
        self.assertIn("DONT MESS WITH IT", out)

    def test_only_the_admin_token_can_hold_or_release(self):
        owner = auth.create(self.box.home, "alice")
        status, text, _ = self.raw("POST", "/v1/hold", {"action": "set", "seconds": 60, "reason": "mine"},
                                   token=owner)
        self.assertEqual(status, 403)
        self.assertIsNone(self.store.hold())
        status, text, _ = self.raw("POST", "/v1/hold", {"action": "set", "seconds": 60, "reason": "mine"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(text)["hold"]["by"], "admin")

    def test_hold_cli_sets_and_releases(self):
        before = time.time()
        code, out, _ = self.run_cli("hold", "--for", "3h", "--reason", "Spark is mine")
        self.assertEqual(code, 0)
        held = self.store.hold()
        self.assertIsNotNone(held)
        self.assertAlmostEqual(held["until"], before + 10800, delta=5)
        code, out, _ = self.run_cli("hold", "--release")
        self.assertIn("released", out)
        self.assertIsNone(self.store.hold())

    def test_hold_cli_needs_duration_and_reason(self):
        code, _, err = self.run_cli("hold", "--reason", "no time")
        self.assertEqual(code, cli.EX_USAGE)
        code, _, err = self.run_cli("hold", "--for", "1h")
        self.assertEqual(code, cli.EX_USAGE)


class StopAllTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.ctx.janitor = Janitor(self.store, home=self.box.home)  # production always has one

    def test_stop_all_cancels_queued_and_running_and_cleans_up(self):
        self.start()
        running = self.submit(["sleep", "30"], label="long", kind="gpu")
        wait_for(lambda: self.store.get(running)["state"] == "running")
        queued = self.submit(["true"], label="behind")
        code, out, _ = self.run_cli("stop-all", "--cleanup", "--timeout", "30", "--json")
        self.assertEqual(code, 0, out)
        report = json.loads(out)
        self.assertIn(queued, report["cancelled"])
        self.assertIn(running, report["cancelling"])
        self.assertEqual(self.done(running, timeout=30)["state"], "cancelled")
        self.assertEqual(self.store.get(queued)["state"], "cancelled")
        self.assertEqual(report["running_left"], [])
        self.assertIsNotNone(report["cleanup"], "an empty box gets a janitor sweep")

    def test_stop_all_is_admin_only(self):
        owner = auth.create(self.box.home, "bob")
        job = self.store.submit(argv=["true"], label="x")
        status, text, _ = self.raw("POST", "/v1/stop-all", {"cleanup": False}, token=owner)
        self.assertEqual(status, 403)
        self.assertEqual(self.store.get(job)["state"], "queued")

    def test_stop_all_without_cleanup_does_not_wait(self):
        running = self.store.submit(argv=["sleep", "30"], label="long", kind="light")
        self.store.claim(running)
        status, text, _ = self.raw("POST", "/v1/stop-all", {"cleanup": False})
        report = json.loads(text)
        self.assertEqual(report["cleanup"], None)
        self.assertIn(running, report["cancelling"])
        self.store.finish(running, "cancelled", None, "test cleanup")


if __name__ == "__main__":
    unittest.main()
