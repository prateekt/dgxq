"""0.6.0 security and storage: failed authentications are slowed per address, an absolute amend is retried safely
while a relative one is not, work/ stays under DGXQ_WORK_MAX_MB without touching a running job, the dashboard shows
what a watcher needs, and /v1/status reports the thermal state and the build SHA."""

import json
import os
import time
import urllib.request
from pathlib import Path

from dgxq import authlimit, workspace
from dgxq.cli import client
from support.base import QueueBase
from test_ergonomics import ADMIN, HttpQueue


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class FailureWindowTest(QueueBase):  # the window itself needs no server
    def test_the_fail_limit_blocks_until_the_window_ages_out(self):
        clock = FakeClock()
        window = authlimit.FailureWindow(limit=3, window_s=60, clock=clock)
        for _ in range(3):
            self.assertEqual(window.blocked("10.0.0.9"), 0.0)
            window.record("10.0.0.9")
        wait = window.blocked("10.0.0.9")
        self.assertGreater(wait, 0)
        self.assertLessEqual(wait, 60)
        self.assertEqual(window.blocked("10.0.0.10"), 0.0, "another address is not slowed")
        clock.now += 61
        self.assertEqual(window.blocked("10.0.0.9"), 0.0)

    def test_a_limit_of_zero_turns_it_off(self):
        window = authlimit.FailureWindow(limit=0, window_s=60, clock=FakeClock())
        for _ in range(100):
            window.record("x")
        self.assertEqual(window.blocked("x"), 0.0)

    def test_the_environment_sets_the_limit(self):
        os.environ["DGXQ_AUTH_FAIL_LIMIT"] = "5"
        os.environ["DGXQ_AUTH_FAIL_WINDOW_S"] = "30"
        self.addCleanup(os.environ.pop, "DGXQ_AUTH_FAIL_LIMIT", None)
        self.addCleanup(os.environ.pop, "DGXQ_AUTH_FAIL_WINDOW_S", None)
        window = authlimit.FailureWindow()
        self.assertEqual((window.limit, window.window_s), (5, 30.0))


class HttpSecurityTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.ctx.auth_failures = authlimit.FailureWindow(limit=3, window_s=60)

    def test_repeated_bad_tokens_get_429_with_retry_after_and_a_good_token_still_works(self):
        for _ in range(3):
            self.assertEqual(self.raw("GET", "/v1/status", token="wrong")[0], 401)
        code, text, headers = self.raw("GET", "/v1/status", token="wrong")
        self.assertEqual(code, 429, text)
        self.assertGreaterEqual(int(headers["Retry-After"]), 1)
        self.assertEqual(self.raw("GET", "/v1/status", token=ADMIN)[0], 200)

    def test_status_reports_the_thermal_state_and_the_build(self):
        status = json.loads(self.raw("GET", "/v1/status")[1])
        self.assertIn("thermal", status)
        self.assertTrue({"temp_c", "paused_jobs", "start_gate_closed"} <= set(status["thermal"]))
        self.assertIn("sha", status["daemon"])

    def test_the_dashboard_shows_timeout_risk_held_sessions_thermal_and_alerts(self):
        with urllib.request.urlopen(self.base + "/dashboard", timeout=10) as resp:
            html = resp.read().decode()
        for needle in ("at risk", "HELD", "temperature", "recent warnings and alerts", "limit left"):
            self.assertIn(needle, html)


class RepeatTest(QueueBase):
    def test_absolute_amends_are_safe_to_repeat_relative_ones_are_not(self):
        amend = "/v1/jobs/4/amend"
        self.assertTrue(client.repeat_is_harmless("POST", amend, {"timeout": 7200.0}))
        self.assertTrue(client.repeat_is_harmless("POST", amend, {"priority": 3, "reason": "x"}))
        self.assertTrue(client.repeat_is_harmless("POST", amend, {"max_wait": 600.0}))
        self.assertFalse(client.repeat_is_harmless("POST", amend, {"extend_by": 3600.0}))
        self.assertFalse(client.repeat_is_harmless("POST", amend, {"bump": -1}))
        self.assertFalse(client.repeat_is_harmless("POST", amend, {"timeout": 1, "extend_by": 2}))
        self.assertFalse(client.repeat_is_harmless("POST", amend, {"colour": "red"}), "an unknown field is not known safe")
        self.assertFalse(client.repeat_is_harmless("POST", "/v1/jobs", {"argv": ["true"]}))
        self.assertTrue(client.repeat_is_harmless("POST", "/v1/jobs", {"argv": ["true"], "idem_key": "k"}))


class WorkCapTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.home = Path(self.box.home)

    def make_worktree(self, job_id, kilobytes, mtime):
        work = workspace.work_dir(self.home, job_id)
        work.mkdir(parents=True, exist_ok=True)
        (work / "data.bin").write_bytes(b"x" * (kilobytes * 1024))
        os.utime(work, (mtime, mtime))
        return work

    def test_over_the_cap_the_longest_finished_worktrees_go_and_a_running_job_stays(self):
        # Cap 1 MB. Running 600 KB + three finished at 300 KB = 1500 KB: the oldest finished goes (1200 KB, still
        # over), then the next (900 KB, fits). The newest finished one survives; the running one is never touched.
        now = time.time()
        self.box.set_env({"DGXQ_WORK_MAX_MB": "1"})
        running = self.store.submit(argv=["sleep", "1"], label="running")
        self.store.claim(running)
        self.make_worktree(running, 600, now - 10_000)  # oldest, but running: never evicted
        self.make_worktree(101, 300, now - 3000)
        self.make_worktree(102, 300, now - 2000)
        self.make_worktree(103, 300, now - 100)
        report = workspace.sweep(self.home, self.store, now=now)
        self.assertEqual(report["worktrees_evicted"], 2)
        self.assertFalse(workspace.work_dir(self.home, 101).exists())
        self.assertFalse(workspace.work_dir(self.home, 102).exists())
        self.assertTrue(workspace.work_dir(self.home, 103).exists(), "the newest finished one fits under the cap")
        self.assertTrue(workspace.work_dir(self.home, running).exists())

    def test_without_a_cap_nothing_is_evicted_for_size(self):
        now = time.time()
        self.box.set_env({"DGXQ_WORK_MAX_MB": "0"})
        self.make_worktree(201, 2000, now - 100)
        report = workspace.sweep(self.home, self.store, now=now)
        self.assertNotIn("worktrees_evicted", report)
        self.assertTrue(workspace.work_dir(self.home, 201).exists())
