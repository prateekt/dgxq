"""Changing a job after it was submitted: more time for a queued or running job, and a new priority for a queued one.

The rules (who may change what, and how far) are tested on the pure plan and on the HTTP surface. The part that
matters most is tested end to end: a job that would be killed at its limit survives it when its owner asks for more.
"""

import json
import os
import sys
import time
import unittest

from dgxq import amend, auth, fairness
from dgxq.amend import AmendError
from support.base import wait_for
from test_ergonomics import ADMIN, HttpQueue

PY = sys.executable
H = 3600.0


def queued(**kw):
    job = {"id": 7, "state": "queued", "kind": "gpu", "priority": 0, "timeout": None, "max_wait": None,
           "metrics": {}, "owner": "alice", "label": "ingest", "argv": ["true"], "session": {}}
    job.update(kw)
    return job


def running(**kw):
    job = queued(state="running", timeout=7 * H, metrics={"timeout": {"limit_s": 7 * H}})
    job.update(kw)
    return job


class PlanTest(unittest.TestCase):
    def test_more_time_for_a_running_job_adds_to_its_current_limit(self):
        change = amend.plan(running(), {"extend_by": 2 * H}, admin=False)
        self.assertEqual(change, {"timeout": {"from": 7 * H, "to": 9 * H}})

    def test_the_running_limit_comes_from_what_the_worker_is_enforcing(self):
        # The lane default (a bench has one) never appears in the job's own column; the worker publishes it.
        job = running(timeout=None, kind="bench", metrics={"timeout": {"limit_s": 4 * H}})
        self.assertEqual(amend.effective_limit(job), 4 * H)
        self.assertEqual(amend.plan(job, {"extend_by": H}, admin=False)["timeout"]["to"], 5 * H)

    def test_a_running_job_limit_can_only_grow(self):
        for body in ({"timeout": 6 * H}, {"timeout": 7 * H + 0.0, "extend_by": 1}):
            with self.assertRaises(AmendError):
                amend.plan(running(), body, admin=True)
        with self.assertRaises(AmendError) as caught:
            amend.plan(running(), {"timeout": H}, admin=True)
        self.assertEqual(caught.exception.status, 409)
        self.assertIn("cancel", str(caught.exception))

    def test_asking_for_the_limit_it_already_has_changes_nothing(self):
        self.assertEqual(amend.plan(running(), {"timeout": 7 * H}, admin=False), {})

    def test_a_job_with_no_limit_has_nothing_to_extend(self):
        with self.assertRaises(AmendError) as caught:
            amend.plan(queued(), {"extend_by": H}, admin=False)
        self.assertEqual(caught.exception.status, 409)
        with self.assertRaises(AmendError):  # and a limit cannot be bolted onto a job already running without one
            amend.plan(running(timeout=None, metrics={}), {"timeout": H}, admin=True)

    def test_a_queued_job_may_have_its_limit_set_either_way(self):
        job = queued(timeout=4 * H)
        self.assertEqual(amend.plan(job, {"timeout": 2 * H}, admin=False)["timeout"]["to"], 2 * H)
        self.assertEqual(amend.plan(queued(), {"timeout": 2 * H}, admin=False)["timeout"],
                         {"from": None, "to": 2 * H})

    def test_an_owner_cannot_go_past_the_longest_limit_but_the_admin_can_force_it(self):
        with self.assertRaises(AmendError):
            amend.plan(running(), {"extend_by": 49 * H}, admin=False)
        with self.assertRaises(AmendError) as caught:
            amend.plan(running(), {"extend_by": 49 * H, "force": True}, admin=False)
        self.assertEqual(caught.exception.status, 403)  # force is the admin's
        self.assertEqual(amend.plan(running(), {"extend_by": 49 * H, "force": True}, admin=True)["timeout"]["to"],
                         56 * H)

    def test_the_longest_limit_is_set_by_the_operator(self):
        os.environ["DGXQ_MAX_TIMEOUT_S"] = str(8 * H)
        self.addCleanup(os.environ.pop, "DGXQ_MAX_TIMEOUT_S")
        self.assertEqual(amend.plan(running(), {"extend_by": H}, admin=False)["timeout"]["to"], 8 * H)
        with self.assertRaises(AmendError):
            amend.plan(running(), {"extend_by": 2 * H}, admin=False)

    def test_a_job_that_is_over_the_cap_may_still_be_shortened(self):
        job = queued(timeout=100 * H)
        self.assertEqual(amend.plan(job, {"timeout": 60 * H}, admin=False)["timeout"]["to"], 60 * H)

    def test_a_finished_job_cannot_be_changed(self):
        for state in ("done", "failed", "cancelled", "lost"):
            with self.assertRaises(AmendError) as caught:
                amend.plan(queued(state=state), {"extend_by": 1}, admin=True)
            self.assertEqual(caught.exception.status, 409)

    def test_a_session_has_a_ttl_not_a_timeout(self):
        with self.assertRaises(AmendError) as caught:
            amend.plan(running(session={"ttl_s": 600}), {"extend_by": H}, admin=True)
        self.assertIn("ttl", str(caught.exception))

    def test_priority_is_set_or_bumped_on_a_queued_job_only(self):
        self.assertEqual(amend.plan(queued(priority=2), {"priority": 5}, admin=False),
                         {"priority": {"from": 2, "to": 5}})
        self.assertEqual(amend.plan(queued(priority=2), {"bump": -3}, admin=False),
                         {"priority": {"from": 2, "to": -1}})
        with self.assertRaises(AmendError) as caught:
            amend.plan(running(), {"priority": 5}, admin=True)
        self.assertEqual(caught.exception.status, 409)

    def test_an_owner_cannot_raise_priority_past_the_cap_but_can_always_lower_it(self):
        with self.assertRaises(AmendError):
            amend.plan(queued(), {"priority": 11}, admin=False)
        self.assertEqual(amend.plan(queued(), {"priority": 10}, admin=False)["priority"]["to"], 10)
        self.assertEqual(amend.plan(queued(priority=50), {"priority": 20}, admin=False)["priority"]["to"], 20)
        self.assertEqual(amend.plan(queued(), {"priority": 50, "force": True}, admin=True)["priority"]["to"], 50)
        with self.assertRaises(AmendError):
            amend.plan(queued(), {"priority": amend.MIN_PRIORITY - 1}, admin=True)

    def test_max_wait_is_for_a_job_that_is_still_waiting(self):
        self.assertEqual(amend.plan(queued(max_wait=600), {"max_wait": 3600}, admin=False)["max_wait"],
                         {"from": 600, "to": 3600.0})
        with self.assertRaises(AmendError):
            amend.plan(running(), {"max_wait": 3600}, admin=True)

    def test_bad_requests_are_refused_with_a_reason(self):
        for body in ({}, {"reason": "why"}, {"extend_by": 0}, {"extend_by": -5}, {"extend_by": "2h"},
                     {"extend_by": True}, {"extend_by": float("inf")}, {"timeout": 5, "extend_by": 5},
                     {"priority": 1.5}, {"priority": 1, "bump": 1}, {"priority": "high"}, {"unknown": 1},
                     {"extend_by": 5, "reason": "x" * 201}, {"extend_by": 5, "force": "yes"}):
            with self.assertRaises(AmendError, msg=body) as caught:
                amend.plan(running(), body, admin=True)
            self.assertEqual(caught.exception.status, 400, body)


class StoreTest(HttpQueue):
    def test_a_change_is_written_recorded_and_announced(self):
        job_id = self.store.submit(argv=["true"], label="ingest", owner="alice", timeout=H, priority=1)
        out = amend.apply(self.store, job_id, {"extend_by": H, "bump": 2, "reason": "bigger set"},
                          who="alice", admin=False)
        self.assertTrue(out["changed"])
        job = self.store.get(job_id)
        self.assertEqual((job["timeout"], job["priority"]), (2 * H, 3))
        record = job["metrics"]["amendments"][-1]
        self.assertEqual((record["by"], record["reason"]), ("alice", "bigger set"))
        self.assertEqual(record["changes"]["timeout"], {"from": H, "to": 2 * H})
        event = next(e for e in self.store.events() if e["kind"] == "job_amended")
        self.assertIn("job #%d ingest" % job_id, event["message"])
        self.assertIn("alice", event["message"])

    def test_nothing_is_written_when_nothing_changes(self):
        job_id = self.store.submit(argv=["true"], owner="alice", timeout=H)
        out = amend.apply(self.store, job_id, {"timeout": H}, who="alice", admin=False)
        self.assertFalse(out["changed"])
        self.assertNotIn("amendments", self.store.get(job_id)["metrics"])
        self.assertFalse([e for e in self.store.events() if e["kind"] == "job_amended"])

    def test_only_the_owner_or_the_admin_may_change_a_job(self):
        job_id = self.store.submit(argv=["true"], owner="alice", timeout=H)
        with self.assertRaises(AmendError) as caught:
            amend.apply(self.store, job_id, {"extend_by": H}, who="bob", admin=False)
        self.assertEqual(caught.exception.status, 403)
        self.assertEqual(self.store.get(job_id)["timeout"], H)
        amend.apply(self.store, job_id, {"extend_by": H}, who="admin", admin=True)
        self.assertEqual(self.store.get(job_id)["timeout"], 2 * H)

    def test_a_job_that_does_not_exist_is_a_404(self):
        with self.assertRaises(AmendError) as caught:
            amend.apply(self.store, 999, {"extend_by": H}, who="admin", admin=True)
        self.assertEqual(caught.exception.status, 404)

    def test_an_owner_is_stopped_after_too_many_changes_and_the_admin_is_not(self):
        os.environ["DGXQ_MAX_AMENDMENTS"] = "3"
        self.addCleanup(os.environ.pop, "DGXQ_MAX_AMENDMENTS")
        job_id = self.store.submit(argv=["true"], owner="alice", timeout=H)
        for _ in range(3):
            amend.apply(self.store, job_id, {"extend_by": 60}, who="alice", admin=False)
        with self.assertRaises(AmendError) as caught:
            amend.apply(self.store, job_id, {"extend_by": 60}, who="alice", admin=False)
        self.assertEqual(caught.exception.status, 429)
        amend.apply(self.store, job_id, {"extend_by": 60}, who="admin", admin=True)
        self.assertEqual(self.store.get(job_id)["timeout"], H + 240)

    def test_the_history_keeps_only_the_latest_changes(self):
        job_id = self.store.submit(argv=["true"], owner="admin", timeout=H)
        for _ in range(amend.HISTORY_KEEP + 5):
            amend.apply(self.store, job_id, {"extend_by": 1}, who="admin", admin=True)
        self.assertEqual(len(self.store.get(job_id)["metrics"]["amendments"]), amend.HISTORY_KEEP)

    def test_a_retry_inherits_the_extended_limit(self):
        job_id = self.store.submit(argv=["true"], owner="alice", timeout=H)
        amend.apply(self.store, job_id, {"extend_by": 2 * H}, who="alice", admin=False)
        self.assertEqual(self.store.get(job_id)["timeout"], 3 * H)  # `dgxq retry` copies this column


class PriorityOrderTest(HttpQueue):
    def test_changing_priority_reorders_the_queue_and_shows_the_effective_value(self):
        self.store.set_control("paused")  # keep both jobs queued
        first = self.store.submit(argv=["true"], label="first", owner="alice")
        second = self.store.submit(argv=["true"], label="second", owner="bob")
        self.assertEqual([j["id"] for j in self.store.queued()], [first, second])
        amend.apply(self.store, second, {"bump": 3, "reason": "blocking a release"}, who="bob", admin=False)
        order = self.store.queued()
        self.assertEqual([j["id"] for j in order], [second, first])
        self.assertEqual([j["effective_priority"] for j in order], [3, 0])

    def test_waiting_adds_to_the_effective_priority_on_top_of_a_manual_change(self):
        os.environ["DGXQ_AGING_S"] = "100"
        self.addCleanup(os.environ.pop, "DGXQ_AGING_S")
        job = {"priority": 2, "queued_at": 1000.0}
        self.assertEqual(fairness.level(job, 1350.0, fairness.aging_s()), 5)

    def test_a_bumped_job_starts_before_one_that_was_queued_earlier(self):
        self.store.set_control("paused")
        blocker = self.store.submit(argv=["true"], label="blocker")
        early = self.store.submit(argv=["true"], label="early")
        late = self.store.submit(argv=["true"], label="late")
        self.store.update(blocker, state="cancelled", ended_at=time.time())
        amend.apply(self.store, late, {"priority": 4}, who="admin", admin=True)
        self.store.set_control("open")
        self.start()
        late_job, early_job = self.done(late), self.done(early)
        self.assertLessEqual(late_job["started_at"], early_job["started_at"])


class RunningLimitTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.box.set_env({"DGXQ_TIMEOUT_WARN_S": "1"})

    def test_a_job_that_would_be_killed_at_its_limit_survives_when_extended(self):
        self.start()
        job_id = self.submit(["sleep", "4"], label="long", timeout=2.0, owner="alice")
        wait_for(lambda: self.store.get(job_id)["state"] == "running")
        wait_for(lambda: self.store.get(job_id)["metrics"].get("timeout"))
        out = amend.apply(self.store, job_id, {"extend_by": 5, "reason": "set is bigger"}, who="alice", admin=False)
        self.assertEqual(out["changes"]["timeout"], {"from": 2.0, "to": 7.0})
        job = self.done(job_id, timeout=30)
        self.assertEqual((job["state"], job["exit_code"]), ("done", 0), job.get("reason"))
        self.assertGreater(job["run_s"], 3.5)
        self.assertEqual(job["metrics"]["timeout"]["limit_s"], 7.0)

    def test_the_same_job_is_stopped_at_its_limit_when_nobody_asks(self):
        self.start()
        job = self.done(self.submit(["sleep", "5"], label="long", timeout=1.5), timeout=30)
        self.assertEqual(job["state"], "failed")
        self.assertIn("timeout after 1.5s", job["reason"])

    def test_status_shows_the_limit_and_how_long_is_left(self):
        self.start()
        job_id = self.submit(["sleep", "3"], label="long", timeout=60.0)
        wait_for(lambda: self.store.get(job_id)["metrics"].get("timeout"))
        time.sleep(0.6)
        job = self.store.get(job_id)
        self.assertEqual(job["timeout_s"], 60.0)
        self.assertLess(job["timeout_remaining_s"], 60.0)
        code, out, _ = self.run_cli("status")
        line = next(l for l in out.splitlines() if l.startswith("RUNNING"))
        self.assertIn("limit 1m00s", line)
        self.assertIn("left", line)

    def test_a_job_near_its_limit_raises_one_warning_that_says_how_to_extend(self):
        self.start()
        job_id = self.submit(["sleep", "3"], label="warned", timeout=2.5)
        wait_for(lambda: any(e["kind"] == "timeout_expiring" for e in self.store.events()), timeout=15)
        event = next(e for e in self.store.events() if e["kind"] == "timeout_expiring")
        self.assertIn(f"dgxq extend {job_id}", event["message"])
        self.assertEqual(event["data"]["job"], job_id)
        self.done(job_id, timeout=30)
        self.assertEqual(len([e for e in self.store.events(limit=500) if e["kind"] == "timeout_expiring"]), 1)

    def test_an_extension_re_arms_the_warning_for_the_new_limit(self):
        self.start()
        job_id = self.submit(["sleep", "4"], label="rearm", timeout=2.5)
        wait_for(lambda: any(e["kind"] == "timeout_expiring" for e in self.store.events()), timeout=15)
        amend.apply(self.store, job_id, {"extend_by": 2.0}, who="admin", admin=True)
        wait_for(lambda: len([e for e in self.store.events(limit=500) if e["kind"] == "timeout_expiring"]) == 2,
                 timeout=15)
        job = self.done(job_id, timeout=30)
        self.assertEqual(job["state"], "done", job.get("reason"))

    def test_at_risk_is_flagged_when_progress_says_the_job_will_overrun(self):
        job_id = self.store.submit(argv=["sleep", "1"], label="slow")
        now = self.store.clock()
        self.store.update(job_id, state="running", started_at=now - 100, run_started_at=now - 100,
                          progress={"percent": 10.0, "updated_at": now}, metrics={"timeout": {"limit_s": 300.0}})
        job = self.store.get(job_id)
        self.assertTrue(job["timeout_at_risk"])  # 10% in 100 s: about 900 s more, and 200 s left
        self.store.update(job_id, progress={"percent": 60.0, "updated_at": now})
        self.assertFalse(self.store.get(job_id)["timeout_at_risk"])
        self.store.update(job_id, progress={"percent": 10.0, "updated_at": self.store.clock()})
        code, out, _ = self.run_cli("status")
        self.assertIn(f"dgxq extend {job_id}", out)


class AmendHttpTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.alice = auth.create(self.box.home, "alice")
        self.bob = auth.create(self.box.home, "bob")

    def amend(self, job_id, body, token=ADMIN):
        code, text, _ = self.raw("POST", f"/v1/jobs/{job_id}/amend", body, token=token)
        return code, json.loads(text)

    def test_the_daemon_says_it_can_amend(self):
        status = json.loads(self.raw("GET", "/v1/status")[1])
        self.assertIn("amend", status["daemon"]["capabilities"])

    def test_the_owner_extends_a_queued_job_and_gets_the_new_numbers_back(self):
        self.store.set_control("paused")
        job_id = self.store.submit(argv=["true"], owner="alice", timeout=H, label="x")
        code, body = self.amend(job_id, {"extend_by": H, "reason": "bigger"}, token=self.alice)
        self.assertEqual(code, 200, body)
        self.assertTrue(body["changed"])
        self.assertEqual(body["changes"]["timeout"], {"from": H, "to": 2 * H})
        self.assertEqual(body["job"]["timeout"], 2 * H)
        self.assertEqual(body["job"]["env"], {})

    def test_another_owner_is_refused_and_nothing_changes(self):
        self.store.set_control("paused")
        job_id = self.store.submit(argv=["true"], owner="alice", timeout=H)
        code, body = self.amend(job_id, {"extend_by": H}, token=self.bob)
        self.assertEqual(code, 403)
        self.assertEqual(self.store.get(job_id)["timeout"], H)

    def test_an_owner_cannot_force_but_the_admin_can(self):
        self.store.set_control("paused")
        job_id = self.store.submit(argv=["true"], owner="alice", timeout=H)
        self.assertEqual(self.amend(job_id, {"extend_by": 60 * H}, token=self.alice)[0], 400)
        self.assertEqual(self.amend(job_id, {"extend_by": 60 * H, "force": True}, token=self.alice)[0], 403)
        self.assertEqual(self.amend(job_id, {"extend_by": 60 * H, "force": True})[0], 200)
        self.assertEqual(self.store.get(job_id)["timeout"], 61 * H)

    def test_status_codes(self):
        self.store.set_control("paused")
        job_id = self.store.submit(argv=["true"], owner="alice", timeout=H)
        self.assertEqual(self.amend(job_id, {})[0], 400)
        self.assertEqual(self.amend(job_id, {"colour": "red"})[0], 400)
        self.assertEqual(self.amend(999, {"extend_by": 5})[0], 404)
        self.assertEqual(self.raw("POST", f"/v1/jobs/{job_id}/amend", None, token="nope")[0], 401)
        self.store.update(job_id, state="done", ended_at=time.time())
        self.assertEqual(self.amend(job_id, {"extend_by": 5})[0], 409)

    def test_a_new_priority_wakes_the_scheduler(self):
        self.store.set_control("paused")
        job_id = self.store.submit(argv=["true"], owner="alice")
        self.worker.wake.clear()
        self.assertEqual(self.amend(job_id, {"priority": 3}, token=self.alice)[0], 200)
        self.assertTrue(self.worker.wake.is_set())


class AmendCliTest(HttpQueue):
    def test_extend_adds_time_and_says_what_it_did(self):
        self.store.set_control("paused")
        job_id = self.store.submit(argv=["true"], timeout=7200.0)
        code, out, err = self.run_cli("extend", str(job_id), "--by", "2h", "--reason", "more files")
        self.assertEqual(code, 0, err)
        self.assertIn(f"#{job_id}: timeout 2h00m -> 4h00m", out)
        self.assertEqual(self.store.get(job_id)["timeout"], 4 * H * 1.0)
        self.assertEqual(self.store.get(job_id)["metrics"]["amendments"][-1]["reason"], "more files")

    def test_extend_to_is_safe_to_repeat(self):
        self.store.set_control("paused")
        job_id = self.store.submit(argv=["true"], timeout=7200.0)
        self.assertEqual(self.run_cli("extend", str(job_id), "--to", "10h")[0], 0)
        code, out, _ = self.run_cli("extend", str(job_id), "--to", "10h")
        self.assertEqual(code, 0)
        self.assertIn("nothing changed", out)
        self.assertEqual(self.store.get(job_id)["timeout"], 10 * H)

    def test_extend_inside_a_job_uses_the_current_job(self):
        self.store.set_control("paused")
        job_id = self.store.submit(argv=["true"], timeout=3600.0)
        self.box.set_env({"DGXQ_JOB_ID": str(job_id)})
        code, out, err = self.run_cli("extend", "--by", "30m")
        self.assertEqual(code, 0, err)
        self.assertEqual(self.store.get(job_id)["timeout"], 5400.0)

    def test_extend_outside_a_job_needs_an_id_and_an_amount(self):
        self.box.set_env({"DGXQ_JOB_ID": ""})
        self.assertEqual(self.run_cli("extend", "--by", "1h")[0], 2)
        self.assertEqual(self.run_cli("extend", "5")[0], 2)

    def test_a_refusal_exits_with_the_reason(self):
        job_id = self.store.submit(argv=["true"], timeout=3600.0)
        self.store.update(job_id, state="running", started_at=time.time())
        code, _, err = self.run_cli("extend", str(job_id), "--to", "10m")
        self.assertEqual(code, 2)
        self.assertIn("can only grow", err)
        code, _, err = self.run_cli("extend", "999", "--by", "1h")
        self.assertEqual(code, 66)

    def test_priority_sets_or_bumps_and_reports_the_position(self):
        self.store.set_control("paused")
        first = self.store.submit(argv=["true"], label="first")
        second = self.store.submit(argv=["true"], label="second")
        code, out, err = self.run_cli("priority", str(second), "--by", "2", "--reason", "release blocker")
        self.assertEqual(code, 0, err)
        self.assertIn(f"#{second}: priority 0 -> 2 (queue position 1)", out)
        code, out, _ = self.run_cli("priority", str(second), "0")
        self.assertIn("priority 2 -> 0", out)
        code, out, _ = self.run_cli("priority", str(first), "--by", "-3")
        self.assertEqual(code, 0)
        self.assertEqual(self.store.get(first)["priority"], -3)

    def test_priority_needs_one_of_a_value_or_by(self):
        job_id = self.store.submit(argv=["true"])
        self.assertEqual(self.run_cli("priority", str(job_id))[0], 2)
        self.assertEqual(self.run_cli("priority", str(job_id), "1", "--by", "1")[0], 2)

    def test_status_shows_when_waiting_has_raised_a_jobs_priority(self):
        os.environ["DGXQ_AGING_S"] = "1"
        self.addCleanup(os.environ.pop, "DGXQ_AGING_S")
        self.store.set_control("paused")
        job_id = self.store.submit(argv=["true"], label="old")
        self.store.update(job_id, queued_at=self.store.clock() - 5)
        code, out, _ = self.run_cli("status")
        line = next(l for l in out.splitlines() if l.startswith("QUEUED"))
        self.assertIn("prio 0", line)
        self.assertIn("(effective 5)", line)

    def test_an_older_daemon_is_refused_before_anything_is_sent(self):
        from unittest import mock
        job_id = self.store.submit(argv=["true"], timeout=60.0)
        status = {"daemon": {"version": "0.4", "capabilities": ["lanes"]}}
        with mock.patch("dgxq.cli.client.call_api", return_value=status):
            code, _, err = self.run_cli("extend", str(job_id), "--by", "1h")
        self.assertEqual(code, 78)
        self.assertEqual(self.store.get(job_id)["timeout"], 60.0)


if __name__ == "__main__":
    unittest.main()
