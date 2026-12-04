"""Held sessions: a stack kept until its agent releases it, without stopping the queue, with results and metrics.

Also the advice agents get about containers not outliving a job: a note when they submit, a note when containers
were removed, and a reminder when a session is about to end.
"""

import json
import sys
import time
import unittest
from pathlib import Path

from dgxq import preflight, report, sessions
from dgxq.cli.client import describe, held_text, teardown_note
from dgxq.server import validate_submission
from support.base import wait_for
from test_ergonomics import HttpQueue

PY = sys.executable
HOLD = {"hold": True, "reason": "airflow live test", "ttl_s": 120}


class HoldValidationTest(unittest.TestCase):
    def test_a_hold_needs_a_reason_and_has_no_idle_limit(self):
        spec = sessions.validate_session({"hold": True, "reason": "  live test  "})
        self.assertEqual(spec["reason"], "live test")
        self.assertTrue(spec["hold"])
        self.assertEqual(spec["ttl_s"], sessions.DEFAULT_HOLD_TTL_S)
        for bad in ({"hold": True}, {"hold": True, "reason": ""}, {"hold": True, "reason": "x" * 201},
                    {"hold": True, "reason": "r", "idle_s": 60}, {"hold": "yes", "reason": "r"},
                    {"hold": True, "reason": "r", "ttl_s": sessions.DEFAULT_HOLD_MAX_TTL_S + 1},
                    {"hold": True, "reason": "r", "ttl_s": True}, {"reason": "r"}):
            with self.assertRaises(ValueError, msg=bad):
                sessions.validate_session(bad)

    def test_a_hold_runs_only_in_the_no_gpu_lane(self):
        ok = validate_submission({"kind": "light", "session": dict(HOLD)})
        self.assertEqual(ok["kind"], "light")
        self.assertTrue(ok["session"]["hold"])
        for kind in ("gpu", "bench"):
            with self.assertRaises(ValueError, msg=kind):
                validate_submission({"kind": kind, "session": dict(HOLD)})
        with self.assertRaises(ValueError):
            validate_submission({"kind": "light", "session": {"idle_s": 60, "ttl_s": 300}})  # a normal one is gpu

    def test_the_longest_hold_can_be_set_by_the_operator(self):
        import os
        old = os.environ.get("DGXQ_SESSION_HOLD_MAX_S")
        os.environ["DGXQ_SESSION_HOLD_MAX_S"] = "7200"
        try:
            with self.assertRaises(ValueError):
                sessions.validate_session({"hold": True, "reason": "r", "ttl_s": 7201})
            self.assertEqual(sessions.validate_session({"hold": True, "reason": "r", "ttl_s": 7200})["ttl_s"], 7200.0)
        finally:
            if old is None:
                os.environ.pop("DGXQ_SESSION_HOLD_MAX_S")
            else:
                os.environ["DGXQ_SESSION_HOLD_MAX_S"] = old


class HeldSessionTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.box.set_env({"DGXQ_SESSION_MIN_IDLE_S": "0.2", "DGXQ_SESSION_MIN_TTL_S": "0.5"})
        self.dir = Path(self.box.home) / "proj"
        self.dir.mkdir()

    def hold(self, *extra, ttl="120s"):
        code, out, err = self.run_cli("session", "start", "--hold", "--reason", "airflow live test", "--ttl", ttl,
                                      "-l", "held", "--cwd", str(self.dir), "--wait", *extra)
        self.assertEqual(code, 0, err)
        return int(out.strip()), err

    def test_a_hold_stays_open_with_nobody_using_it_and_ends_when_released(self):
        self.start()
        sid, err = self.hold()
        self.assertIn("removed when it ends", err)  # the agent is told, at once, that containers do not outlive it
        self.assertIn(f"dgxq session end {sid}", err)
        job = self.store.get(sid)
        self.assertEqual(job["kind"], "light")
        self.assertTrue(job["session"]["hold"])
        time.sleep(1.5)  # a normal session would be closed by now (the shortest idle limit here is 0.2 s)
        job = self.store.get(sid)
        self.assertEqual(job["state"], "running")
        info = job["metrics"]["session"]
        self.assertTrue(info["hold"] and info["ready"])
        self.assertIsNone(info["idle_left_s"])
        self.assertEqual(info["reason"], "airflow live test")

        code, out, _ = self.run_cli("status")
        self.assertIn("HELD until released (airflow live test", out)

        code, out, err = self.run_cli("session", "end", str(sid))
        self.assertEqual(code, 0, err)
        self.assertIn("done", out)
        self.assertIn(f"dgxq report {sid}", err)  # the way to the results and metrics
        self.assertEqual(self.store.get(sid)["state"], "done")

    def test_a_hold_never_blocks_the_gpu_or_uses_up_the_light_lane(self):
        self.start()
        first, _ = self.hold()
        second, _ = self.hold()  # two held sessions: the limit is two
        gpu = self.done(self.submit([PY, "-c", "print('gpu-ok')"], label="gpu"), timeout=20)
        self.assertEqual(gpu["state"], "done")
        # The light lane holds two jobs at once. Both must run beside the two holds.
        a = self.submit(["sleep", "0.6"], kind="light", label="l1")
        b = self.submit(["sleep", "0.6"], kind="light", label="l2")
        ja, jb = self.done(a), self.done(b)
        self.assertEqual((ja["state"], jb["state"]), ("done", "done"))
        self.assertLess(max(ja["started_at"], jb["started_at"]), min(ja["ended_at"], jb["ended_at"]),
                        "the two light jobs should overlap: holds must not use the light slots")
        for sid in (first, second):
            self.assertEqual(self.store.get(sid)["state"], "running")
            self.run_cli("session", "end", str(sid))

    def test_a_queued_bench_runs_beside_a_hold_instead_of_stalling_the_queue(self):
        self.start()
        sid, _ = self.hold()
        bench = self.submit(["sleep", "0.4"], kind="bench", label="bench")
        behind = self.submit(["sleep", "0.2"], kind="light", label="behind-bench")
        self.assertEqual(self.done(bench, timeout=30)["state"], "done")
        self.assertEqual(self.done(behind, timeout=30)["state"], "done")
        self.assertEqual(self.store.get(sid)["state"], "running")
        self.run_cli("session", "end", str(sid))

    def test_a_hold_starts_no_new_step_while_a_bench_runs(self):
        self.start()
        sid, _ = self.hold()
        bench = self.submit(["sleep", "1.5"], kind="bench", label="bench")
        wait_for(lambda: self.store.get(bench)["state"] == "running")
        step = self.store.add_session_step(sid, ["true"])
        self.worker.session_wake.set()
        time.sleep(0.6)
        self.assertEqual(self.store.get_session_step(step["id"])["state"], "queued")
        self.done(bench, timeout=30)
        wait_for(lambda: self.store.get_session_step(step["id"])["state"] == "done", timeout=20)
        self.run_cli("session", "end", str(sid))

    def test_one_owner_may_hold_only_so_many_sessions(self):
        self.box.set_env({"DGXQ_SESSION_HOLD_MAX_ACTIVE": "1"})
        self.start()
        sid, _ = self.hold()
        code, _, err = self.run_cli("session", "start", "--hold", "--reason", "another", "--cwd", str(self.dir))
        self.assertNotEqual(code, 0)
        self.assertIn("already holds 1 session", err)
        self.run_cli("session", "end", str(sid))
        wait_for(lambda: self.store.get(sid)["state"] == "done")
        code, out_id, err = self.run_cli("session", "start", "--hold", "--reason", "again", "--cwd", str(self.dir))
        self.assertEqual(code, 0, err)
        out_id = out_id.strip()  # releasing one makes room
        self.run_cli("session", "end", out_id)

    def test_the_cli_refuses_a_hold_without_a_reason_and_a_reason_without_a_hold(self):
        self.start()
        code, _, err = self.run_cli("session", "start", "--hold", "--cwd", str(self.dir))
        self.assertNotEqual(code, 0)
        self.assertIn("--reason", err)
        code, _, err = self.run_cli("session", "start", "--reason", "x", "--cwd", str(self.dir))
        self.assertNotEqual(code, 0)
        self.assertIn("--hold", err)
        code, _, err = self.run_cli("session", "start", "--hold", "--reason", "x", "--idle", "1m",
                                    "--cwd", str(self.dir))
        self.assertNotEqual(code, 0)
        self.assertIn("no idle close", err)

    def test_steps_and_holds_between_them_are_timed_and_reported(self):
        self.start()
        sid, _ = self.hold("--timed")
        code, out, _ = self.run_cli("session", "exec", str(sid), "--", PY, "-c", "print('extracted-ok')")
        self.assertEqual(code, 0)
        self.assertIn("extracted-ok", out)
        code, _, _ = self.run_cli("session", "exec", str(sid), "--", PY, "-c", "import sys; sys.exit(4)")
        self.assertEqual(code, 4)
        self.run_cli("session", "end", str(sid))
        self.done(sid)
        code, out, _ = self.run_cli("report", str(sid))
        self.assertEqual(code, 0)
        self.assertIn("held until released (airflow live test)", out)
        self.assertIn("## Steps", out)
        self.assertIn("| 1 | done |", out)
        self.assertIn("| 2 | failed (exit 4) |", out)
        self.assertIn("step-001 ", out)  # the stage table: every step is a stage
        self.assertIn("held", out)
        code, out, _ = self.run_cli("report", str(sid), "--json")
        data = json.loads(out)
        self.assertTrue(data["session"]["hold"])
        self.assertEqual([s["seq"] for s in data["session"]["steps"]], [1, 2])
        self.assertTrue(all(s["duration_s"] is not None for s in data["session"]["steps"]))

    def test_the_event_before_a_hold_expires_says_to_extract_now(self):
        self.start()
        sid = self.submit([], kind="light", label="short-hold",
                          session={"idle_s": 3.0, "ttl_s": 3.0, "hold": True, "reason": "expiry test"})
        job = self.done(sid, timeout=30)
        self.assertEqual(job["state"], "failed")
        self.assertIn("TTL", job["reason"])
        events = [e for e in self.store.events(limit=200) if e["kind"] == "hold_expiring"]
        self.assertTrue(events, "an event must warn before a hold ends")
        self.assertIn("extract what you need", events[0]["message"])

    def test_a_late_step_reminds_the_agent_the_session_is_ending(self):
        self.start()
        sid = self.submit([], kind="light", label="ending",
                          session={"idle_s": 60.0, "ttl_s": 60.0, "hold": True, "reason": "reminder test"})
        wait_for(lambda: ((self.store.get(sid)["metrics"].get("session") or {}).get("ready")))
        code, _, err = self.run_cli("session", "exec", str(sid), "--", PY, "-c", "print(1)")
        self.assertEqual(code, 0)
        self.assertIn("ends in", err)  # 60 s is inside the 15 minute warning window
        self.assertIn("Extract what you need now", err)
        self.run_cli("session", "end", str(sid))


class AdviceTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.dir = Path(self.box.home) / "proj"
        self.dir.mkdir()

    def dry_run(self, script, *extra):
        return self.run_cli("submit", "--dry-run", "--no-gpu", "--cwd", str(self.dir), *extra, "--",
                            "bash", "-lc", script)

    def test_starting_containers_without_a_way_to_keep_results_gets_a_note(self):
        code, out, err = self.dry_run("echo docker compose up -d")
        self.assertEqual(code, 0, err)
        self.assertIn("note: this job starts containers", err)
        self.assertIn("$DGXQ_JOB_DIR", err)
        self.assertIn("session start --hold --reason", err)

    def test_declaring_a_collect_or_a_stack_silences_the_container_note(self):
        code, _, err = self.dry_run("echo docker compose up -d", "--collect", "api:/tmp/out.txt")
        self.assertEqual(code, 0, err)
        self.assertNotIn("starts containers", err)

    def test_a_job_that_is_only_a_long_sleep_is_pointed_at_a_held_session(self):
        code, _, err = self.dry_run("echo ready; sleep 10800")
        self.assertEqual(code, 0, err)
        self.assertIn("this job just waits", err)
        self.assertIn("session start --hold --reason", err)
        code, _, err = self.dry_run("sleep 5")
        self.assertNotIn("just waits", err)

    def test_notes_reach_a_real_submit_and_json_output_stays_valid(self):
        code, out, err = self.run_cli("submit", "--json", "--no-gpu", "--cwd", str(self.dir), "--",
                                      "bash", "-lc", "echo docker run -d x")
        self.assertEqual(code, 0, err)
        self.assertIn("starts containers", err)
        data = json.loads(out)  # stdout is still one JSON document, the note is also in it as "notes"
        self.assertIn("starts containers", data["notes"][0])

    def test_advice_covers_scripts_and_never_a_session_or_a_bench(self):
        (self.dir / "up.sh").write_text("#!/bin/sh\ndocker compose -f x.yaml up -d\n")
        notes = preflight.advise({"argv": ["bash", "up.sh"], "cwd": str(self.dir), "kind": "light"})
        self.assertEqual(len(notes), 1)
        self.assertEqual(preflight.advise({"argv": [], "session": {"hold": True}, "kind": "light"}), [])
        self.assertEqual(preflight.advise({"argv": ["bash", "up.sh"], "cwd": str(self.dir), "kind": "bench"}), [])
        self.assertEqual(preflight.advise({"argv": ["bash", "nope.sh"], "cwd": str(self.dir)}), [])

    def test_sleep_lengths_are_read_in_every_unit(self):
        self.assertEqual(preflight._sleep_seconds("sleep 2h"), 7200)
        self.assertEqual(preflight._sleep_seconds("sleep 30m && sleep 5"), 1800)
        self.assertEqual(preflight._sleep_seconds("sleep 90"), 90)
        self.assertEqual(preflight._sleep_seconds("sleep infinity"), float("inf"))
        self.assertEqual(preflight._sleep_seconds("echo sleeping"), 0.0)


class TeardownNoteTest(unittest.TestCase):
    JOB = {"id": 41, "argv": ["x"], "project": "p", "owner": "o", "priority": 0,
           "metrics": {"reaper": {"removed": ["p-api-1", "p-web-1"]}}}

    def test_removed_containers_are_named_with_the_way_to_their_logs(self):
        note = teardown_note(self.JOB)
        self.assertIn("removed 2 container(s)", note)
        self.assertIn("p-api-1", note)
        self.assertIn("dgxq artifacts 41", note)
        self.assertIn("--hold", note)

    def test_nothing_removed_means_no_note(self):
        self.assertIsNone(teardown_note({"id": 1, "metrics": {}}))
        self.assertIsNone(teardown_note({"id": 1, "metrics": {"reaper": {"removed": []}}}))

    def test_a_long_list_is_shortened(self):
        job = {"id": 2, "metrics": {"reaper": {"removed": [f"c{i}" for i in range(10)]}}}
        self.assertIn("and 4 more", teardown_note(job))

    def test_a_held_session_says_so_in_status_text(self):
        job = {"id": 5, "label": "h", "kind": "light", "project": "p", "owner": "o", "priority": 0,
               "session": {"hold": True, "reason": "live test"}, "metrics": {"session": {"ttl_left_s": 7500}}}
        self.assertIn("HELD until released (live test, 2h05m left)", held_text(job))
        self.assertIn("HELD until released", describe(job))
        self.assertEqual(held_text({"id": 6, "session": {"idle_s": 60}}), "")

    def test_the_report_lists_the_removed_containers_and_the_steps(self):
        job = {**self.JOB, "state": "done", "exit_code": 0, "kind": "light", "label": "h",
               "session": {"hold": True, "reason": "live test", "ttl_s": 600.0, "idle_s": 600.0},
               "steps": [{"seq": 1, "state": "done", "exit_code": 0, "argv": ["docker", "cp", "a", "b"],
                          "started_at": 10.0, "ended_at": 12.5}],
               "queued_at": 1.0, "started_at": 2.0, "ended_at": 20.0, "run_started_at": 2.0}
        text = report.render(job)
        self.assertIn("held until released (live test)", text)
        self.assertIn("| 1 | done | 2.5s | `docker cp a b` |", text)
        self.assertIn("removed 2 container(s) the job started", text)
        self.assertIn("dgxq artifacts 41", text)


if __name__ == "__main__":
    unittest.main()
