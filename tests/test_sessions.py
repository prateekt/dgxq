"""Queued workflow sessions: multi-step exclusive runs with idle/TTL guardrails and clean teardown."""

import json
import sys
import unittest
from pathlib import Path

from dgxq import freeness, sessions
from dgxq.server import validate_submission
from support.base import wait_for
from test_ergonomics import HttpQueue

PY = sys.executable


class SessionValidationTest(unittest.TestCase):
    def test_validate_session_and_step(self):
        self.assertEqual(sessions.validate_session({}), {"idle_s": 180.0, "ttl_s": 1200.0})
        self.assertEqual(sessions.validate_session({"ttl_s": 60}), {"idle_s": 60.0, "ttl_s": 60.0})
        for bad in ("nope", {"idle_s": 1}, {"idle_s": True}, {"ttl_s": 99999}, {"idle_s": 300, "ttl_s": 60}):
            with self.assertRaises(ValueError, msg=bad):
                sessions.validate_session(bad)

        self.assertEqual(sessions.validate_step({"argv": ["echo", "hi"]})["argv"], ["echo", "hi"])
        for bad in ("nope", {}, {"argv": []}, {"argv": ["a\x00b"]}, {"argv": ["ok"], "cwd": "a\x00b"},
                    {"argv": ["ok"], "env": {"A": 1}}, {"argv": ["ok"], "timeout": -1}):
            with self.assertRaises(ValueError, msg=bad):
                sessions.validate_step(bad)

    def test_session_submission_must_be_gpu_lane(self):
        ok = validate_submission({"session": {"idle_s": 60, "ttl_s": 300}})
        self.assertEqual(ok["argv"], [])
        self.assertEqual(ok["session"], {"idle_s": 60.0, "ttl_s": 300.0})
        with self.assertRaises(ValueError):
            validate_submission({"kind": "bench", "session": {}})
        with self.assertRaises(ValueError):
            validate_submission({"kind": "light", "session": {}})


class SessionLifecycleTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.box.set_env({"DGXQ_SESSION_MIN_IDLE_S": "0.2", "DGXQ_SESSION_MIN_TTL_S": "0.5"})
        self.dir = Path(self.box.home) / "proj"
        self.dir.mkdir()
        (self.dir / "compose.yaml").write_text("services: {api: {}}\n")
        c = self.box.add_container("p-api-1", image="app:1", running=False, project="p")
        c["service"] = "api"
        c["logs"] = "session api ready\nhandled 2 requests\n"
        c["files"] = {"/tmp/summary.txt": "passed=2\n"}
        self.box.save_docker()

    def running_names(self):
        state = json.loads((self.box.root / "docker_state.json").read_text())
        return [c["name"] for c in state["containers"] if c["running"]]

    def test_full_multi_step_session_with_stack_and_post_teardown_artifacts(self):
        self.start()
        code, out, err = self.run_cli(
            "session", "start", "-l", "pr1548-debug", "--cwd", str(self.dir),
            "--needs-stack", "compose.yaml", "--stack-project", "p",
            "--collect", "api:/tmp/summary.txt", "--idle", "30s", "--ttl", "120s", "--wait",
        )
        self.assertEqual(code, 0, err)
        sid = int(out.strip())
        self.assertEqual(self.running_names(), ["p-api-1"])

        # While the session is open, `dgxq free` reports BUSY session.
        code, brief, _ = self.run_cli("free")
        self.assertEqual(code, freeness.EXIT_BUSY)
        self.assertIn(f"BUSY session #{sid} 'pr1548-debug'", brief)

        # Step 1 succeeds and writes state inside the session cwd.
        code, out, _ = self.run_cli("session", "exec", str(sid), "--", PY, "-c", "print('step1-ok')")
        self.assertEqual(code, 0)
        self.assertIn("step1-ok", out)

        # Step 2 fails, and the session STAYS open so the agent can debug and run step 3!
        code, _, _ = self.run_cli("session", "exec", str(sid), "--", PY, "-c", "import sys; print('oops'); sys.exit(3)")
        self.assertEqual(code, 3)
        self.assertEqual(self.running_names(), ["p-api-1"])

        # Step 3 runs in the same live session.
        code, out, _ = self.run_cli("session", "exec", str(sid), "--", PY, "-c", "import os; print(os.environ['DGXQ_SESSION_ID'])")
        self.assertEqual(code, 0)
        self.assertEqual(out.strip(), str(sid))

        # Another GPU job queued behind the session waits until the session ends.
        queued_next = self.submit([PY, "-c", "print('next-job')"], label="after-session")
        self.assertEqual(self.store.get(queued_next)["state"], "queued")

        # `session show` and `session list` show all 3 steps.
        code, show_out, _ = self.run_cli("session", "show", str(sid))
        self.assertEqual(code, 0)
        self.assertIn("step 001", show_out)
        self.assertIn("step 003", show_out)
        code, list_out, _ = self.run_cli("session", "list")
        self.assertEqual(code, 0)
        self.assertIn("pr1548-debug", list_out)

        # Closing the session tears down the stack, saves logs/collected files, and lets the next job run!
        code, end_out, _ = self.run_cli("session", "end", str(sid))
        self.assertEqual(code, 0)
        self.assertIn("done", end_out)
        self.assertEqual(self.running_names(), [])

        next_done = self.done(queued_next, timeout=30)
        self.assertEqual(next_done["state"], "done")

        # Container logs and collected files remain readable after teardown.
        code, log_out, _ = self.run_cli("artifacts", str(sid), "--cat", "containers/api.log")
        self.assertEqual(code, 0)
        self.assertIn("handled 2 requests", log_out)
        code, col_out, _ = self.run_cli("artifacts", str(sid), "--cat", "collected/api/summary.txt")
        self.assertEqual(code, 0)
        self.assertIn("passed=2", col_out)

    def test_idle_timeout_auto_closes_session_and_tears_down_stack(self):
        self.start()
        code, out, err = self.run_cli(
            "session", "start", "-l", "forgotten", "--cwd", str(self.dir),
            "--needs-stack", "compose.yaml", "--stack-project", "p",
            # Wide enough that the --wait poll sees the session open before it idles out on a loaded box.
            "--idle", "2s", "--ttl", "10s", "--wait",
        )
        self.assertEqual(code, 0, err)
        sid = int(out.strip())
        job = self.done(sid, timeout=15)
        self.assertEqual(job["state"], "done")
        self.assertIn("idle", job["reason"])
        self.assertEqual(self.running_names(), [])
        self.assertIn("session_idle_closed", [e["kind"] for e in self.store.events(limit=50)])

    def test_ttl_timeout_stops_active_step_and_tears_down_stack(self):
        self.start()
        code, out, err = self.run_cli(
            "session", "start", "-l", "short-ttl", "--cwd", str(self.dir),
            "--needs-stack", "compose.yaml", "--stack-project", "p",
            "--idle", "2s", "--ttl", "3s", "--wait",
        )
        self.assertEqual(code, 0, err)
        sid = int(out.strip())
        # Kick off a step that sleeps longer than the TTL.
        code, _, _ = self.run_cli("session", "exec", str(sid), "--no-wait", "--", PY, "-c", "import time; time.sleep(30)")
        self.assertEqual(code, 0)
        job = self.done(sid, timeout=15)
        self.assertEqual(job["state"], "failed")
        self.assertIn("TTL", job["reason"])
        self.assertEqual(self.running_names(), [])

    def test_step_timeout_and_missing_cwd_do_not_kill_the_session(self):
        self.start()
        code, out, _ = self.run_cli("session", "start", "-l", "step-errors", "--idle", "30s", "--ttl", "60s", "--wait")
        self.assertEqual(code, 0)
        sid = int(out.strip())

        code, _, err = self.run_cli("session", "exec", str(sid), "--timeout", "0.4", "--",
                                    PY, "-c", "import time; time.sleep(10)")
        self.assertNotEqual(code, 0)
        self.assertIn("timed out", err)

        code, _, _ = self.run_cli("session", "exec", str(sid), "--cwd", "/nonexistent/dgxq/dir", "--", "true")
        self.assertNotEqual(code, 0)

        code, _, _ = self.run_cli("session", "exec", str(sid), "--", "/nonexistent-dgxq-binary-xyz")
        self.assertEqual(code, 127)

        code, ok_out, _ = self.run_cli("session", "exec", str(sid), "--", PY, "-c", "print('still-alive')")
        self.assertEqual(code, 0)
        self.assertIn("still-alive", ok_out)

        self.assertEqual(self.run_cli("session", "end", str(sid))[0], 0)

    def test_ending_or_cancelling_a_session_mid_step_stops_the_step_cleanly(self):
        self.box.set_env({"DGXQ_SESSION_MIN_IDLE_S": "not-a-number"})
        self.assertEqual(sessions._env_float("DGXQ_SESSION_MIN_IDLE_S", 10.0), 10.0)
        self.box.set_env({"DGXQ_SESSION_MIN_IDLE_S": "0.2", "DGXQ_SESSION_MIN_TTL_S": "0.5"})
        self.start()

        # 1. `session end` while a step is running stops the step and closes the session.
        code, out, _ = self.run_cli("session", "start", "-l", "end-mid-step", "--idle", "30s", "--ttl", "60s", "--wait")
        self.assertEqual(code, 0)
        sid = int(out.strip())
        code, step_out, _ = self.run_cli("session", "exec", str(sid), "--no-wait", "--",
                                         PY, "-c", "import time; time.sleep(30)")
        self.assertEqual(code, 0)
        step_id = int(step_out.strip())
        wait_for(lambda: self.store.get_session_step(step_id)["state"] == "running")
        self.assertEqual(self.run_cli("session", "end", str(sid))[0], 0)
        self.assertEqual(self.store.get_session_step(step_id)["state"], "cancelled")
        self.assertEqual(self.store.get(sid)["state"], "done")

        # 2. `dgxq cancel` while a step is running cancels both the step and the session.
        code, out, _ = self.run_cli("session", "start", "-l", "cancel-mid-step", "--idle", "30s", "--ttl", "60s", "--wait")
        self.assertEqual(code, 0)
        sid2 = int(out.strip())
        code, step_out, _ = self.run_cli("session", "exec", str(sid2), "--no-wait", "--",
                                         PY, "-c", "import time; time.sleep(30)")
        self.assertEqual(code, 0)
        step_id2 = int(step_out.strip())
        wait_for(lambda: self.store.get_session_step(step_id2)["state"] == "running")
        self.assertEqual(self.run_cli("cancel", str(sid2))[0], 0)
        job2 = self.done(sid2, timeout=15)
        self.assertEqual(job2["state"], "cancelled")
        self.assertEqual(self.store.get_session_step(step_id2)["state"], "cancelled")

    def test_daemon_stop_hands_off_open_session_and_ends_in_flight_step(self):
        self.start()
        code, out, _ = self.run_cli("session", "start", "-l", "stop-mid-step", "--idle", "30s", "--ttl", "60s", "--wait")
        self.assertEqual(code, 0)
        sid = int(out.strip())
        code, step_out, _ = self.run_cli("session", "exec", str(sid), "--no-wait", "--",
                                         PY, "-c", "import time; time.sleep(30)")
        step_id = int(step_out.strip())
        wait_for(lambda: self.store.get_session_step(step_id)["state"] == "running")
        self.worker.stop()
        wait_for(lambda: self.store.get_session_step(step_id)["state"] in ("lost", "done", "failed", "cancelled"),
                 timeout=15)
        # Session itself hands off (stays running) so activate can resume the hold.
        self.assertEqual(self.store.get(sid)["state"], "running")
        self.assertEqual(self.store.get_session_step(step_id)["state"], "lost")
        self.assertTrue(any(e["kind"] == "job_handed_off" for e in self.store.events(limit=50)))

    def test_another_owner_cannot_exec_or_end_someone_elses_session(self):
        self.start()
        _, a, _ = self.raw("POST", "/v1/owners", {"name": "alice"})
        _, b, _ = self.raw("POST", "/v1/owners", {"name": "bob"})
        alice_tok, bob_tok = json.loads(a)["token"], json.loads(b)["token"]

        code, res, _ = self.raw("POST", "/v1/jobs", {"label": "alice-s", "session": {"idle_s": 30, "ttl_s": 60}},
                                token=alice_tok)
        self.assertEqual(code, 201)
        sid = json.loads(res)["id"]
        wait_for(lambda: ((self.store.get(sid).get("metrics") or {}).get("session") or {}).get("ready"))

        self.assertEqual(self.raw("POST", f"/v1/sessions/{sid}/exec", {"argv": ["true"]}, token=bob_tok)[0], 403)
        self.assertEqual(self.raw("POST", f"/v1/sessions/{sid}/end", {}, token=bob_tok)[0], 403)

        self.assertEqual(self.raw("POST", f"/v1/sessions/{sid}/end", {}, token=alice_tok)[0], 200)
        self.done(sid, timeout=15)

    def test_dry_run_preflight_works_for_session_start(self):
        code, out, _ = self.run_cli("session", "start", "--cwd", str(self.dir), "--dry-run")
        self.assertEqual(code, 0)
        self.assertIn("preflight ok", out)
        code, _, err = self.run_cli("session", "start", "--cwd", "/no/such/path/anywhere", "--dry-run")
        self.assertEqual(code, 2)
        self.assertIn("does not exist", err)


if __name__ == "__main__":
    unittest.main()
