"""Stack leases (phase 10 #7): a job's compose stack is brought up for it and taken down only by the last user."""

import json
import unittest
from pathlib import Path
from unittest import mock

from dgxq import stacks, workspace
from dgxq.server import validate_submission
from support.base import QueueBase
from support.fake_ollama import FakeOllama

from test_provenance import Repo
from test_workspace import commit


def stack(project="p", file="compose.yaml", wait=30):
    return {"file": file, "project": project, "wait": wait}


class ValidateTest(unittest.TestCase):
    def test_a_stack_request_is_checked_whatever_the_client_sent(self):
        self.assertEqual(stacks.validate({"file": "c.yaml", "project": "plato-privacy"}, False),
                         {"file": "c.yaml", "project": "plato-privacy", "wait": 300.0,
                          "recreate": False, "allow_partial": False, "build": False})
        for bad in ({"file": "", "project": "p"}, {"file": "-f", "project": "p"}, {"file": "c", "project": "Bad Name"},
                    {"file": "c", "project": "-x"}, {"file": "c", "project": "p", "wait": 1},
                    {"file": "c", "project": "p", "wait": 99999}, {"file": "c", "project": None}):
            with self.assertRaises(ValueError, msg=bad):
                stacks.validate(bad, False)
        with self.assertRaises(ValueError):
            stacks.validate({"file": "/etc/c.yaml", "project": "p"}, True)  # a checkout's file stays inside it
        with self.assertRaises(ValueError):
            stacks.validate({"file": "../c.yaml", "project": "p"}, True)
        stacks.validate({"file": "/srv/c.yaml", "project": "p"}, False)  # without a checkout an absolute path is fine

    def test_the_server_applies_it(self):
        ok = validate_submission({"argv": ["true"], "stack": {"file": "c.yaml", "project": "p"}})
        self.assertEqual(ok["stack"]["project"], "p")
        with self.assertRaises(ValueError):
            validate_submission({"argv": ["true"], "stack": "nope"})


class IsUpWhenComposeCannotReadTest(unittest.TestCase):
    def test_a_running_project_is_seen_through_docker_when_compose_cannot_parse_the_file(self):
        with mock.patch.object(stacks.docker, "compose_rows", return_value=None), \
                mock.patch.object(stacks.docker, "project_running", return_value=True):
            self.assertEqual(stacks._is_up("p", "c.yaml"), (False, True, True))

    def test_a_stopped_project_is_down_and_docker_answered(self):
        with mock.patch.object(stacks.docker, "compose_rows", return_value=None), \
                mock.patch.object(stacks.docker, "project_running", return_value=False):
            self.assertEqual(stacks._is_up("p", "c.yaml"), (False, False, True))

    def test_docker_unreachable_is_unknown(self):
        with mock.patch.object(stacks.docker, "compose_rows", return_value=None), \
                mock.patch.object(stacks.docker, "project_running", return_value=None):
            self.assertEqual(stacks._is_up("p", "c.yaml"), (False, False, False))


class StackBase(QueueBase):
    def setUp(self):
        super().setUp()
        self.home = Path(self.box.home)
        self.box.set_env({"DGXQ_BASELINE_S": "0.2"})
        self.dir = self.home / "proj"
        self.dir.mkdir()
        (self.dir / "compose.yaml").write_text("services: {}\n")
        self.web = self.box.add_container("p-web", image="app:1", running=False, project="p")

    def docker(self):
        return json.loads((self.box.root / "docker_state.json").read_text())

    def calls(self):
        return self.docker().get("calls", [])

    def running_names(self):
        return sorted(c["name"] for c in self.docker()["containers"] if c["running"])

    def set_docker(self, **values):
        self.box.docker_state.update(values)
        self.box.save_docker()

    def run_job(self, argv=("true",), **kw):
        if self.worker.ident is None:
            self.start()
        kw.setdefault("cwd", str(self.dir))
        return self.done(self.submit(list(argv), **kw), timeout=60)


class StackJobTest(StackBase):
    def test_the_stack_is_up_and_healthy_while_the_job_runs_and_down_after(self):
        job = self.run_job(["sh", "-c", "$DGXQ_DOCKER ps -q"], stack=stack())
        self.assertEqual(job["state"], "done", job.get("reason"))
        self.assertIn("id-p-web", (self.home / "logs" / f"{job['id']}.log").read_text(), "running during the job")
        self.assertEqual(self.calls(), [["up", "p"], ["down", "p"]])
        self.assertEqual(self.running_names(), [])
        info = job["metrics"]["stack"]
        self.assertEqual((info["project"], info["started_now"], info["owned"]), ("p", True, True))
        self.assertEqual(job["metrics"]["reaper"]["stack"]["action"], "stopped")
        self.assertIn("stack_s", job["metrics"]["phases"])
        self.assertIsNone(stacks.read_state(self.home, "p"), "no ownership record left behind")

    def test_a_stack_that_was_already_running_is_used_and_never_stopped(self):
        self.box.docker_state["containers"][-1]["running"] = True
        self.box.save_docker()
        job = self.run_job(stack=stack())
        self.assertEqual(job["state"], "done", job.get("reason"))
        self.assertEqual(self.calls(), [], "neither started nor stopped")
        self.assertEqual(self.running_names(), ["p-web"])
        self.assertFalse(job["metrics"]["stack"]["owned"])
        self.assertEqual(job["metrics"]["reaper"]["stack"]["action"], "left")

    def test_a_partly_running_stack_is_refused_by_default(self):
        # One service runs; a leftover init container is not healthy. Overnight jobs must not inherit that.
        self.box.docker_state["containers"][-1]["running"] = True
        self.box.add_container("p-init", image="app:1", running=False, project="p")
        self.box.save_docker()
        job = self.run_job(stack=stack())
        self.assertEqual((job["state"], job["tag"]), ("failed", "setup_failure"))
        self.assertIn("only partly running", job["reason"])
        self.assertEqual(self.calls(), [], "refused before any compose up/down")

    def test_allow_partial_reuses_a_partly_running_stack(self):
        self.box.docker_state["containers"][-1]["running"] = True
        self.box.add_container("p-init", image="app:1", running=False, project="p")
        self.box.save_docker()
        job = self.run_job(stack={**stack(), "allow_partial": True})
        self.assertEqual(job["state"], "done", job.get("reason"))
        self.assertEqual(self.calls(), [], "no up and no down over an explicitly allowed partial stack")
        self.assertTrue(job["metrics"]["stack"]["partial"])
        self.assertFalse(job["metrics"]["stack"]["owned"])

    def test_jobs_in_a_row_keep_the_stack_up_until_the_last_one_ends(self):
        self.start()
        first = self.submit(["true"], cwd=str(self.dir), stack=stack())
        second = self.submit(["true"], cwd=str(self.dir), stack=stack())
        third = self.submit(["true"], cwd=str(self.dir), stack=stack())
        for job_id in (first, second, third):
            self.assertEqual(self.done(job_id, timeout=60)["state"], "done")
        self.assertEqual(self.calls(), [["up", "p"], ["down", "p"]], "one up, one down, for three jobs")
        self.assertEqual(self.store.get(second)["metrics"]["stack"]["started_now"], False)
        self.assertTrue(self.store.get(second)["metrics"]["stack"]["owned"], "the stack, not the job, owns it")
        self.assertEqual(self.store.get(first)["metrics"]["reaper"]["stack"]["action"], "kept")
        self.assertEqual(self.store.get(third)["metrics"]["reaper"]["stack"]["action"], "stopped")

    def test_jobs_with_other_stacks_do_not_keep_this_one_up(self):
        self.box.add_container("q-db", image="db:1", running=False, project="q")
        self.start()
        a = self.submit(["true"], cwd=str(self.dir), stack=stack("p"))
        b = self.submit(["true"], cwd=str(self.dir), stack=stack("q"))
        self.done(a, timeout=60); self.done(b, timeout=60)
        self.assertEqual(self.calls(), [["up", "p"], ["down", "p"], ["up", "q"], ["down", "q"]])

    def test_a_stack_that_will_not_start_fails_the_job_clearly_and_is_cleaned_up(self):
        self.set_docker(fail_up=True)
        job = self.run_job(["touch", "ran"], stack=stack())
        self.assertEqual((job["state"], job["tag"]), ("failed", "setup_failure"))
        self.assertIn("bringing up stack p failed", job["reason"])
        self.assertIn("pull access denied", job["reason"], "the cause, not just the failure")
        self.assertFalse((self.dir / "ran").exists(), "the job itself never ran")
        self.assertEqual(self.calls(), [["up", "p"], ["down", "p"]], "a half-started stack is removed")
        self.assertIsNone(stacks.read_state(self.home, "p"))

    def test_a_missing_compose_file_fails_the_job(self):
        job = self.run_job(stack=stack(file="nope.yaml"))
        self.assertEqual((job["state"], job["tag"]), ("failed", "setup_failure"))
        self.assertIn("compose file not found", job["reason"])
        self.assertEqual(self.calls(), [])

    def test_the_compose_file_comes_from_the_checkout(self):
        repo = Repo(self)
        commit(repo, "deploy/compose.yaml", "services: {}\n", "compose")
        job = self.run_job(cwd=None, checkout={"repo": str(repo.path), "ref": "main", "pr": None},
                           stack=stack(file="deploy/compose.yaml"))
        self.assertEqual(job["state"], "done", job.get("reason"))
        self.assertTrue(job["metrics"]["stack"]["file"].startswith(job["metrics"]["workspace"]["worktree"]))
        self.assertEqual(self.calls(), [["up", "p"], ["down", "p"]])

    def test_a_teardown_that_breaks_does_not_turn_a_good_job_into_a_failed_one(self):
        with mock.patch.object(stacks, "release", side_effect=RuntimeError("docker is stuck")):
            job = self.run_job(stack=stack())
        self.assertEqual(job["state"], "done")
        self.assertEqual(job["metrics"]["reaper"]["stack"]["action"], "failed")
        kinds = [e["kind"] for e in self.store.events(0, 100)]
        self.assertIn("stack_teardown_failed", kinds)

    def test_cancelling_while_it_comes_up_stops_it_again(self):
        job_id = self.store.submit(argv=["touch", "ran"], label="t", cwd=str(self.dir), stack=stack())
        self.store.request_cancel(job_id)
        self.start()
        job = self.done(job_id, timeout=60)
        self.assertEqual(job["state"], "cancelled")
        self.assertFalse((self.dir / "ran").exists())
        self.assertEqual(self.running_names(), [], "nothing left running for a job that never ran")


class AcquireTest(StackBase):
    def test_a_different_compose_file_is_refused_while_a_running_job_holds_the_stack(self):
        holder = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=stack())
        self.store.update(holder, state="running")
        info = stacks.acquire(self.home, self.store, holder, stack(), self.dir)
        self.assertTrue(info["started_now"])
        (self.dir / "other.yaml").write_text("services: {a: {}}\n")
        other = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=stack(file="other.yaml"))
        with self.assertRaises(stacks.StackError) as caught:
            stacks.acquire(self.home, self.store, other, stack(file="other.yaml"), self.dir)
        self.assertIn(f"job {holder}", str(caught.exception))

    def test_the_same_compose_file_joins_it(self):
        holder = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=stack())
        self.store.update(holder, state="running")
        stacks.acquire(self.home, self.store, holder, stack(), self.dir)
        joiner = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=stack())
        info = stacks.acquire(self.home, self.store, joiner, stack(), self.dir)
        self.assertEqual((info["started_now"], info["owned"]), (False, True))

    def test_the_listing_shows_who_needs_each_stack(self):
        job = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=stack())
        self.store.update(job, state="running")
        stacks.acquire(self.home, self.store, job, stack(), self.dir)
        rows = stacks.listing(self.home, self.store)
        self.assertEqual([(r["project"], r["started_by_dgxq"], [h["id"] for h in r["holders"]]) for r in rows],
                         [("p", True, [job])])

    def test_one_shot_init_container_exiting_zero_still_brings_stack_up(self):
        job = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=stack())
        rows_after = [
            {"Service": "ollama-init", "State": "exited", "ExitCode": 0, "Health": ""},
            {"Service": "api", "State": "running", "Health": "healthy"},
        ]
        with mock.patch.object(stacks, "missing_images", return_value=[]), \
             mock.patch.object(stacks.docker, "compose_full", return_value=(1, "", "container p-ollama-init-1 exited (0)")), \
             mock.patch.object(stacks.docker, "compose_rows", side_effect=[[], rows_after]):
            info = stacks.acquire(self.home, self.store, job, stack(), self.dir)
        self.assertTrue(info["started_now"])
        self.assertTrue(info["owned"])

    def test_one_shot_init_wait_fails_and_tears_down_when_another_service_is_unhealthy(self):
        job = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=stack())
        rows_bad = [
            {"Service": "ollama-init", "State": "exited", "ExitCode": 0, "Health": ""},
            {"Service": "api", "State": "running", "Health": "unhealthy"},
        ]
        # host_contract / missing_images may call compose_full("config"); keep that off the up/down list.
        with mock.patch.object(stacks, "missing_images", return_value=[]), \
             mock.patch.object(stacks, "host_contract_problems", return_value=[]), \
             mock.patch.object(stacks.docker, "compose_full", side_effect=[
                 (1, "", "container p-ollama-init-1 exited (0)"),
                 (0, "", ""),  # compose down
             ]) as full_mock, mock.patch.object(stacks.docker, "compose_rows", side_effect=[[], rows_bad]):
            with self.assertRaises(stacks.StackError) as caught:
                stacks.acquire(self.home, self.store, job, stack(), self.dir)
        self.assertIn("api is unhealthy", str(caught.exception))
        self.assertEqual(full_mock.call_args_list[-1].args[2], "down")

    def test_one_shot_init_wait_fails_on_nonzero_exit_and_timeout(self):
        rows_crash = [{"Service": "migrate", "State": "exited", "ExitCode": 2, "Health": ""}]
        with mock.patch.object(stacks.docker, "compose_rows", return_value=rows_crash):
            ok, why = stacks._wait_after_init_exit("p", "c.yaml", 10**12)
        self.assertFalse(ok)
        self.assertIn("migrate exited (exit 2)", why)
        rows_starting = [{"Service": "api", "State": "running", "Health": "starting"}]
        with mock.patch.object(stacks.docker, "compose_rows", return_value=rows_starting):
            ok, why = stacks._wait_after_init_exit("p", "c.yaml", 0.0)
        self.assertFalse(ok)
        self.assertIn("timed out waiting for", why)


class OrphanTest(StackBase):
    def test_a_stack_nobody_needs_is_taken_down_by_the_sweep_only_if_dgxq_started_it(self):
        self.box.add_container("mine-web", image="a", running=True, project="mine")
        self.box.add_container("theirs-web", image="a", running=True, project="theirs")
        stacks._write_state(self.home, "mine", {"project": "mine", "file": str(self.dir / "compose.yaml"),
                                                "started_by_dgxq": True, "compose_sha256": "x"})
        stacks._write_state(self.home, "theirs", {"project": "theirs", "file": str(self.dir / "compose.yaml"),
                                                  "started_by_dgxq": False, "compose_sha256": "x"})
        gone = stacks.sweep_orphans(self.home, self.store)
        self.assertEqual(sorted((g["project"], g["action"]) for g in gone), [("mine", "stopped"), ("theirs", "left")])
        self.assertEqual(self.running_names(), ["theirs-web"], "the person's own stack keeps running")

    def test_a_stack_a_queued_job_still_needs_is_kept(self):
        self.box.add_container("mine-web", image="a", running=True, project="mine")
        stacks._write_state(self.home, "mine", {"project": "mine", "file": str(self.dir / "compose.yaml"),
                                                "started_by_dgxq": True, "compose_sha256": "x"})
        self.store.submit(argv=["true"], label="t", stack=stack("mine"))
        self.assertEqual(stacks.sweep_orphans(self.home, self.store), [])
        self.assertIn("mine-web", self.running_names())

    def test_the_janitor_runs_it_and_records_an_event(self):
        from dgxq.reaper import Janitor
        self.box.add_container("mine-web", image="a", running=True, project="mine")
        stacks._write_state(self.home, "mine", {"project": "mine", "file": str(self.dir / "compose.yaml"),
                                                "started_by_dgxq": True, "compose_sha256": "x"})
        Janitor(self.store, home=self.home).sweep_stacks()
        self.assertEqual(self.running_names(), [])
        self.assertIn("stack_stopped", [e["kind"] for e in self.store.events(0, 50)])

    def test_the_janitor_leaves_stacks_alone_while_a_bench_runs(self):
        from dgxq.reaper import Janitor
        self.box.add_container("mine-web", image="a", running=True, project="mine")
        stacks._write_state(self.home, "mine", {"project": "mine", "file": str(self.dir / "compose.yaml"),
                                                "started_by_dgxq": True, "compose_sha256": "x"})
        bench = self.store.submit(argv=["true"], label="b", kind="bench")
        self.store.update(bench, state="running")
        self.assertEqual(Janitor(self.store, home=self.home).sweep_stacks(), [])
        self.assertEqual(self.running_names(), ["mine-web"])


class BenchStackTest(StackBase):
    def setUp(self):
        super().setUp()
        self.fake = FakeOllama().start()
        self.addCleanup(self.fake.stop)
        self.box.set_env({"DGXQ_OLLAMA_URLS": self.fake.url, "DGXQ_BASELINE_S": "0.2", "DGXQ_BENCH_WAIT_S": "1"})
        self.box.smi_state.update({"power_w": 30.0, "util": 80, "apps": [], "throttle": "0x0"})
        self.box.save_smi()

    def test_a_bench_is_not_made_noisy_by_the_stack_it_asked_for(self):
        job = self.run_job(kind="bench", stack=stack(), bench_wait=1)
        self.assertEqual(job["state"], "done", job.get("reason"))
        quiet = job["metrics"]["bench"]["quiet"]
        self.assertTrue(quiet["quiet"], quiet)

    def test_another_stack_still_makes_it_noisy(self):
        self.box.add_container("intruder-web", image="a", running=True, project="intruder")
        job = self.run_job(kind="bench", stack=stack(), bench_wait=1)
        offenders = job["metrics"]["bench"]["quiet"]["offenders"]
        self.assertTrue(any("intruder" in o for o in offenders), offenders)
        self.assertFalse(any("compose project p " in o for o in offenders))


if __name__ == "__main__":
    unittest.main()
