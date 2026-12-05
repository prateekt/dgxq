"""Fast-fail triage and the --check preflight (phase 10 #12)."""

import os
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from dgxq import preflight, triage
from support.base import QueueBase, wait_for
from test_agent_safety import HttpQueue


def failed(tail="", reason=None, **kw):
    return {"state": "failed", "reason": reason, "reason_tail": tail, "exit_code": 1, **kw}


class TriageTest(unittest.TestCase):
    def kind(self, job):
        found = triage.classify(job)
        return found and found["kind"]

    def test_the_causes_the_log_makes_plain(self):
        cases = {
            "missing_package": "Traceback...\nModuleNotFoundError: No module named 'torch'",
            "out_of_memory": "torch.OutOfMemoryError: CUDA out of memory. Tried to allocate 2 GiB",
            "not_found": "FileNotFoundError: [Errno 2] No such file or directory: '/Users/me/data.json'",
            "port_in_use": "OSError: [Errno 98] Address already in use",
            "disk_full": "OSError: [Errno 28] No space left on device",
            "service_down": "requests.exceptions.ConnectionError: ConnectionRefusedError(111)",
            "gpu_error": "NVIDIA-SMI has failed because it couldn't communicate with the NVIDIA driver",
            "syntax_error": "  File \"x.py\", line 3\nSyntaxError: invalid syntax",
        }
        for kind, tail in cases.items():
            self.assertEqual(self.kind(failed(tail)), kind, tail)

    def test_the_summary_names_the_thing(self):
        self.assertEqual(triage.classify(failed("ModuleNotFoundError: No module named 'numpy.core'"))["summary"],
                         "missing Python package numpy.core")
        self.assertIn("/Users/me/data.json", triage.classify(failed(
            "FileNotFoundError: [Errno 2] No such file or directory: '/Users/me/data.json'"))["summary"])
        self.assertIn("not-a-tool", triage.classify(failed("bash: line 1: not-a-tool: command not found"))["summary"])

    def test_a_reason_set_by_the_queue_wins_over_the_log(self):
        job = failed("ModuleNotFoundError: No module named 'x'", reason="workspace: ref 'nope' not found")
        self.assertEqual(self.kind(job), "workspace")
        self.assertEqual(self.kind(failed("", reason="preflight check: command not found: foo")), "preflight")
        self.assertEqual(self.kind(failed("", reason="timed out after 60s")), "timeout")
        self.assertEqual(self.kind({"state": "lost", "reason": "lost in a daemon restart"}), "lost")

    def test_it_never_guesses(self):
        self.assertIsNone(triage.classify(failed("it just did not work")))
        self.assertIsNone(triage.classify({"state": "done", "reason_tail": "ModuleNotFoundError: No module named 'x'"}))
        self.assertIsNone(triage.classify({"state": "running"}))

    def test_exit_137_is_named_only_when_the_log_says_nothing_else(self):
        self.assertEqual(self.kind(failed("", exit_code=137)), "killed")
        self.assertEqual(self.kind(failed("CUDA out of memory", exit_code=137)), "out_of_memory")

    def test_a_fast_failure_with_no_clue_still_says_so(self):
        job = failed("", tag="setup_failure")
        found = triage.classify(job)
        self.assertEqual((found["kind"], found["fast"]), ("setup", True))
        self.assertTrue(any("--check" in line for line in triage.lines({**job, "triage": found})))

    def test_lines_are_why_and_try(self):
        lines = triage.lines(failed("ModuleNotFoundError: No module named 'torch'", tag="setup_failure"))
        self.assertTrue(lines[0].startswith("why: missing Python package torch"))
        self.assertIn("died within seconds", lines[0])
        self.assertTrue(lines[1].startswith("try: "))
        self.assertEqual(triage.lines({"state": "done"}), [])


class CheckTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        os.environ["DGXQ_OLLAMA_URLS"] = ""
        self.addCleanup(os.environ.pop, "DGXQ_OLLAMA_URLS", None)

    def check(self, **kw):
        return preflight.check({"argv": ["true"], **kw})

    def test_a_good_job_has_no_problems(self):
        self.assertEqual(self.check(cwd=str(self.dir)), [])

    def test_a_directory_that_is_not_there(self):
        (problem,) = self.check(cwd="/Users/someone/project")
        self.assertIn("--cwd /Users/someone/project does not exist", problem)
        self.assertIn("--checkout", problem)

    def test_a_command_that_is_not_there(self):
        (problem,) = self.check(argv=["no-such-tool-xyz"])
        self.assertIn("'no-such-tool-xyz' is not on PATH", problem)

    def test_a_path_from_a_laptop_is_called_out(self):
        (problem,) = self.check(argv=["no-such-tool-xyz"], env={"PATH": "/opt/homebrew/bin"})
        self.assertIn("--checkout --requirements", problem)

    def test_a_script_by_path(self):
        script = self.dir / "run.sh"
        self.assertEqual(self.check(argv=[str(script)]), [f"the command {script} does not exist"])
        script.write_text("#!/bin/sh\n")
        self.assertIn("not executable", self.check(argv=[str(script)])[0])
        script.chmod(script.stat().st_mode | stat.S_IXUSR)
        self.assertEqual(self.check(argv=[str(script)]), [])

    def test_a_relative_script_is_found_from_the_cwd(self):
        script = self.dir / "run.sh"
        script.write_text("#!/bin/sh\n")
        script.chmod(0o755)
        self.assertEqual(self.check(argv=["./run.sh"], cwd=str(self.dir)), [])

    def test_a_virtualenv_in_the_job_environment_is_searched(self):
        venv = self.dir / "venv"
        (venv / "bin").mkdir(parents=True)
        tool = venv / "bin" / "mytool"
        tool.write_text("#!/bin/sh\n")
        tool.chmod(0o755)
        self.assertEqual(self.check(argv=["mytool"], env={"VIRTUAL_ENV": str(venv)}), [])

    def test_a_console_script_from_a_virtualenv_built_later_is_not_a_false_alarm(self):
        checkout = {"repo": str(self.dir), "ref": "HEAD"}
        self.assertEqual(preflight._command(["pytest-x"], {}, None, checkout, True), [])
        self.assertEqual(len(preflight._command(["pytest-x"], {}, None, checkout, False)), 1)

    def test_a_missing_input_or_a_wrong_hash(self):
        data = self.dir / "qa.json"
        (problem,) = self.check(require_inputs=[str(data)])
        self.assertIn("qa.json", problem)
        data.write_text("{}")
        self.assertEqual(self.check(require_inputs=[str(data)]), [])
        self.assertEqual(len(self.check(require_inputs=[f"{data}:{'0' * 64}"])), 1)

    def test_a_missing_compose_file(self):
        (problem,) = self.check(stack={"file": "nope.yaml", "project": "p"}, cwd=str(self.dir))
        self.assertIn("nope.yaml does not exist", problem)
        (self.dir / "nope.yaml").write_text("services: {}\n")
        self.assertEqual(self.check(stack={"file": "nope.yaml", "project": "p"}, cwd=str(self.dir)), [])

    def test_a_local_repository_and_ref(self):
        repo = self.dir / "r"
        repo.mkdir()
        env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        env.update(GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t", GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@t")
        for cmd in (["init", "-q", "-b", "main"], ["commit", "-q", "--allow-empty", "-m", "x"]):
            subprocess.run(["git", "-C", str(repo), *cmd], check=True, env=env, capture_output=True)
        self.assertEqual(self.check(checkout={"repo": str(repo), "ref": "main"}), [])
        (problem,) = self.check(checkout={"repo": str(repo), "ref": "nope"})
        self.assertIn("'nope' is not a commit", problem)
        (problem,) = self.check(checkout={"repo": str(self.dir / "gone"), "ref": "main"})
        self.assertIn("does not exist on this machine", problem)

    def test_a_remote_repository_is_not_contacted(self):
        self.assertEqual(self.check(checkout={"repo": "https://example.invalid/r.git", "ref": "main"}), [])
        self.assertEqual(self.check(checkout={"repo": "git@example.invalid:r.git", "ref": "main"}), [])

    def test_a_pull_request_ref_is_left_to_the_remote(self):
        repo = self.dir / "r"
        repo.mkdir()
        self.assertEqual(self.check(checkout={"repo": str(repo), "ref": "pull/5/head", "pr": 5}), [])

    def test_several_problems_are_all_reported(self):
        problems = self.check(argv=["no-such-tool-xyz"], cwd="/nowhere/at/all", require_inputs=["/nowhere/x.json"])
        self.assertEqual(len(problems), 3)


class CheckHttpTest(HttpQueue):
    def test_check_refuses_a_bad_job_at_submit_with_the_problems(self):
        code, payload, _ = self.call("POST", "/v1/jobs", self.body(argv=["no-such-tool-xyz"], check=True))
        self.assertEqual(code, 422)
        self.assertIn("no-such-tool-xyz", payload["problems"][0])
        self.assertEqual(self.store.queued(), [], "nothing may be queued")

    def test_check_passes_a_good_job_and_queues_it_marked_checked(self):
        code, payload, _ = self.call("POST", "/v1/jobs", self.body(check=True))
        self.assertEqual(code, 201, payload)
        self.assertTrue(self.store.get(payload["id"])["check_only"])

    def test_without_check_a_bad_job_is_still_queued(self):
        code, payload, _ = self.call("POST", "/v1/jobs", self.body(argv=["no-such-tool-xyz"]))
        self.assertEqual(code, 201, payload)

    def test_dry_run_reports_and_queues_nothing(self):
        code, payload, _ = self.call("POST", "/v1/jobs", self.body(argv=["no-such-tool-xyz"], dry_run=True))
        self.assertEqual((code, payload["ok"]), (200, False))
        code, payload, _ = self.call("POST", "/v1/jobs", self.body(dry_run=True))
        self.assertEqual((code, payload["ok"], payload["problems"]), (200, True, []))
        self.assertEqual(self.store.queued(), [])

    def test_the_cli_dry_run_exit_codes_and_text(self):
        code, out, err = self.run_cli("submit", "--dry-run", "-l", "x", "--", "no-such-tool-xyz")
        self.assertEqual(code, 2)
        self.assertIn("nothing was queued", err)
        self.assertIn("no-such-tool-xyz", err)
        code, out, err = self.run_cli("submit", "--dry-run", "-l", "x", "--", "true")
        self.assertEqual(code, 0)
        self.assertIn("preflight ok", out)
        self.assertEqual(self.store.queued(), [])

    def test_the_cli_check_flag_fails_with_the_problems_listed(self):
        code, out, err = self.run_cli("submit", "--check", "-l", "x", "--", "no-such-tool-xyz")
        self.assertEqual(code, 2)
        self.assertIn("preflight failed", err)


class TriageEndToEndTest(QueueBase):
    def test_a_job_that_dies_on_a_missing_package_is_explained_in_its_record(self):
        self.start()
        job = self.done(self.submit([sys.executable, "-c", "import definitely_not_installed_pkg"]))
        self.assertEqual(job["state"], "failed")
        self.assertEqual(job["triage"][0]["kind"], "missing_package")
        self.assertIn("definitely_not_installed_pkg", job["triage"][0]["summary"])

    def test_a_successful_job_has_no_triage(self):
        self.start()
        self.assertNotIn("triage", self.done(self.submit(["true"])))


if __name__ == "__main__":
    unittest.main()
