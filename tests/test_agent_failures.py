"""The failures agents hit: a private GitHub checkout with no credential, a missing dataset file blamed on a
laptop path, and a manifest whose files were not checked before the job queued."""

import json
import os
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dgxq import preflight, triage, workspace


SECRET = "ghp_supersecretvalue"


def failed(tail="", reason=None, **kw):
    return {"state": "failed", "reason": reason, "reason_tail": tail, "exit_code": 1, **kw}


class GithubTokenTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.token = Path(self.tmp.name) / "github_token"
        self.env = {"DGXQ_GITHUB_TOKEN_FILE": str(self.token)}

    def write(self, mode):
        self.token.write_text(SECRET + "\n")
        os.chmod(self.token, mode)

    def test_a_loose_token_file_is_refused_and_the_error_does_not_contain_it(self):
        self.write(0o644)
        with mock.patch.dict(os.environ, self.env):
            with self.assertRaises(workspace.WorkspaceError) as caught:
                workspace.github_askpass()
        self.assertIn("600", str(caught.exception))
        self.assertNotIn(SECRET, str(caught.exception))
        self.assertFalse((self.token.parent / "github-askpass").exists())

    def test_the_helper_answers_only_github_and_never_embeds_the_token(self):
        self.write(0o600)
        with mock.patch.dict(os.environ, self.env):
            helper = workspace.github_askpass()
        self.assertNotIn(SECRET, helper.read_text())
        self.assertEqual(stat.S_IMODE(helper.stat().st_mode), 0o700)
        run = lambda prompt: subprocess.run(
            [str(helper), prompt], capture_output=True, text=True, env={**os.environ, **self.env})
        user = run("Username for 'https://github.com':")
        self.assertEqual(user.stdout, "x-access-token\n")
        password = run("Password for 'https://x-access-token@github.com':")
        self.assertEqual(password.stdout.strip(), SECRET)
        other = run("Password for 'https://gitlab.com':")
        self.assertNotEqual(other.returncode, 0)
        self.assertNotIn(SECRET, other.stdout)

    def test_git_errors_and_the_git_environment_do_not_carry_the_token(self):
        self.write(0o600)
        captured = {}

        def fake_run(argv, **kw):
            captured["env"] = kw["env"]
            captured["argv"] = argv
            done = subprocess.CompletedProcess(argv, 1, "", f"fatal: https://x-access-token:{SECRET}@github.com/acme")
            return done

        with mock.patch.dict(os.environ, self.env), mock.patch("dgxq.workspace.subprocess.run", fake_run):
            code, out, err = workspace._git(["ls-remote", "https://github.com/acme/private"])
        self.assertEqual(code, 1)
        self.assertNotIn(SECRET, err)
        self.assertNotIn(SECRET, out)
        self.assertNotIn("x-access-token:", err)
        self.assertNotIn(SECRET, " ".join(captured["argv"]))
        self.assertNotIn(SECRET, "".join(captured["env"].values()))
        self.assertTrue(captured["env"]["GIT_ASKPASS"].endswith("github-askpass"))

    def test_no_token_file_leaves_git_unable_to_prompt(self):
        with mock.patch.dict(os.environ, self.env):
            self.assertIsNone(workspace.github_token_problem())
            self.assertIsNone(workspace.github_askpass())


class TriageHintTest(unittest.TestCase):
    def test_a_relative_path_is_a_dataset_file_and_a_laptop_path_stays_a_laptop_path(self):
        relative = triage.classify(failed(
            "FileNotFoundError: [Errno 2] No such file or directory: '1_ZZ/20402053-H CHAMBER DOOR 1.pdf'"))
        self.assertIn("1_ZZ/20402053-H CHAMBER DOOR 1.pdf", relative["hint"])
        self.assertIn("dataset file", relative["hint"])
        self.assertIn("not a laptop path", relative["hint"])
        self.assertIn("--require-manifest", relative["hint"])
        laptop = triage.classify(failed(
            "FileNotFoundError: [Errno 2] No such file or directory: '/Users/me/data.json'"))
        self.assertIn("laptop", laptop["hint"])

    def test_a_missing_command_is_not_called_a_dataset_file(self):
        found = triage.classify(failed("bash: line 1: not-a-tool: command not found"))
        self.assertIn("command", found["hint"])
        self.assertNotIn("dataset", found["hint"])

    def test_a_private_checkout_names_the_token_check_and_checkout_local(self):
        reason = ("workspace: cloning https://github.com/akubeai-org/plato failed: "
                  "remote: Repository not found.\nfatal: Authentication failed for 'https://github.com/akubeai-org/plato/'")
        found = triage.classify(failed(reason=reason))
        self.assertEqual(found["kind"], "workspace")
        self.assertIn("--checkout-local", found["hint"])
        self.assertIn("dgxq doctor", found["hint"])
        self.assertNotIn("ghp_", found["hint"])
        plain = triage.classify(failed(reason="workspace: ref 'nope' not found"))
        self.assertNotIn("github_token", plain["hint"])


class ManifestCheckTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        (self.dir / "data" / "1_ZZ").mkdir(parents=True)
        (self.dir / "data" / "1_ZZ" / "door.pdf").write_bytes(b"pdf")
        self.manifest = self.dir / "manifest.json"

    def write(self, sets):
        self.manifest.write_text(json.dumps({"sets": sets}))

    def spec(self, root):
        return {"manifest": str(self.manifest), "root": str(root)}

    def test_a_complete_manifest_passes_and_a_missing_file_is_named(self):
        self.write([
            {"id": "fix", "source": "fixture", "files": [{"path": "not/checked.pdf"}]},
            {"id": "wc", "files": [{"path": "1_ZZ/door.pdf", "sha256": "abc"}]},
        ])
        self.assertEqual(preflight.manifest_problems(self.spec(self.dir / "data"), None), [])
        self.write([{"id": "wc", "files": [{"path": "1_ZZ/missing.pdf"}]}])
        problems = preflight.manifest_problems(self.spec(self.dir / "data"), None)
        self.assertEqual(len(problems), 1)
        self.assertIn("1_ZZ/missing.pdf", problems[0])
        self.assertIn(str(self.dir / "data"), problems[0])

    def test_a_path_that_escapes_the_root_is_refused(self):
        self.write([{"id": "wc", "files": [{"path": "../secret.pdf"}]}])
        (self.dir / "secret.pdf").write_bytes(b"no")
        problems = preflight.manifest_problems(self.spec(self.dir / "data"), None)
        self.assertIn("not a relative path", problems[0])

    def test_preflight_returns_the_missing_list_and_a_checkout_waits(self):
        self.write([{"id": "wc", "files": [{"path": "1_ZZ/door.pdf"}]}])
        job = {"argv": ["true"], "cwd": str(self.dir), "require_manifest": {"manifest": "manifest.json", "root": "data"}}
        self.assertEqual(preflight.check(job), [])
        job["require_manifest"]["root"] = "other"
        self.assertTrue(any("1_ZZ/door.pdf" in p for p in preflight.check(job)))
        job["checkout"] = {"repo": "local:x", "ref": "a" * 40}
        job["require_manifest"] = {"manifest": "manifest.json", "root": "missing"}
        self.assertEqual(preflight.check(job), [])
