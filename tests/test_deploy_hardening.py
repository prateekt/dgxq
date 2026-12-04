"""The 0.6.0 deploy hardening, on the same stub harness as test_deploy: the activated daemon must run the SHA that was
staged, a forced deploy still reports drift, and the build SHA is read from the staged VERSION file."""

import subprocess
import unittest
from pathlib import Path
from unittest import mock

import support.base  # noqa: F401  (puts the repository on sys.path before dgxq is imported)
from dgxq import build_sha
from test_deploy import ROOT, DeployBase


class ActivateVerificationTest(DeployBase):
    def test_a_daemon_that_runs_a_different_sha_is_rolled_back(self):
        live = self.live_old_tree()
        self.assertEqual(self.push(self.source_repo("0.2.0")).returncode, 0)  # staged, VERSION is the real sha
        # push.sh passes the health timings down; a direct run needs them too, or it waits the 45 s default twice.
        env = dict(self.env, SHA="0000000wrong", HEALTH_WAIT_S="2", HEALTH_POLL_S="0.2")
        out = subprocess.run(["bash", str(ROOT / "deploy/activate.sh")], env=env, capture_output=True, text=True,
                             timeout=120)
        self.assertEqual(out.returncode, 1, out.stdout + out.stderr)
        self.assertIn("ROLLING BACK", out.stderr)
        self.assertEqual(self.version_of(live), '__version__ = "0.1.0"\n', "the old tree is serving again")
        self.assertEqual(self.restarts(), 2)

    def test_a_good_activation_leaves_the_commit_it_verified_in_the_live_tree(self):
        self.live_old_tree()
        self.assertEqual(self.push(self.source_repo("0.2.0"), "--activate").returncode, 0)
        self.assertTrue((self.home / "dgxq/VERSION").read_text().strip())


class PushDriftTest(DeployBase):
    def test_a_forced_deploy_over_hand_edits_is_warned_not_silent(self):
        live = self.live_old_tree()
        self.assertEqual(self.push(self.source_repo("0.2.0"), "--activate").returncode, 0)
        (live / "dgxq/__init__.py").write_text('__version__ = "edited by hand"\n')
        forced = self.push(self.source_repo("0.2.1"), "--force")
        self.assertEqual(forced.returncode, 0, forced.stdout + forced.stderr)
        self.assertIn("warning: --force is deploying over files", forced.stderr)
        self.assertIn("__init__.py", forced.stderr)

    def test_a_clean_forced_deploy_has_no_drift_warning(self):
        self.live_old_tree()
        self.assertEqual(self.push(self.source_repo("0.2.0"), "--activate").returncode, 0)
        forced = self.push(self.source_repo("0.2.1"), "--force")
        self.assertEqual(forced.returncode, 0, forced.stdout + forced.stderr)
        self.assertNotIn("warning: --force", forced.stderr)


class BuildShaTest(unittest.TestCase):
    def test_the_sha_is_the_staged_version_file(self):
        with mock.patch.object(Path, "read_text", return_value="abc1234\n"):
            self.assertEqual(build_sha(), "abc1234")

    def test_a_tree_that_was_not_deployed_reports_no_sha(self):
        with mock.patch.object(Path, "read_text", side_effect=OSError("no VERSION")):
            self.assertIsNone(build_sha())
        with mock.patch.object(Path, "read_text", return_value="\n"):
            self.assertIsNone(build_sha())


if __name__ == "__main__":
    unittest.main()
