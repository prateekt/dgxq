"""An older daemon silently ignores fields it does not know. The client must refuse, before queueing, any flag whose
guarantee the daemon cannot give, and say why. Otherwise --bench on an old daemon runs as a plain GPU job and the
number looks like a strict benchmark when it is not."""

import json
import unittest
from unittest import mock

from dgxq import CAPABILITIES, __version__, cli
from test_ergonomics import HttpQueue

OLD_DAEMON = {"daemon": {"version": "0.1.0", "host": "spark"}, "queued": [], "running_all": []}


class OldDaemonTest(HttpQueue):
    def run_against_old(self, *argv):
        posted = []

        def fake_api(method, path, body=None):
            if method == "POST":
                posted.append(path)
                return {"id": 1, "label": "x", "state": "queued", "kind": "gpu", "priority": 0, "owner": "a@b",
                        "project": "p", "model": None, "timed": True}
            return OLD_DAEMON

        with mock.patch.object(cli, "api", side_effect=fake_api):
            code, out, err = self.run_cli(*argv)
        return code, err, posted

    def test_every_feature_flag_is_refused_and_nothing_is_queued(self):
        cases = [("--bench",), ("--no-gpu",), ("--after", "1"), ("--idem", "k"), ("--lease", "30"),
                 ("--max-wait", "30"), ("--resumable",), ("--require-input", "/x"), ("--stall-timeout", "5"),
                 ("--model", "m", "--keep-warm", "60"), ("--notify",), ("--collect", "api:/tmp/a")]
        for flags in cases:
            with self.subTest(flags=flags):
                code, err, posted = self.run_against_old("submit", *flags, "-l", "x", "--", "true")
                self.assertEqual(code, cli.EX_CONFIG)
                self.assertIn("does not support", err)
                self.assertIn("0.1.0", err)
                self.assertEqual(posted, [], "nothing may be queued")

    def test_last_and_digest_are_refused_by_an_old_daemon(self):
        # An old daemon ignores owner=..., so `last` would show someone else's job as mine.
        for command in (("last",), ("digest",), ("history", "nightly"), ("session", "list"), ("session", "start")):
            with self.subTest(command=command):
                code, err, posted = self.run_against_old(*command)
                self.assertEqual(code, cli.EX_CONFIG)
                self.assertIn("does not support", err)

    def test_the_new_commands_check_capabilities_the_daemon_really_advertises(self):
        for needed in ("notify", "last", "digest", "stages", "history", "checkout", "stack"):
            self.assertIn(needed, CAPABILITIES)

    def test_checkout_is_refused_by_an_old_daemon_rather_than_run_in_the_wrong_directory(self):
        # An old daemon would drop the checkout, and the job would run in no directory at all.
        code, err, posted = self.run_against_old("submit", "--checkout", "/srv/r@main", "-l", "x", "--", "true")
        self.assertEqual(code, cli.EX_CONFIG)
        self.assertIn("does not support", err)
        self.assertEqual(posted, [], "nothing may be queued")

    def test_needs_stack_is_refused_by_an_old_daemon_rather_than_run_without_its_stack(self):
        code, err, posted = self.run_against_old("submit", "--needs-stack", "c.yaml", "--stack-project", "p",
                                                 "-l", "x", "--", "true")
        self.assertEqual(code, cli.EX_CONFIG)
        self.assertIn("does not support", err)
        self.assertEqual(posted, [])

    def test_check_is_refused_by_an_old_daemon_rather_than_quietly_not_checked(self):
        for flag in ("--check", "--dry-run"):
            code, err, posted = self.run_against_old("submit", flag, "-l", "x", "--", "true")
            self.assertEqual(code, cli.EX_CONFIG, flag)
            self.assertEqual(posted, [], flag)

    def test_bench_refusal_explains_the_silent_downgrade(self):
        code, err, posted = self.run_against_old("submit", "--bench", "-l", "x", "--", "true")
        self.assertIn("no isolation and no power sampling", err)
        self.assertIn("rollout", err)

    def test_plain_jobs_still_work_on_an_old_daemon(self):
        # Labeled GPU submits need label-inflight (0.15+); advertise it so a "plain" timed job still queues.
        daemon = {
            "daemon": {"version": "0.1.0", "host": "spark",
                       "capabilities": ["timed", "model", "label-inflight"]},
            "queued": [], "running_all": [],
        }
        posted = []

        def fake_api(method, path, body=None):
            if method == "POST":
                posted.append(path)
                return {"id": 1, "label": "x", "state": "queued", "kind": "gpu", "priority": 0, "owner": "a@b",
                        "project": "p", "model": "m", "timed": True}
            return daemon

        with mock.patch.object(cli, "api", side_effect=fake_api):
            code, out, err = self.run_cli("submit", "--timed", "--model", "m", "-l", "x", "--", "true")
        self.assertEqual(code, 0, err)
        self.assertEqual(posted, ["/v1/jobs"])

    def test_a_missing_endpoint_says_the_daemon_is_older(self):
        code, _, err = self.run_cli("free")  # a real current daemon has it
        self.assertEqual(code, 0)
        with self.assertRaises(SystemExit) as caught:
            cli.api("GET", "/v1/not-a-thing")
        self.assertEqual(caught.exception.code, cli.EX_CONFIG)

    def test_an_unknown_job_is_still_a_plain_not_found(self):
        code, _, _ = self.run_cli("show", "424242")
        self.assertEqual(code, cli.EX_NOINPUT)


class CurrentDaemonTest(HttpQueue):
    def test_the_daemon_advertises_its_version_and_capabilities(self):
        status, text, _ = self.raw("GET", "/v1/status")
        daemon = json.loads(text)["daemon"]
        self.assertEqual(daemon["version"], __version__)
        self.assertEqual(daemon["capabilities"], list(CAPABILITIES))

    def test_flags_work_against_a_current_daemon(self):
        import subprocess
        from pathlib import Path
        repo = Path(self.box.home) / "bench-repo"  # a bench must name its code: a clean git repository
        repo.mkdir()
        env = {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t",
               "GIT_COMMITTER_EMAIL": "t@t", "PATH": "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin"}
        subprocess.run(["git", "init", "-q", str(repo)], check=True, env=env)
        (repo / "f.txt").write_text("x\n")
        subprocess.run(["git", "-C", str(repo), "add", "f.txt"], check=True, env=env)
        subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], check=True, env=env)
        code, out, _ = self.run_cli("submit", "--bench", "--idem", "k1", "--cwd", str(repo), "-l", "x", "--", "true")
        self.assertEqual(code, 0)

    def test_every_capability_the_client_checks_is_one_the_daemon_advertises(self):
        import argparse
        ns = argparse.Namespace(require_input=["/x"], require_manifest="m.json", expect_count=1, after=["1"], idem="k", lease=1.0,
                                max_wait=1.0, resumable=True, stall_timeout=1.0, keep_warm=1.0, notify=True, checkout="r@m", needs_stack="c.yaml",
                                check=True, dry_run=True)
        for kind in ("bench", "light", "gpu"):
            self.assertLessEqual(set(cli._needs(ns, kind)), set(CAPABILITIES))


if __name__ == "__main__":
    unittest.main()
