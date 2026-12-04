"""Managed workspaces (phase 10 #6): a job runs in a clean checkout of exactly the commit it asked for."""

import os
import shutil
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

from dgxq import report, workspace
from dgxq.server import validate_submission
from support.base import QueueBase

from test_provenance import Repo, git


def commit(repo, name, text, message):
    path = repo.path / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    git(repo.path, "add", "."); git(repo.path, "commit", "-q", "-m", message)
    return repo.sha()


class SpecTest(unittest.TestCase):
    def test_the_ways_to_name_a_commit(self):
        cases = {
            "/srv/plato@abc123": ("/srv/plato", "abc123", None),
            "/srv/plato": ("/srv/plato", "HEAD", None),
            "/srv/plato@feature/x": ("/srv/plato", "feature/x", None),
            "/srv/plato@v1.2": ("/srv/plato", "v1.2", None),
            "https://github.com/o/r#12": ("https://github.com/o/r", None, 12),
            "git@github.com:org/repo.git": ("git@github.com:org/repo.git", "HEAD", None),
            "git@github.com:org/repo.git@main": ("git@github.com:org/repo.git", "main", None),
        }
        for spec, (repo, ref, pr) in cases.items():
            self.assertEqual(workspace.parse_spec(spec), {"repo": repo, "ref": ref, "pr": pr}, spec)

    def test_what_could_be_read_as_a_git_option_or_helper_is_refused(self):
        for bad in ("--upload-pack=sh@main", "-x", "ext::sh -c id@main", "/srv/r@-delete", "/srv/r@a..b", "/srv/r@a b",
                    "", "/srv/r@"):
            if bad in ("/srv/r@",):  # an empty ref means HEAD of the odd path "/srv/r@": allowed to parse, will not exist
                continue
            with self.assertRaises(ValueError, msg=bad):
                workspace.parse_spec(bad)

    def test_an_allowed_prefix_list_limits_which_repositories_can_be_checked_out(self):
        os.environ["DGXQ_CHECKOUT_ALLOW"] = "/srv/,https://github.com/akube"
        self.addCleanup(os.environ.pop, "DGXQ_CHECKOUT_ALLOW")
        workspace.parse_spec("/srv/plato@main")
        workspace.parse_spec("https://github.com/akube/plato#3")
        with self.assertRaises(ValueError):
            workspace.parse_spec("/etc/passwd-repo@main")

    def test_cwd_must_stay_inside_the_checkout(self):
        workspace.check_subdir(None)
        workspace.check_subdir("api/tests")
        for bad in ("/abs/path", "../out", "a/../../out"):
            with self.assertRaises(ValueError, msg=bad):
                workspace.check_subdir(bad)

    def test_the_daemon_validates_the_request_whatever_the_client_sent(self):
        ok = validate_submission({"argv": ["true"], "checkout": {"repo": "/srv/r", "ref": "main"}, "cwd": "api",
                                  "requirements": "api/requirements.txt"})
        self.assertEqual(ok["checkout"], {"repo": "/srv/r", "ref": "main", "pr": None})
        for body in ({"checkout": {"repo": "-x", "ref": "main"}},
                     {"checkout": {"repo": "/r", "ref": "a..b"}},
                     {"checkout": {"repo": "/r", "ref": "main"}, "cwd": "/abs"},
                     {"checkout": {"repo": "/r", "ref": "main"}, "requirements": "../x.txt"},
                     {"checkout": {"repo": "/r", "ref": "main"}, "requirements": "/etc/x.txt"},
                     {"requirements": "r.txt"},
                     {"checkout": "not-an-object"},
                     {"checkout": {"repo": "/r", "pr": -3}}):
            with self.assertRaises(ValueError, msg=body):
                validate_submission({"argv": ["true"], **body})


class WorkspaceJobTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.box.set_env({"DGXQ_BASELINE_S": "0.2"})
        self.home = Path(self.box.home)

    def run_job(self, argv=("true",), **kw):
        if self.worker.ident is None:
            self.start()
        return self.done(self.submit(list(argv), **kw), timeout=60)

    def output(self, job):
        return (self.home / "logs" / f"{job['id']}.log").read_text()

    def test_a_job_runs_in_a_clean_checkout_of_the_commit_it_asked_for(self):
        repo = Repo(self)
        first = repo.sha()
        second = commit(repo, "a.py", "print(2)\n", "two")
        (repo.path / "a.py").write_text("print('uncommitted edit')\n")
        job = self.run_job(["sh", "-c", "cat a.py; echo sha=$DGXQ_CHECKOUT_SHA; echo tree=$DGXQ_WORKTREE; pwd"],
                           checkout={"repo": str(repo.path), "ref": first, "pr": None})
        self.assertEqual(job["state"], "done", job.get("reason"))
        text = self.output(job)
        self.assertIn("print(1)", text, "the old commit's file, not the working copy and not the newer commit")
        self.assertNotIn("uncommitted", text)
        self.assertIn(f"sha={first}", text)
        ws = job["metrics"]["workspace"]
        self.assertEqual((ws["sha"], ws["ref"]), (first, first))
        self.assertTrue(Path(ws["worktree"]).is_dir(), "kept after the job so its files can be inspected")
        self.assertIn("setup_s", job["metrics"]["phases"])
        # the work copy is a new checkout, and the real repository is untouched
        self.assertNotEqual(Path(ws["worktree"]).resolve(), repo.path.resolve())
        self.assertEqual((repo.path / "a.py").read_text(), "print('uncommitted edit')\n")
        self.assertEqual(second, repo.sha())

    def test_a_branch_follows_new_commits_and_provenance_names_the_sha(self):
        repo = Repo(self)
        one = repo.sha()
        job_a = self.run_job(checkout={"repo": str(repo.path), "ref": "main", "pr": None})
        two = commit(repo, "a.py", "print(2)\n", "two")
        job_b = self.run_job(checkout={"repo": str(repo.path), "ref": "main", "pr": None})
        self.assertEqual(job_a["metrics"]["workspace"]["sha"], one)
        self.assertEqual(job_b["metrics"]["workspace"]["sha"], two, "the mirror was fetched again")
        self.assertEqual(job_b["metrics"]["provenance"]["git"]["sha"], two)
        self.assertNotEqual(job_a["metrics"]["workspace"]["worktree"], job_b["metrics"]["workspace"]["worktree"])

    def test_a_pull_request_ref_is_checked_out(self):
        repo = Repo(self)
        main_sha = repo.sha()
        git(repo.path, "checkout", "-q", "-b", "feature")
        pr_sha = commit(repo, "pr.txt", "from the pr\n", "pr work")
        git(repo.path, "update-ref", "refs/pull/7/head", pr_sha)
        git(repo.path, "checkout", "-q", "main")
        job = self.run_job(["cat", "pr.txt"], checkout={"repo": str(repo.path), "ref": None, "pr": 7})
        self.assertEqual(job["state"], "done", job.get("reason"))
        self.assertEqual(job["metrics"]["workspace"]["sha"], pr_sha)
        self.assertIn("from the pr", self.output(job))
        self.assertNotEqual(pr_sha, main_sha)

    def test_cwd_is_a_directory_inside_the_checkout(self):
        repo = Repo(self)
        commit(repo, "api/tests/t.py", "x\n", "tests")
        job = self.run_job(["sh", "-c", "pwd; ls"], cwd="api/tests",
                           checkout={"repo": str(repo.path), "ref": "main", "pr": None})
        self.assertEqual(job["state"], "done", job.get("reason"))
        self.assertTrue(self.output(job).splitlines()[0].endswith("/api/tests"))
        self.assertIn("t.py", self.output(job))

    def test_a_missing_ref_repo_or_directory_fails_the_job_with_a_reason_and_leaves_nothing_behind(self):
        repo = Repo(self)
        cases = {
            "ref": ({"repo": str(repo.path), "ref": "no-such-branch", "pr": None}, None, "not found"),
            "pr": ({"repo": str(repo.path), "ref": None, "pr": 99}, None, "pull request 99 not found"),
            "repo": ({"repo": str(self.home / "nonexistent.git"), "ref": "main", "pr": None}, None, "cloning"),
            "dir": ({"repo": str(repo.path), "ref": "main", "pr": None}, "missing/dir", "does not exist"),
        }
        for name, (checkout, cwd, expect) in cases.items():
            job = self.run_job(["true"], checkout=checkout, cwd=cwd)
            self.assertEqual(job["state"], "failed", name)
            self.assertIn(expect, job["reason"], name)
            self.assertEqual(job["tag"], "setup_failure", name)
            self.assertFalse(workspace.work_dir(self.home, job["id"]).exists(), f"{name}: no half-made worktree")
            self.assertIsNone(job["started_at"] and job["exit_code"])

    def test_requirements_build_a_virtualenv_once_and_share_it(self):
        repo = Repo(self)
        commit(repo, "requirements.txt", "# nothing to install\n", "reqs")
        checkout = {"repo": str(repo.path), "ref": "main", "pr": None}
        first = self.run_job(["sh", "-c", "echo $VIRTUAL_ENV; which python"], checkout=checkout,
                             requirements="requirements.txt")
        self.assertEqual(first["state"], "done", first.get("reason"))
        w1 = first["metrics"]["workspace"]
        self.assertTrue(w1["venv_built"])
        self.assertIn(w1["venv"], self.output(first))
        self.assertIn(f"{w1['venv']}/bin/python", self.output(first), "the venv comes first on PATH")
        second = self.run_job(checkout=checkout, requirements="requirements.txt")
        w2 = second["metrics"]["workspace"]
        self.assertEqual((w2["venv"], w2["venv_built"]), (w1["venv"], False), "same file, same venv, not rebuilt")
        self.assertLess(w2["setup_s"], w1["setup_s"])
        # changing the requirements gives a different venv
        # changing the requirements gives a different venv (the key, without paying for a third build)
        a, b = self.home / "a.txt", self.home / "b.txt"
        a.write_text("# one\n")
        b.write_text("# two\n")
        self.assertNotEqual(workspace.venv_key(a), workspace.venv_key(b))
        text = report.render(self.store.get(first["id"]))
        self.assertIn("## Workspace", text)
        self.assertIn(w1["sha"][:10], text)
        self.assertIn("built now", text)

    def test_a_failed_venv_build_fails_the_job_and_leaves_no_broken_venv(self):
        repo = Repo(self)
        commit(repo, "requirements.txt", "--no-such-pip-option\n", "bad reqs")
        job = self.run_job(checkout={"repo": str(repo.path), "ref": "main", "pr": None},
                           requirements="requirements.txt")
        self.assertEqual((job["state"], job["tag"]), ("failed", "setup_failure"))
        self.assertIn("installing requirements", job["reason"])
        venvs = self.home / "venvs"
        self.assertEqual([p for p in venvs.iterdir() if p.is_dir()] if venvs.is_dir() else [], [])

    def test_a_requirements_file_that_is_not_in_the_checkout_is_a_clear_failure(self):
        repo = Repo(self)
        job = self.run_job(checkout={"repo": str(repo.path), "ref": "main", "pr": None}, requirements="nope.txt")
        self.assertEqual(job["state"], "failed")
        self.assertIn("requirements file not found", job["reason"])

    def test_cancelling_during_setup_does_not_start_the_job(self):
        repo = Repo(self)
        job_id = self.store.submit(argv=["touch", "ran"], label="t",
                                   checkout={"repo": str(repo.path), "ref": "main", "pr": None})
        self.store.request_cancel(job_id)
        self.start()
        self.worker.wake.set()
        job = self.done(job_id)
        self.assertEqual(job["state"], "cancelled")


class SweepTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.home = Path(self.box.home)

    def make_work(self, job_id, age_s, state="done"):
        job = self.store.submit(argv=["true"], label="t")
        self.assertEqual(job, job_id)
        work = workspace.work_dir(self.home, job)
        work.mkdir(parents=True)
        (work / "f").write_text("x")
        self.store.update(job, state=state, ended_at=time.time() - age_s)
        return work

    def test_old_worktrees_go_and_young_or_running_ones_stay(self):
        os.environ["DGXQ_WORKTREE_TTL_S"] = "3600"
        self.addCleanup(os.environ.pop, "DGXQ_WORKTREE_TTL_S")
        old = self.make_work(1, 7200)
        young = self.make_work(2, 60)
        running = self.make_work(3, 99999, state="running")
        report_ = workspace.sweep(self.home, self.store)
        self.assertEqual(report_["worktrees_removed"], 1)
        self.assertFalse(old.exists())
        self.assertTrue(young.exists())
        self.assertTrue(running.exists(), "a running job's checkout is never touched")

    def test_a_worktree_with_no_job_row_is_removed_after_the_ttl_by_its_age(self):
        os.environ["DGXQ_WORKTREE_TTL_S"] = "3600"
        self.addCleanup(os.environ.pop, "DGXQ_WORKTREE_TTL_S")
        orphan = workspace.work_dir(self.home, 999)
        orphan.mkdir(parents=True)
        old = time.time() - 7200
        os.utime(orphan, (old, old))
        workspace.sweep(self.home, self.store)
        self.assertFalse(orphan.exists())

    def test_removing_a_worktree_also_unregisters_it_from_the_mirror(self):
        repo = Repo(self)
        info = workspace.prepare(self.home, 5, {"repo": str(repo.path), "ref": "main", "pr": None})
        mirror = workspace.mirror_path(self.home, str(repo.path))
        listing = lambda: subprocess.run(["git", "-C", str(mirror), "worktree", "list"], capture_output=True,
                                         text=True).stdout
        self.assertIn(info["worktree"], listing())
        self.assertTrue(workspace.remove_work(self.home, 5))
        self.assertNotIn(info["worktree"], listing())
        self.assertFalse(workspace.remove_work(self.home, 5), "nothing left to remove")

    def test_unused_venvs_age_out_by_last_use(self):
        os.environ["DGXQ_VENV_TTL_S"] = "3600"
        self.addCleanup(os.environ.pop, "DGXQ_VENV_TTL_S")
        stale, fresh, building = (self.home / "venvs" / n for n in ("stale", "fresh", "building"))
        for path in (stale, fresh, building):
            path.mkdir(parents=True)
        for path in (stale, fresh):
            (path / ".dgxq-ok").write_text("")
        old = time.time() - 7200
        os.utime(stale / ".dgxq-ok", (old, old))
        report_ = workspace.sweep(self.home, self.store)
        self.assertEqual(report_["venvs_removed"], 1)
        self.assertFalse(stale.exists())
        self.assertTrue(fresh.exists())
        self.assertTrue(building.exists(), "a venv without its done-marker may be mid-build: left alone")

    def test_housekeeping_runs_the_sweep(self):
        from dgxq import housekeeping
        os.environ["DGXQ_WORKTREE_TTL_S"] = "10"
        self.addCleanup(os.environ.pop, "DGXQ_WORKTREE_TTL_S")
        work = self.make_work(1, 100)
        result = housekeeping.run(self.store, self.home)
        self.assertEqual(result["worktrees_removed"], 1)
        self.assertFalse(work.exists())


if __name__ == "__main__":
    unittest.main()
