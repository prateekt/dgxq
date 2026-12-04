"""0.7 features: files the submit brings (--script, --stage), --checkout-local, --stack-env-file, --bench-fail-fast,
read-only containers, artifact pulls, and wait --slice. Each one is checked where it can go wrong: the name and size
rules, the sha256 that must match, the refusal that must come before anything is queued, and the job that must run."""

import base64
import hashlib
import json
import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dgxq import bench as bench_mod
from dgxq import docker, staging, stacks, workspace
from dgxq.bench import BenchRun
from dgxq.cli import local_checkout
from dgxq.store import TERMINAL
from support.base import QueueBase
from support.fake_ollama import FakeOllama
from test_ergonomics import ADMIN, HttpQueue
from test_provenance import Repo, git


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def wait_done(store, job_id, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = store.get(job_id)
        if job["state"] in TERMINAL:
            return job
        time.sleep(0.05)
    raise AssertionError(f"job {job_id} did not finish")


def commit(repo, name, text, message):
    path = repo.path / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    git(repo.path, "add", "."); git(repo.path, "commit", "-q", "-m", message)
    return repo.sha()


class StagingRulesTest(unittest.TestCase):
    def test_names_must_be_plain(self):
        for name in ("../escape.py", "sub/x.py", ".hidden", "", "x" * 200):
            with self.subTest(name=name), self.assertRaises(staging.StageError):
                staging.validate_files([{"name": name, "data": b64(b"x")}])

    def test_reserved_names_only_with_a_checkout_bundle(self):
        files = [{"name": staging.CHECKOUT_BUNDLE, "data": b64(b"bundle")}]
        with self.assertRaises(staging.StageError):
            staging.validate_files(files)
        self.assertEqual(staging.validate_files(files, allow_reserved=True)[0]["sha256"],
                         hashlib.sha256(b"bundle").hexdigest())

    def test_bad_payloads_are_refused(self):
        with self.assertRaises(staging.StageError):
            staging.validate_files([{"name": "a.txt", "data": "!!! not base64"}])
        with self.assertRaises(staging.StageError):
            staging.validate_files([{"name": "a.txt", "data": b64(b"1")}, {"name": "a.txt", "data": b64(b"2")}])
        with self.assertRaises(staging.StageError):
            staging.validate_files([])
        with self.assertRaises(staging.StageError):
            staging.validate_files([{"name": "a.txt"}])

    def test_the_total_size_is_capped(self):
        with mock.patch.dict(os.environ, {"DGXQ_STAGE_MAX_MB": "1"}):
            big = b"x" * (1024 * 1024 + 4096)
            with self.assertRaisesRegex(staging.StageError, "more than 1 MB"):
                staging.validate_files([{"name": "big.bin", "data": b64(big)}])
            small = b"x" * 1000
            self.assertEqual(len(staging.validate_files([{"name": "s.bin", "data": b64(small)}])), 1)

    def test_write_keeps_scripts_executable_and_others_private(self):
        with tempfile.TemporaryDirectory() as home:
            files = staging.validate_files([{"name": "run.py", "data": b64(b"print(1)"), "mode": "x"},
                                            {"name": "data.txt", "data": b64(b"abc")}])
            meta = staging.write(home, files)
            base = Path(home) / meta["dir"]
            self.assertEqual(oct(os.stat(base / "run.py").st_mode & 0o777), "0o700")
            self.assertEqual(oct(os.stat(base / "data.txt").st_mode & 0o777), "0o600")
            self.assertEqual({f["name"]: f["sha256"] for f in meta["files"]},
                             {"run.py": hashlib.sha256(b"print(1)").hexdigest(),
                              "data.txt": hashlib.sha256(b"abc").hexdigest()})
            self.assertEqual(staging.directory(home, meta), base)

    def test_a_copy_for_a_retry_refuses_a_file_changed_on_disk(self):
        with tempfile.TemporaryDirectory() as home:
            meta = staging.write(home, staging.validate_files([{"name": "d.txt", "data": b64(b"one")}]))
            copied = staging.copy(home, meta)
            self.assertEqual((Path(home) / copied["dir"] / "d.txt").read_bytes(), b"one")
            (Path(home) / meta["dir"] / "d.txt").write_bytes(b"two")
            with self.assertRaisesRegex(staging.StageError, "changed on disk"):
                staging.copy(home, meta)

    def test_the_directory_must_be_a_staging_directory(self):
        with tempfile.TemporaryDirectory() as home:
            for rel in ("../../etc", "staging/../x", "", "work/1"):
                with self.subTest(rel=rel), self.assertRaises(staging.StageError):
                    staging.directory(home, {"dir": rel})

    def test_the_placeholder_becomes_the_directory(self):
        self.assertEqual(staging.expand(["python3", "{staged}/run.py", "--x"], "/h/staging/abc"),
                         ["python3", "/h/staging/abc/run.py", "--x"])

    def test_sweep_keeps_what_a_queued_job_uses_and_removes_old_unused_sets(self):
        with tempfile.TemporaryDirectory() as home:
            kept = staging.write(home, staging.validate_files([{"name": "k", "data": b64(b"k")}]))
            old = staging.write(home, staging.validate_files([{"name": "o", "data": b64(b"o")}]))
            for meta in (kept, old):
                os.utime(Path(home) / meta["dir"], (1000, 1000))
            store = mock.Mock()
            store.queued.return_value = [{"staged": kept}]
            store.running.return_value = []
            removed = staging.sweep(home, store, ttl_s=60, now=2000)
            self.assertEqual(removed, 1)
            self.assertTrue((Path(home) / kept["dir"]).is_dir())
            self.assertFalse((Path(home) / old["dir"]).exists())


class ServerStagingTest(HttpQueue):
    def job_body(self, **extra):
        body = {"argv": ["true"], "label": "staged", "kind": "gpu"}
        body.update(extra)
        return body

    def test_files_are_stored_and_recorded_on_the_job(self):
        status, text, _ = self.raw("POST", "/v1/jobs", self.job_body(
            argv=["python3", "{staged}/run.py"], files=[{"name": "run.py", "data": b64(b"print(1)"), "mode": "x"}]))
        self.assertEqual(status, 201, text)
        job = self.store.get(json.loads(text)["id"])
        self.assertEqual(job["argv"], ["python3", "{staged}/run.py"], "the placeholder stays in the record")
        self.assertEqual(job["staged"]["files"][0]["name"], "run.py")
        self.assertTrue((Path(self.box.home) / job["staged"]["dir"] / "run.py").is_file())

    def test_a_bad_name_is_refused_with_its_reason_and_nothing_is_kept(self):
        before = set((Path(self.box.home) / "staging").iterdir()) if (Path(self.box.home) / "staging").exists() else set()
        status, text, _ = self.raw("POST", "/v1/jobs", self.job_body(
            files=[{"name": "../../evil", "data": b64(b"x")}]))
        self.assertEqual(status, 400, text)
        self.assertIn("plain name", text)
        after = set((Path(self.box.home) / "staging").iterdir()) if (Path(self.box.home) / "staging").exists() else set()
        self.assertEqual(before, after)

    def test_a_retry_copies_the_first_jobs_files(self):
        status, text, _ = self.raw("POST", "/v1/jobs", self.job_body(
            files=[{"name": "data.txt", "data": b64(b"payload")}]))
        first = json.loads(text)["id"]
        status, text, _ = self.raw("POST", "/v1/jobs", self.job_body(retry_of=first))
        self.assertEqual(status, 201, text)
        second = self.store.get(json.loads(text)["id"])
        original = self.store.get(first)
        self.assertNotEqual(second["staged"]["dir"], original["staged"]["dir"])
        self.assertEqual(second["staged"]["files"], original["staged"]["files"])
        self.assertEqual((Path(self.box.home) / second["staged"]["dir"] / "data.txt").read_bytes(), b"payload")

    def test_the_cli_script_defaults_to_running_it_with_python(self):
        script = Path(self.box.root) / "hello.py"
        script.write_text("print('from a script')\n")
        code, out, err = self.run_cli("submit", "--script", str(script), "--json")
        self.assertEqual(code, 0, err)
        job = json.loads(out)
        self.assertEqual(job["argv"], ["python3", "{staged}/hello.py"])
        self.assertEqual(job["staged"]["files"][0]["name"], "hello.py")

    def test_a_staged_script_runs_on_the_spark_with_its_directory_in_the_environment(self):
        self.start()
        status, text, _ = self.raw("POST", "/v1/jobs", self.job_body(
            argv=["python3", "{staged}/run.py"],
            files=[{"name": "run.py", "data": b64(b"import os\nprint('dir=' + os.environ['DGXQ_STAGED_DIR'])"),
                    "mode": "x"}]))
        job_id = json.loads(text)["id"]
        job = wait_done(self.store, job_id)
        self.assertEqual(job["state"], "done", job.get("reason"))
        log = (Path(self.box.home) / "logs" / f"{job_id}.log").read_text()
        self.assertIn(f"dir={Path(self.box.home) / job['staged']['dir']}", log)


class CheckoutLocalTest(HttpQueue):
    def upload(self, repo_path, allow_dirty=False):
        checkout, files, summary = local_checkout.build(str(repo_path), allow_dirty)
        body_files = [{"name": f["name"], "data": b64(f["data"])} for f in files]
        return checkout, body_files, summary

    def test_the_job_runs_the_commit_with_the_uncommitted_edit_applied(self):
        repo = Repo(self)
        commit(repo, "a.py", "print(2)\n", "two")
        head = repo.sha()
        (repo.path / "a.py").write_text("print('dirty edit')\n")
        checkout, files, summary = self.upload(repo.path)
        self.assertTrue(summary["dirty"])
        self.assertEqual(checkout["ref"], head)
        self.start()
        status, text, _ = self.raw("POST", "/v1/jobs", {
            "argv": ["sh", "-c", "cat a.py; echo sha=$DGXQ_CHECKOUT_SHA"], "label": "local", "kind": "gpu",
            "checkout": checkout, "files": files})
        self.assertEqual(status, 201, text)
        job_id = json.loads(text)["id"]
        job = wait_done(self.store, job_id)
        self.assertEqual(job["state"], "done", job.get("reason"))
        log = (Path(self.box.home) / "logs" / f"{job_id}.log").read_text()
        self.assertIn("print('dirty edit')", log)
        self.assertIn(f"sha={head}", log)
        local = job["metrics"]["workspace"]["local"]
        self.assertEqual(local["base_sha"], head)
        self.assertTrue(local["dirty"])
        self.assertEqual(job["metrics"]["provenance"]["checkout_local"]["patch_sha256"], checkout["local"]["patch_sha256"])
        self.assertEqual((repo.path / "a.py").read_text(), "print('dirty edit')\n", "the real tree is untouched")

    def test_a_clean_upload_runs_the_commit_as_it_is(self):
        repo = Repo(self)
        checkout, files, summary = self.upload(repo.path)
        self.assertFalse(summary["dirty"])
        self.assertIsNone(checkout["local"]["patch_sha256"])
        self.assertEqual([f["name"] for f in files], [staging.CHECKOUT_BUNDLE])

    def test_a_bench_with_uncommitted_changes_is_refused_before_queueing(self):
        repo = Repo(self)
        (repo.path / "a.py").write_text("print('dirty')\n")
        checkout, files, _ = self.upload(repo.path)
        status, text, _ = self.raw("POST", "/v1/jobs", {"argv": ["true"], "kind": "bench", "checkout": checkout,
                                                       "files": files})
        self.assertEqual(status, 400, text)
        self.assertIn("clean tree", text)
        self.assertEqual(self.store.queued(), [])

    def test_allow_dirty_is_accepted_for_a_bench_and_recorded_on_the_job(self):
        repo = Repo(self)
        (repo.path / "a.py").write_text("print('dirty')\n")
        checkout, files, _ = self.upload(repo.path, allow_dirty=True)
        status, text, _ = self.raw("POST", "/v1/jobs", {"argv": ["true"], "kind": "bench", "checkout": checkout,
                                                       "files": files})
        self.assertEqual(status, 201, text)
        self.assertEqual(self.store.get(json.loads(text)["id"])["checkout"]["local"]["allow_dirty"], True)

    def test_a_dirty_bench_runs_and_its_verdict_says_the_checkout_was_dirty(self):
        # End to end: the real worker runs the bench on the uploaded tree with the edit applied, and the verdict
        # names the dirty checkout, so the number cannot be reported as the commit's.
        fake = FakeOllama().start()
        self.addCleanup(fake.stop)
        self.box.set_env({"DGXQ_OLLAMA_URLS": fake.url, "DGXQ_BASELINE_S": "0.3",
                          "DGXQ_BENCH_SAMPLE_S": "0.1", "DGXQ_BENCH_WAIT_S": "1.0"})
        self.box.smi_state.update({"power_w": 30.0, "util": 80, "apps": [], "throttle": "0x0"})
        self.box.save_smi()
        repo = Repo(self)
        (repo.path / "a.py").write_text("print('dirty bench')\n")
        checkout, files, _ = self.upload(repo.path, allow_dirty=True)
        self.start()
        status, text, _ = self.raw("POST", "/v1/jobs", {
            "argv": ["sh", "-c", "cat a.py"], "label": "dirty-bench", "kind": "bench",
            "checkout": checkout, "files": files})
        self.assertEqual(status, 201, text)
        job = wait_done(self.store, json.loads(text)["id"], timeout=60)
        self.assertEqual(job["state"], "done", job.get("reason"))
        log = (Path(self.box.home) / "logs" / f"{job['id']}.log").read_text()
        self.assertIn("print('dirty bench')", log, "the uncommitted edit ran")
        bench = job["metrics"]["bench"]
        self.assertFalse(bench["valid"])
        self.assertTrue(any(r.startswith("dirty_checkout") for r in bench["invalid_reasons"]), bench["invalid_reasons"])

    def test_a_bundle_that_does_not_match_its_digest_is_refused(self):
        repo = Repo(self)
        checkout, files, _ = self.upload(repo.path)
        files[0]["data"] = b64(b"not the bundle")
        status, text, _ = self.raw("POST", "/v1/jobs", {"argv": ["true"], "checkout": checkout, "files": files})
        self.assertEqual(status, 400, text)
        self.assertIn("did not arrive intact", text)

    def test_a_retry_of_a_local_checkout_reuses_its_files(self):
        repo = Repo(self)
        (repo.path / "a.py").write_text("print('dirty')\n")
        checkout, files, _ = self.upload(repo.path)
        status, text, _ = self.raw("POST", "/v1/jobs", {"argv": ["true"], "checkout": checkout, "files": files})
        first = json.loads(text)["id"]
        status, text, _ = self.raw("POST", "/v1/jobs", {"argv": ["true"], "checkout": checkout, "retry_of": first})
        self.assertEqual(status, 201, text)
        second = self.store.get(json.loads(text)["id"])
        self.assertEqual(second["checkout"]["local"]["dir"], second["staged"]["dir"])
        self.assertEqual(second["staged"]["files"], self.store.get(first)["staged"]["files"])

    def test_the_client_reports_untracked_files_it_did_not_send(self):
        repo = Repo(self)
        (repo.path / "new.txt").write_text("not added\n")
        _checkout, _files, summary = self.upload(repo.path)
        self.assertEqual(summary["untracked"], ["new.txt"])

    def test_the_client_refuses_outside_a_git_repository(self):
        with tempfile.TemporaryDirectory() as plain:
            with self.assertRaises(SystemExit):
                local_checkout.build(plain, False)


class StackEnvFileTest(unittest.TestCase):
    def test_compose_gets_the_env_file_before_the_action(self):
        with mock.patch.object(docker, "_run_full", return_value=(0, "", "")) as run:
            docker.compose_full("p", "/c.yml", "up", ["-d"], env_file="/e.env")
        argv = run.call_args[0][0]
        self.assertEqual(argv[:8], ["compose", "-p", "p", "-f", "/c.yml", "--env-file", "/e.env", "up"])

    def test_no_env_file_means_the_same_command_as_before(self):
        with mock.patch.object(docker, "_run_full", return_value=(0, "", "")) as run:
            docker.compose_full("p", "/c.yml", "down")
        self.assertEqual(run.call_args[0][0], ["compose", "-p", "p", "-f", "/c.yml", "down"])

    def test_validate_keeps_the_env_file_inside_a_checkout(self):
        self.assertEqual(stacks.validate({"file": "c.yml", "project": "p", "env_file": ".env.spark"},
                                         has_checkout=True)["env_file"], ".env.spark")
        for bad in ("../secrets.env", "/etc/passwd"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                stacks.validate({"file": "c.yml", "project": "p", "env_file": bad}, has_checkout=True)
        self.assertEqual(stacks.validate({"file": "/c.yml", "project": "p", "env_file": "/home/x/e.env"},
                                         has_checkout=False)["env_file"], "/home/x/e.env")

    def test_a_missing_env_file_fails_the_job_before_anything_starts(self):
        with tempfile.TemporaryDirectory() as base:
            Path(base, "c.yml").write_text("services: {}\n")
            with self.assertRaisesRegex(stacks.StackError, "env file not found"):
                stacks.acquire(base, None, 1, {"file": "c.yml", "project": "p", "wait": 30.0,
                                               "env_file": "nope.env"}, Path(base))


class BenchFailFastTest(unittest.TestCase):
    def bench(self, job, running):
        store = mock.Mock()
        store.running.return_value = running
        store.hold.return_value = None
        base = {"id": 9, "bench_wait": None, "stack": None, "allow_noisy": False, "bench_fail_fast": False}
        base.update(job)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        return BenchRun(store, base, Path(tmp.name), lambda: False)

    def test_nothing_dgxq_runs_means_no_waiting_by_default(self):
        bench = self.bench({}, running=[])
        started = time.monotonic()
        with mock.patch.object(bench_mod, "quiet_check", return_value=["container old-stack running"]), \
                mock.patch.object(bench, "_held_sessions", return_value=""):
            ok, reason = bench.wait_quiet()
        self.assertFalse(ok)
        self.assertIn("nothing dgxq runs or holds", reason)
        self.assertLess(time.monotonic() - started, 2.0)

    def test_a_running_job_is_worth_waiting_for_within_the_bench_wait(self):
        bench = self.bench({"bench_wait": 0.4}, running=[{"id": 3}])
        with mock.patch.object(bench_mod, "quiet_check", return_value=["container x running"]), \
                mock.patch.object(bench, "_held_sessions", return_value=""):
            started = time.monotonic()
            ok, reason = bench.wait_quiet()
        self.assertFalse(ok)
        self.assertGreaterEqual(time.monotonic() - started, 0.3)
        self.assertIn("--bench-wait", reason)

    def test_the_fail_fast_flag_never_waits_even_when_jobs_run(self):
        bench = self.bench({"bench_fail_fast": True}, running=[{"id": 3}])
        with mock.patch.object(bench_mod, "quiet_check", return_value=["container x running"]), \
                mock.patch.object(bench, "_held_sessions", return_value=""):
            started = time.monotonic()
            ok, reason = bench.wait_quiet()
        self.assertFalse(ok)
        self.assertIn("--bench-fail-fast", reason)
        self.assertLess(time.monotonic() - started, 2.0)

    def test_a_quiet_box_passes(self):
        bench = self.bench({"bench_fail_fast": True}, running=[])
        with mock.patch.object(bench_mod, "quiet_check", return_value=[]):
            self.assertEqual(bench.wait_quiet(), (True, None))


class WaitSliceArtifactsContainersTest(HttpQueue):
    def test_wait_slice_exits_75_while_the_job_is_still_queued(self):
        job_id = self.store.submit(argv=["true"], label="slow", kind="gpu")
        code, _out, err = self.run_cli("wait", str(job_id), "--slice", "0.3")
        self.assertEqual(code, 75)
        self.assertIn("still", err)

    def test_artifacts_pull_copies_binary_files_exactly(self):
        job_id = self.store.submit(argv=["true"], label="art", kind="gpu")
        job_dir = Path(self.box.home) / "jobs" / str(job_id)
        (job_dir / "sub").mkdir(parents=True)
        blob = os.urandom(3000)
        (job_dir / "sub" / "plot.bin").write_bytes(blob)
        (job_dir / "result.txt").write_text("ok\n")
        self.store.update(job_id, job_dir=str(job_dir))
        out = Path(self.box.root) / "pulled"
        code, _out, err = self.run_cli("artifacts", str(job_id), "--pull", str(out))
        self.assertEqual(code, 0, err)
        self.assertEqual((out / "sub" / "plot.bin").read_bytes(), blob)
        self.assertEqual((out / "result.txt").read_text(), "ok\n")

    def test_raw_artifact_refuses_a_path_outside_the_job(self):
        job_id = self.store.submit(argv=["true"], label="art", kind="gpu")
        job_dir = Path(self.box.home) / "jobs" / str(job_id)
        job_dir.mkdir(parents=True)
        self.store.update(job_id, job_dir=str(job_dir))
        status, _text, _ = self.raw("GET", f"/v1/jobs/{job_id}/artifacts?path=../../queue.db&raw=1")
        self.assertIn(status, (400, 404))

    def test_containers_lists_the_project_and_shows_a_services_logs(self):
        self.box.make_docker()
        self.box.docker_state["containers"].append({
            "id": "id-app-api", "name": "app-api-1", "image": "app:1", "created": "2026-12-03T10:00:00Z",
            "running": True, "health": "healthy", "ip": "", "labels": {}, "project": "app", "service": "api",
            "logs": "listening on 8000\n"})
        self.box.save_docker()
        code, out, err = self.run_cli("containers", "--project", "app")
        self.assertEqual(code, 0, err)
        self.assertIn("app-api-1", out)
        code, out, err = self.run_cli("containers", "--project", "app", "--logs", "api", "--tail", "5")
        self.assertEqual(code, 0, err)
        self.assertIn("listening on 8000", out)

    def test_containers_logs_need_a_project_and_a_real_service(self):
        self.box.make_docker()
        code, _out, err = self.run_cli("containers", "--logs", "api")
        self.assertNotEqual(code, 0)
        self.assertIn("--project", err)
        status, text, _ = self.raw("GET", "/v1/containers?project=app&logs=nothere")
        self.assertEqual(status, 404, text)


if __name__ == "__main__":
    unittest.main()


class FakeStore:
    """Only the two queries the local-mirror prune reads."""
    def __init__(self, running=(), queued=()):
        self._running, self._queued = list(running), list(queued)

    def running(self):
        return self._running

    def queued(self):
        return self._queued


class LocalMirrorPruneTest(unittest.TestCase):
    def setUp(self):
        home = tempfile.TemporaryDirectory()
        self.addCleanup(home.cleanup)
        self.home = Path(home.name)
        self.repo = Repo(self)

    def upload_commit(self):
        """Upload the repo's HEAD the way the submit does, and return the checkout plus its mirror."""
        checkout, files, _ = local_checkout.build(str(self.repo.path), False)
        items = [{"name": f["name"], "data": f["data"], "sha256": hashlib.sha256(f["data"]).hexdigest(),
                  "bytes": len(f["data"]), "mode": "f"} for f in files]
        checkout["local"]["dir"] = staging.write(self.home, items)["dir"]
        return checkout, workspace.local_mirror(self.home, checkout)

    def has_object(self, mirror, sha):
        return subprocess.run(["git", "-C", str(mirror), "cat-file", "-e", sha], capture_output=True).returncode == 0

    def has_ref(self, mirror, sha):
        return self.has_object(mirror, f"refs/dgxq/local/{sha}")

    def test_an_upload_untouched_for_the_ttl_is_removed_with_its_objects(self):
        first, mirror = self.upload_commit()
        commit(self.repo, "b.py", "print(3)\n", "two")
        second, _ = self.upload_commit()
        self.assertTrue(self.has_ref(mirror, first["ref"]))
        removed = workspace.prune_local_refs(self.home, FakeStore(), time.time() + 8 * 86400, 7 * 86400)
        self.assertEqual(removed, 2)
        self.assertFalse(self.has_ref(mirror, first["ref"]))
        self.assertFalse(self.has_ref(mirror, second["ref"]))
        self.assertFalse(self.has_object(mirror, second["ref"]), "git gc dropped the unreachable commit")
        self.assertEqual(list((mirror / workspace.LOCAL_SEEN).iterdir()), [])

    def test_a_sha_that_a_queued_or_running_job_names_is_kept(self):
        first, mirror = self.upload_commit()
        commit(self.repo, "b.py", "print(3)\n", "two")
        second, _ = self.upload_commit()
        store = FakeStore(queued=[{"id": 7, "checkout": {"ref": first["ref"]}}])
        removed = workspace.prune_local_refs(self.home, store, time.time() + 8 * 86400, 7 * 86400)
        self.assertEqual(removed, 1)
        self.assertTrue(self.has_ref(mirror, first["ref"]), "a queued job still needs this commit")
        self.assertFalse(self.has_ref(mirror, second["ref"]))

    def test_a_recent_upload_is_kept(self):
        first, mirror = self.upload_commit()
        self.assertEqual(workspace.prune_local_refs(self.home, FakeStore(), time.time(), 7 * 86400), 0)
        self.assertTrue(self.has_ref(mirror, first["ref"]))

    def test_a_clone_of_a_url_repo_is_never_pruned(self):
        url_mirror = workspace.mirror_path(self.home, "https://example.invalid/acme/app.git")
        url_mirror.mkdir(parents=True)
        subprocess.run(["git", "init", "--bare", "-q", str(url_mirror)], check=True)
        subprocess.run(["git", "-C", str(url_mirror), "fetch", "-q", str(self.repo.path), "HEAD:refs/heads/main"],
                       check=True)
        self.assertEqual(workspace.prune_local_refs(self.home, FakeStore(), time.time() + 99 * 86400, 7 * 86400), 0)
        self.assertTrue(self.has_object(url_mirror, "refs/heads/main"))
