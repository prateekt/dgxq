"""Unit tests for the small modules that talk to the machine: docker, process stopping, Ollama lookups, retention
and the janitor's error paths. Each one is a failure the daemon has to survive without raising."""

import json
import os
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from dgxq import docker, fairness, housekeeping, ollama, preflight, reaper
from support.base import QueueBase
from support.fake_ollama import FakeOllama


def script(directory, body):
    path = Path(directory) / "fake-docker"
    path.write_text("#!/bin/sh\n" + body)
    path.chmod(0o755)
    return str(path)


class DockerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def use(self, body):
        patcher = mock.patch.dict(os.environ, {"DGXQ_DOCKER": script(self.tmp.name, body)})
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_a_missing_docker_fails_soft_everywhere(self):
        with mock.patch.dict(os.environ, {"DGXQ_DOCKER": "/nonexistent/docker"}):
            self.assertFalse(docker.available())
            self.assertIsNone(docker.running_ids())
            self.assertEqual(docker.inspect(["x"]), [])
            self.assertFalse(docker.stop(["x"]))
            self.assertIsNone(docker.compose_rows("p", "f.yaml"))
            self.assertEqual(docker.ollama_urls_from_containers(), [])
            rc, out, err = docker._run_full(["ps"])
            self.assertEqual((rc, out), (None, ""))
            self.assertIn("cannot run docker", err)

    def test_nothing_to_do_is_not_a_failure(self):
        self.assertTrue(docker.stop([]))
        self.assertEqual(docker.inspect([]), [])

    def test_a_hung_docker_times_out_with_a_reason(self):
        self.use("sleep 5\n")
        rc, _, err = docker._run_full(["ps"], timeout=0.2)
        self.assertIsNone(rc)
        self.assertIn("timed out", err)

    def test_garbage_from_inspect_is_an_empty_answer(self):
        self.use("echo 'not json'\n")
        self.assertEqual(docker.inspect(["abc"]), [])
        self.use("echo '[]'; exit 1\n")
        self.assertEqual(docker.inspect(["abc"]), [])

    def test_timestamps_with_nanoseconds_and_the_never_started_date(self):
        self.assertIsNotNone(docker._epoch("2026-12-03T10:00:00.123456789Z"))
        self.assertIsNotNone(docker._epoch("2026-12-03T10:00:00+02:00"))
        self.assertLess(docker._epoch("0001-01-01T00:00:00Z"), 0, "long before any job")
        self.assertIsNone(docker._epoch("yesterday"))
        self.assertIsNone(docker._epoch(None))

    def test_compose_rows_skips_lines_that_are_not_json(self):
        self.use("""echo '{"Service": "a"}'\necho 'WARN something'\necho '{bad'\necho '{"Service": "b"}'\n""")
        self.assertEqual(docker.compose_rows("p", "f.yaml"), [{"Service": "a"}, {"Service": "b"}])
        self.use("exit 1\n")
        self.assertIsNone(docker.compose_rows("p", "f.yaml"))

    def test_ollama_containers_are_found_by_image_and_address(self):
        info = json.dumps([
            {"Id": "a1", "Name": "/ollama", "Config": {"Image": "ollama/ollama", "Labels": {}},
             "State": {"Running": True, "Health": {"Status": "healthy"}}, "NetworkSettings": {"IPAddress": "10.0.0.5"}},
            {"Id": "b2", "Name": "/web", "Config": {"Image": "nginx"}, "State": {"Running": True},
             "NetworkSettings": {"IPAddress": "10.0.0.6"}},
            {"Id": "c3", "Name": "/ollama2", "Config": {"Image": "ollama/ollama"}, "State": {},
             "NetworkSettings": {"IPAddress": ""}},
        ])
        self.use(f"""case "$1" in ps) printf 'a1\\nb2\\nc3\\n';; inspect) cat <<'EOF'\n{info}\nEOF\n;; esac\n""")
        self.assertEqual(docker.ollama_urls_from_containers(), ["http://10.0.0.5:11434"])
        rows = docker.inspect(["a1", "b2", "c3"])
        self.assertEqual([r["health"] for r in rows], ["healthy", "none", "none"])


class ProcessStopTest(QueueBase):
    def spawn(self, command, **kw):
        proc = subprocess.Popen(command, **kw)
        threading.Thread(target=proc.wait, daemon=True).start()  # reap it, so a dead process is not a zombie
        self.addCleanup(lambda: proc.poll() is None and proc.kill())
        return proc

    def test_job_processes_reads_the_run_id_from_the_environment(self):
        proc_root = Path(self.box.proc)
        for pid, env in (("100", b"A=1\0DGXQ_RUN_ID=r1\0"), ("101", b"DGXQ_RUN_ID=r2\0"),
                         ("102", b"X=DGXQ_RUN_ID=r1\0"), (str(os.getpid()), b"DGXQ_RUN_ID=r1\0")):
            (proc_root / pid).mkdir()
            (proc_root / pid / "environ").write_bytes(env)
        (proc_root / "abc").mkdir()
        (proc_root / "103").mkdir()  # no environ: gone, or not ours to read
        self.assertEqual(reaper.job_processes("r1"), [100], "exact match only, and never this process")
        self.assertEqual(reaper.job_processes(""), [])
        self.assertEqual(reaper.job_processes(None), [])

    def test_an_unreadable_proc_root_finds_nothing(self):
        with mock.patch.dict(os.environ, {"DGXQ_PROC_ROOT": "/nonexistent/proc"}):
            self.assertEqual(reaper.job_processes("r1"), [])

    def test_permission_denied_means_alive_and_no_such_process_means_gone(self):
        with mock.patch("os.kill", side_effect=PermissionError), mock.patch("os.killpg", side_effect=PermissionError):
            self.assertTrue(reaper._alive(123))
            self.assertTrue(reaper._group_alive(123))
        with mock.patch("os.kill", side_effect=ProcessLookupError), \
                mock.patch("os.killpg", side_effect=ProcessLookupError):
            self.assertFalse(reaper._alive(123))
            self.assertFalse(reaper._group_alive(123))

    def test_a_process_that_exits_on_term_is_stopped_and_reported(self):
        proc = self.spawn(["sleep", "30"])
        self.assertEqual(reaper.stop_pids([proc.pid, 2 ** 22 + 7], grace=3), [proc.pid])
        self.assertIsNotNone(proc.poll())

    def test_a_process_that_ignores_term_is_killed_after_the_grace(self):
        proc = self.spawn(["sh", "-c", "trap '' TERM; while :; do sleep 0.1; done"])
        time.sleep(0.3)
        start = time.monotonic()
        self.assertEqual(reaper.stop_pids([proc.pid], grace=0.4), [proc.pid])
        self.assertLess(time.monotonic() - start, 5)
        proc.wait(timeout=5)  # SIGKILL cannot be ignored

    def test_a_process_group_left_behind_is_stopped(self):
        proc = self.spawn(["sleep", "30"], start_new_session=True)
        self.assertTrue(reaper.stop_group(proc.pid, grace=3))
        self.assertIsNotNone(proc.poll())
        self.assertFalse(reaper.stop_group(proc.pid, grace=0.1), "already gone")

    def test_it_never_signals_its_own_group_or_a_nonsense_one(self):
        for pgid in (None, 0, 1, os.getpgrp()):
            self.assertFalse(reaper.stop_group(pgid))


class JanitorTest(QueueBase):
    def janitor(self, **kw):
        return reaper.Janitor(self.store, interval=0.01, **kw)

    def test_a_sweep_that_raises_is_an_alert_and_the_janitor_keeps_going(self):
        janitor = self.janitor()
        calls = []

        def boom():
            calls.append(1)
            if len(calls) >= 2:
                janitor.stop()
            raise RuntimeError("disk gone")
        janitor.sweep = boom
        janitor.run()
        self.assertEqual(len(calls), 2, "the second pass ran")
        self.assertIn("disk gone", janitor.last_error)
        self.assertTrue(any(e["kind"] == "janitor_error" for e in self.store.events(limit=10)))

    def test_no_home_means_no_housekeeping_and_no_stack_sweep(self):
        janitor = self.janitor()
        self.assertIsNone(janitor.housekeep())
        self.assertEqual(janitor.sweep_stacks(), [])

    def test_stack_sweep_reports_what_it_stopped_and_what_it_could_not(self):
        janitor = self.janitor(home=self.box.home)
        outcome = [{"action": "stopped", "project": "a"}, {"action": "failed", "project": "b", "why": "busy"},
                   {"action": "kept", "project": "c"}]
        with mock.patch("dgxq.stacks.sweep_orphans", return_value=outcome):
            self.assertEqual(janitor.sweep_stacks(), outcome)
        kinds = [e["kind"] for e in self.store.events(limit=10)]
        self.assertIn("stack_stopped", kinds)
        self.assertIn("stack_teardown_failed", kinds)

    def test_a_running_bench_stops_the_stack_sweep(self):
        job = self.store.submit(argv=["true"], label="b", kind="bench")
        self.store.update(job, state="running")
        with mock.patch("dgxq.stacks.sweep_orphans", side_effect=AssertionError("must not run")):
            self.assertEqual(self.janitor(home=self.box.home).sweep_stacks(), [])

    def test_a_reservation_pauses_idle_model_unloading_unless_forced(self):
        self.store.create_hold("alice", "demo", self.store.clock() + 600)
        report = self.janitor().sweep()
        self.assertEqual(report["skipped"], ["reservation active"])

    def test_wait_until_gone(self):
        fake = FakeOllama({"m:1b": 2 ** 30}).start()
        self.addCleanup(fake.stop)
        fake.resident["m:1b"] = 1
        self.assertFalse(reaper.wait_until_gone(fake.url, "m:1b", timeout=0.7))
        fake.resident.clear()
        self.assertTrue(reaper.wait_until_gone(fake.url, "m:1b", timeout=2))
        fake.down = True
        self.assertFalse(reaper.wait_until_gone(fake.url, "m:1b", timeout=0.7), "unreachable is not gone")


class OllamaLookupTest(QueueBase):
    def test_names_and_tags(self):
        self.assertTrue(ollama._same("m:latest", "m"))
        self.assertFalse(ollama._same("m:7b", "m"))
        self.assertFalse(ollama._same("m:7b", "m:8b"))

    def test_the_default_endpoint_is_used_only_when_none_is_configured(self):
        with mock.patch.dict(os.environ):
            os.environ.pop("DGXQ_OLLAMA_URLS", None)
            self.assertEqual(ollama.endpoints(), [ollama.DEFAULT_URL])
            self.assertEqual(ollama.endpoints("http://x:1/"), [ollama.DEFAULT_URL, "http://x:1"])
        with mock.patch.dict(os.environ, {"DGXQ_OLLAMA_URLS": ""}):
            self.assertEqual(ollama.endpoints(), [])

    def test_sizes_and_residency_against_a_live_endpoint_and_a_dead_one(self):
        fake = FakeOllama({"m:1b": 5 * 2 ** 30}).start()
        self.addCleanup(fake.stop)
        self.assertEqual(ollama.model_size(fake.url, "m"), None, "a bare name matches only :latest")
        self.assertEqual(ollama.model_size(fake.url, "m:1b"), 5 * 2 ** 30)
        self.assertIsNone(ollama.model_size(fake.url, "other:1b"))
        self.assertIsNone(ollama.describe(fake.url, "other:1b"))
        self.assertEqual(ollama.describe(fake.url, "m:1b")["size_bytes"], 5 * 2 ** 30)
        self.assertIs(ollama.is_loaded(fake.url, "m:1b"), False)
        fake.resident["m:1b"] = 1
        self.assertIs(ollama.is_loaded(fake.url, "m:1b"), True)
        fake.down = True
        self.assertIsNone(ollama.model_size(fake.url, "m:1b"))
        self.assertIsNone(ollama.is_loaded(fake.url, "m:1b"))
        self.assertIsNone(ollama.describe(fake.url, "m:1b"))


class FairnessEnvTest(unittest.TestCase):
    def test_a_bad_aging_setting_falls_back(self):
        with mock.patch.dict(os.environ, {"DGXQ_AGING_S": "soon"}):
            self.assertEqual(fairness.aging_s(), 1800.0)
        with mock.patch.dict(os.environ, {"DGXQ_AGING_S": "60"}):
            self.assertEqual(fairness.aging_s(), 60.0)


class RetentionTest(QueueBase):
    def test_a_bad_setting_falls_back_to_the_default(self):
        with mock.patch.dict(os.environ, {"DGXQ_TEST_DAYS": "many"}):
            self.assertEqual(housekeeping._days("DGXQ_TEST_DAYS", 14), 14)

    def test_old_logs_and_job_dirs_of_finished_jobs_go_and_the_rest_stay(self):
        home = Path(self.box.home)
        (home / "logs").mkdir(exist_ok=True)
        (home / "jobs").mkdir(exist_ok=True)
        done = self.store.submit(argv=["true"], label="d")
        self.store.update(done, state="done", ended_at=self.store.clock())
        live = self.store.submit(argv=["true"], label="l")
        self.store.update(live, state="running")
        old = time.time() - 40 * 86400
        for name in (f"{done}.log", f"{live}.log", "notes.log"):
            path = home / "logs" / name
            path.write_text("x")
            os.utime(path, (old, old))
        for name in (str(done), str(live), "scratch"):
            path = home / "jobs" / name
            path.mkdir()
            os.utime(path, (old, old))
        report = housekeeping.run(self.store, home)
        self.assertEqual(report["logs_removed"], 1)
        self.assertEqual(report["job_dirs_removed"], 1)
        self.assertFalse((home / "logs" / f"{done}.log").exists())
        self.assertTrue((home / "logs" / f"{live}.log").exists(), "a running job's log stays")
        self.assertTrue((home / "logs" / "notes.log").exists(), "not a job log: not ours to delete")
        self.assertTrue((home / "jobs" / "scratch").exists())
        self.assertTrue((home / "jobs" / str(live)).exists())

    def test_backups_keep_only_the_newest(self):
        home = Path(self.box.home)
        with mock.patch.dict(os.environ, {"DGXQ_BACKUP_KEEP": "2"}):
            for day in range(4):
                housekeeping.backup_daily(self.store, home, 1_700_000_000 + day * 86400)
            self.assertEqual(len(list((home / "backups").glob("queue-*.db"))), 2)
            self.assertIsNone(housekeeping.backup_daily(self.store, home, 1_700_000_000 + 3 * 86400), "once a day")


class PreflightGapsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        patcher = mock.patch.dict(os.environ, {"DGXQ_OLLAMA_URLS": ""})
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_an_installed_model_passes_and_a_missing_one_is_named(self):
        fake = FakeOllama({"small:1b": 2 ** 30}).start()
        self.addCleanup(fake.stop)
        with mock.patch.dict(os.environ, {"DGXQ_OLLAMA_URLS": fake.url}):
            self.assertEqual(preflight.check({"argv": ["true"], "model": "small:1b"}), [])
            (problem,) = preflight.check({"argv": ["true"], "model": "huge:70b"})
            self.assertIn("huge:70b is not installed", problem)
            self.assertIn("dgxq pull huge:70b", problem)

    def test_an_endpoint_that_is_down_is_not_a_false_alarm(self):
        fake = FakeOllama({"small:1b": 2 ** 30}).start()
        self.addCleanup(fake.stop)
        fake.down = True
        with mock.patch.dict(os.environ, {"DGXQ_OLLAMA_URLS": fake.url}):
            self.assertEqual(preflight.check({"argv": ["true"], "model": "huge:70b"}), [])

    def test_an_empty_command_and_a_relative_script_in_a_checkout(self):
        self.assertEqual(preflight._command([], {}, None, None, False), [])
        checkout = {"repo": "/r", "ref": "main"}
        self.assertEqual(preflight._command(["./run.sh"], {}, None, checkout, False), [], "made at start")

    def test_a_missing_relative_script_is_reported_against_its_cwd(self):
        (problem,) = preflight._command(["./gone.sh"], {}, self.tmp.name, None, False)
        self.assertIn("./gone.sh does not exist", problem)

    def test_git_that_cannot_run_is_not_a_false_alarm(self):
        repo = Path(self.tmp.name)
        with mock.patch("subprocess.run", side_effect=OSError("no git")):
            self.assertEqual(preflight.check({"argv": ["true"], "checkout": {"repo": str(repo), "ref": "main"}}), [])


if __name__ == "__main__":
    unittest.main()
