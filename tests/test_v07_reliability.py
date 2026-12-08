"""Comprehensive regression tests for the dgxq 0.7.0 Reliability and Overhaul release."""

from __future__ import annotations

import base64
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from dgxq import (
    CAPABILITIES,
    __version__,
    auth,
    bench,
    doctor,
    durable,
    guardrails,
    ollama,
    power,
    preflight,
    reaper,
    server,
    sessions,
    stacks,
    store as store_mod,
    thermal,
    triage,
    worker as worker_mod,
)
from dgxq.cli import local_checkout

ROOT = Path(__file__).resolve().parent.parent
GIT_ENV = {
    **os.environ,
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@t",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@t",
}


class Track1AntiLoopUmaskReaperTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v07-t1-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_runner_resets_child_umask_0022_and_honors_override(self):
        old_umask = os.umask(0o077)
        try:
            def run_touch(filename: str, umask_env: str | None) -> int:
                out_file = self.tmp / filename
                exit_file = self.tmp / f"{filename}.exit"
                env = dict(os.environ)
                if umask_env is None:
                    env.pop("DGXQ_JOB_UMASK", None)
                else:
                    env["DGXQ_JOB_UMASK"] = umask_env
                res = subprocess.run(
                    [sys.executable, "-m", "dgxq.runner", str(exit_file), "--", sys.executable, "-c",
                     f"open({str(out_file)!r}, 'w').write('ok')"],
                    cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=15,
                )
                self.assertEqual(res.returncode, 0, res.stderr)
                return stat.S_IMODE(out_file.stat().st_mode)

            self.assertEqual(run_touch("default.txt", None), 0o644)
            self.assertEqual(run_touch("custom.txt", "0027"), 0o640)
            self.assertEqual(run_touch("keep.txt", "keep"), 0o600)
        finally:
            os.umask(old_umask)

    def test_crash_loop_alert_and_auto_fail_and_opt_out(self):
        db = store_mod.Store(self.tmp / "q.db")
        self.addCleanup(db.close)
        w = worker_mod.Worker(db, self.tmp / "logs")

        def run_case(guard_enabled: bool, restarts: int) -> dict:
            cmd = "import time; time.sleep(30)" if guard_enabled else "import time; time.sleep(0.45)"
            jid = db.submit(
                argv=[sys.executable, "-c", cmd],
                label="loop-test", kind="light", timeout=30.0,
                crash_loop_guard=guard_enabled,
            )
            fake_rows = [{
                "id": "abc123def456",
                "name": "plato-privacy-minio-init-1",
                "project": "plato-privacy",
                "service": "minio-init",
                "running": False,
                "restarting": True,
                "status": "restarting",
                "restart_count": restarts,
                "exit_code": 126,
                "started": "2026-12-04T00:00:00Z",
                "created": "2026-12-04T00:00:00Z",
                "run_id": "",
            }]
            fake_snap = {"docker": True, "containers": [], "all_containers": [], "models": {}}
            env = {
                "DGXQ_CRASH_LOOP_ALERT_RESTARTS": "3",
                "DGXQ_CRASH_LOOP_RESTARTS": "8",
            }
            with mock.patch.dict(os.environ, env), \
                 mock.patch("dgxq.worker._crash_loop_poll_s", return_value=0.1), \
                 mock.patch("dgxq.reaper.snapshot", return_value=fake_snap), \
                 mock.patch("dgxq.reaper.reap", return_value={}), \
                 mock.patch("dgxq.docker.container_restart_states", return_value=fake_rows), \
                 mock.patch("dgxq.docker.logs", return_value="exec /init.sh: permission denied"):
                w.execute(db.get(jid))
            return db.get(jid)

        failed_job = run_case(guard_enabled=True, restarts=8)
        self.assertEqual(failed_job["state"], "failed")
        self.assertIn("crash-loop", failed_job["reason"])
        self.assertIn("plato-privacy-minio-init-1", failed_job["reason"])
        self.assertIn("permission denied", failed_job["reason"])
        self.assertTrue(any(e["kind"] == "container_crash_loop" for e in db.events(limit=20)))

        opt_out_job = run_case(guard_enabled=False, restarts=12)
        self.assertEqual(opt_out_job["state"], "done")

    def test_stacks_acquire_fails_fast_on_crash_loop_container(self):
        db = store_mod.Store(self.tmp / "q.db")
        self.addCleanup(db.close)
        compose = self.tmp / "docker-compose.yaml"
        compose.write_text("services:\n  init:\n    image: alpine\n")
        fake_rows = [{
            "id": "deadbeef1234",
            "name": "proj-init-1",
            "project": "proj",
            "service": "init",
            "running": False,
            "restarting": True,
            "status": "restarting",
            "restart_count": 3,
            "exit_code": 126,
            "created": "2026-12-04T00:00:00Z",
        }]

        def fake_compose_full(project, file, action, args, timeout=300.0, env_file=None, stop_wanted=None, on_poll=None):
            if on_poll is not None:
                reason = on_poll()
                if reason:
                    return 1, "", reason
            return 0, "", ""

        with mock.patch("dgxq.stacks._is_up", return_value=(False, False, True)), \
             mock.patch("dgxq.docker.compose_full", side_effect=fake_compose_full), \
             mock.patch("dgxq.docker.project_containers", return_value=fake_rows), \
             mock.patch("dgxq.docker.logs", return_value="sh: /init.sh: Permission denied"):
            with self.assertRaises(stacks.StackError) as ctx:
                stacks.acquire(self.tmp, db, 1, {"file": str(compose), "project": "proj", "wait_s": 10}, None)
        self.assertIn("proj-init-1", str(ctx.exception))
        self.assertIn("Permission denied", str(ctx.exception))

    def test_reaper_immediately_stops_crash_looping_container_when_other_lane_busy(self):
        db = store_mod.Store(self.tmp / "q.db")
        self.addCleanup(db.close)
        j1 = db.submit(argv=["true"], label="j1", kind="light")
        j2 = db.submit(argv=["true"], label="j2", kind="gpu")
        db.update(j2, state="running", started_at=time.time() - 5)

        snap = {"containers": [], "all_containers": [], "docker": True}
        info = [
            {"id": "normal111111", "name": "normal-worker", "project": "other", "image": "alpine",
             "running": True, "restarting": False, "status": "running", "restart_count": 0,
             "exit_code": 0, "started": time.time(), "created": time.time(), "run_id": ""},
            {"id": "loop22222222", "name": "bad-init", "project": "mine", "image": "alpine",
             "running": False, "restarting": True, "status": "restarting", "restart_count": 4,
             "exit_code": 126, "started": time.time(), "created": time.time(), "run_id": ""},
        ]
        stopped: list[str] = []
        removed: list[str] = []
        actions: dict = {"deferred": [], "stopped_containers": [], "removed_containers": []}
        with mock.patch("dgxq.docker.running_ids", return_value=["normal111111"]), \
             mock.patch("dgxq.docker.all_ids", return_value=["normal111111", "loop22222222"]), \
             mock.patch("dgxq.docker.inspect", return_value=info), \
             mock.patch("dgxq.docker.stop", side_effect=lambda cids, timeout=10: (stopped.extend(cids), True)[1]), \
             mock.patch("dgxq.docker.remove", side_effect=lambda cids: (removed.extend(cids), True)[1]):
            reaper._reap_containers(db, db.get(j1), snap, [db.get(j2)], actions)
        self.assertIn("loop22222222", stopped)
        self.assertIn("loop22222222", removed)
        self.assertNotIn("normal111111", stopped)
        self.assertEqual(actions["deferred_containers"], ["normal111111"])

    def test_job_silent_warns_once_without_killing(self):
        db = store_mod.Store(self.tmp / "q.db")
        self.addCleanup(db.close)
        w = worker_mod.Worker(db, self.tmp / "logs")
        jid = db.submit(
            argv=[sys.executable, "-c", "import time; time.sleep(0.55)"],
            label="silent-job", kind="light", timeout=10.0,
        )
        with mock.patch.dict(os.environ, {"DGXQ_STALL_WARN_S": "0.15"}), \
             mock.patch("dgxq.sysinfo.gpu_telemetry", return_value={"util": 0}):
            w.execute(db.get(jid))
        job = db.get(jid)
        self.assertEqual(job["state"], "done")
        silent_events = [e for e in db.events(limit=20) if e["kind"] == "job_silent"]
        self.assertEqual(len(silent_events), 1)

    def test_triage_classifies_crash_loop_session_ttl_and_oom_neg9(self):
        cl = triage.classify({"state": "failed", "exit_code": None, "reason_tail": "",
                              "reason": "container plato-minio-init is crash-looping (8 restarts, exit 126)"})
        self.assertIsNotNone(cl)
        self.assertEqual(cl["kind"], "crash_loop")
        ttl = triage.classify({"state": "failed", "exit_code": None, "reason_tail": "",
                               "reason": "session TTL reached (3600s)"})
        self.assertIsNotNone(ttl)
        self.assertEqual(ttl["kind"], "session_ttl")
        oom = triage.classify({"state": "failed", "exit_code": -9, "reason_tail": "", "reason": "killed"})
        self.assertIsNotNone(oom)
        self.assertEqual(oom["kind"], "killed")
        self.assertIn("out-of-memory", oom["hint"])


class Track2ConcurrencySessionsThermalTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v07-t2-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_sessions_have_no_preexec_fn_and_resolve_relative_step_cwd(self):
        src = (ROOT / "dgxq" / "sessions.py").read_text(encoding="utf-8")
        self.assertNotIn("preexec_fn=", src)

        base = self.tmp / "ws"
        sub = base / "sub"
        sub.mkdir(parents=True)
        db = store_mod.Store(self.tmp / "q.db")
        self.addCleanup(db.close)
        w = worker_mod.Worker(db, self.tmp / "logs")
        jid = db.submit(
            argv=[], label="sess-rel", kind="light", cwd=str(base),
            session={"idle_s": 5.0, "ttl_s": 30.0, "hold": True, "reason": "rel cwd test"},
        )
        db.update(jid, state="running", started_at=time.time())
        t = threading.Thread(target=w.execute, args=(db.get(jid),), daemon=True)
        t.start()
        try:
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                cur = db.get(jid)
                if cur["state"] == "running" and (cur.get("metrics") or {}).get("session", {}).get("ready"):
                    break
                time.sleep(0.05)
            step, err, status = db.add_session_step_if_open(
                jid, [sys.executable, "-c", "import os; print(os.getcwd())"],
                cwd="sub", owner=None, admin=True,
            )
            self.assertIsNone(err, f"unexpected err status={status}: {err}")
            w.wake_session(jid)
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                s = db.get_session_step(step["id"])
                if s["state"] in store_mod.TERMINAL:
                    break
                time.sleep(0.05)
            s = db.get_session_step(step["id"])
            self.assertEqual(s["state"], "done")
            self.assertIn(str(sub.resolve()), Path(s["log_path"]).read_text())
        finally:
            db.request_session_end(jid, force=True)
            w.wake_session(jid)
            t.join(timeout=5.0)
        self.assertEqual(db.get(jid)["state"], "done")

    def test_store_reconcile_session_steps_marks_orphans_lost(self):
        db = store_mod.Store(self.tmp / "q.db")
        self.addCleanup(db.close)
        jid = db.submit(argv=[], label="s", kind="light",
                        session={"idle_s": 60.0, "ttl_s": 120.0, "hold": True, "reason": "r"})
        db.update(jid, state="running", started_at=time.time())
        db.merge_metrics(jid, session={"ready": True, "state": "open"})
        step, err, _ = db.add_session_step_if_open(jid, ["true"], owner=None, admin=True)
        self.assertIsNone(err)
        db.start_session_step(step["id"], str(self.tmp / "step.log"))
        db.finish(jid, "lost", None, reason="daemon died")
        orphans = db.reconcile_session_steps()
        self.assertEqual(orphans, 1)
        self.assertEqual(db.get_session_step(step["id"])["state"], "lost")

    def test_thermal_partial_pause_vanished_sensor_and_per_source_drop(self):
        db = store_mod.Store(self.tmp / "q.db")
        self.addCleanup(db.close)
        clock = [100.0]
        temps = {"gpu_c": 90.0, "acpi_c": 60.0}
        jid = db.submit(argv=["true"], label="hot", kind="gpu",
                        stack={"file": str(self.tmp / "c.yaml"), "project": "p1"})
        guard = thermal.ThermalGuard(
            db, self.tmp / "thermal.jsonl", mode="pause", gpu_high=85.0, gpu_low=72.0,
            cpu_high=98.0, cpu_low=82.0, sustain_s=1.0,
            ineffective_s=5.0, cool_drop_c=3.0, interval=0.0,
            read=lambda: dict(temps),
            containers=lambda _jid: ["c1", "c2"],
            clock=lambda: clock[0],
        )
        guard.tick(jid, 999999, kind="gpu")
        clock[0] += 2.0
        with mock.patch("dgxq.thermal._signal_group", return_value=True), \
             mock.patch("dgxq.docker.pause", side_effect=lambda cids: cids == ["c1"]):
            guard.tick(jid, 999999, kind="gpu")
        self.assertEqual(guard.paused[jid]["containers"], ["c1"])

        # GPU stays 90C, ACPI drops to 40C -> per-source check still detects GPU didn't cool!
        temps["acpi_c"] = 40.0
        clock[0] += 6.0
        unpaused = []
        with mock.patch("dgxq.thermal._signal_group", return_value=True), \
             mock.patch("dgxq.docker.unpause", side_effect=lambda cids: (unpaused.extend(cids), True)[1]):
            guard.tick(jid, 999999, kind="gpu")
        self.assertEqual(unpaused, ["c1"])
        self.assertTrue(any(e["kind"] == "thermal_pause_ineffective" for e in db.events(limit=20)))

        # Sensor vanishes -> sampling (not probe) clears hot_sources; probe stays read-only
        temps["gpu_c"] = None
        temps["acpi_c"] = 50.0
        clock[0] += 1.0
        before_probe = sorted(guard.hot_sources)
        guard.probe()  # must not mutate hysteresis
        self.assertEqual(sorted(guard.hot_sources), before_probe)
        guard.start_blocked()  # samples and clears vanished GPU source
        snap = guard.snapshot()
        self.assertNotIn("gpu", snap["hot_sources"])


class Track3CliPreflightBenchOllamaTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v07-t3-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_checkout_local_has_mode_key_and_shallow_snapshot_bundle(self):
        repo = self.tmp / "repo"
        repo.mkdir()
        subprocess.run(["git", "init", "-q", str(repo)], check=True, env=GIT_ENV)
        (repo / "a.bin").write_bytes(os.urandom(120_000))
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True, env=GIT_ENV)
        subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "c1"], check=True, env=GIT_ENV)
        (repo / "a.bin").write_text("small-now\n")
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True, env=GIT_ENV)
        subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "c2"], check=True, env=GIT_ENV)

        checkout, files, summary = local_checkout.build(str(repo), allow_dirty=False)
        for f in files:
            self.assertIn("mode", f)
        self.assertFalse(checkout["local"].get("shallow", False))

        with mock.patch("dgxq.staging.limit_bytes", return_value=32_000):
            checkout_s, files_s, summary_s = local_checkout.build(str(repo), allow_dirty=False)
        self.assertTrue(checkout_s["local"].get("shallow"))
        self.assertTrue(summary_s.get("shallow"))
        for f in files_s:
            self.assertIn("mode", f)

    def test_preflight_pythonpath_stack_env_file_heredoc_and_nested_case(self):
        mod_dir = self.tmp / "custom_mods"
        mod_dir.mkdir()
        (mod_dir / "my_v07_pkg.py").write_text("X = 1\n")
        script = self.tmp / "run.py"
        script.write_text("import my_v07_pkg\nprint(my_v07_pkg.X)\n")
        compose = self.tmp / "docker-compose.yaml"
        compose.write_text("services: {}\n")

        job = {
            "argv": [sys.executable, str(script)],
            "cwd": str(self.tmp),
            "env": {"PYTHONPATH": str(mod_dir)},
            "stack": {"file": str(compose), "project": "p", "env_file": str(self.tmp / "missing.env")},
        }
        probs = preflight.check(job)
        self.assertFalse(any("my_v07_pkg" in p for p in probs), probs)
        self.assertTrue(any("missing.env" in p for p in probs), probs)

        shell_cmd = """
# $(not_a_real_command_xyz)
cat <<'EOF'
$(also_not_a_command_xyz)
EOF
case foo in
  foo)
    case bar in
      bar) echo ok ;;
    esac
    ;;
esac
"""
        probs2 = preflight.check({"argv": ["bash", "-lc", shell_cmd], "cwd": str(self.tmp), "env": {}})
        self.assertEqual(probs2, [])

    def test_bench_allow_noisy_skips_wait_and_unreadable_invalidates(self):
        db = store_mod.Store(self.tmp / "q.db")
        self.addCleanup(db.close)
        job = {"id": 1, "kind": "bench", "allow_noisy": True, "bench_wait": None,
               "model": None, "ollama_url": None, "require_inputs": [], "expect_count": None}
        bdir = self.tmp / "b"
        bdir.mkdir()
        with mock.patch.dict(os.environ, {"DGXQ_BENCH_BASELINE_S": "0"}), \
             mock.patch("dgxq.bench.ollama.endpoints", return_value=[]), \
             mock.patch("dgxq.bench.other_stacks", return_value=[]), \
             mock.patch("dgxq.bench.sysinfo.compute_apps", return_value=[(99999, "foreign", 100)]), \
             mock.patch("dgxq.bench.sysinfo.load_per_cpu", return_value=0.1), \
             mock.patch("dgxq.bench.sysinfo.mem_and_swap_mb", return_value=(10000.0, 0.0)), \
             mock.patch("dgxq.bench.sysinfo.gpu_telemetry", return_value={
                 "power_w": 25.0, "util": 0.0, "temp_c": 40.0, "throttled": False,
             }), \
             mock.patch("dgxq.bench.time.sleep") as mock_sleep:
            run = bench.BenchRun(db, job, bdir, lambda: False)
            with mock.patch.object(run, "run_baselines", return_value=True):
                ok, reason = run.preflight()
            self.addCleanup(run.close)
        self.assertTrue(ok, reason)
        mock_sleep.assert_not_called()

        # Unreadable telemetry samples during run must invalidate verdict
        run.noisy = False
        run.recorder.unreadable = 2
        run.unreadable_before = 0
        run.swap_before = 0.0
        with mock.patch("dgxq.bench.sysinfo.mem_and_swap_mb", return_value=(10000.0, 0.0)):
            verdict = run.finish("done", 0)
        self.assertFalse(verdict["valid"])
        self.assertTrue(any("telemetry" in r or "unreadable" in r for r in verdict["invalid_reasons"]), verdict)

    def test_ollama_discovery_invalidation_and_private_ip_proxy_bypass(self):
        self.assertTrue(ollama._is_direct_host("127.0.0.1"))
        self.assertTrue(ollama._is_direct_host("172.18.0.5"))
        self.assertTrue(ollama._is_direct_host("10.0.0.9"))
        self.assertFalse(ollama._is_direct_host("example.com"))
        with ollama._DISCOVER_LOCK:
            ollama._DISCOVERED["at"] = time.monotonic()
            ollama._DISCOVERED["urls"] = ["http://172.18.0.5:11434"]
        ollama.invalidate_discovery()
        with ollama._DISCOVER_LOCK:
            self.assertIsNone(ollama._DISCOVERED["at"])


class Track4PerfSqliteHttpCacheTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v07-t4-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_power_sampler_bounded_deque_keeps_exact_summary(self):
        idx = [0]

        def fake_read():
            idx[0] += 1
            if idx[0] >= 50:
                s._stop_event.set()
            return float(idx[0]), 80.0

        with mock.patch("dgxq.power.read_sample", side_effect=fake_read), \
             mock.patch("dgxq.sysinfo.mem_available_mb", return_value=10000.0):
            s = power.PowerSampler(interval=0.0001, max_samples=10)
            s.start()
            s.join(timeout=5.0)
            summary = s.finish()
        self.assertEqual(len(s.samples), 10)
        self.assertEqual(summary["samples"], 50)
        self.assertAlmostEqual(summary["avg_power_w"], 25.5, places=1)
        self.assertAlmostEqual(summary["max_power_w"], 50.0, places=1)

    def test_probe_cache_singleflight_coalesces_concurrent_callers(self):
        cache = server._ProbeCache()
        calls = [0]
        lock = threading.Lock()

        def slow_probe():
            with lock:
                calls[0] += 1
            time.sleep(0.1)
            return {"ok": True, "n": calls[0]}

        results = []
        threads = [
            threading.Thread(target=lambda: results.append(cache.get_or_compute("doctor", slow_probe)))
            for _ in range(8)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5.0)
        self.assertEqual(len(results), 8)
        self.assertEqual(calls[0], 1)

    def test_store_v14_indexes_and_o1_deferred_job_ids(self):
        db = store_mod.Store(self.tmp / "q.db")
        self.addCleanup(db.close)
        self.assertEqual(store_mod.SCHEMA_VERSION, 15)
        idxs = {r[0] for r in db._db.execute("SELECT name FROM sqlite_master WHERE type='index'").fetchall()}
        self.assertIn("jobs_state_owner", idxs)
        self.assertIn("jobs_owner_queued", idxs)
        self.assertIn("jobs_state_id", idxs)

        jid = db.submit(argv=["true"], label="def")
        db.merge_metrics(jid, reaper={"deferred_containers": [{"id": "c1", "name": "n1"}]})
        self.assertIn(jid, json.loads(db.kv_get("deferred_job_ids") or "[]"))
        db.merge_metrics(jid, reaper={"deferred_containers": []})
        self.assertNotIn(jid, json.loads(db.kv_get("deferred_job_ids") or "[]"))


class Track5SecurityDeployTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v07-t5-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.store = store_mod.Store(self.tmp / "q.db")
        self.addCleanup(self.store.close)
        self.worker = worker_mod.Worker(self.store, self.tmp / "logs")
        self.token = "admin-token-v07"
        self.ctx = server.Context(self.store, self.worker, self.token, ["127.0.0.1"], home=self.tmp)
        self.srv = server.DGXQServer(("127.0.0.1", 0), server.Handler, self.ctx)
        self.port = self.srv.server_address[1]
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.addCleanup(self.srv.shutdown)
        self.addCleanup(self.srv.server_close)
        self.alice = auth.create(self.tmp, "alice")
        self.bob = auth.create(self.tmp, "bob")

    def _req(self, method: str, path: str, body=None, token=None):
        import urllib.error
        import urllib.request
        url = f"http://127.0.0.1:{self.port}{path}"
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Authorization": f"Bearer {token or self.token}"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                raw = resp.read()
                return resp.status, raw
        except urllib.error.HTTPError as err:
            raw = err.read()
            err.close()
            return err.code, raw

    def test_retry_of_and_artifacts_enforce_owner_authz_and_stream(self):
        staged_file = [{"name": "secret.txt", "data": base64.b64encode(b"topsecret").decode(), "mode": ""}]
        code, raw = self._req("POST", "/v1/jobs", {
            "argv": ["true"], "label": "alice-job", "files": staged_file,
        }, token=self.alice)
        self.assertEqual(code, 201, raw)
        alice_id = json.loads(raw)["id"]

        job_dir = self.tmp / "jobs" / str(alice_id)
        job_dir.mkdir(parents=True, exist_ok=True)
        (job_dir / "out.bin").write_bytes(b"hello-stream-0.7.0")
        self.store.update(alice_id, job_dir=str(job_dir))

        code, raw = self._req("POST", "/v1/jobs", {
            "argv": ["true"], "label": "steal", "retry_of": alice_id,
        }, token=self.bob)
        self.assertEqual(code, 403, raw)

        code, _ = self._req("GET", f"/v1/jobs/{alice_id}/artifacts?path=out.bin&raw=1", token=self.bob)
        self.assertEqual(code, 403)
        code, raw = self._req("GET", f"/v1/jobs/{alice_id}/artifacts?path=out.bin&raw=1", token=self.alice)
        self.assertEqual(code, 200)
        self.assertEqual(raw, b"hello-stream-0.7.0")

        log_file = self.worker.log_path(alice_id)
        log_file.parent.mkdir(parents=True, exist_ok=True)
        log_file.write_text("line1\n")
        code, raw = self._req("GET", f"/v1/jobs/{alice_id}/logs?offset=0", token=self.alice)
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(raw)["size"], 6)

    def test_reserve_missing_id_400_bounds_and_429_no_fsync(self):
        code, _ = self._req("POST", "/v1/reserve", {"action": "release"}, token=self.token)
        self.assertEqual(code, 400)

        with mock.patch.dict(os.environ, {"DGXQ_MAX_PRIORITY": "5", "DGXQ_MAX_TIMEOUT_S": "60"}):
            self.assertEqual(self._req("POST", "/v1/jobs", {"argv": ["true"], "priority": 9}, token=self.bob)[0], 400)
            self.assertEqual(self._req("POST", "/v1/jobs", {"argv": ["true"], "timeout": 120}, token=self.bob)[0], 400)
        self.assertEqual(self._req("POST", "/v1/jobs", {"argv": ["tr\x00ue"]}, token=self.bob)[0], 400)
        self.assertEqual(self._req("POST", "/v1/jobs", {
            "argv": [], "kind": "light", "resumable": True,
            "session": {"idle_s": 60, "ttl_s": 120, "hold": True, "reason": "x"},
        }, token=self.token)[0], 400)

        sync_flags = []
        orig = durable.append_jsonl

        def spy(path, record, sync=True):
            sync_flags.append((record.get("status"), sync))
            return orig(path, record, sync=sync)

        with mock.patch.dict(os.environ, {"DGXQ_MAX_QUEUED_PER_OWNER": "0"}), \
             mock.patch("dgxq.durable.append_jsonl", side_effect=spy):
            code, _ = self._req("POST", "/v1/jobs", {"argv": ["true"]}, token=self.bob)
        self.assertEqual(code, 429)
        self.assertIn((429, False), sync_flags)

    def test_guardrails_and_doctor_require_negative_daemon_oom_score(self):
        recs_zero = guardrails.recommendations({"daemon_oom": 0, "earlyoom": True, "floors_set": True})
        self.assertTrue(any(r["id"] == "daemon-oom-priority" for r in recs_zero))
        recs_neg = guardrails.recommendations({"daemon_oom": -900, "earlyoom": True, "floors_set": True})
        self.assertFalse(any(r["id"] == "daemon-oom-priority" for r in recs_neg))

        with mock.patch("dgxq.common.read_oom_score", return_value=0):
            checks = doctor.oom_and_floor_checks()
        oom_check = next(c for c in checks if c["name"] == "daemon_oom_score")
        self.assertFalse(oom_check["ok"])

    def test_version_and_capabilities_070(self):
        self.assertGreaterEqual(tuple(int(p) for p in __version__.split(".")[:2]), (0, 7))
        self.assertIn("crash-loop-guard", CAPABILITIES)

    def test_activate_stale_lock_recovery_and_live_sha_verification(self):
        home = self.tmp / "fakehome"
        state = home / ".local/state/dgxq"
        (home / ".local/bin").mkdir(parents=True)
        state.mkdir(parents=True)
        lockdir = state / "deploy.lock.d"
        lockdir.mkdir()
        (lockdir / "pid").write_text("99999999\n")

        cur = home / "dgxq"
        nxt = home / "dgxq.next"
        for d, ver, sha in ((cur, "0.6.0", "aaaa111"), (nxt, "0.7.0", "bbbb222")):
            (d / "dgxq").mkdir(parents=True)
            (d / "deploy").mkdir(parents=True)
            (d / "dgxq" / "__init__.py").write_text(f'__version__ = "{ver}"\n')
            (d / "VERSION").write_text(f"{sha}\n")
            (d / "deploy" / "install.sh").write_text("#!/bin/sh\nexit 0\n")

        fake_dgxq = home / ".local/bin/dgxq"
        fake_dgxq.write_text("""#!/bin/sh
if [ "$1" = "status" ] && [ "$2" = "--json" ]; then
  echo '{"control": "open", "daemon": {"version": "0.7.0", "sha": "aaaa111"}}'
  exit 0
fi
if [ "$1" = "status" ]; then
  echo "dgxq 0.6.0 (idle)"
  exit 0
fi
exit 0
""")
        fake_dgxq.chmod(0o755)
        env = {
            **os.environ,
            "HOME": str(home),
            "DGXQ_STATE_DIR": str(state),
            "REMOTE_DIR": "dgxq",
            "SHA": "bbbb222",
            "HEALTH_WAIT_S": "1",
            "HEALTH_POLL_S": "1",
        }
        res = subprocess.run(["bash", str(ROOT / "deploy/activate.sh")], env=env, capture_output=True, text=True, timeout=30)
        self.assertIn("recovering stale deploy lock", res.stdout)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("ROLLING BACK", res.stderr)
        self.assertFalse(lockdir.exists())


if __name__ == "__main__":
    unittest.main()
