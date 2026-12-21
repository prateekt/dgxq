"""Regression tests for dgxq 0.24.0 queue reliability hardening."""

from __future__ import annotations

import asyncio
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dgxq import (
    bench,
    breaker,
    disk,
    runtimes,
    server,
    store as storemod,
    sysinfo,
    thermal,
    triage,
    worker,
)
from dgxq.watchdog import health as wd_health, plug as wd_plug


def _clean_sample(throttled: bool = False, mask: str = "0x0") -> dict:
    return {
        "swap_mb": 0.0,
        "mem_avail_mb": 100000.0,
        "throttled": throttled,
        "throttle_mask": mask,
        "foreign_apps": [],
        "power_w": 55.0,
        "util": 85.0,
        "temp_c": 74.0,
    }


def _make_bench_run(tmp: Path) -> bench.BenchRun:
    job_dir = tmp / "job"
    job_dir.mkdir(exist_ok=True)
    br = bench.BenchRun.__new__(bench.BenchRun)
    br.job = {"id": 999, "label": "test-bench", "allow_noisy": False, "expect_count": None}
    br.job_dir = job_dir
    br.recorder = bench.Recorder(job_dir / "metrics.jsonl")
    br.report = {}
    br.quiet_offenders = []
    br.closed = False
    br.started = False
    return br


class BenchHwThermalTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v24-hw-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_single_hw_thermal_pulse_tolerated_in_long_run(self):
        br = _make_bench_run(self.tmp)
        self.addCleanup(br.recorder.stop)
        br.recorder.phase = "run"
        acc = br.recorder.acc.setdefault("run", bench._new_acc())
        for i in range(200):
            s = _clean_sample(throttled=(i == 100), mask="0x68" if i == 100 else "0x0")
            bench._add(acc, s)
            br.recorder._check(s)
        self.assertIsNone(br.recorder.abort_reason)
        self.assertEqual(br.recorder.contamination, [])
        report = br.finish("done", 0)
        self.assertTrue(report["valid"], report["invalid_reasons"])
        self.assertEqual(report["run"]["hw_throttled_samples"], 1)

    def test_sustained_hw_thermal_streak_aborts_mid_run(self):
        rec = bench.Recorder(self.tmp / "sustain.jsonl")
        self.addCleanup(rec.stop)
        rec.phase = "run"
        acc = rec.acc.setdefault("run", bench._new_acc())
        for _ in range(bench.HW_THERMAL_SUSTAIN_SAMPLES - 1):
            s = _clean_sample(throttled=True, mask="0x48")
            bench._add(acc, s)
            rec._check(s)
        self.assertIsNone(rec.abort_reason)
        s = _clean_sample(throttled=True, mask="0x48")
        bench._add(acc, s)
        rec._check(s)
        self.assertIsNotNone(rec.abort_reason)
        self.assertIn("gpu_throttled", [c["kind"] for c in rec.contamination])

    def test_hw_thermal_pct_exceeding_threshold_aborts_and_invalidates(self):
        rec = bench.Recorder(self.tmp / "pct.jsonl")
        self.addCleanup(rec.stop)
        rec.phase = "run"
        acc = rec.acc.setdefault("run", bench._new_acc())
        # 2 non-consecutive 0x48 pulses out of 100 samples (2.0% >= 1.0% after min_samples=60).
        for i in range(100):
            is_hw = i in (10, 80)
            s = _clean_sample(throttled=is_hw, mask="0x48" if is_hw else "0x0")
            bench._add(acc, s)
            rec._check(s)
        self.assertIsNotNone(rec.abort_reason)
        self.assertIn("gpu_throttled", [c["kind"] for c in rec.contamination])

    def test_hw_power_brake_aborts_immediately(self):
        rec = bench.Recorder(self.tmp / "brake.jsonl")
        self.addCleanup(rec.stop)
        rec.phase = "run"
        s = _clean_sample(throttled=True, mask="0x80")
        bench._add(rec.acc.setdefault("run", bench._new_acc()), s)
        rec._check(s)
        self.assertIsNotNone(rec.abort_reason)

    def test_postflight_throttling_excluded_from_contamination(self):
        br = _make_bench_run(self.tmp)
        self.addCleanup(br.recorder.stop)
        br.recorder.phase = "run"
        run_acc = br.recorder.acc.setdefault("run", bench._new_acc())
        for _ in range(10):
            s = _clean_sample()
            bench._add(run_acc, s)
            br.recorder._check(s)
        br.recorder.phase = "postflight"
        pf_acc = br.recorder.acc.setdefault("postflight", bench._new_acc())
        s_hot = _clean_sample(throttled=True, mask="0x68")
        bench._add(pf_acc, s_hot)
        br.recorder._check(s_hot)
        self.assertIsNone(br.recorder.abort_reason)
        report = br.finish("done", 0)
        self.assertTrue(report["valid"], report["invalid_reasons"])


class BenchUnreadableAndNoDataTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v24-unreadable-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_sparse_unreadable_gpu_apps_stays_valid(self):
        br = _make_bench_run(self.tmp)
        self.addCleanup(br.recorder.stop)
        run_acc = br.recorder.acc.setdefault("run", bench._new_acc())
        for _ in range(1000):
            bench._add(run_acc, _clean_sample())
        # 2 isolated misses across 1000 samples (0.2%, streak 1) -> valid.
        br.recorder.unreadable = 2
        br.recorder.max_unreadable_streak = 1
        report = br.finish("done", 0)
        self.assertTrue(report["valid"], report["invalid_reasons"])
        self.assertEqual(report["unreadable_samples"], 2)

    def test_sustained_unreadable_gpu_apps_invalidates(self):
        br = _make_bench_run(self.tmp)
        self.addCleanup(br.recorder.stop)
        run_acc = br.recorder.acc.setdefault("run", bench._new_acc())
        for _ in range(1000):
            bench._add(run_acc, _clean_sample())
        br.recorder.unreadable = 3
        br.recorder.max_unreadable_streak = 3
        report = br.finish("done", 0)
        self.assertFalse(report["valid"])
        self.assertTrue(any("unreadable_gpu_apps" in r for r in report["invalid_reasons"]))

    def test_high_pct_unreadable_gpu_apps_invalidates(self):
        br = _make_bench_run(self.tmp)
        self.addCleanup(br.recorder.stop)
        run_acc = br.recorder.acc.setdefault("run", bench._new_acc())
        for _ in range(100):
            bench._add(run_acc, _clean_sample())
        br.recorder.unreadable = 2
        br.recorder.max_unreadable_streak = 1
        report = br.finish("done", 0)
        self.assertFalse(report["valid"])
        self.assertTrue(any("unreadable_gpu_apps" in r for r in report["invalid_reasons"]))

    def test_nodata_vanished_pid_skipped(self):
        rec = bench.Recorder(self.tmp / "vanished.jsonl")
        self.addCleanup(rec.stop)
        rec.phase = "run"
        tel = {"power_w": 10.0, "util": 0.0, "temp_c": 40.0, "throttled": False, "throttle_mask": "0x0"}
        apps = [(999999, "[No data]", 1.0)]
        with mock.patch.object(sysinfo, "gpu_telemetry", return_value=tel), \
             mock.patch.object(sysinfo, "mem_and_swap_mb", return_value=(100000.0, 0.0)), \
             mock.patch.object(sysinfo, "compute_apps", return_value=apps), \
             mock.patch("dgxq.bench.stacks.pids_in_projects", return_value=set()), \
             mock.patch("dgxq.bench.owned_by_job", return_value=False), \
             mock.patch("dgxq.bench._pid_vanished", return_value=True):
            for _ in range(bench.NODATA_FOREIGN_SAMPLES + 2):
                self.assertEqual(rec.sample()["foreign_apps"], [])
            self.assertIsNone(rec.abort_reason)

    def test_is_ollama_process_falls_back_to_comm_and_uid(self):
        with mock.patch("dgxq.runtimes.read_cmdline", return_value=[]), \
             mock.patch("dgxq.runtimes.read_comm", return_value="llama-server"):
            self.assertTrue(runtimes.is_ollama_process(12345, "[No data]"))
        with mock.patch("dgxq.runtimes.read_cmdline", return_value=[]), \
             mock.patch("dgxq.runtimes.read_comm", return_value=""), \
             mock.patch("dgxq.runtimes._ollama_uid", return_value=998), \
             mock.patch("dgxq.runtimes.read_uid", return_value=998):
            self.assertTrue(runtimes.is_ollama_process(12345, "[No data]"))
        with mock.patch("dgxq.runtimes.read_cmdline", return_value=[]), \
             mock.patch("dgxq.runtimes.read_comm", return_value="python3"), \
             mock.patch("dgxq.runtimes._ollama_uid", return_value=998), \
             mock.patch("dgxq.runtimes.read_uid", return_value=1000):
            self.assertFalse(runtimes.is_ollama_process(12345, "[No data]"))


class BreakerAndTriageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v24-breaker-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.store = storemod.Store(self.tmp / "dgxq.db")
        self.addCleanup(self.store.close)

    def test_fingerprint_streak_ignores_lost_jobs(self):
        stack = {"file": "compose.yaml", "project": "plato-privacy"}
        for lbl in ("run-a", "run-b"):
            jid = self.store.submit(argv=["python3", "a.py"], owner="alice", label=lbl, stack=stack)
            self.store.claim(jid)
            self.store.finish(jid, "lost", None, reason="host reset")
        hit = breaker.fingerprint_streak(
            self.store, "alice", {"argv": ["python3", "hold.py"], "stack": stack}
        )
        self.assertIsNone(hit)

    def test_fingerprint_streak_does_not_cross_block_unrelated_commands_on_app_failure(self):
        stack = {"file": "compose.yaml", "project": "plato-privacy"}
        for lbl in ("pytest-1", "pytest-2"):
            jid = self.store.submit(argv=["pytest", "tests/test_a.py"], owner="alice", label=lbl, stack=stack)
            self.store.claim(jid)
            self.store.finish(jid, "failed", 1, reason="exit 1")
        # Different command (stack restore / hold) is NOT blocked by pytest app failures.
        self.assertIsNone(breaker.fingerprint_streak(
            self.store, "alice", {"argv": ["python3", "restore.py"], "stack": stack}
        ))
        # Exact same failing argv IS still blocked even under a renamed label.
        hit = breaker.fingerprint_streak(
            self.store, "alice", {"argv": ["pytest", "tests/test_a.py"], "stack": stack}
        )
        self.assertIsNotNone(hit)

    def test_fingerprint_streak_blocks_stack_family_and_clears_after_done(self):
        stack = {"file": "compose.yaml", "project": "plato-privacy"}
        for lbl in ("up-1", "up-2"):
            jid = self.store.submit(argv=["python3", f"{lbl}.py"], owner="alice", label=lbl, stack=stack)
            self.store.claim(jid)
            self.store.finish(jid, "failed", 1, reason="stack: bind mount missing")
        hit = breaker.fingerprint_streak(
            self.store, "alice", {"argv": ["python3", "up-3.py"], "stack": stack}
        )
        self.assertIsNotNone(hit)
        # After a nontrivial done on that stack, streak clears.
        ok = self.store.submit(argv=["python3", "ok.py"], owner="alice", label="ok", kind="gpu", stack=stack)
        self.store.claim(ok)
        self.store.finish(ok, "done", 0)
        self.store.update(ok, metrics={"phases": {"run_s": 60.0}})
        self.assertIsNone(breaker.fingerprint_streak(
            self.store, "alice", {"argv": ["python3", "up-4.py"], "stack": stack}
        ))

    def test_triage_new_rules(self):
        c1 = triage.classify({"state": "failed", "reason": "bench contamination abort: gpu_throttled: GPU throttled"})
        self.assertEqual(c1["kind"], "bench_throttled")
        c2 = triage.classify({"state": "failed", "reason": "bench contamination abort: foreign_gpu_process"})
        self.assertEqual(c2["kind"], "bench_contamination")
        c3 = triage.classify({"state": "failed", "reason": "could not warm qwen3.5:122b"})
        self.assertEqual(c3["kind"], "model_warm_failed")
        c4 = triage.classify({"state": "failed", "reason": "box not quiet: CPU load 12.0"})
        self.assertEqual(c4["kind"], "box_not_quiet")
        c5 = triage.classify({
            "state": "failed",
            "reason": "exit 128",
            "reason_tail": "fatal: not a git repository: /home/u/.local/state/dgxq/repos/abc/worktrees/2444",
        })
        self.assertEqual(c5["kind"], "worktree_pruned")


class NoiseAndServerHygieneTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v24-noise-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.store = storemod.Store(self.tmp / "dgxq.db")
        self.addCleanup(self.store.close)

    def test_progress_plateau_skips_completed_progress(self):
        w = worker.Worker(self.store, self.tmp / "logs")
        jid = self.store.submit(argv=["sleep", "1"], label="full-done", owner="alice", kind="bench")
        self.store.update(jid, progress={"done": 347, "total": 347})
        st = {"key": None, "since": None, "warned": False}
        with mock.patch.dict(os.environ, {"DGXQ_PROGRESS_PLATEAU_S": "10"}):
            w._check_progress_plateau(jid, st, 100.0)
            w._check_progress_plateau(jid, st, 200.0)
        self.assertFalse(st["warned"])
        events = [e for e in self.store.events(limit=20) if e["kind"] == "progress_plateau"]
        self.assertEqual(events, [])

    def test_expensive_job_forgotten_info_when_pulled_warn_when_unpulled(self):
        for pulled, expected_level in ((True, "info"), (False, "warn")):
            jid = self.store.submit(argv=["true"], label=f"pin-{pulled}", owner="alice", kind="bench")
            self.store.claim(jid)
            disk_meta = {"pinned_until": 9e18, "pin_reason": "bench"}
            if pulled:
                disk_meta["pulled_at"] = 12345.0
            self.store.finish(jid, "done", 0)
            self.store.update(jid, metrics={"disk": disk_meta})
            jdir = self.tmp / "jobs" / str(jid)
            jdir.mkdir(parents=True, exist_ok=True)
            (jdir / "out.txt").write_text("artifact")
            disk.forget_job(self.tmp, self.store, jid, force=True, i_pulled=True)
            ev = [e for e in self.store.events(limit=20)
                  if e["kind"] == "expensive_job_forgotten"
                  and ((e.get("detail") or e.get("data") or {}).get("job") == jid
                       or f"job {jid} " in (e.get("message") or ""))]
            self.assertEqual(len(ev), 1)
            self.assertEqual(ev[0]["severity"], expected_level)

    def test_route_swallows_broken_pipe_without_send_json_500(self):
        h = server.Handler.__new__(server.Handler)
        h.path = "/v1/status"
        h.headers = {}
        h.close_connection = False
        h.server = mock.Mock()
        h.server.ctx = mock.Mock()
        h.server.ctx.store = self.store
        h.server.ctx.worker.thermal.snapshot.return_value = {}
        h.server.ctx.bind = "127.0.0.1:7878"
        h.server.ctx.started_at = 1.0
        h.authorized = mock.Mock(return_value=True)
        h._disk_summary = mock.Mock(return_value={})
        h.send_json = mock.Mock(side_effect=BrokenPipeError("client disconnected"))
        h.route("GET")
        self.assertTrue(h.close_connection)
        # Should only be called once (the 200), NOT retried with 500.
        self.assertEqual(h.send_json.call_count, 1)


class WatchdogAndThermalTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v24-wd-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.store = storemod.Store(self.tmp / "dgxq.db")
        self.addCleanup(self.store.close)

    def test_thermal_refresh_if_stale_populates_snapshot_while_idle(self):
        now = [100.0]
        reads = [0]

        def fake_read():
            reads[0] += 1
            return {"gpu_c": 42.5, "acpi_c": 51.0}

        tg = thermal.ThermalGuard(self.store, self.tmp / "thermal.jsonl", read=fake_read, clock=lambda: now[0])
        self.assertIsNone(tg.snapshot()["gpu_c"])
        self.assertTrue(tg.refresh_if_stale(max_age_s=60.0))
        snap = tg.snapshot()
        self.assertEqual(snap["gpu_c"], 42.5)
        self.assertEqual(snap["acpi_c"], 51.0)
        self.assertFalse(tg.gate_closed)
        # Within TTL: does not re-probe.
        now[0] = 130.0
        self.assertFalse(tg.refresh_if_stale(max_age_s=60.0))
        self.assertEqual(reads[0], 1)
        # Past TTL: re-probes.
        now[0] = 170.0
        self.assertTrue(tg.refresh_if_stale(max_age_s=60.0))
        self.assertEqual(reads[0], 2)

    def test_temps_from_status_handles_zero_and_keys(self):
        self.assertEqual(wd_health._temps_from_status({"thermal": {"gpu_c": 0.0, "acpi_c": 45.0}}), (0.0, 45.0))
        self.assertEqual(wd_health._temps_from_status({"thermal": {"gpu_temp_c": 55, "cpu_temp_c": 60}}), (55.0, 60.0))

    def test_plug_connect_disconnects_on_update_failure(self):
        closed = []

        class FakeDev:
            def __init__(self, tag):
                self.tag = tag

            async def update(self):
                raise RuntimeError("Host is down")

            async def disconnect(self):
                closed.append(self.tag)

        class FakeDiscover:
            @staticmethod
            async def discover_single(*args, **kwargs):
                return FakeDev("discover")

        with mock.patch.object(wd_plug, "_require_kasa", return_value=(lambda u, p: (u, p), FakeDiscover)):
            # Also force fallback Device.connect to fail cleanly after disconnecting.
            with mock.patch.dict("sys.modules", {"kasa": mock.Mock(), "kasa.deviceconfig": mock.Mock()}):
                import sys
                sys.modules["kasa"].Device.connect = mock.AsyncMock(return_value=FakeDev("fallback"))
                sys.modules["kasa.deviceconfig"].DeviceEncryptionType.Tpap = "tpap"
                with self.assertRaises(wd_plug.PlugError):
                    asyncio.run(wd_plug._connect("10.0.0.1", "u", "p", timeout=1.0))
        self.assertEqual(closed, ["discover", "fallback"])


if __name__ == "__main__":
    unittest.main()
