"""Regression tests for dgxq 0.23.0 reliability, isolation, watchdog, and per-job RAM flags."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dgxq import (
    CAPABILITIES,
    __version__,
    bench,
    breaker,
    common,
    disk,
    doctor,
    guardrails,
    preflight,
    provenance,
    reaper,
    reservations,
    stacks,
    store as storemod,
    sysinfo,
    triage,
    worker,
)
from dgxq.server import validate_submission
from dgxq.watchdog import health as wd_health, loop as wd_loop
from dgxq.watchdog.config import WatchdogConfig
from dgxq.watchdog.fsm import (
    CycleRecord,
    WatchState,
    build_retry_plan,
    can_hard_cycle,
    mark_host_down,
    note_zero_watts_under_load,
    record_healthy_running,
    record_soft_failure,
    unblock_label,
)
from dgxq.watchdog.health import HealthSnapshot, RunningJob
from dgxq.watchdog.plug import PlugStatus
from test_ergonomics import HttpQueue


class VersionAndSchemaTest(unittest.TestCase):
    def test_version_capabilities_and_schema(self):
        self.assertGreaterEqual(tuple(int(p) for p in __version__.split(".")[:3]), (0, 23, 1))
        for cap in ("blocks", "actor", "mem-flags"):
            self.assertIn(cap, CAPABILITIES)
        self.assertEqual(storemod.SCHEMA_VERSION, 17)


class BlocksAndActorApiTest(HttpQueue):
    def _json_req(self, method, path, body=None):
        status, text, _ = self.raw(method, path, body)
        return status, json.loads(text) if text else {}

    def test_block_crud_refuses_submit_and_cancels(self):
        # Submit an existing queued job matching the pattern first.
        jid = self.store.submit(argv=["echo", "hi"], label="runaway-eval", owner="alice@mac")
        self.store.submit(argv=["echo", "ok"], label="other-eval", owner="alice@mac")

        code, out, err = self.run_cli(
            "block", "add", "runaway-*", "--reason", "stop runaway loop", "--cancel", "--json"
        )
        self.assertEqual(code, 0, err)
        data = json.loads(out)
        self.assertEqual(data["block"]["pattern"], "runaway-*")
        self.assertEqual([r["id"] for r in data["cancelled"]], [jid])
        row = self.store.get(jid)
        self.assertEqual(row["state"], "cancelled")
        self.assertTrue(row["operator_cancelled"])
        self.assertIn("stop runaway loop", row["reason"] or "")

        # Subsequent matching submit is refused with HTTP 403.
        status, body = self._json_req("POST", "/v1/jobs", {
            "argv": ["echo", "again"], "label": "runaway-v2", "owner": "alice@mac",
        })
        self.assertEqual(status, 403)
        self.assertIn("stop runaway loop", body.get("error", ""))

        # List and remove the block.
        code, out, err = self.run_cli("block", "list", "--json")
        self.assertEqual(code, 0, err)
        self.assertEqual(len(json.loads(out)), 1)

        code, out, err = self.run_cli("block", "rm", "runaway-*", "--json")
        self.assertEqual(code, 0, err)

        status, body = self._json_req("POST", "/v1/jobs", {
            "argv": ["echo", "ok"], "label": "runaway-v3", "owner": "alice@mac",
        })
        self.assertEqual(status, 201, body)

    def test_mine_queued_filters_owner_and_actor_on_admin_token(self):
        j_alice = self.store.submit(argv=["sleep", "10"], label="a1", owner="alice@mac", actor="chat-a")
        j_alice_b = self.store.submit(argv=["sleep", "10"], label="a2", owner="alice@mac", actor="chat-b")
        j_bob = self.store.submit(argv=["sleep", "10"], label="b1", owner="bob@mac", actor="chat-a")

        code, out, err = self.run_cli(
            "cancel", "--mine", "--queued", "--owner", "alice@mac", "--actor", "chat-a",
            "--reason", "cleanup mine", "--json",
        )
        self.assertEqual(code, 0, err)
        res = json.loads(out)
        self.assertEqual([r["id"] for r in res["cancelled"]], [j_alice])
        self.assertEqual(self.store.get(j_alice)["state"], "cancelled")
        self.assertEqual(self.store.get(j_alice)["cancelled_by"], "chat-a")
        self.assertIn("cleanup mine", self.store.get(j_alice)["reason"] or "")
        self.assertEqual(self.store.get(j_alice_b)["state"], "queued")
        self.assertEqual(self.store.get(j_bob)["state"], "queued")

        # --all --queued sweeps both remaining queued jobs.
        code, out, err = self.run_cli("cancel", "--all", "--queued", "--json")
        self.assertEqual(code, 0, err)
        self.assertEqual(sorted(r["id"] for r in json.loads(out)["cancelled"]), sorted([j_alice_b, j_bob]))

    def test_cross_actor_running_cancel_requires_force(self):
        jid = self.store.submit(argv=["sleep", "60"], label="long-run", owner="alice@mac", actor="chat-a")
        self.store.claim(jid)

        status, body = self._json_req("POST", f"/v1/jobs/{jid}/cancel", {
            "actor": "chat-b", "reason": "accidental",
        })
        self.assertEqual(status, 403, body)
        self.assertIn("chat-a", body.get("error", ""))

        status, body = self._json_req("POST", f"/v1/jobs/{jid}/cancel", {
            "actor": "chat-b", "reason": "operator override", "force": True,
        })
        self.assertEqual(status, 200, body)
        self.assertEqual(self.store.get(jid)["cancelled_by"], "chat-b")

    def test_doctor_and_disk_largest_jobs_mine_with_owner(self):
        j1 = self.store.submit(argv=["true"], label="mine-job", owner="alice@mac")
        self.store.finish(j1, state="done", exit_code=0)
        jdir = Path(self.box.home) / "jobs" / str(j1)
        jdir.mkdir(parents=True, exist_ok=True)
        (jdir / "blob.bin").write_bytes(b"x" * 2048)

        status, body = self._json_req("GET", "/v1/disk?owner=alice@mac")
        self.assertEqual(status, 200, body)
        by_id = {r["id"]: r for r in body.get("largest_jobs", [])}
        if j1 in by_id:
            self.assertTrue(by_id[j1]["mine"])

        status, body2 = self._json_req("GET", "/v1/disk?owner=bob@mac")
        self.assertEqual(status, 200, body2)
        by_id2 = {r["id"]: r for r in body2.get("largest_jobs", [])}
        if j1 in by_id2:
            self.assertFalse(by_id2[j1]["mine"])


class ActorScopedReservationTest(unittest.TestCase):
    def test_actor_scoped_blocks_other_actor_same_owner(self):
        with tempfile.TemporaryDirectory() as td:
            st = storemod.Store(Path(td) / "q.db")
            self.addCleanup(st.close)
            now = time.time()
            reservations.create(st, owner="alice@mac", seconds=300,
                                reason="my window", admin=False, actor="chat-a")
            self.assertIsNone(reservations.blocks(st, {"owner": "alice@mac", "actor": "chat-a", "kind": "gpu"}, now=now + 1))
            self.assertIsNotNone(reservations.blocks(st, {"owner": "alice@mac", "actor": "chat-b", "kind": "gpu"}, now=now + 1))
            self.assertIsNotNone(reservations.blocks(st, {"owner": "alice@mac", "kind": "gpu"}, now=now + 1))


class PerJobMemFlagsTest(unittest.TestCase):
    def test_mem_flags_validate_and_clamp(self):
        with mock.patch.dict(os.environ, {
            "DGXQ_RUN_MEM_FLOOR_MIN_MB": "1024",
            "DGXQ_HARD_JOB_MEMORY_MAX_MB": "65536",
        }, clear=False):
            clean = validate_submission({
                "argv": ["true"],
                "mem_floor_mb": 2048,
                "run_mem_floor_mb": 1536,
                "stack_mem_floor_mb": 4096,
                "max_mem_mb": 32768,
            }, admin=False)
            self.assertEqual(clean["mem_floor_mb"], 2048)
            self.assertEqual(clean["run_mem_floor_mb"], 1536)
            self.assertEqual(clean["stack_mem_floor_mb"], 4096)
            self.assertEqual(clean["max_mem_mb"], 32768)

            with self.assertRaises(ValueError):
                validate_submission({"argv": ["true"], "run_mem_floor_mb": 256}, admin=False)
            with self.assertRaises(ValueError):
                validate_submission({"argv": ["true"], "max_mem_mb": 90000}, admin=False)

            forced = validate_submission({
                "argv": ["true"],
                "run_mem_floor_mb": 0,
                "max_mem_mb": 90000,
                "force": True,
            }, admin=True)
            self.assertEqual(forced["run_mem_floor_mb"], 0)
            self.assertEqual(forced["max_mem_mb"], 90000)

    def test_common_run_mem_floor_honors_override(self):
        self.assertEqual(common.run_mem_floor_mb({"run_mem_floor_mb": 512, "kind": "gpu"}), 512)
        self.assertEqual(common.run_mem_floor_mb({"run_mem_floor_mb": 0, "kind": "gpu"}), 0)


class WatchdogFixesTest(unittest.TestCase):
    def _cfg(self, **kw) -> WatchdogConfig:
        base = dict(
            power_cycle_enabled=True,
            failure_threshold_s=60.0,
            soft_failure_threshold_s=30.0,
            soft_failure_min_ticks=3,
            daemon_restart_grace_s=45.0,
            max_cycles_per_hour=2,
            storm_cycles=3,
            storm_window_s=6 * 3600.0,
            boot_grace_s=10.0,
            plug_zero_watts_temp_c=60.0,
        )
        base.update(kw)
        return WatchdogConfig(**base)

    def test_storm_brake_keeps_6h_window(self):
        cfg = self._cfg()
        now = 100_000.0
        # Two cycles 2h ago, one cycle 3h ago -> 0 in last 1h, 3 in last 6h -> must hit storm brake!
        st = WatchState(cycles=[
            CycleRecord(ts=now - 3 * 3600, reason="r1"),
            CycleRecord(ts=now - 2 * 3600 - 60, reason="r2"),
            CycleRecord(ts=now - 2 * 3600, reason="r3"),
        ])
        ok, reason = can_hard_cycle(st, cfg, now)
        self.assertFalse(ok)
        self.assertIn("storm", reason.lower())

    def test_soft_failure_hysteresis(self):
        cfg = self._cfg()
        st = WatchState()
        self.assertFalse(record_soft_failure(st, cfg, 100.0)[0])
        self.assertFalse(record_soft_failure(st, cfg, 115.0)[0])
        self.assertFalse(record_soft_failure(st, cfg, 125.0)[0])  # 3 ticks, only 25s
        self.assertTrue(record_soft_failure(st, cfg, 131.0)[0])   # 4 ticks, 31s >= 30s
        snap = HealthSnapshot(ts=140.0, ping_ok=True, dgxq_ok=True, ssh_ok=True, host_down=False, running=[])
        record_healthy_running(st, snap)
        self.assertEqual(st.soft_failure_ticks, 0)
        self.assertIsNone(st.soft_failure_since)

    def test_parse_running_prefers_running_all(self):
        snap = wd_health._parse_running({
            "running": {"id": 1, "label": "old"},
            "running_all": [
                {"id": 10, "label": "gpu-a", "kind": "gpu"},
                {"id": 11, "label": "light-b", "kind": "light"},
                {"id": 12, "label": "bench-c", "kind": "bench"},
            ],
        })
        self.assertEqual([j.id for j in snap], [10, 12])

    def test_zero_watts_under_load_warning(self):
        cfg = self._cfg()
        st = WatchState()
        plug = PlugStatus(
            host="192.168.1.114", alias="spark", model="P115", is_on=True,
            watts=0.0, voltage=120.0, amps=0.0, rssi=-50.0,
            overheated=False, overloaded=False, auto_off_enabled=False,
            on_since=None, reachable=True,
        )
        snap = HealthSnapshot(ts=1.0, ping_ok=True, dgxq_ok=True, ssh_ok=True, host_down=False,
                              running=[], gpu_temp_c=85.0)
        self.assertIsNotNone(note_zero_watts_under_load(st, snap, plug, cfg))
        self.assertTrue(st.zero_watts_alerted)
        # Second call does not re-alert while already alerted.
        self.assertIsNone(note_zero_watts_under_load(st, snap, plug, cfg))


class SmiAndEarlyoomTest(unittest.TestCase):
    def setUp(self):
        sysinfo._smi_reset()

    def tearDown(self):
        sysinfo._smi_reset()

    def test_smi_timeout_backoff_and_no_fallback_fanout(self):
        calls = []

        def fake_run(cmd, **kw):
            calls.append(cmd)
            raise subprocess.TimeoutExpired(cmd, 5)

        with mock.patch("subprocess.run", side_effect=fake_run), \
             mock.patch.dict(os.environ, {"DGXQ_SMI_BACKOFF_BASE_S": "30", "DGXQ_SMI_BACKOFF_MAX_S": "60"}):
            t1 = sysinfo.gpu_telemetry()
            self.assertIsNone(t1.get("temp_c"))
            # Should NOT fan out 3-4 extra nvidia-smi fallback calls on timeout.
            self.assertEqual(len(calls), 1)
            # Immediate second call is suppressed by backoff.
            t2 = sysinfo.gpu_telemetry()
            self.assertIsNone(t2.get("temp_c"))
            self.assertEqual(len(calls), 1)

    def test_earlyoom_guardrail_advisory(self):
        recs = guardrails.recommendations({"earlyoom": True, "earlyoom_prefer": False})
        ids = [r.get("id") for r in recs]
        self.assertIn("earlyoom-prefer", ids)
        recs_ok = guardrails.recommendations({"earlyoom": True, "earlyoom_prefer": True})
        self.assertNotIn("earlyoom-prefer", [r.get("id") for r in recs_ok])


class BreakerAndForeignGpuTest(unittest.TestCase):
    def test_duplicate_light_inflight_blocked_distinct_allowed(self):
        with tempfile.TemporaryDirectory() as td:
            st = storemod.Store(Path(td) / "q.db")
            self.addCleanup(st.close)
            st.submit(argv=["python3", "dl.py", "a"], label="dl", owner="alice", kind="light", timeout=120)
            # Identical argv blocked.
            msg = breaker.check_inflight(st, owner="alice", label="dl", kind="light",
                                         argv=["python3", "dl.py", "a"], timeout=120)
            self.assertIsNotNone(msg)
            # Distinct short argv allowed.
            msg_ok = breaker.check_inflight(st, owner="alice", label="dl", kind="light",
                                            argv=["python3", "dl.py", "b"], timeout=120)
            self.assertIsNone(msg_ok)
            # Long timeout >= 600s blocked even with distinct argv.
            msg_long = breaker.check_inflight(st, owner="alice", label="dl", kind="light",
                                              argv=["python3", "dl.py", "c"], timeout=900)
            self.assertIsNotNone(msg_long)

    def test_foreign_gpu_two_sample_grace_and_refresh(self):
        with tempfile.TemporaryDirectory() as td:
            rec = bench.Recorder(Path(td) / "samples.jsonl")
            self.addCleanup(rec._file.close)
            rec.phase = "run"
            rec.own_projects = {"proj-a"}
            with mock.patch("dgxq.sysinfo.gpu_telemetry", return_value={"power_w": 30.0, "util": 50, "temp_c": 50, "throttled": False}), \
                 mock.patch("dgxq.sysinfo.mem_and_swap_mb", return_value=(64000, 0)), \
                 mock.patch("dgxq.sysinfo.compute_apps", return_value=[(9999, "python3", 1024)]), \
                 mock.patch("dgxq.bench.owned_by_job", return_value=False), \
                 mock.patch("dgxq.stacks.pids_in_projects", side_effect=[set(), set(), {9999}]) as p_mock:
                # Sample 1: seen once -> streak=1, does not abort yet.
                rec.sample()
                self.assertIsNone(rec.abort_reason)
                # Sample 2: re-check calls refresh=True and sees 9999 is actually in own project.
                rec.sample()
                self.assertIsNone(rec.abort_reason)
                self.assertTrue(any(c.kwargs.get("refresh") for c in p_mock.call_args_list))


class PreflightStackReasonTriageTest(unittest.TestCase):
    def test_staged_path_validation_and_rg_hint(self):
        probs = preflight._staged_path_problems(
            {"argv": ["python3", "{staged}/missing.py"], "files": [{"name": "ok.py"}]}
        )
        self.assertTrue(any("missing.py" in x for x in probs), probs)
        probs_ok = preflight._staged_path_problems(
            {"argv": ["python3", "{staged}/ok.py"], "files": [{"name": "ok.py"}]}
        )
        self.assertEqual(probs_ok, [])
        hint = preflight._missing_cmd_hint("rg")
        self.assertIn("grep -rn", hint or "")

    def test_reason_from_tail_filters_noise(self):
        tail = "\n".join([
            "Running as unit: dgxq-job-42.scope; invocation ID: abc123",
            "DeprecationWarning: fitz API is deprecated",
            "ValueError: bad tensor shape",
            "}",
            "Run the same command again to continue",
        ])
        reason = storemod._reason_from_tail(tail)
        self.assertIn("ValueError: bad tensor shape", reason)

    def test_ollama_412_triage(self):
        res = triage.classify({
            "state": "failed",
            "reason": "",
            "reason_tail": "Error: pull model manifest: 412: The model you are attempting to pull requires a newer version of Ollama",
        })
        self.assertIsNotNone(res)
        self.assertEqual(res.get("kind"), "ollama_upgrade_needed")

    def test_stack_mismatch_error_helper(self):
        err = stacks.StackMismatchError("active=/a requested=/b")
        self.assertTrue(stacks.is_mismatch_error(err))
        self.assertFalse(stacks.is_mismatch_error(RuntimeError("boom")))


class V231LogFixesTest(unittest.TestCase):
    def _cfg(self, **kw) -> WatchdogConfig:
        base = dict(suspect_ttl_s=3600.0)
        base.update(kw)
        return WatchdogConfig(**base)

    def test_watchdog_clears_last_seen_when_idle_and_prunes_on_blip(self):
        cfg = self._cfg()
        st = WatchState()
        job = RunningJob(id=2121, label="sota-bench", kind="bench")
        record_healthy_running(st, HealthSnapshot(
            ts=100.0, ping_ok=True, dgxq_ok=True, ssh_ok=True, host_down=False,
            daemon_started_at=10.0, running=[job],
        ), cfg)
        self.assertEqual([j["id"] for j in st.last_seen_running], [2121])

        # Transient blip: daemon_started_at unchanged on recovery -> cleared immediately.
        mark_host_down(st, now=140.0)
        self.assertEqual([j["id"] for j in st.died_while_running], [2121])
        record_healthy_running(st, HealthSnapshot(
            ts=180.0, ping_ok=True, dgxq_ok=True, ssh_ok=True, host_down=False,
            daemon_started_at=10.0, running=[],
        ), cfg)
        self.assertEqual(st.died_while_running, [])
        self.assertEqual(st.last_seen_running, [])  # cleared when idle
        plan = build_retry_plan(st, None, cfg)
        self.assertEqual(plan["retry_blocked"], [])
        self.assertEqual(plan["hints"], [])

    def test_watchdog_real_restart_prunes_live_and_expires_and_unblocks(self):
        cfg = self._cfg(suspect_ttl_s=100.0)
        st = WatchState()
        base = time.time()
        j1 = RunningJob(id=1, label="alive-job", kind="bench")
        j2 = RunningJob(id=2, label="dead-job", kind="bench")
        record_healthy_running(st, HealthSnapshot(
            ts=base - 20.0, ping_ok=True, dgxq_ok=True, ssh_ok=True, host_down=False,
            daemon_started_at=base - 1000.0, running=[j1, j2],
        ), cfg)
        mark_host_down(st, now=base - 10.0)
        # New daemon_started_at -> real restart; j1 still alive, j2 missing.
        record_healthy_running(st, HealthSnapshot(
            ts=base, ping_ok=True, dgxq_ok=True, ssh_ok=True, host_down=False,
            daemon_started_at=base - 2.0, running=[j1],
        ), cfg)
        self.assertEqual([j["id"] for j in st.died_while_running], [2])
        plan = build_retry_plan(st, None, cfg)
        self.assertIn("dead-job", plan["retry_blocked"])
        # unblock_label clears both blocked_labels and died_while_running.
        unblock_label(st, "dead-job")
        self.assertEqual(st.died_while_running, [])
        self.assertEqual(build_retry_plan(st, None, cfg)["retry_blocked"], [])
        # TTL expiry in record_healthy_running.
        st.died_while_running = [{"id": 3, "label": "old-dead", "kind": "bench"}]
        st.died_at = base - 200.0
        record_healthy_running(st, HealthSnapshot(
            ts=base, ping_ok=True, dgxq_ok=True, ssh_ok=True, host_down=False,
            daemon_started_at=base - 1.0, running=[],
        ), cfg)
        self.assertEqual(st.died_while_running, [])

    def test_forget_hint_excludes_running_jobs_and_fast_failed_bench_not_pinned(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            st = storemod.Store(home / "q.db")
            self.addCleanup(st.close)
            j_run = st.submit(argv=["sleep", "60"], label="active", owner="alice")
            st.claim(j_run)
            j_done = st.submit(argv=["true"], label="finished", owner="alice")
            st.claim(j_done)
            st.finish(j_done, state="done", exit_code=0)
            for jid in (j_run, j_done):
                d = home / "jobs" / str(jid)
                d.mkdir(parents=True, exist_ok=True)
                (d / "out.bin").write_bytes(b"x" * 2048)
            rep = disk.usage_report(home, st, owner="alice", host=False)
            self.assertNotIn(str(j_run), rep["forget_hint"])
            self.assertIn(str(j_done), rep["forget_hint"])

            # Fast-failed zero-work bench is NOT auto-pinned.
            j_fast = st.submit(argv=["false"], label="crash-bench", owner="alice", kind="bench")
            st.claim(j_fast)
            st.finish(j_fast, state="failed", exit_code=1)
            self.assertIsNone(disk.maybe_pin_job(st, st.get(j_fast), {"observed_count": None}, run_s=3.0))
            # Completed or long-running bench IS auto-pinned.
            self.assertIsNotNone(disk.maybe_pin_job(st, st.get(j_fast), {"observed_count": None}, run_s=600.0))
            j_ok = st.submit(argv=["true"], label="ok-bench", owner="alice", kind="bench")
            st.claim(j_ok)
            st.finish(j_ok, state="done", exit_code=0)
            self.assertIsNotNone(disk.maybe_pin_job(st, st.get(j_ok), {"observed_count": 1}, run_s=5.0))

    def test_progress_plateau_formatting_and_busy_gpu_suppression(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            st = storemod.Store(home / "q.db")
            self.addCleanup(st.close)
            jid = st.submit(argv=["true"], label="slow-bench", owner="alice", kind="bench")
            st.update(jid, progress={"done": 0.0, "total": 1.0})
            w = worker.Worker.__new__(worker.Worker)
            w.store = st
            pstate = {}
            with mock.patch.dict(os.environ, {"DGXQ_PROGRESS_PLATEAU_S": "60"}):
                w._check_progress_plateau(jid, pstate, 100.0, log_changed=100.0)
                # Busy GPU + fresh log -> suppressed, not warned.
                with mock.patch("dgxq.worker.sysinfo.gpu_telemetry", return_value={"util": 90, "power_w": 130}):
                    w._check_progress_plateau(jid, pstate, 200.0, log_changed=190.0)
                self.assertFalse(pstate.get("warned"))
                # Idle GPU / stale log -> warns with clean done=0/1 formatting.
                with mock.patch("dgxq.worker.sysinfo.gpu_telemetry", return_value={"util": 0, "power_w": 5}):
                    w._check_progress_plateau(jid, pstate, 200.0, log_changed=100.0)
                self.assertTrue(pstate.get("warned"))
                evs = [dict(r) for r in st._db.execute("SELECT * FROM events WHERE kind='progress_plateau'")]
                self.assertEqual(len(evs), 1)
                self.assertIn("done=0/1", evs[0]["message"])
                self.assertNotIn("(0.0, 1.0)", evs[0]["message"])


if __name__ == "__main__":
    unittest.main()
