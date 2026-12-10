"""Regression tests for dgxq 0.16.0 production-ready fixes (three audit passes)."""

from __future__ import annotations

import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from dgxq import CAPABILITIES, __version__, breaker, freeness, progress, server, thermal
from dgxq import auth, store as store_mod, worker as worker_mod


class VersionTest(unittest.TestCase):
    def test_version_at_least_016(self):
        self.assertGreaterEqual(tuple(int(p) for p in __version__.split(".")[:2]), (0, 16))
        for name in ("strict-after", "label-inflight", "label-breaker", "stack-unblock"):
            self.assertIn(name, CAPABILITIES)


class LogsAuthzTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v16-logs-"))
        self.addCleanup(lambda: __import__("shutil").rmtree(self.tmp, True))
        self.store = store_mod.Store(self.tmp / "q.db")
        self.addCleanup(self.store.close)
        self.worker = worker_mod.Worker(self.store, self.tmp / "logs")
        self.token = "admin-token-v16"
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
                return resp.status, resp.read()
        except urllib.error.HTTPError as err:
            raw = err.read()
            err.close()
            return err.code, raw

    def test_bob_cannot_read_alice_logs(self):
        code, raw = self._req("POST", "/v1/jobs", {"argv": ["true"], "label": "alice-secret"}, token=self.alice)
        self.assertEqual(code, 201, raw)
        alice_id = json.loads(raw)["id"]
        log_file = self.worker.log_path(alice_id)
        log_file.parent.mkdir(parents=True, exist_ok=True)
        log_file.write_text("SECRET_TOKEN=abc\n")
        code, raw = self._req("GET", f"/v1/jobs/{alice_id}/logs?offset=0", token=self.bob)
        self.assertEqual(code, 403, raw)
        self.assertIn(b"belong", raw)
        code, raw = self._req("GET", f"/v1/jobs/{alice_id}/logs?offset=0", token=self.alice)
        self.assertEqual(code, 200, raw)
        self.assertIn("SECRET_TOKEN", json.loads(raw)["data"])


class ThermalSensorPauseTest(unittest.TestCase):
    def test_sensor_missing_resumes_paused_job(self):
        tmp = Path(tempfile.mkdtemp(prefix="dgxq-v16-th-"))
        self.addCleanup(lambda: __import__("shutil").rmtree(tmp, True))
        db = store_mod.Store(tmp / "q.db")
        self.addCleanup(db.close)
        clock = [100.0]
        temps = {"gpu_c": 90.0, "acpi_c": 60.0}
        jid = db.submit(argv=["true"], label="hot", kind="gpu")
        guard = thermal.ThermalGuard(
            db, tmp / "thermal.jsonl", mode="pause", gpu_high=85.0, gpu_low=72.0,
            cpu_high=98.0, cpu_low=82.0, sustain_s=1.0,
            ineffective_s=0.0, cool_drop_c=3.0, interval=0.0,
            read=lambda: dict(temps),
            containers=lambda _jid: [],
            clock=lambda: clock[0],
        )
        guard.tick(jid, 999999, kind="gpu")
        clock[0] += 2.0
        with mock.patch("dgxq.thermal._signal_group", return_value=True):
            guard.tick(jid, 999999, kind="gpu")
        self.assertIn(jid, guard.paused)
        temps["gpu_c"] = None
        temps["acpi_c"] = None
        clock[0] += 1.0
        import signal as signal_mod
        with mock.patch("dgxq.thermal._signal_group", return_value=True) as sig:
            resumed = guard.tick(jid, 999999, kind="gpu")
        self.assertGreater(resumed, 0.0)
        self.assertNotIn(jid, guard.paused)
        self.assertTrue(any(c.args[1] == signal_mod.SIGCONT for c in sig.call_args_list))

    def test_probe_is_read_only(self):
        tmp = Path(tempfile.mkdtemp(prefix="dgxq-v16-probe-"))
        self.addCleanup(lambda: __import__("shutil").rmtree(tmp, True))
        db = store_mod.Store(tmp / "q.db")
        self.addCleanup(db.close)
        clock = [100.0]
        temps = {"gpu_c": 90.0, "acpi_c": 60.0}
        guard = thermal.ThermalGuard(
            db, tmp / "thermal.jsonl", mode="gate", gpu_high=85.0, gpu_low=72.0,
            cpu_high=98.0, cpu_low=82.0, sustain_s=0.0, interval=0.0,
            read=lambda: dict(temps), clock=lambda: clock[0],
        )
        self.assertTrue(guard.start_blocked())
        self.assertTrue(guard.gate_closed)
        temps["gpu_c"] = 50.0
        temps["acpi_c"] = 50.0
        before = sorted(guard.hot_sources)
        probe = guard.probe()
        self.assertEqual(sorted(guard.hot_sources), before)
        self.assertTrue(guard.gate_closed)
        self.assertEqual(probe["temp_c"], 50.0)


class RefuseSubmitUnifyTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-v16-refuse-"))
        self.addCleanup(lambda: __import__("shutil").rmtree(self.tmp, True))
        self.store = store_mod.Store(self.tmp / "q.db")
        self.addCleanup(self.store.close)

    def test_refuse_submit_stack_broken(self):
        breaker.mark_stack_broken(self.store, "plato-privacy", 42)
        body = {"owner": "alice", "label": "x", "kind": "gpu",
                "stack": {"project": "plato-privacy", "file": "c.yml"}}
        refusal, status = breaker.refuse_submit(self.store, body)
        self.assertEqual(status, 422)
        self.assertIn("stack_broken", refusal)

    def test_refuse_submit_inflight(self):
        jid = self.store.submit(argv=["sleep", "9"], owner="alice", label="one", kind="gpu")
        body = {"owner": "alice", "label": "one", "kind": "gpu"}
        refusal, status = breaker.refuse_submit(self.store, body)
        self.assertEqual(status, 409)
        self.assertEqual(refusal["inflight"]["id"], jid)

    def test_idem_exemption_is_replay_only(self):
        jid = self.store.submit(argv=["sleep", "9"], owner="alice", label="one", kind="gpu",
                                idem_key="same")
        # Matching idem_key → replay exemption
        self.assertIsNone(breaker.check_inflight(
            self.store, "alice", "one", kind="gpu", idem_key="same"))
        # Different idem_key while same label is inflight → refuse
        hit = breaker.check_inflight(self.store, "alice", "one", kind="gpu", idem_key="other")
        self.assertIsNotNone(hit)
        self.assertEqual(hit["inflight"]["id"], jid)


class StrictAfterPersistTest(unittest.TestCase):
    def test_submit_spec_keeps_strict_after(self):
        clean = server.validate_submission({
            "argv": ["true"], "kind": "gpu", "owner": "a", "label": "x",
            "after_ids": [1], "strict_after": True,
        })
        spec = server._build_submit_spec(clean)
        self.assertTrue(spec.get("strict_after"))


class DefaultStallTest(unittest.TestCase):
    def test_gpu_gets_default_stall(self):
        with mock.patch.dict(os.environ, {"DGXQ_DEFAULT_STALL_TIMEOUT_S": "2400"}):
            clean = server.validate_submission({
                "argv": ["true"], "kind": "gpu", "owner": "a", "label": "x",
            })
        self.assertEqual(clean["stall_timeout"], 2400.0)

    def test_default_stall_disabled(self):
        with mock.patch.dict(os.environ, {"DGXQ_DEFAULT_STALL_TIMEOUT_S": "0"}):
            clean = server.validate_submission({
                "argv": ["true"], "kind": "gpu", "owner": "a", "label": "x",
            })
        self.assertIsNone(clean["stall_timeout"])

    def test_light_no_default_stall(self):
        clean = server.validate_submission({
            "argv": ["true"], "kind": "light", "owner": "a", "label": "x",
        })
        self.assertIsNone(clean["stall_timeout"])


class ProgressScrapeTest(unittest.TestCase):
    def test_nested_progress_parse(self):
        report = progress.parse(json.dumps({"progress": {"percent": 42, "message": "decode"}}), 1.0)
        self.assertIsNotNone(report)
        self.assertEqual(report["percent"], 42.0)
        self.assertEqual(report["message"], "decode")

    def test_scrape_log_finds_nested(self):
        tmp = Path(tempfile.mkdtemp(prefix="dgxq-v16-prog-"))
        self.addCleanup(lambda: __import__("shutil").rmtree(tmp, True))
        log = tmp / "job.log"
        log.write_text('noise\n{"progress": {"done": 10, "total": 100}}\nmore\n')
        report, offset = progress.scrape_log(log, 0, 1.0)
        self.assertIsNotNone(report)
        self.assertEqual(report["percent"], 10.0)
        self.assertGreater(offset, 0)


class FreenessBootQuarantineTest(unittest.TestCase):
    def test_boot_quarantine_not_free(self):
        tmp = Path(tempfile.mkdtemp(prefix="dgxq-v16-free-"))
        self.addCleanup(lambda: __import__("shutil").rmtree(tmp, True))
        store = store_mod.Store(tmp / "q.db")
        self.addCleanup(store.close)
        with mock.patch("dgxq.runtimes.classify_gpu_users", return_value=([], [])):
            rep = freeness.report(store, boot_quarantined=True)
        self.assertEqual(rep["state"], "paused")
        self.assertEqual(rep["exit_code"], freeness.EXIT_CONTROL)
        self.assertIn("boot quarantine", rep["brief"])


class PresetMismatchTest(unittest.TestCase):
    def test_explicit_needs_stack_requires_project(self):
        from dgxq import presets
        args = type("A", (), {
            "preset": "privacy",
            "needs_stack": "other-compose.yaml",
            "stack_project": None,
            "stack_wait": None,
        })()
        with self.assertRaises(ValueError) as ctx:
            presets.apply(args)
        self.assertIn("stack-project", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
