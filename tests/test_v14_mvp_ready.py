"""Regression tests for dgxq 0.14.0 MVP queue readiness."""

from __future__ import annotations

import json
import os
import shutil
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dgxq import CAPABILITIES, __version__, bench, breaker, freeness, preflight, store as store_mod
from support.base import QueueBase


class VersionTest(unittest.TestCase):
    def test_version_014(self):
        self.assertGreaterEqual(tuple(int(p) for p in __version__.split(".")[:2]), (0, 14))
        for name in ("control-attr", "stack-unblock", "stack-no-build", "checkpoint"):
            self.assertIn(name, CAPABILITIES)


class FreenessControlTest(QueueBase):
    def test_brief_shows_draining_not_free(self):
        self.store.set_control("draining", actor="test", source="unit", reason="deploy-when-idle")
        rep = freeness.report(self.store)
        self.assertEqual(rep["state"], "draining")
        self.assertEqual(rep["exit_code"], freeness.EXIT_CONTROL)
        self.assertTrue(rep["brief"].startswith("DRAINING (admit blocked)"))
        self.assertFalse(rep["brief"].startswith("free"))

    def test_control_meta_on_set(self):
        self.store.set_control("paused", actor="alice", source="cli", reason="maintenance")
        meta = self.store.control_meta()
        self.assertEqual(meta.get("actor"), "alice")
        self.assertEqual(meta.get("source"), "cli")
        self.assertEqual(meta.get("reason"), "maintenance")
        self.assertEqual(self.store.control_state(), "paused")


class StackBrokenTtlTest(QueueBase):
    def test_ttl_and_unblock(self):
        breaker.mark_stack_broken(self.store, "plato-privacy", 1016)
        self.assertEqual(breaker.stack_broken_by(self.store, "plato-privacy"), 1016)
        listed = breaker.list_stack_broken(self.store)
        self.assertEqual(listed[0]["project"], "plato-privacy")
        # Expire
        raw = self.store.kv_get(breaker.stack_broken_key("plato-privacy"))
        data = json.loads(raw)
        data["ts"] = time.time() - breaker.stack_broken_ttl_s() - 10
        self.store.kv_set(breaker.stack_broken_key("plato-privacy"), json.dumps(data))
        self.assertIsNone(breaker.stack_broken_by(self.store, "plato-privacy"))

    def test_legacy_bare_id_rewritten(self):
        self.store.kv_set(breaker.stack_broken_key("p"), "825")
        self.assertEqual(breaker.stack_broken_by(self.store, "p"), 825)
        raw = self.store.kv_get(breaker.stack_broken_key("p"))
        self.assertIn("job_id", json.loads(raw))

    def test_clear_unblocks(self):
        breaker.mark_stack_broken(self.store, "plato-privacy", 1016)
        breaker.clear_stack_broken(self.store, "plato-privacy")
        self.assertIsNone(breaker.stack_broken_by(self.store, "plato-privacy"))
        self.assertEqual(breaker.list_stack_broken(self.store), [])


class ExpectCountCoerceTest(unittest.TestCase):
    def _info(self, payload):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: shutil.rmtree(tmp, ignore_errors=True))
        (tmp / "result.json").write_text(json.dumps(payload))
        br = bench.BenchRun.__new__(bench.BenchRun)
        br.job_dir = tmp
        return br._result_count_info()

    def test_963_null_observed_count_with_items_dict(self):
        # Keys like #963; observed_count null; items is a mapping of results.
        observed, keys = self._info({
            "expect_count": 347, "failed": 0, "items": {"a": 1, "b": 2, "c": 3},
            "observed_count": None, "pending": 0, "sharepoint_status": "ok",
            "success": True, "upload_elapsed_s": 1.2,
        })
        self.assertEqual(observed, 3)
        self.assertIn("observed_count", keys)

    def test_string_count(self):
        self.assertEqual(self._info({"observed_count": "347"})[0], 347)
        self.assertEqual(self._info({"count": "12"})[0], 12)


class ReasonPromotionTest(QueueBase):
    def test_finish_promotes_reason_tail(self):
        jid = self.store.submit(argv=["false"], label="t")
        self.store.claim(jid)
        self.store.finish(jid, "failed", 1, reason=None,
                          reason_tail="line1\nerror: no such object: plato-privacy-ollama-1\n")
        job = self.store.get(jid)
        self.assertIn("plato-privacy-ollama-1", job["reason"] or "")


class AdviseControlTest(unittest.TestCase):
    def test_note_when_draining(self):
        notes = preflight.advise({"argv": ["true"], "kind": "gpu"}, control="draining")
        self.assertTrue(any("resume" in n for n in notes))
        self.assertEqual(preflight.advise({"argv": ["true"], "kind": "gpu"}, control="open"), [])


class DoctorStuckDrainTest(QueueBase):
    def test_stuck_draining_fails_doctor(self):
        from dgxq import doctor
        self.store.set_control("draining", actor="deploy", source="push", reason="when-idle")
        # Backdate meta
        meta = self.store.control_meta()
        meta["ts"] = time.time() - 900
        self.store.kv_set("control_meta", json.dumps(meta))
        with mock.patch.dict(os.environ, {"DGXQ_DRAIN_STUCK_S": "600"}):
            rep = doctor.report(self.store, Path(self.box.home))
        ctrl = next(c for c in rep["checks"] if c["name"] == "control")
        self.assertFalse(ctrl["ok"])
        self.assertIn("stuck", ctrl["detail"])


if __name__ == "__main__":
    unittest.main()
