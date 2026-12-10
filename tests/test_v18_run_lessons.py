"""0.18: when-idle running-only, blocker ETA, digest ran_invalid, progress plateau."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dgxq import ergonomics, notify, store as store_mod


class BlockerEtaTest(unittest.TestCase):
    def test_queued_behind_long_runner_is_not_zero(self):
        tmp = Path(tempfile.mkdtemp(prefix="dgxq-v18-eta-"))
        self.addCleanup(lambda: __import__("shutil").rmtree(tmp, True))
        store = store_mod.Store(tmp / "q.db")
        self.addCleanup(store.close)
        running = [{
            "id": 1089, "label": "continue", "kind": "gpu",
            "run_s": 40000.0, "timeout": 86400.0, "progress_eta_s": None,
        }]
        queued = [{"id": 1093, "label": "smoke", "kind": "gpu"}]
        with mock.patch.object(ergonomics, "_load_history", return_value=[]):
            eta = ergonomics.queued_eta(store, running, queued)
        self.assertGreater(eta[1093], 1000.0)
        self.assertAlmostEqual(eta[1093], 86400.0 - 40000.0, places=0)

    def test_progress_eta_wins_over_timeout(self):
        tmp = Path(tempfile.mkdtemp(prefix="dgxq-v18-eta2-"))
        self.addCleanup(lambda: __import__("shutil").rmtree(tmp, True))
        store = store_mod.Store(tmp / "q.db")
        self.addCleanup(store.close)
        running = [{
            "id": 1, "label": "r", "kind": "gpu",
            "run_s": 100.0, "timeout": 10000.0, "progress_eta_s": 42.0,
        }]
        queued = [{"id": 2, "label": "q", "kind": "gpu"}]
        with mock.patch.object(ergonomics, "_load_history", return_value=[]):
            eta = ergonomics.queued_eta(store, running, queued)
        self.assertEqual(eta[2], 42.0)


class DigestRanInvalidTest(unittest.TestCase):
    def test_long_failed_bench_with_power_is_ran_invalid(self):
        tmp = Path(tempfile.mkdtemp(prefix="dgxq-v18-dig-"))
        self.addCleanup(lambda: __import__("shutil").rmtree(tmp, True))
        store = store_mod.Store(tmp / "q.db")
        self.addCleanup(store.close)
        jid = store.submit(argv=["false"], owner="a", label="mirror", kind="bench")
        store.claim(jid)
        store.merge_metrics(jid, power={"avg_power_w": 50.0}, bench={
            "valid": False, "invalid_reasons": ["job ended failed (exit 1)"],
            "run": {"samples": 100},
        })
        # Force a long run_s via finish timing
        store.finish(jid, "failed", 1, "driver_rc=1")
        store.update(jid)  # noop path; set run via raw if needed
        with store._lock:
            store._db.execute("UPDATE jobs SET started_at=?, ended_at=? WHERE id=?",
                              (store.clock() - 3600, store.clock(), jid))
        job = store.get(jid)
        self.assertGreaterEqual(job.get("run_s") or 0, 300)
        report = notify.digest(store, store.clock() - 7200, owner="a")
        self.assertEqual(report["benches"]["ran_invalid"], 1)
        self.assertEqual(report["benches"]["never_ran"], 0)


class VersionTest(unittest.TestCase):
    def test_version_018(self):
        from dgxq import __version__
        self.assertGreaterEqual(tuple(int(p) for p in __version__.split(".")[:3]), (0, 18, 1))


if __name__ == "__main__":
    unittest.main()
