"""0.17: progress mapping, dirty-stack after residue, requeue cancel clear, polish."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dgxq import breaker, progress, store as store_mod, triage
from dgxq.breaker import refuse_submit


class MvpProgressTest(unittest.TestCase):
    def test_status_shaped_report_has_percent(self):
        got = progress.parse(
            '{"registered": 100, "success": 40, "pending_count": 60, "failed": 0}', 1.0)
        self.assertEqual(got["percent"], 40.0)
        self.assertEqual(got["done"], 40.0)
        self.assertEqual(got["total"], 100.0)

    def test_version_at_least_017(self):
        from dgxq import __version__
        self.assertGreaterEqual(tuple(int(p) for p in __version__.split(".")[:2]), (0, 17))


class CleanupTriageTest(unittest.TestCase):
    def test_cleanup_residue_appears_in_triage(self):
        job = {
            "state": "failed",
            "reason": "MVP mirror bench artifacts driver_rc=1",
            "exit_code": 1,
            "metrics": {
                "cleanup": {
                    "problems": ["92426 MB less RAM available than before the job",
                                 "could not unload qwen3.5:122b"],
                    "unload_hint": "recreate the stack",
                }
            },
        }
        items = triage.items(job)
        kinds = [i["kind"] for i in items]
        self.assertIn("cleanup_residue", kinds)
        note = next(i for i in items if i["kind"] == "cleanup_residue")
        self.assertIn("could not unload", note["summary"])
        self.assertIn("recreate", note["hint"])


class DirtyStackAfterResidueTest(unittest.TestCase):
    def test_unload_fail_marks_stack_broken(self):
        tmp = Path(tempfile.mkdtemp(prefix="dgxq-v17-dirty-"))
        self.addCleanup(lambda: __import__("shutil").rmtree(tmp, True))
        store = store_mod.Store(tmp / "q.db")
        self.addCleanup(store.close)
        from dgxq.worker import Worker
        worker = Worker.__new__(Worker)
        worker.store = store
        job = {"id": 1077, "stack": {"project": "plato-privacy-mvp"}}
        actions = {
            "unload_failed": [{"model": "qwen3.5:122b"}],
            "residue": {
                "problems": ["could not unload qwen3.5:122b", "92426 MB less RAM"],
                "ram": {"delta_mb": 92426},
            },
        }
        with mock.patch("dgxq.worker.log"):
            Worker._mark_stack_dirty_after_residue(worker, job, actions)
        self.assertEqual(breaker.stack_broken_by(store, "plato-privacy-mvp"), 1077)
        hit, code = refuse_submit(store, {
            "owner": "a", "label": "continue", "kind": "gpu",
            "stack": {"project": "plato-privacy-mvp"},
            "argv": ["true"],
        })
        self.assertIsNotNone(hit)
        self.assertEqual(code, 422)


class RequeueClearsCancelTest(unittest.TestCase):
    def test_requeue_clears_cancel_requested(self):
        tmp = Path(tempfile.mkdtemp(prefix="dgxq-v17-rq-"))
        self.addCleanup(lambda: __import__("shutil").rmtree(tmp, True))
        store = store_mod.Store(tmp / "q.db")
        self.addCleanup(store.close)
        jid = store.submit(argv=["sleep", "1"], owner="a", label="x", kind="gpu", project="p")
        self.assertTrue(store.claim(jid))
        store.request_cancel(jid, reason="stop for deploy")
        self.assertTrue(store.is_cancel_requested(jid))
        self.assertTrue(store.requeue(jid, "daemon stopped"))
        job = store.get(jid)
        self.assertEqual(job["state"], "queued")
        self.assertFalse(store.is_cancel_requested(jid), "sticky cancel must not kill the next attempt")


if __name__ == "__main__":
    unittest.main()
