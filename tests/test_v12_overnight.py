"""Regression tests for dgxq 0.12.0 overnight waste cut."""

from __future__ import annotations

import os
import unittest
from pathlib import Path
from unittest import mock

from dgxq import CAPABILITIES, __version__, breaker, common, notify, reaper, triage
from dgxq.server import validate_submission
from support.base import QueueBase


class VersionTest(unittest.TestCase):
    def test_version_012(self):
        # Capabilities from 0.12 stay advertised; exact version is asserted by the current release test.
        self.assertGreaterEqual(tuple(int(p) for p in __version__.split(".")[:2]), (0, 12))
        for name in ("bulk-retry", "label-breaker", "forget", "disk"):
            self.assertIn(name, CAPABILITIES)


class MemFloorPolicyTest(unittest.TestCase):
    def test_defaults_and_stack_hold(self):
        keys = [k for k in os.environ if k.startswith("DGXQ_RUN_MEM_FLOOR")]
        saved = {k: os.environ[k] for k in keys}
        for k in saved:
            os.environ.pop(k, None)
        try:
            self.assertEqual(common.run_mem_floor_hold_s({}), 15.0)
            self.assertEqual(common.run_mem_floor_hold_s({"stack": {"project": "p"}}), 30.0)
            self.assertEqual(common.run_mem_floor_grace_s(), 120.0)
        finally:
            os.environ.update(saved)


class ResidueSettleTest(unittest.TestCase):
    def test_stack_settle_longer(self):
        keys = [k for k in os.environ
                if k.startswith(("DGXQ_RESIDUE_SETTLE", "DGXQ_STACK_RESIDUE", "DGXQ_UNLOAD"))]
        saved = {k: os.environ[k] for k in keys}
        for k in saved:
            os.environ.pop(k, None)
        try:
            self.assertEqual(reaper.residue_settle_s({}), 10.0)
            self.assertEqual(reaper.residue_settle_s({"stack": {"project": "p"}}), 30.0)
            self.assertGreaterEqual(reaper.unload_attempts(), 3)
        finally:
            os.environ.update(saved)


class LabelBreakerTest(QueueBase):
    def test_trips_after_three_same_triage(self):
        owner, label = "alice", "night-ingest"
        for i in range(3):
            jid = self.store.submit(argv=["false"], owner=owner, label=label)
            self.store.claim(jid)
            self.store.finish(jid, "failed", 1,
                             reason="memory watchdog: 3000 MB available, floor 4096 MB")
        hit = breaker.streak(self.store, owner, label)
        self.assertIsNotNone(hit)
        self.assertEqual(hit["kind"], "memory_watchdog")
        self.assertEqual(hit["count"], 3)
        refusal = breaker.check(self.store, owner, label)
        self.assertIsNotNone(refusal)
        self.assertIn("label breaker", refusal["error"])
        self.assertIsNone(breaker.check(self.store, owner, label, override=True))

    def test_cleared_by_later_done(self):
        owner, label = "alice", "night-ok"
        for _ in range(3):
            jid = self.store.submit(argv=["false"], owner=owner, label=label)
            self.store.claim(jid)
            self.store.finish(jid, "failed", 1, reason="memory watchdog: 1 MB available, floor 4096 MB")
        done = self.store.submit(argv=["true"], owner=owner, label=label)
        self.store.claim(done)
        self.store.finish(done, "done", 0)
        self.assertIsNone(breaker.check(self.store, owner, label))

    def test_cancelled_does_not_count(self):
        owner, label = "alice", "cascade-victim"
        for _ in range(3):
            jid = self.store.submit(argv=["true"], owner=owner, label=label)
            self.store.request_cancel(jid, force=True, reason="stack_cascade: p failed on job 1")
        self.assertIsNone(breaker.check(self.store, owner, label))


class StackCascadeTest(QueueBase):
    def test_cancel_queued_same_project(self):
        fail = self.store.submit(argv=["true"], owner="alice", label="up",
                                 stack={"file": "c.yml", "project": "plato-privacy"})
        a = self.store.submit(argv=["true"], owner="bob", label="a",
                              stack={"file": "c.yml", "project": "plato-privacy"})
        b = self.store.submit(argv=["true"], owner="alice", label="b",
                              stack={"file": "c.yml", "project": "other"})
        cancelled = breaker.cancel_queued_for_stack(self.store, "plato-privacy", fail)
        self.assertIn(a, cancelled)
        self.assertNotIn(b, cancelled)
        self.assertEqual(self.store.get(a)["state"], "cancelled")
        self.assertIn("stack_cascade", self.store.get(a)["reason"])
        self.assertEqual(self.store.get(b)["state"], "queued")
        breaker.mark_stack_broken(self.store, "plato-privacy", fail)
        self.assertEqual(breaker.stack_broken_by(self.store, "plato-privacy"), fail)
        breaker.clear_stack_broken(self.store, "plato-privacy")
        self.assertIsNone(breaker.stack_broken_by(self.store, "plato-privacy"))


class DigestSplitTest(QueueBase):
    def test_never_ran_vs_ran_invalid(self):
        failed = self.store.submit(argv=["false"], owner="alice", label="bench-fail", kind="bench")
        self.store.claim(failed)
        self.store.merge_metrics(failed, bench={
            "valid": False, "invalid_reasons": ["job ended failed (exit 1)", "no run samples"],
            "run": {"samples": 0}})
        self.store.finish(failed, "failed", 1, reason="boom")

        ran = self.store.submit(argv=["true"], owner="alice", label="bench-ran", kind="bench")
        self.store.claim(ran)
        self.store.merge_metrics(ran, bench={
            "valid": False, "invalid_reasons": ["expected count 9, job reported None"],
            "run": {"samples": 12, "avg_power_w": 40.0}})
        self.store.finish(ran, "done", 0)

        self.store.add_event("warn", "dependency_blocked", "job 9: dependency ended failed")
        self.store.add_event("warn", "dependency_blocked", "job 10: dependency ended failed")
        self.store.add_event("warn", "dependency_blocked", "job 11: dependency ended failed")

        report = notify.digest(self.store, self.store.clock() - 60, owner="alice")
        self.assertEqual(report["benches"]["total"], 2)
        self.assertEqual(report["benches"]["never_ran"], 1)
        self.assertEqual(report["benches"]["ran_invalid"], 1)
        self.assertGreaterEqual(report["triage_kinds"].get("event:dependency_blocked", 0), 3)
        hints = report.get("hints") or []
        self.assertTrue(any("after-any" in h for h in hints), hints)


class TriageSchemaTest(unittest.TestCase):
    def test_schema_mapper_and_stack_cascade(self):
        job = {"state": "failed", "reason": "",
               "reason_tail": "sqlalchemy.exc.InvalidRequestError: One or more mappers failed to initialize",
               "tag": "setup_failure"}
        item = triage.classify(job)
        self.assertEqual(item["kind"], "schema_mapper")
        casc = {"state": "failed", "reason": "stack_cascade: plato-privacy failed on job 691",
                "reason_tail": "", "tag": None}
        self.assertEqual(triage.classify(casc)["kind"], "stack_cascade")


class OverrideBreakerFieldTest(unittest.TestCase):
    def test_validate_keeps_override(self):
        clean = validate_submission({"argv": ["true"], "label": "x", "override_breaker": True})
        self.assertTrue(clean["override_breaker"])


class SkillContractTest(unittest.TestCase):
    def test_skill_mentions_breaker_and_bulk_retry(self):
        root = Path(__file__).resolve().parents[1]
        skill = (root / "agent/skills/dgx-queue/SKILL.md").read_text()
        self.assertIn("retry --mine --failed", skill)
        self.assertIn("--override-breaker", skill)
        self.assertIn("prefer `--after-any`", skill)
        self.assertIn("label breaker", skill.lower())


if __name__ == "__main__":
    unittest.main()
