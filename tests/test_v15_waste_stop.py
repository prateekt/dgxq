"""Regression tests for dgxq 0.15.0 repeat-failure waste stop."""

from __future__ import annotations

import unittest

from dgxq import CAPABILITIES, breaker, notify, preflight, server, triage
from support.base import QueueBase


class VersionTest(unittest.TestCase):
    def test_version_capabilities_still_present(self):
        # Version assertion lives in test_v16_production; keep capability regression here.
        for name in ("strict-after", "label-inflight", "label-breaker", "stack-unblock"):
            self.assertIn(name, CAPABILITIES)


class DualBreakerTest(QueueBase):
    def test_any_fail_trips_on_mixed_triage(self):
        owner, label = "alice", "mvp-wc2200-mirror"
        reasons = [
            "stack: bringing up stack p failed: required variable PRIVACY_DB_PASSWORD is missing a value",
            "python3: can't open file '/tmp/run.py': [Errno 2] No such file or directory",
            "RuntimeError: PRIVACY_MODE requires AWS_ENDPOINT_URL (the MinIO endpoint)",
            "RuntimeError: Failed to ingest 2 file(s): ['bad.doc']",
        ]
        for reason in reasons:
            jid = self.store.submit(argv=["false"], owner=owner, label=label)
            self.store.claim(jid)
            self.store.finish(jid, "failed", 1, reason=reason)
        hit = breaker.any_streak(self.store, owner, label)
        self.assertIsNotNone(hit)
        self.assertEqual(hit["mode"], "any_fail")
        self.assertEqual(hit["count"], 4)
        refusal = breaker.check(self.store, owner, label)
        self.assertIsNotNone(refusal)
        self.assertIn("mixed triage", refusal["error"])
        self.assertIsNone(breaker.check(self.store, owner, label, override=True))

    def test_same_family_prep_trips(self):
        owner, label = "alice", "prep-thrash"
        reasons = [
            "stack: required variable FOO is missing a value: set FOO",
            "ModuleNotFoundError: No module named 'lib'",
            "RuntimeError: PRIVACY_MODE requires AWS_ENDPOINT_URL (the MinIO endpoint)",
        ]
        for reason in reasons:
            jid = self.store.submit(argv=["false"], owner=owner, label=label)
            self.store.claim(jid)
            self.store.finish(jid, "failed", 1, reason=reason)
        hit = breaker.streak(self.store, owner, label)
        self.assertIsNotNone(hit)
        self.assertEqual(hit["kind"], "prep")
        self.assertEqual(hit["mode"], "same_family")


class InFlightTest(QueueBase):
    def test_second_same_label_refused(self):
        owner, label = "alice", "one-at-a-time"
        first = self.store.submit(argv=["sleep", "9"], owner=owner, label=label, kind="bench")
        self.assertEqual(self.store.get(first)["state"], "queued")
        refusal = breaker.check_inflight(self.store, owner, label, kind="bench")
        self.assertIsNotNone(refusal)
        self.assertEqual(refusal["inflight"]["id"], first)
        self.assertIsNone(breaker.check_inflight(self.store, owner, label, kind="bench", override=True))
        # idem_key alone does not exempt unless the inflight job shares that key (replay-only).
        self.assertIsNotNone(breaker.check_inflight(self.store, owner, label, kind="bench", idem_key="k1"))
        self.assertIsNone(breaker.check_inflight(self.store, owner, label, kind="light"))


class StackBrokenSubmitTest(QueueBase):
    def test_check_stack_broken_payload(self):
        breaker.mark_stack_broken(self.store, "plato-privacy", 1016)
        refusal = breaker.check_stack_broken(self.store, {"project": "plato-privacy", "file": "c.yml"})
        self.assertIsNotNone(refusal)
        self.assertIn("stacks unblock", refusal["error"])
        self.assertEqual(refusal["stack_broken"]["job_id"], 1016)
        self.assertIsNone(breaker.check_stack_broken(self.store, {"project": "other", "file": "c.yml"}))


class StrictAfterTest(unittest.TestCase):
    def test_gpu_hard_after_requires_strict(self):
        with self.assertRaises(ValueError) as ctx:
            server.validate_submission({
                "argv": ["true"], "kind": "gpu", "owner": "a", "label": "x",
                "after_ids": [1],
            })
        self.assertIn("strict-after", str(ctx.exception))

    def test_gpu_hard_after_ok_with_strict(self):
        clean = server.validate_submission({
            "argv": ["true"], "kind": "gpu", "owner": "a", "label": "x",
            "after_ids": [1], "strict_after": True,
        })
        self.assertEqual(clean["after_ids"], [1])
        self.assertTrue(clean["strict_after"])

    def test_light_hard_after_ok_without_strict(self):
        clean = server.validate_submission({
            "argv": ["true"], "kind": "light", "owner": "a", "label": "x",
            "after_ids": [1],
        })
        self.assertEqual(clean["after_ids"], [1])
        self.assertFalse(clean["strict_after"])


class TriageIngestTest(unittest.TestCase):
    def test_ingest_failed_kind(self):
        job = {
            "state": "failed", "exit_code": 1,
            "reason": "RuntimeError: Failed to ingest 2 file(s): ['a.doc']",
        }
        hit = triage.classify(job)
        self.assertIsNotNone(hit)
        self.assertEqual(hit["kind"], "ingest_failed")

    def test_env_missing_kind(self):
        job = {
            "state": "failed", "exit_code": 1,
            "reason": "RuntimeError: PRIVACY_MODE requires AWS_ENDPOINT_URL (the MinIO endpoint)",
        }
        hit = triage.classify(job)
        self.assertIsNotNone(hit)
        self.assertEqual(hit["kind"], "env_missing")


class AdviseLastFailTest(QueueBase):
    def test_advise_mentions_last_fail(self):
        jid = self.store.submit(argv=["false"], owner="alice", label="night-a")
        self.store.claim(jid)
        self.store.finish(jid, "failed", 1, reason="RuntimeError: Failed to ingest 1 file(s): ['x']")
        notes = preflight.advise(
            {"argv": ["true"], "kind": "bench", "owner": "alice", "label": "night-a"},
            store=self.store,
        )
        self.assertTrue(any("last failed" in n for n in notes))
        self.assertTrue(any(f"#{jid}" in n for n in notes))


class DigestRepeatLabelTest(QueueBase):
    def test_repeat_label_attention(self):
        for i in range(3):
            jid = self.store.submit(argv=["false"], owner="alice", label="thrash")
            self.store.claim(jid)
            self.store.finish(jid, "failed", 1, reason=f"boom {i}")
        report = notify.digest(self.store, self.store.clock() - 60, owner="alice")
        kinds = {a["kind"] for a in report["attention"]}
        self.assertIn("repeat_label", kinds)
        self.assertTrue(any("thrash" in h for h in report["hints"]))


if __name__ == "__main__":
    unittest.main()
