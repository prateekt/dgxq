"""0.20: host disk pressure, bakeoff reclaim, ephemeral pull, stage TTL, usage ledger."""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dgxq import __version__, hostdisk, reclaim, store as store_mod, usage_ledger
from dgxq.server import validate_submission


class VersionTest(unittest.TestCase):
    def test_version_at_least_020(self):
        self.assertGreaterEqual(tuple(int(p) for p in __version__.split(".")[:2]), (0, 20))


class HostDiskThresholdsTest(unittest.TestCase):
    def test_admit_refusal_free_mb(self):
        with tempfile.TemporaryDirectory() as td:
            with mock.patch.dict(os.environ, {"DGXQ_DISK_MIN_FREE_MB": "1000", "DGXQ_DISK_REFUSE_USED_PCT": "99"},
                                 clear=False), \
                 mock.patch.object(hostdisk, "disk_stats", return_value={
                     "free_mb": 100.0, "used_mb": 900.0, "total_mb": 1000.0, "used_pct": 90.0}):
                why = hostdisk.admit_refusal(td)
            self.assertIn("100 MB free", why)
            self.assertIn("need 1000", why)

    def test_admit_refusal_used_pct(self):
        with tempfile.TemporaryDirectory() as td:
            with mock.patch.dict(os.environ, {
                    "DGXQ_DISK_MIN_FREE_MB": "1",
                    "DGXQ_DISK_REFUSE_USED_PCT": "92",
            }, clear=False), \
                 mock.patch.object(hostdisk, "disk_stats", return_value={
                     "free_mb": 50000.0, "used_mb": 950000.0, "total_mb": 1000000.0, "used_pct": 95.0}):
                why = hostdisk.admit_refusal(td)
            self.assertIn("95% used", why)

    def test_level_kill_beats_refuse(self):
        with tempfile.TemporaryDirectory() as td:
            with mock.patch.dict(os.environ, {
                    "DGXQ_DISK_RUN_FLOOR_MB": "10000",
                    "DGXQ_DISK_MIN_FREE_MB": "50000",
                    "DGXQ_DISK_WARN_FREE_MB": "100000",
                    "DGXQ_DISK_KILL_USED_PCT": "97",
                    "DGXQ_DISK_REFUSE_USED_PCT": "92",
                    "DGXQ_DISK_WARN_USED_PCT": "85",
            }, clear=False), \
                 mock.patch.object(hostdisk, "disk_stats", return_value={
                     "free_mb": 5000.0, "used_mb": 0, "total_mb": 100000, "used_pct": 50.0}):
                self.assertEqual(hostdisk.level(td), "kill")

    def test_pull_size_refusal(self):
        with tempfile.TemporaryDirectory() as td:
            with mock.patch.dict(os.environ, {"DGXQ_DISK_MIN_FREE_MB": "50000"}, clear=False), \
                 mock.patch.object(hostdisk, "free_disk_mb", return_value=60000.0):
                why = hostdisk.pull_size_refusal(td, 20000.0)
            self.assertIsNotNone(why)
            self.assertIn("pull needs", why)


class UsageLedgerTest(unittest.TestCase):
    def test_bakeoff_unique_not_protected_shared_is(self):
        with tempfile.TemporaryDirectory() as td:
            store = store_mod.Store(Path(td) / "q.db")
            usage_ledger.record(store, key="gpt-oss:120b", kind="ollama", bakeoff=True, now=1000.0)
            self.assertFalse(usage_ledger.is_protected(store, key="gpt-oss:120b", kind="ollama", now=1000.0))
            usage_ledger.record(store, key="qwen3.5:122b", kind="ollama", bakeoff=False, now=1000.0)
            self.assertTrue(usage_ledger.is_protected(store, key="qwen3.5:122b", kind="ollama", now=1000.0))

    def test_pin_protects(self):
        with tempfile.TemporaryDirectory() as td:
            store = store_mod.Store(Path(td) / "q.db")
            from dgxq import reaper
            reaper.pin(store, "http://127.0.0.1:11434", "minicpm-v47:latest")
            self.assertTrue(usage_ledger.is_protected(
                store, key="minicpm-v47:latest", kind="ollama", now=time.time()))


class BakeoffPlanTest(unittest.TestCase):
    def test_bakeoff_plan_keeps_shared_deletes_unique(self):
        with tempfile.TemporaryDirectory() as td:
            store = store_mod.Store(Path(td) / "q.db")
            usage_ledger.record(store, key="shared:1", kind="ollama", bakeoff=False, now=2000.0)
            job = {"id": 1, "bakeoff": True, "model": "unique:1", "label": "try-x", "metrics": {}}
            items = reclaim.plan_bakeoff_models(
                store, job, ["unique:1", "shared:1"], now=2000.0)
            actions = {i["model"]: i["action"] for i in items}
            self.assertEqual(actions["unique:1"], "ollama_rm")
            self.assertEqual(actions["shared:1"], "keep")

    def test_reclaim_after_non_bakeoff_is_none(self):
        with tempfile.TemporaryDirectory() as td:
            store = store_mod.Store(Path(td) / "q.db")
            job = {"id": 2, "bakeoff": False, "keep_model": True, "label": "study", "model": "x:1"}
            self.assertIsNone(reclaim.reclaim_after_job(store, job, home=Path(td)))


class StageTtlTest(unittest.TestCase):
    def test_old_stage_listed_fresh_not(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            store = store_mod.Store(home / "q.db")
            stage = home / "bom-eval" / "qwen-stage"
            stage.mkdir(parents=True)
            (stage / "blob").write_bytes(b"x" * 100)
            old = time.time() - 10 * 86400
            os.utime(stage, (old, old))
            fresh = home / "bom-eval" / "fresh-stage"
            fresh.mkdir(parents=True)
            (fresh / "blob").write_bytes(b"y")
            with mock.patch.dict(os.environ, {
                    "DGXQ_RECLAIM_STAGE_GLOBS": str(home / "bom-eval" / "*-stage"),
                    "DGXQ_STAGE_TTL_D": "7",
            }, clear=False):
                items = reclaim.plan_stage_ttl(store, now=time.time())
            paths = {i["path"] for i in items}
            self.assertIn(str(stage), paths)
            self.assertNotIn(str(fresh), paths)


class SafeTierPrivacyTest(unittest.TestCase):
    def test_safe_plan_uses_anon_volumes_only(self):
        items = reclaim.plan_safe()
        actions = {i["action"] for i in items}
        self.assertIn("docker_anon_volumes", actions)
        # Never a blind volume prune that would remove named plato-privacy* volumes
        self.assertNotIn("docker_volume_prune", actions)
        for item in items:
            if item.get("action") == "rm_tree":
                self.assertNotIn("plato-privacy", item.get("path") or "")


class ValidateBakeoffTest(unittest.TestCase):
    def test_validate_submission_bakeoff(self):
        clean = validate_submission({"argv": ["true"], "bakeoff": True})
        self.assertTrue(clean["bakeoff"])
        self.assertFalse(clean["keep_model"])


class ApplyDryRunTest(unittest.TestCase):
    def test_apply_dry_run_no_side_effects(self):
        with tempfile.TemporaryDirectory() as td:
            store = store_mod.Store(Path(td) / "q.db")
            plan = reclaim.build_plan(store, home=Path(td), include_safe=True,
                                      include_stage=False, include_orphans=False)
            report = reclaim.apply_plan(store, plan, dry_run=True)
            self.assertTrue(report["dry_run"])
            self.assertEqual(report.get("reclaimed_mb", 0), 0)


if __name__ == "__main__":
    unittest.main()
