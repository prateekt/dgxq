"""Regression tests for dgxq 0.13.0 zero-waste queue design."""

from __future__ import annotations

import json
import os
import unittest
from pathlib import Path
from unittest import mock

from dgxq import CAPABILITIES, __version__, bench, common, preflight, progress, stacks, triage
from dgxq.server import validate_submission
from test_stacks import StackBase, stack


class VersionTest(unittest.TestCase):
    def test_version_013(self):
        # Capabilities from 0.13 stay advertised; exact version is asserted by the current release test.
        self.assertGreaterEqual(tuple(int(p) for p in __version__.split(".")[:2]), (0, 13))
        for name in ("stack-no-build", "checkpoint", "bulk-retry", "label-breaker"):
            self.assertIn(name, CAPABILITIES)


class ExpectCountAliasesTest(unittest.TestCase):
    def _info(self, payload: dict):
        import shutil
        import tempfile
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: shutil.rmtree(tmp, ignore_errors=True))
        (tmp / "result.json").write_text(json.dumps(payload))
        br = bench.BenchRun.__new__(bench.BenchRun)
        br.job_dir = tmp
        return br._result_count_info()

    def test_observed_count_shape_963(self):
        observed, keys = self._info({"observed_count": 413, "success": True})
        self.assertEqual(observed, 413)
        self.assertIn("observed_count", keys)

    def test_aliases_and_items_len(self):
        self.assertEqual(self._info({"n": 7})[0], 7)
        self.assertEqual(self._info({"total": 9})[0], 9)
        self.assertEqual(self._info({"count": 3})[0], 3)
        self.assertEqual(self._info({"items": ["a", "b"]})[0], 2)
        self.assertEqual(self._info({"items": []})[0], 0)

    def test_n_docs_and_n_ok_aliases(self):
        # WC2200 router/hybrid result.json (#1174).
        self.assertEqual(self._info({"n_docs": 271, "f1": 0.9})[0], 271)
        self.assertEqual(self._info({"n_ok": 250})[0], 250)
        self.assertEqual(self._info({"n_docs": 271, "n_ok": 250})[0], 271)

    def test_prefers_count_over_observed_count(self):
        self.assertEqual(self._info({"count": 1, "observed_count": 99})[0], 1)


class StackNoBuildTest(StackBase):
    def test_acquire_passes_no_build_by_default(self):
        captured = []

        def fake_compose_full(project, file, action, args, timeout=300.0, env_file=None,
                              stop_wanted=None, on_poll=None):
            captured.append((action, list(args)))
            if action == "up":
                for c in self.box.docker_state["containers"]:
                    if c.get("project") == project:
                        c["running"] = True
                self.box.save_docker()
            return 0, "", ""

        job = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=stack())
        with mock.patch.object(stacks, "missing_images", return_value=[]), \
                mock.patch.object(stacks.docker, "compose_full", side_effect=fake_compose_full):
            info = stacks.acquire(self.home, self.store, job, stack(), self.dir)
        self.assertTrue(info["started_now"])
        up = [c for c in captured if c[0] == "up"]
        self.assertEqual(len(up), 1)
        self.assertIn("--no-build", up[0][1])

    def test_acquire_fails_fast_when_images_missing(self):
        job = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=stack())
        with mock.patch.object(stacks, "missing_images", return_value=["plato/embed:dev", "plato/rerank:dev"]):
            with self.assertRaises(stacks.StackError) as caught:
                stacks.acquire(self.home, self.store, job, stack(), self.dir)
        msg = str(caught.exception)
        self.assertIn("needs images that are not on the box", msg)
        self.assertIn("dgxq stacks build", msg)
        self.assertIn("stack_images_missing", triage.classify(
            {"state": "failed", "reason": f"stack: {msg}", "tag": "setup_failure"})["kind"])

    def test_stack_build_opt_in_omits_no_build(self):
        captured = []

        def fake_compose_full(project, file, action, args, timeout=300.0, env_file=None,
                              stop_wanted=None, on_poll=None):
            captured.append((action, list(args)))
            if action == "up":
                for c in self.box.docker_state["containers"]:
                    if c.get("project") == project:
                        c["running"] = True
                self.box.save_docker()
            return 0, "", ""

        spec = {**stack(), "build": True}
        job = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=spec)
        with mock.patch.object(stacks.docker, "compose_full", side_effect=fake_compose_full):
            stacks.acquire(self.home, self.store, job, spec, self.dir)
        up = [c for c in captured if c[0] == "up"][0]
        self.assertNotIn("--no-build", up[1])

    def test_validate_submission_carries_build_flag(self):
        clean = validate_submission({"argv": ["true"],
                                     "stack": {"file": "c.yaml", "project": "p", "build": True}})
        self.assertTrue(clean["stack"]["build"])
        clean2 = validate_submission({"argv": ["true"], "stack": {"file": "c.yaml", "project": "p"}})
        self.assertFalse(clean2["stack"]["build"])


class AfterChainNoteTest(unittest.TestCase):
    def test_hard_after_warns_for_gpu_and_bench(self):
        note = preflight.NOTE_HARD_AFTER
        for kind in ("gpu", "bench"):
            notes = preflight.advise({"argv": ["true"], "kind": kind, "after_ids": [1]})
            self.assertIn(note, notes)
        self.assertEqual(preflight.advise({"argv": ["true"], "kind": "light", "after_ids": [1]}), [])
        self.assertEqual(preflight.advise({"argv": ["true"], "kind": "gpu", "after_ids": []}), [])
        self.assertEqual(preflight.advise({"argv": ["true"], "kind": "gpu", "after_any_ids": [1]}), [])


class CheckpointTest(unittest.TestCase):
    def test_write_checkpoint_merges_and_sets_resume(self):
        import tempfile
        import shutil
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: shutil.rmtree(tmp, ignore_errors=True))
        path = tmp / "checkpoint.json"
        first = progress.write_checkpoint(path, {"done": "10", "phase": "embed"})
        self.assertTrue(first["resume"])
        self.assertEqual(first["done"], "10")
        second = progress.write_checkpoint(path, {"done": "20"})
        self.assertEqual(second["done"], "20")
        self.assertEqual(second["phase"], "embed")
        self.assertEqual(progress.read_checkpoint(path)["done"], "20")

    def test_triage_surfaces_checkpoint_on_cancelled(self):
        import tempfile
        import shutil
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: shutil.rmtree(tmp, ignore_errors=True))
        progress.write_checkpoint(tmp / "checkpoint.json", {"done": "50"})
        job = {"state": "cancelled", "job_dir": str(tmp), "reason": "cancelled by request"}
        items = triage.items(job)
        kinds = [i["kind"] for i in items]
        self.assertIn("checkpoint", kinds)
        ckpt = next(i for i in items if i["kind"] == "checkpoint")
        self.assertIn("--resumable", ckpt["hint"])
        lines = triage.lines(job)
        self.assertTrue(any(line.startswith("checkpoint:") for line in lines))


class StackMemSlackTest(unittest.TestCase):
    def test_slack_lowers_floor_under_stack(self):
        keys = [k for k in os.environ if k.startswith(("DGXQ_RUN_MEM_FLOOR", "DGXQ_STACK_MEM"))]
        saved = {k: os.environ[k] for k in keys}
        for k in saved:
            os.environ.pop(k, None)
        try:
            os.environ["DGXQ_RUN_MEM_FLOOR_MB"] = "4096"
            self.assertEqual(common.run_mem_floor_mb({}), 4096.0)
            self.assertEqual(common.run_mem_floor_mb({"stack": {"project": "p"}}), 3072.0)
            os.environ["DGXQ_STACK_MEM_SLACK_MB"] = "500"
            self.assertEqual(common.run_mem_floor_mb({"stack": {"project": "p"}}), 3596.0)
            os.environ["DGXQ_RUN_MEM_FLOOR_MB"] = "2500"
            os.environ["DGXQ_STACK_MEM_SLACK_MB"] = "1024"
            # Never below 2048 when slack applies.
            self.assertEqual(common.run_mem_floor_mb({"stack": {"project": "p"}}), 2048.0)
        finally:
            for k in list(os.environ):
                if k.startswith(("DGXQ_RUN_MEM_FLOOR", "DGXQ_STACK_MEM")):
                    os.environ.pop(k, None)
            os.environ.update(saved)


class TriageImagesMissingTest(unittest.TestCase):
    def test_kind_matches_acquire_message(self):
        reason = ("stack: stack p needs images that are not on the box (a:1, b:2). "
                  "Build/pull off the GPU lane first: `dgxq stacks build p --file /c.yml`")
        hit = triage.classify({"state": "failed", "reason": reason, "tag": "setup_failure"})
        self.assertEqual(hit["kind"], "stack_images_missing")
        self.assertIn("stacks build", hit["hint"])


if __name__ == "__main__":
    unittest.main()
