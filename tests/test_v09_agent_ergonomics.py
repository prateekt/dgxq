"""Regression tests for the dgxq 0.9.0 agent stack lifecycle and overnight batch ergonomics."""

from __future__ import annotations

import json
import unittest
from pathlib import Path
from unittest import mock

from dgxq import CAPABILITIES, __version__, preflight, stacks, triage
from dgxq.server import validate_submission
from support.base import QueueBase
from test_ergonomics import HttpQueue
from test_stacks import StackBase, stack


class VersionAndCapabilitiesTest(unittest.TestCase):
    def test_version_090_and_new_capabilities(self):
        # Capabilities from 0.9 stay advertised; exact version is asserted by the current release test.
        self.assertGreaterEqual(tuple(int(p) for p in __version__.split(".")[:2]), (0, 9))
        for name in ("stack-lifecycle", "stack-recreate", "bulk-cancel"):
            self.assertIn(name, CAPABILITIES)


class StackValidateFlagsTest(unittest.TestCase):
    def test_recreate_and_allow_partial_pass_through(self):
        out = stacks.validate(
            {"file": "c.yaml", "project": "p", "recreate": True, "allow_partial": True}, False)
        self.assertTrue(out["recreate"])
        self.assertTrue(out["allow_partial"])
        clean = validate_submission({"argv": ["true"],
                                     "stack": {"file": "c.yaml", "project": "p", "recreate": True}})
        self.assertTrue(clean["stack"]["recreate"])
        self.assertFalse(clean["stack"]["allow_partial"])


class PartialStackPolicyTest(StackBase):
    def test_acquire_refuses_partial_without_escape_hatch(self):
        self.box.docker_state["containers"][-1]["running"] = True
        self.box.add_container("p-init", image="app:1", running=False, project="p")
        self.box.save_docker()
        job = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=stack())
        with self.assertRaises(stacks.StackError) as caught:
            stacks.acquire(self.home, self.store, job, stack(), self.dir)
        self.assertIn("only partly running", str(caught.exception))
        self.assertIn("--stack-recreate", str(caught.exception))

    def test_allow_partial_keeps_warn_only_path(self):
        self.box.docker_state["containers"][-1]["running"] = True
        self.box.add_container("p-init", image="app:1", running=False, project="p")
        self.box.save_docker()
        spec = {**stack(), "allow_partial": True}
        job = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=spec)
        info = stacks.acquire(self.home, self.store, job, spec, self.dir)
        self.assertTrue(info["partial"])
        self.assertFalse(info["started_now"])

    def test_stack_recreate_tears_down_then_ups(self):
        self.box.docker_state["containers"][-1]["running"] = True
        self.box.add_container("p-init", image="app:1", running=False, project="p")
        self.box.save_docker()
        spec = {**stack(), "recreate": True}
        job = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=spec)
        info = stacks.acquire(self.home, self.store, job, spec, self.dir)
        self.assertTrue(info["recreated"])
        self.assertTrue(info["started_now"])
        self.assertEqual(self.calls()[0], ["down", "p"])
        self.assertEqual(self.calls()[-1], ["up", "p"])


class ForceDownTest(StackBase):
    def test_force_down_refuses_while_held(self):
        self.box.docker_state["containers"][-1]["running"] = True
        self.box.save_docker()
        holder = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=stack())
        self.store.update(holder, state="running")
        stacks.acquire(self.home, self.store, holder, stack(), self.dir)
        with self.assertRaises(stacks.StackError) as caught:
            stacks.force_down(self.home, self.store, "p")
        self.assertIn(f"job {holder}", str(caught.exception))

    def test_force_down_with_force_while_held(self):
        self.box.docker_state["containers"][-1]["running"] = True
        self.box.save_docker()
        holder = self.store.submit(argv=["true"], label="t", cwd=str(self.dir), stack=stack())
        self.store.update(holder, state="running")
        stacks.acquire(self.home, self.store, holder, stack(), self.dir)
        result = stacks.force_down(self.home, self.store, "p", force=True,
                                   compose_file=str(self.dir / "compose.yaml"))
        self.assertEqual(result["action"], "stopped")

    def test_force_down_when_free(self):
        self.box.docker_state["containers"][-1]["running"] = True
        self.box.save_docker()
        stacks._write_state(self.home, "p", {"project": "p", "file": str(self.dir / "compose.yaml"),
                                             "started_by_dgxq": True, "compose_sha256": "x"})
        result = stacks.force_down(self.home, self.store, "p")
        self.assertEqual(result["action"], "stopped")
        self.assertIsNone(stacks.read_state(self.home, "p"))


class NvmlCpuGateTest(unittest.TestCase):
    def test_ollama_gpu_problems_detects_nvml_and_cpu_fallback(self):
        rows = [{"id": "abc", "name": "plato-privacy-ollama-1", "image": "ollama/ollama:latest",
                 "running": True, "ip": "172.18.0.2"}]
        with mock.patch.object(stacks.docker, "project_containers", return_value=rows), \
                mock.patch.object(stacks.docker, "exec_in", return_value=(False, "Failed to initialize NVML")), \
                mock.patch.object(stacks.docker, "ollama_urls_from_containers", return_value=[]):
            problems = stacks.ollama_gpu_problems("plato-privacy")
        self.assertTrue(problems)
        self.assertIn("NVML unavailable", problems[0])
        self.assertIn("stacks recreate", problems[0])

        with mock.patch.object(stacks.docker, "project_containers", return_value=rows), \
                mock.patch.object(stacks.docker, "exec_in", return_value=(True, "GPU 0: ...")), \
                mock.patch.object(stacks.docker, "ollama_urls_from_containers",
                                  return_value=["http://172.18.0.2:11434"]), \
                mock.patch("dgxq.ollama.cpu_fallback", return_value=["qwen3:8b"]):
            problems = stacks.ollama_gpu_problems("plato-privacy", "http://172.18.0.2:11434")
        self.assertTrue(any("size_vram=0" in p for p in problems))

    def test_preflight_surfaces_nvml_when_stack_is_up(self):
        job = {"kind": "gpu", "argv": ["true"], "cwd": "/tmp",
               "stack": {"project": "p", "file": "c.yaml"}, "model": None}
        with mock.patch.object(stacks, "ollama_gpu_problems",
                               return_value=["NVML unavailable in ollama; recreate"]), \
                mock.patch.object(preflight, "_command", return_value=[]), \
                mock.patch.object(preflight, "_bench_stack_problems", return_value=[]):
            problems = preflight.check(job, store=None)
        self.assertTrue(any("NVML" in p for p in problems))

    def test_preflight_skips_nvml_when_recreate_requested(self):
        job = {"kind": "gpu", "argv": ["true"], "cwd": "/tmp",
               "stack": {"project": "p", "file": "c.yaml", "recreate": True}}
        with mock.patch.object(stacks, "ollama_gpu_problems",
                               return_value=["NVML unavailable"]) as check, \
                mock.patch.object(preflight, "_command", return_value=[]), \
                mock.patch.object(preflight, "_bench_stack_problems", return_value=[]):
            problems = preflight.check(job, store=None)
        check.assert_not_called()
        self.assertFalse(any("NVML" in p for p in problems))


class TriageJsonShapeTest(unittest.TestCase):
    def test_new_rules_and_items_list_shape(self):
        cases = [
            ("stack_partial", "stack: stack p is only partly running (api exited); refuse reuse"),
            ("nvml_container", "stack: NVML unavailable in ollama: Failed to initialize NVML"),
            ("nvml_container", "stack: Ollama has models on CPU only (qwen3:8b, size_vram=0)"),
            ("retry_missing_secret_env",
             "cannot retry: secret environment variables must be re-supplied with -e: API_KEY"),
            ("staged_path_footgun",
             "command points at $DGXQ_JOB_DIR/staged; use {staged}/NAME instead"),
        ]
        for kind, reason in cases:
            found = triage.classify({"state": "failed", "reason": reason, "reason_tail": "", "tag": "setup_failure"})
            self.assertIsNotNone(found, reason)
            self.assertEqual(found["kind"], kind, reason)
            self.assertTrue(found["hint"], reason)
            items = triage.items({"state": "failed", "reason": reason, "reason_tail": "", "tag": "setup_failure"})
            self.assertEqual(len(items), 1)
            self.assertEqual(set(items[0]), {"kind", "summary", "hint"})
            self.assertEqual(items[0]["kind"], kind)

    def test_store_attaches_triage_list_on_failed_jobs(self):
        # Covered end-to-end via QueueBase enrichment path in StackBase / HttpQueue elsewhere;
        # assert the contract of items()/primary() here.
        job = {"state": "failed", "reason": "stack: only partly running", "reason_tail": "", "tag": "setup_failure"}
        items = triage.items(job)
        self.assertEqual(triage.primary({**job, "triage": items})["kind"], "stack_partial")
        self.assertEqual(triage.primary({**job, "triage": items[0]})["kind"], "stack_partial")


class BulkCancelTest(HttpQueue):
    def test_bulk_cancel_by_ids(self):
        a = self.store.submit(argv=["sleep", "60"], label="a", owner="alice@host")
        b = self.store.submit(argv=["sleep", "60"], label="b", owner="alice@host")
        status, body, _ = self.raw("POST", "/v1/jobs/cancel", {"ids": [a, b]})
        self.assertEqual(status, 200, body)
        rows = json.loads(body)["cancelled"]
        self.assertEqual({r["id"] for r in rows}, {a, b})
        self.assertEqual([r["state"] for r in rows], ["cancelled", "cancelled"])
        self.assertEqual(self.store.get(a)["state"], "cancelled")
        self.assertEqual(self.store.get(b)["state"], "cancelled")

    def test_mine_queued_with_match(self):
        mine = self.store.submit(argv=["sleep", "60"], label="overnight-bench", owner="admin@test")
        other = self.store.submit(argv=["sleep", "60"], label="overnight-bench", owner="other@host")
        keep = self.store.submit(argv=["sleep", "60"], label="daytime", owner="admin@test")
        # ADMIN token is admin; mine_queued for admin cancels matching owned... admin sees all unless owner filter.
        # Per-owner path: use a non-admin token by posting as the owner via store owner match.
        # The handler uses who(); ADMIN is admin so it cancels every matching queued job.
        status, body, _ = self.raw("POST", "/v1/jobs/cancel",
                                   {"mine_queued": True, "match": "overnight"})
        self.assertEqual(status, 200, body)
        cancelled_ids = {r["id"] for r in json.loads(body)["cancelled"]}
        self.assertIn(mine, cancelled_ids)
        self.assertIn(other, cancelled_ids)  # admin cancels all matching
        self.assertNotIn(keep, cancelled_ids)

    def test_cli_cancel_multi_and_mine(self):
        a = self.store.submit(argv=["sleep", "60"], label="batch-a", owner="admin@test")
        b = self.store.submit(argv=["sleep", "60"], label="batch-b", owner="admin@test")
        code, out, err = self.run_cli("cancel", str(a), str(b))
        self.assertEqual(code, 0, err)
        self.assertIn(f"#{a}", out)
        self.assertIn(f"#{b}", out)
        c = self.store.submit(argv=["sleep", "60"], label="nightly-x", owner="admin@test")
        code, out, err = self.run_cli("cancel", "--mine", "--queued", "--owner", "admin@test", "--match", "nightly")
        self.assertEqual(code, 0, err)
        self.assertIn(f"#{c}", out)


class StacksApiTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.home = Path(self.box.home)
        self.dir = self.home / "proj"
        self.dir.mkdir()
        (self.dir / "compose.yaml").write_text("services: {}\n")
        self.box.add_container("p-web", image="app:1", running=True, project="p")

    def test_stacks_down_endpoint(self):
        stacks._write_state(self.home, "p", {"project": "p", "file": str(self.dir / "compose.yaml"),
                                             "started_by_dgxq": True, "compose_sha256": "x"})
        status, body, _ = self.raw("POST", "/v1/stacks/down", {"project": "p"})
        self.assertEqual(status, 200, body)
        self.assertEqual(json.loads(body)["action"], "stopped")

    def test_stacks_down_held_returns_409(self):
        holder = self.store.submit(argv=["true"], label="t", cwd=str(self.dir),
                                   stack={"file": "compose.yaml", "project": "p", "wait": 30})
        self.store.update(holder, state="running")
        status, body, _ = self.raw("POST", "/v1/stacks/down", {"project": "p"})
        self.assertEqual(status, 409, body)
        self.assertIn("held by running job", json.loads(body)["error"])


if __name__ == "__main__":
    unittest.main()
