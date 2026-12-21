"""Tests for stack-aware Ollama routing and teardown-cleared unload_failed handling."""

from __future__ import annotations

import shutil
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

from dgxq import bench as bench_mod
from dgxq import breaker, stacks
from dgxq import store as store_mod
from dgxq.worker import Worker


class StackOllamaDiscoveryTest(unittest.TestCase):
    def test_ollama_url_for_project_skips_init_and_stopped(self):
        rows = [
            {"id": "1", "name": "plato-privacy-ollama-init-1", "service": "ollama-init",
             "image": "ollama/ollama:0.40.12", "running": True, "ip": "172.18.0.2"},
            {"id": "2", "name": "plato-privacy-ollama-old-1", "service": "ollama-old",
             "image": "ollama/ollama:0.40.12", "running": False, "ip": "172.18.0.3"},
            {"id": "3", "name": "plato-privacy-ollama-1", "service": "ollama",
             "image": "ollama/ollama:0.40.12", "running": True, "ip": "172.18.0.9"},
            {"id": "4", "name": "plato-privacy-api-1", "service": "api",
             "image": "plato-api:latest", "running": True, "ip": "172.18.0.10"},
        ]
        with mock.patch("dgxq.stacks.docker.project_containers", return_value=rows), \
             mock.patch("dgxq.stacks.docker.ollama_urls_from_containers", return_value=["http://172.18.0.9:11434"]):
            self.assertEqual(stacks.ollama_urls_for_project("plato-privacy"), ["http://172.18.0.9:11434"])
            self.assertEqual(stacks.ollama_url_for_project("plato-privacy"), "http://172.18.0.9:11434")


class BenchStackOllamaRoutingTest(unittest.TestCase):
    def test_bench_routes_model_to_stack_ollama_when_unset(self):
        tmp = Path(tempfile.mkdtemp(prefix="dgxq-bench-route-"))
        self.addCleanup(lambda: shutil.rmtree(tmp, True))
        job = {
            "id": 2248,
            "model": "qwen3.5:122b",
            "ollama_url": None,
            "stack": {"project": "plato-privacy"},
        }
        with mock.patch("dgxq.bench.stacks.ollama_url_for_project", return_value="http://172.18.0.9:11434"), \
             mock.patch("dgxq.bench.ollama.endpoints",
                        side_effect=lambda extra=None: ["http://127.0.0.1:11434", *([extra] if extra else [])]):
            br = bench_mod.BenchRun(None, job, tmp, lambda: False)
            self.addCleanup(br.close)
        self.assertEqual(br.url, "http://172.18.0.9:11434")
        self.assertIn("http://127.0.0.1:11434", br.endpoints)
        self.assertIn("http://172.18.0.9:11434", br.endpoints)

    def test_bench_respects_explicit_ollama_url(self):
        tmp = Path(tempfile.mkdtemp(prefix="dgxq-bench-explicit-"))
        self.addCleanup(lambda: shutil.rmtree(tmp, True))
        job = {
            "id": 2249,
            "model": "qwen3.5:122b",
            "ollama_url": "http://127.0.0.1:11434",
            "stack": {"project": "plato-privacy"},
        }
        with mock.patch("dgxq.bench.stacks.ollama_url_for_project") as mock_lookup, \
             mock.patch("dgxq.bench.ollama.endpoints", return_value=["http://127.0.0.1:11434"]):
            br = bench_mod.BenchRun(None, job, tmp, lambda: False)
            self.addCleanup(br.close)
        mock_lookup.assert_not_called()
        self.assertEqual(br.url, "http://127.0.0.1:11434")


class FinalizeTeardownClearsUnloadFailedTest(unittest.TestCase):
    def _make_worker(self):
        tmp = Path(tempfile.mkdtemp(prefix="dgxq-fin-teardown-"))
        self.addCleanup(lambda: shutil.rmtree(tmp, True))
        store = store_mod.Store(tmp / "q.db")
        self.addCleanup(store.close)
        worker = Worker.__new__(Worker)
        worker.store = store
        worker.lock = threading.Lock()
        worker.clean_notes = {}
        worker.thermal = mock.Mock(pop_total=lambda jid: 0.0)
        worker._add_stages = lambda *a, **kw: None
        worker.reap_after = lambda job, snap: {
            "unloaded": [],
            "unload_failed": [{"url": "http://172.18.0.9:11434", "model": "qwen3.5:122b"}],
        }
        worker._residue = lambda job, snap, actions: (
            {"problems": [f"could not unload {u['model']}" for u in actions.get("unload_failed") or []]}
            if actions.get("unload_failed") else {}
        )
        worker._record_breaker = lambda *a, **kw: None
        return worker, store, tmp

    def _run_finalize(self, worker, job, tmp):
        log_path = tmp / "job.log"
        log_path.write_text("", encoding="utf-8")
        worker._finalize(
            job,
            {"mem_avail_mb": 120000},
            "failed",
            "aborted",
            1,
            1000.0,
            {},
            {},
            None,
            10.0,
            log_path,
            keep_warm=False,
        )

    def test_stopped_stack_clears_stack_ollama_unload_failed(self):
        worker, store, tmp = self._make_worker()
        jid = store.submit(
            argv=["true"], owner="a", label="soak", kind="gpu", project="p",
            stack={"project": "plato-privacy", "compose": "docker-compose.privacy.yaml"},
        )
        store.claim(jid)
        job = store.get(jid)
        worker._release_stack = lambda j: {"project": "plato-privacy", "action": "stopped"}

        with mock.patch("dgxq.worker.stacks.ollama_urls_for_project", return_value=["http://172.18.0.9:11434"]), \
             mock.patch("dgxq.worker.docker.project_containers", return_value=[]), \
             mock.patch("dgxq.worker.log"):
            self._run_finalize(worker, job, tmp)

        self.assertIsNone(breaker.stack_broken_by(store, "plato-privacy"))
        finished = store.get(jid)
        reaper_metrics = (finished.get("metrics") or {}).get("reaper") or {}
        self.assertEqual(reaper_metrics.get("unload_failed"), [])
        self.assertEqual(len(reaper_metrics.get("unload_cleared_by_teardown") or []), 1)

    def test_kept_stack_still_marks_stack_dirty(self):
        worker, store, tmp = self._make_worker()
        jid = store.submit(
            argv=["true"], owner="a", label="soak", kind="gpu", project="p",
            stack={"project": "plato-privacy", "compose": "docker-compose.privacy.yaml"},
        )
        store.claim(jid)
        job = store.get(jid)
        worker._release_stack = lambda j: {"project": "plato-privacy", "action": "kept"}

        with mock.patch("dgxq.worker.stacks.ollama_urls_for_project", return_value=["http://172.18.0.9:11434"]), \
             mock.patch("dgxq.worker.docker.project_containers", return_value=[]), \
             mock.patch("dgxq.worker.log"):
            self._run_finalize(worker, job, tmp)

        self.assertEqual(breaker.stack_broken_by(store, "plato-privacy"), jid)

    def test_stopped_stack_does_not_clear_host_ollama_unload_failed(self):
        worker, store, tmp = self._make_worker()
        worker.reap_after = lambda job, snap: {
            "unloaded": [],
            "unload_failed": [{"url": "http://127.0.0.1:11434", "model": "qwen3.5:122b"}],
        }
        jid = store.submit(
            argv=["true"], owner="a", label="soak", kind="gpu", project="p",
            stack={"project": "plato-privacy", "compose": "docker-compose.privacy.yaml"},
        )
        store.claim(jid)
        job = store.get(jid)
        worker._release_stack = lambda j: {"project": "plato-privacy", "action": "stopped"}

        with mock.patch("dgxq.worker.stacks.ollama_urls_for_project", return_value=["http://172.18.0.9:11434"]), \
             mock.patch("dgxq.worker.docker.project_containers", return_value=[]), \
             mock.patch("dgxq.worker.log"):
            self._run_finalize(worker, job, tmp)

        self.assertEqual(breaker.stack_broken_by(store, "plato-privacy"), jid)


if __name__ == "__main__":
    unittest.main()
