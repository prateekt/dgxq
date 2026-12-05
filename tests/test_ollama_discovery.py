"""Container Ollama endpoints (default-on with opt-out), CPU-fallback detection from /api/ps, and container NVML probe."""

from __future__ import annotations

import os
import unittest
from unittest import mock

from dgxq import doctor, ollama
from support.base import QueueBase


class DiscoveryTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.box.set_env({"DGXQ_OLLAMA_URLS": "http://127.0.0.1:9"})
        ollama._DISCOVERED.update(at=None, urls=[])  # the TTL cache must not leak between tests
        self.addCleanup(ollama._DISCOVERED.update, at=None, urls=[])

    def test_containers_are_discovered_by_default_when_env_is_unset(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("DGXQ_OLLAMA_DISCOVER_CONTAINERS", None)
            self.assertTrue(ollama.discover_enabled())
            self.box.add_container("ollama1", ip="10.0.0.5")
            self.box.add_container("db", image="postgres:16", ip="10.0.0.6")
            self.box.add_container("ollama-old", ip="10.0.0.7", running=False)
            self.assertEqual(ollama.endpoints(), ["http://127.0.0.1:9", "http://10.0.0.5:11434"])

    def test_containers_can_be_opted_out(self):
        for off in ("0", "false", "no", "off"):
            self.box.set_env({"DGXQ_OLLAMA_DISCOVER_CONTAINERS": off})
            self.assertFalse(ollama.discover_enabled(), off)
        self.box.add_container("ollama1", ip="10.0.0.5")
        self.assertEqual(ollama.endpoints(), ["http://127.0.0.1:9"])

    def test_opted_in_discovers_running_ollama_containers_only(self):
        self.box.set_env({"DGXQ_OLLAMA_DISCOVER_CONTAINERS": "1"})
        self.box.add_container("ollama1", ip="10.0.0.5")
        self.box.add_container("db", image="postgres:16", ip="10.0.0.6")
        self.box.add_container("ollama-old", ip="10.0.0.7", running=False)
        self.assertEqual(ollama.endpoints(), ["http://127.0.0.1:9", "http://10.0.0.5:11434"])

    def test_discovery_is_cached_for_the_ttl(self):
        self.box.set_env({"DGXQ_OLLAMA_DISCOVER_CONTAINERS": "1"})
        self.box.add_container("ollama1", ip="10.0.0.5")
        self.assertIn("http://10.0.0.5:11434", ollama.endpoints())
        self.box.add_container("ollama2", ip="10.0.0.8")
        self.assertNotIn("http://10.0.0.8:11434", ollama.endpoints())  # still inside the TTL
        ollama._DISCOVERED["at"] -= ollama.DISCOVER_TTL_S + 1
        self.assertIn("http://10.0.0.8:11434", ollama.endpoints())

    def test_docker_failure_keeps_the_configured_endpoints(self):
        self.box.set_env({"DGXQ_OLLAMA_DISCOVER_CONTAINERS": "1"})
        with mock.patch("dgxq.docker.ollama_urls_from_containers", side_effect=RuntimeError("boom")):
            self.assertEqual(ollama.endpoints(), ["http://127.0.0.1:9"])


class CpuFallbackTest(unittest.TestCase):
    def test_model_with_no_vram_is_a_cpu_fallback(self):
        models = {"models": [{"name": "big", "size": 90, "size_vram": 0},
                             {"name": "fine", "size": 50, "size_vram": 50},
                             {"name": "empty", "size": 0, "size_vram": 0}]}
        with mock.patch("dgxq.ollama._call", return_value=models):
            self.assertEqual(ollama.cpu_fallback("http://x"), ["big"])
            self.assertEqual([d["name"] for d in ollama.resident_details("http://x")], ["big", "fine", "empty"])

    def test_unreachable_endpoint_is_none_not_empty(self):
        with mock.patch("dgxq.ollama._call", return_value=None):
            self.assertIsNone(ollama.cpu_fallback("http://x"))


class DoctorGpuTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.box.set_env({"DGXQ_OLLAMA_URLS": "http://127.0.0.1:9"})
        ollama._DISCOVERED.update(at=None, urls=[])
        self.addCleanup(ollama._DISCOVERED.update, at=None, urls=[])

    def test_container_nvml_failure_is_reported_per_container(self):
        self.box.set_env({"DGXQ_OLLAMA_DISCOVER_CONTAINERS": "1"})
        good = self.box.add_container("ollama-good", ip="10.0.0.5")
        bad = self.box.add_container("ollama-bad", ip="10.0.0.6")
        bad["nvml"] = "fail"
        self.box.save_docker()
        checks = {c["name"]: c for c in doctor.container_gpu_checks()}
        self.assertTrue(checks["container ollama-good gpu"]["ok"])
        self.assertFalse(checks["container ollama-bad gpu"]["ok"])
        self.assertIn("NVML", checks["container ollama-bad gpu"]["detail"])
        self.assertTrue(checks["container ollama-bad gpu"]["advisory"])
        self.assertIsNotNone(good)

    def test_cpu_resident_model_shows_in_the_doctor_report(self):
        self.box.set_env({"DGXQ_OLLAMA_DISCOVER_CONTAINERS": "0"})
        models = {"models": [{"name": "m", "size": 9, "size_vram": 0}]}
        with mock.patch("dgxq.ollama._call", return_value=models):
            checks = {c["name"]: c for c in doctor.report(self.store, self.box.home)["checks"]}
        self.assertFalse(checks["ollama http://127.0.0.1:9 vram"]["ok"])
        self.assertEqual(checks["ollama http://127.0.0.1:9 vram"]["cpu_models"], ["m"])


if __name__ == "__main__":
    unittest.main()
