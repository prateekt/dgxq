"""Self-tests for the fakes. If these fail, every other test result is suspect."""

import json
import subprocess
import unittest
import urllib.request

from support.fake_ollama import FakeOllama
from support.harness import Sandbox


class FakeSmiTest(unittest.TestCase):
    def setUp(self):
        self.box = Sandbox(self)

    def run_smi(self, *args):
        return subprocess.run([self.box.smi, *args], capture_output=True, text=True, timeout=10)

    def test_power_and_util(self):
        self.box.smi_state.update({"power_w": 55.5, "util": 91})
        self.box.save_smi()
        out = self.run_smi("--query-gpu=power.draw,utilization.gpu", "--format=csv,noheader,nounits")
        self.assertEqual(out.stdout.strip(), "55.5, 91")

    def test_compute_apps_and_throttle(self):
        self.box.smi_state.update({"apps": [[4242, "python", 900]], "throttle": "0x0000000000000004"})
        self.box.save_smi()
        apps = self.run_smi("--query-compute-apps=pid,process_name,used_memory", "--format=csv,noheader,nounits")
        self.assertIn("4242", apps.stdout)
        throttle = self.run_smi("--query-gpu=clocks_throttle_reasons.active", "--format=csv,noheader")
        self.assertEqual(throttle.stdout.strip(), "0x0000000000000004")

    def test_health_fail_exits_nonzero(self):
        self.box.smi_state["health"] = "fail"
        self.box.save_smi()
        self.assertNotEqual(self.run_smi().returncode, 0)


class FakeDockerTest(unittest.TestCase):
    def setUp(self):
        self.box = Sandbox(self)

    def docker(self, *args):
        return subprocess.run([self.box.docker, *args], capture_output=True, text=True, timeout=10)

    def test_ps_inspect_stop(self):
        self.box.add_container("worker", running=True, created="2026-12-03T10:05:00Z", ip="172.18.0.9")
        self.assertEqual(self.docker("ps", "-q").stdout.split(), ["id-worker"])
        info = json.loads(self.docker("inspect", "id-worker").stdout)
        self.assertEqual(info[0]["Created"], "2026-12-03T10:05:00Z")
        self.assertEqual(info[0]["NetworkSettings"]["IPAddress"], "172.18.0.9")
        self.docker("stop", "id-worker")
        self.assertEqual(self.docker("ps", "-q").stdout.strip(), "")

    def test_compose_up_and_stop(self):
        self.box.add_container("db", running=False, project="plato-privacy", health="healthy")
        self.docker("compose", "-p", "plato-privacy", "-f", "x.yaml", "up", "-d")
        self.assertIn("id-db", self.docker("ps", "-q").stdout)
        self.docker("compose", "-p", "plato-privacy", "-f", "x.yaml", "stop")
        self.assertNotIn("id-db", self.docker("ps", "-q").stdout)


class FakeOllamaTest(unittest.TestCase):
    def setUp(self):
        self.box = Sandbox(self)
        self.fake = FakeOllama().start()
        self.addCleanup(self.fake.stop)

    def post(self, path, payload):
        req = urllib.request.Request(self.fake.url + path, data=json.dumps(payload).encode(),
                                     headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.load(resp)

    def resident(self):
        with urllib.request.urlopen(self.fake.url + "/api/ps", timeout=5) as resp:
            return [m["name"] for m in json.load(resp)["models"]]

    def test_load_then_unload(self):
        self.post("/api/generate", {"model": "small:1b", "keep_alive": -1, "prompt": ""})
        self.assertEqual(self.resident(), ["small:1b"])
        self.post("/api/generate", {"model": "small:1b", "keep_alive": 0})
        self.assertEqual(self.resident(), [])

    def test_refused_unload_stays_resident(self):
        self.fake.refuse_unload = True
        self.post("/api/generate", {"model": "small:1b", "keep_alive": -1, "prompt": ""})
        self.post("/api/generate", {"model": "small:1b", "keep_alive": 0})
        self.assertEqual(self.resident(), ["small:1b"])


if __name__ == "__main__":
    unittest.main()
