"""Phase 10 #2: dgxq free (exit codes), wait-free, and status --brief.

Every state is driven through the fake nvidia-smi and the real scheduler, over HTTP, the way an agent calls it.
"""

import json
import unittest

from dgxq import freeness
from test_ergonomics import HttpQueue
from support.base import wait_for


class FreeStateTest(HttpQueue):
    def set_apps(self, apps):
        self.box.smi_state["apps"] = apps
        self.box.save_smi()

    def test_empty_box_is_free(self):
        code, out, _ = self.run_cli("free")
        self.assertEqual(code, 0)
        self.assertEqual(out.strip(), "free | 0 queued")

    def test_a_gpu_job_makes_it_busy_and_names_it(self):
        self.start()
        job = self.submit(["sleep", "30"], label="long", kind="gpu", owner="alice")
        wait_for(lambda: self.store.get(job)["state"] == "running")
        code, out, _ = self.run_cli("free")
        self.assertEqual(code, freeness.EXIT_BUSY)
        self.assertIn(f"BUSY #{job} 'long' (alice, gpu", out)
        self.store.request_cancel(job, force=True)
        self.done(job, timeout=30)

    def test_bench_counts_as_busy(self):
        self.start()
        job = self.submit(["sleep", "30"], label="bench", kind="bench")
        wait_for(lambda: self.store.get(job)["state"] == "running")
        self.assertEqual(self.run_cli("free")[0], freeness.EXIT_BUSY)
        self.store.request_cancel(job, force=True)
        self.done(job, timeout=30)

    def test_light_jobs_alone_do_not_make_it_busy(self):
        self.start()
        job = self.submit(["sleep", "30"], label="cpu-only", kind="light")
        wait_for(lambda: self.store.get(job)["state"] == "running")
        code, out, _ = self.run_cli("free")
        self.assertEqual(code, 0)
        self.assertIn("1 light job(s) running", out)
        self.store.request_cancel(job, force=True)
        self.done(job, timeout=30)

    def test_a_foreign_gpu_process_is_reported_by_name_and_pid(self):
        self.set_apps([[4242, "python", 5000]])
        code, out, _ = self.run_cli("free")
        self.assertEqual(code, freeness.EXIT_FOREIGN)
        self.assertIn("FOREIGN GPU use: python (pid 4242)", out)

    def test_ollama_on_the_gpu_is_not_foreign(self):
        self.set_apps([[77, "ollama_llama_server", 9000]])
        self.assertEqual(self.run_cli("free")[0], 0)

    def test_a_hold_wins_over_everything(self):
        self.store.set_hold("DONT MESS WITH IT", 3600, by="admin")
        self.set_apps([[4242, "python", 5000]])
        code, out, _ = self.run_cli("free")
        self.assertEqual(code, freeness.EXIT_HELD)
        self.assertIn("HELD until", out)
        self.assertIn("DONT MESS WITH IT", out)

    def test_unreadable_gpu_is_unknown_not_free(self):
        self.box.set_env({"DGXQ_NVIDIA_SMI": "/usr/bin/false"})
        code, out, _ = self.run_cli("free")
        self.assertEqual(code, freeness.EXIT_UNKNOWN)
        self.assertIn("UNKNOWN", out)

    def test_free_json_carries_state_and_exit_code(self):
        code, out, _ = self.run_cli("free", "--json")
        data = json.loads(out)
        self.assertEqual(data["state"], "free")
        self.assertEqual(data["exit_code"], 0)
        self.assertEqual(data["queued"], 0)
        self.assertIn("brief", data)

    def test_status_brief_is_one_line_with_the_free_code(self):
        self.set_apps([[4242, "python", 5000]])
        code, out, _ = self.run_cli("status", "--brief")
        self.assertEqual(code, freeness.EXIT_FOREIGN)
        self.assertEqual(len(out.strip().splitlines()), 1)

    def test_the_endpoint_needs_a_token(self):
        status, _, _ = self.raw("GET", "/v1/free", token="nope")
        self.assertEqual(status, 401)


class WaitFreeTest(HttpQueue):
    def test_wait_free_returns_when_the_box_empties(self):
        self.start()
        job = self.submit(["sleep", "1"], label="short", kind="gpu")
        code, out, _ = self.run_cli("wait-free", "--timeout", "30", "--interval", "0.2", "-q")
        self.assertEqual(code, 0)
        self.assertEqual(out.strip(), "free")
        self.assertEqual(self.done(job)["state"], "done")

    def test_wait_free_times_out_with_124(self):
        self.box.smi_state["apps"] = [[4242, "python", 5000]]
        self.box.save_smi()
        code, out, err = self.run_cli("wait-free", "--timeout", "0.5", "--interval", "0.2")
        self.assertEqual(code, 124)
        self.assertIn("timed out", err)
        self.assertIn("FOREIGN", err)


if __name__ == "__main__":
    unittest.main()
