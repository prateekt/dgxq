"""Runtimes, the model inventory, fit and pulls (phase 10 #9)."""

import io
import json
import sys
import unittest
from pathlib import Path

from dgxq import cli, models, pull, reaper, runtimes
from support.base import QueueBase
from support.fake_ollama import FakeOllama
from test_agent_safety import HttpQueue

PY = sys.executable


class ClassifyTest(unittest.TestCase):
    def test_each_runtime_is_told_apart_and_its_model_read(self):
        cases = [
            (["python3", "-m", "vllm.entrypoints.openai.api_server", "--model", "meta/llama-3-70b", "--port", "8000"],
             "python3", "vllm", "meta/llama-3-70b"),
            (["python3", "-m", "vllm.entrypoints.openai.api_server", "--model=Qwen/Qwen3"], "python3", "vllm",
             "Qwen/Qwen3"),
            (["/usr/local/bin/vllm", "serve", "mistralai/Mistral-7B", "--tp", "2"], "vllm", "vllm",
             "mistralai/Mistral-7B"),
            (["/opt/llama.cpp/build/bin/llama-server", "-m", "/models/q4.gguf", "-c", "8192"], "llama-server",
             "llama.cpp", "/models/q4.gguf"),
            (["./llama-cli", "--model", "/m/x.gguf"], "llama-cli", "llama.cpp", "/m/x.gguf"),
            (["/usr/lib/ollama/llama-server", "--model", "/root/.ollama/models/blobs/sha256-ab", "--port", "33159"],
             "/usr/lib/ollama/llama-server", "ollama", None),
            (["/opt/llama.cpp/llama-server", "-m", "/root/.ollama/models/blobs/sha256-ab"], "llama-server",
             "llama.cpp", "/root/.ollama/models/blobs/sha256-ab"),
            (["/Applications/LM Studio.app/Contents/MacOS/LM Studio"], "LM Studio", "lm-studio", None),
            (["/home/u/.lmstudio/bin/lms", "server", "start"], "lms", "lm-studio", None),
            (["/usr/local/bin/ollama", "runner", "--model", "/blobs/x"], "ollama", "ollama", None),
            (["python3", "train.py"], "python3", "other", None),
            ([], "", "other", None),
        ]
        for args, name, runtime, model in cases:
            got = runtimes.classify(args, name)
            self.assertEqual((got["runtime"], got["model"]), (runtime, model), args)

    def test_a_vllm_flag_does_not_make_something_else_vllm(self):
        self.assertEqual(runtimes.classify(["python3", "bench.py", "--model", "m"], "python3")["runtime"], "other")


class HoldersTest(QueueBase):
    def test_gpu_processes_are_named_by_runtime_and_tied_to_the_job_that_started_them(self):
        self.box.add_process(101, ["python3", "-m", "vllm.entrypoints.openai.api_server", "--model", "m/70b"],
                             {"DGXQ_RUN_ID": "run-abc"})
        self.box.add_process(102, ["llama-server", "-m", "/m/x.gguf"])
        self.box.add_process(103, ["python3", "train.py"], {"DGXQ_RUN_ID": "run-old"})
        self.box.smi_state["apps"] = [[101, "python3", 61000], [102, "llama-server", 9000], [103, "python3", 100]]
        self.box.save_smi()
        job = self.store.submit(argv=["true"], label="t")
        self.store.update(job, state="running")
        self.store.merge_metrics(job, run_id="run-abc")
        rows = {h["pid"]: h for h in runtimes.holders(self.store)}
        self.assertEqual((rows[101]["runtime"], rows[101]["model"], rows[101]["job"]), ("vllm", "m/70b", job))
        self.assertEqual((rows[102]["runtime"], rows[102]["job"], rows[102]["from_a_job"]), ("llama.cpp", None, False))
        self.assertEqual((rows[103]["job"], rows[103]["from_a_job"]), (None, True), "an earlier job's leftover")
        self.assertIn("vllm (pid 101, 61000 MB, model m/70b)", runtimes.describe(rows[101]))

    def test_an_unreadable_gpu_is_none_not_an_empty_list(self):
        self.box.smi_state["apps_fail"] = True
        self.box.save_smi()
        self.assertIsNone(runtimes.holders(self.store))


class ResidueRuntimeTest(QueueBase):
    def test_a_stray_server_is_reported_with_its_runtime_and_model(self):
        self.box.add_process(777, ["python3", "-m", "vllm.entrypoints.openai.api_server", "--model", "big/model"])
        self.start()
        code = ("import json, os\np = os.environ['FAKE_SMI_STATE']\ns = json.load(open(p))\n"
                "s['apps'].append([777, 'python3', 50000])\njson.dump(s, open(p, 'w'))\n")
        job = self.done(self.submit([PY, "-c", code], kind="gpu"))
        residue = job["metrics"]["reaper"]["residue"]
        self.assertEqual([(p["pid"], p["runtime"], p["model"]) for p in residue["gpu_processes"]],
                         [(777, "vllm", "big/model")])
        event = next(e for e in self.store.events() if e["kind"] == "residue_left")
        self.assertIn("vllm (pid 777, 50000 MB, model big/model)", event["message"])


class FitAndInventoryTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.fake = FakeOllama({"big:80g": 80 * 2**30, "small:1b": 2**30}).start()
        self.addCleanup(self.fake.stop)
        self.box.set_env({"DGXQ_OLLAMA_URLS": self.fake.url})

    def test_fit_gives_a_verdict_and_the_headroom(self):
        self.box.meminfo(available_mb=100 * 1024)
        big = models.fit("big:80g")
        self.assertEqual((big["verdict"], big["size_mb"], big["headroom_mb"]), ("fits", 80 * 1024, 20 * 1024))
        self.assertEqual(models.fit("big:80g", extra_mb=30 * 1024)["verdict"], "does_not_fit",
                         "context room is part of the answer")
        self.box.meminfo(available_mb=50 * 1024)
        self.assertEqual(models.fit("big:80g")["verdict"], "does_not_fit")
        self.assertEqual(models.fit("small:1b")["verdict"], "fits")

    def test_a_resident_model_needs_no_room_and_a_missing_one_is_named(self):
        self.box.meminfo(available_mb=1024)
        self.fake.resident["big:80g"] = 80 * 2**30
        self.assertEqual(models.fit("big:80g")["verdict"], "already_resident")
        self.assertEqual(models.fit("nope:1b")["verdict"], "unknown_model")

    def test_an_endpoint_that_does_not_answer_is_unreachable_not_a_guess(self):
        self.fake.down = True
        self.assertEqual(models.fit("small:1b")["verdict"], "unreachable")

    def test_admission_and_fit_agree_on_what_does_not_fit(self):
        self.box.meminfo(available_mb=50 * 1024)
        self.assertEqual(models.admission_refusal("big:80g"), "model big:80g needs 81920 MB, 51200 MB available")
        self.assertIsNone(models.admission_refusal("small:1b"))
        self.fake.resident["big:80g"] = 1
        self.assertIsNone(models.admission_refusal("big:80g"))

    def test_the_inventory_lists_installed_resident_pinned_and_kept_warm(self):
        self.fake.resident["small:1b"] = 2**30
        reaper.pin(self.store, self.fake.url, "small:1b")
        reaper.set_keep_warm(self.store, self.fake.url, "big:80g", self.store.clock() + 600)
        self.fake.resident["ghost:1b"] = 2**20  # loaded but not installed
        data = models.inventory(self.store)
        rows = {m["name"]: m for m in data["endpoints"][0]["models"]}
        self.assertEqual((rows["small:1b"]["resident"], rows["small:1b"]["pinned"]), (True, True))
        self.assertEqual((rows["big:80g"]["resident"], rows["big:80g"]["keep_warm"], rows["big:80g"]["size_mb"]),
                         (False, True, 80 * 1024))
        self.assertEqual((rows["ghost:1b"]["installed"], rows["ghost:1b"]["resident"]), (False, True))
        self.fake.down = True
        self.assertEqual(models.inventory(self.store)["endpoints"][0]["reachable"], False)


class PullModuleTest(unittest.TestCase):
    def setUp(self):
        self.fake = FakeOllama({"small:1b": 2**30}).start()
        self.addCleanup(self.fake.stop)

    def run_pull(self, model):
        out = io.StringIO()
        return pull.pull(self.fake.url, model, out=out), out.getvalue()

    def test_a_pull_logs_progress_and_ends_with_the_digest(self):
        self.fake.pullable["new:7b"] = 4 * 2**30
        code, text = self.run_pull("new:7b")
        self.assertEqual(code, 0, text)
        self.assertIn("pulling manifest", text)
        self.assertRegex(text, r"pulling layer (50|5\d)%")
        self.assertIn("pulling layer 100% (4096 of 4096 MB)", text)
        self.assertRegex(text, r"installed new:7b digest sha256:\w+ size 4096 MB")
        self.assertIn("new:7b", self.fake.available)
        self.assertLess(text.count("pulling layer"), 25, "progress is throttled, not a line per chunk")

    def test_a_slow_layer_still_writes_to_the_log_so_the_stall_watchdog_stays_quiet(self):
        self.fake.pullable["slow:7b"] = 2**30
        out = io.StringIO()
        pull.pull(self.fake.url, "slow:7b", out=out, heartbeat=0.0)  # every chunk is "a minute since the last line"
        self.assertGreaterEqual(out.getvalue().count("pulling layer"), 11, "a line per chunk when it has been quiet")

    def test_a_model_that_does_not_exist_fails_with_the_servers_message(self):
        code, text = self.run_pull("nope:1b")
        self.assertEqual(code, 1)
        self.assertIn("file does not exist", text)

    def test_a_server_error_an_outage_and_a_truncated_stream_all_fail(self):
        self.fake.pull_error = "disk full"
        code, text = self.run_pull("small:1b")
        self.assertEqual((code, "disk full" in text), (1, True))
        self.fake.pull_error = None
        self.fake.down = True
        code, text = self.run_pull("small:1b")
        self.assertEqual(code, 1)
        self.assertIn("pull failed", text)
        out = io.StringIO()
        self.assertEqual(pull.pull("http://127.0.0.1:9", "m", out=out, timeout=2), 1)
        self.assertIn("cannot reach", out.getvalue())

    def test_the_progress_file_gets_the_percentage(self):
        import os
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "progress.json"
            os.environ["DGXQ_PROGRESS"] = str(path)
            self.addCleanup(os.environ.pop, "DGXQ_PROGRESS")
            self.fake.pullable["p:1b"] = 2**30
            self.run_pull("p:1b")
            self.assertEqual(json.loads(path.read_text())["percent"], 100.0)


class PullJobTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.fake = FakeOllama({"small:1b": 2**30}).start()
        self.addCleanup(self.fake.stop)
        self.fake.pullable["new:7b"] = 2 * 2**30
        self.box.set_env({"DGXQ_OLLAMA_URLS": self.fake.url})
        self.start()

    def test_a_pull_is_a_light_lane_job_that_installs_the_model(self):
        status, job, _ = self.call("POST", "/v1/pull", {"model": "new:7b"})
        self.assertEqual(status, 201, job)
        self.assertEqual((job["kind"], job["label"], job["model"]), ("light", "pull:new:7b", None))
        done = self.done(job["id"], timeout=60)
        self.assertEqual(done["state"], "done", done.get("reason_tail"))
        self.assertIn("new:7b", self.fake.available)
        log = (Path(self.box.home) / "logs" / f"{job['id']}.log").read_text()
        self.assertIn("installed new:7b", log)

    def test_a_failed_pull_fails_the_job_with_the_reason(self):
        _, job, _ = self.call("POST", "/v1/pull", {"model": "nope:1b"})
        done = self.done(job["id"], timeout=60)
        self.assertEqual(done["state"], "failed")
        self.assertIn("file does not exist", done["reason_tail"])

    def test_a_pull_does_not_wait_behind_a_gpu_job(self):
        gpu = self.submit(["sleep", "30"], kind="gpu")
        from support.base import wait_for
        wait_for(lambda: self.store.get(gpu)["state"] == "running")
        _, job, _ = self.call("POST", "/v1/pull", {"model": "new:7b"})
        self.assertEqual(self.done(job["id"], timeout=60)["state"], "done", "light lane runs beside a GPU job")
        self.store.request_cancel(gpu)
        self.done(gpu, timeout=30)

    def test_the_model_name_and_the_endpoint_are_checked(self):
        for body in ({"model": ""}, {"model": "-x"}, {"model": "a b"}, {"model": "../etc"}, {"model": "m;rm"},
                     {"model": "small:1b", "url": "http://169.254.169.254"}):
            status, payload, _ = self.call("POST", "/v1/pull", body)
            self.assertEqual(status, 400, body)

    def test_an_owner_cannot_pull_as_someone_else(self):
        token = self.call("POST", "/v1/owners", {"name": "alice"})[1]["token"]
        status, job, _ = self.call("POST", "/v1/pull", {"model": "new:7b", "owner": "bob"}, token=token)
        self.assertEqual((status, job["owner"]), (201, "alice"))

    def test_no_endpoint_configured_is_a_clear_refusal(self):
        self.box.set_env({"DGXQ_OLLAMA_URLS": ""})
        status, payload, _ = self.call("POST", "/v1/pull", {"model": "new:7b"})
        self.assertEqual(status, 400)
        self.assertIn("endpoint", payload["error"])


class ModelCliTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.fake = FakeOllama({"big:80g": 80 * 2**30, "small:1b": 2**30}).start()
        self.addCleanup(self.fake.stop)
        self.box.set_env({"DGXQ_OLLAMA_URLS": self.fake.url})
        self.box.meminfo(available_mb=100 * 1024)

    def test_fit_exit_codes(self):
        code, out, _ = self.run_cli("fit", "small:1b")
        self.assertEqual(code, 0)
        self.assertIn("fits", out)
        code, out, _ = self.run_cli("fit", "big:80g", "--extra-mb", str(30 * 1024))
        self.assertEqual(code, 1)
        self.assertIn("does NOT fit", out)
        code, out, _ = self.run_cli("fit", "nope:1b")
        self.assertEqual(code, cli.EX_NOINPUT)
        self.assertIn("dgxq pull nope:1b", out)
        self.fake.down = True
        self.assertEqual(self.run_cli("fit", "small:1b")[0], cli.EX_UNAVAILABLE)

    def test_fit_json(self):
        code, out, _ = self.run_cli("fit", "small:1b", "--json")
        report = json.loads(out)
        self.assertEqual((code, report["verdict"], report["size_mb"]), (0, "fits", 1024))

    def test_models_lists_installed_and_gpu_processes_by_runtime(self):
        self.box.add_process(55, ["vllm", "serve", "m/7b"])
        self.box.smi_state["apps"] = [[55, "vllm", 12000]]
        self.box.save_smi()
        self.fake.resident["small:1b"] = 2**30
        code, out, _ = self.run_cli("models")
        self.assertEqual(code, 0)
        self.assertIn("small:1b", out)
        self.assertIn("resident", out)
        self.assertRegex(out, r"vllm\s+pid 55\s+12000 MB\s+m/7b")
        code, out, _ = self.run_cli("models", "--json")
        self.assertEqual(json.loads(out)["gpu_processes"][0]["runtime"], "vllm")

    def test_pull_no_wait_prints_the_job_id(self):
        self.fake.pullable["new:7b"] = 2**30
        code, out, _ = self.run_cli("pull", "new:7b", "--no-wait")
        self.assertEqual(code, 0)
        self.assertEqual(self.store.get(int(out.strip()))["label"], "pull:new:7b")


if __name__ == "__main__":
    unittest.main()
