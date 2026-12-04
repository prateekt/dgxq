"""Provenance (phase 10 #5): what a result was produced from."""

import hashlib
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from dgxq import provenance, report
from support.base import QueueBase, wait_for
from support.fake_ollama import FakeOllama
from test_notify import HttpQueue


def git(cwd, *args):
    subprocess.run(["git", "-C", str(cwd), "-c", "user.email=t@t", "-c", "user.name=t", *args],
                   check=True, capture_output=True)


class Repo:
    def __init__(self, testcase):
        self.tmp = tempfile.TemporaryDirectory()
        testcase.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)
        git(self.path, "init", "-q", "-b", "main")
        (self.path / "a.py").write_text("print(1)\n")
        git(self.path, "add", "."); git(self.path, "commit", "-q", "-m", "one")

    def sha(self):
        return subprocess.run(["git", "-C", str(self.path), "rev-parse", "HEAD"], capture_output=True,
                              text=True).stdout.strip()


class GitStateTest(unittest.TestCase):
    def test_a_clean_checkout_is_identified_by_its_commit(self):
        repo = Repo(self)
        state = provenance.git_state(repo.path)
        self.assertEqual((state["sha"], state["branch"], state["dirty"]), (repo.sha(), "main", False))
        self.assertEqual(state["untracked"], 0)
        self.assertNotIn("diff_sha256", state)

    def test_uncommitted_changes_make_it_dirty_and_are_fingerprinted(self):
        repo = Repo(self)
        (repo.path / "a.py").write_text("print(2)\n")
        first = provenance.git_state(repo.path)
        self.assertTrue(first["dirty"])
        self.assertEqual(first["dirty_files"], ["a.py"])
        (repo.path / "a.py").write_text("print(3)\n")
        second = provenance.git_state(repo.path)
        self.assertNotEqual(first["diff_sha256"], second["diff_sha256"], "different edits, different fingerprint")
        self.assertEqual(second["sha"], first["sha"])
        self.assertEqual(provenance.git_state(repo.path)["diff_sha256"], second["diff_sha256"], "and it is stable")

    def test_untracked_files_are_counted_but_do_not_make_it_dirty(self):
        repo = Repo(self)
        (repo.path / "new.txt").write_text("x")
        state = provenance.git_state(repo.path)
        self.assertEqual((state["dirty"], state["untracked"]), (False, 1))

    def test_a_directory_that_is_not_a_repo_has_no_git_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertIsNone(provenance.git_state(tmp))
        self.assertIsNone(provenance.git_state("/nonexistent/dir"))
        self.assertIsNone(provenance.git_state(None))


class DifferencesTest(unittest.TestCase):
    def base(self, **over):
        p = {"git": {"sha": "a" * 40, "dirty": False}, "model": {"name": "m", "digest": "sha256:1"},
             "host": {"driver": "580.1", "cuda": "13.0", "kernel": "6.1", "ollama": {"u": "0.5"}},
             "inputs": [{"path": "/d/set.json", "sha256": "h1"}]}
        p.update(over)
        return p

    def test_identical_provenance_has_nothing_to_say(self):
        self.assertEqual(provenance.differences(self.base(), self.base()), [])

    def test_each_kind_of_change_is_named(self):
        changed = self.base(git={"sha": "b" * 40, "dirty": False}, model={"name": "m", "digest": "sha256:2"},
                            host={"driver": "590.0", "cuda": "13.1", "kernel": "6.2", "ollama": {"u": "0.6"}},
                            inputs=[{"path": "/d/set.json", "sha256": "h2"}])
        text = " | ".join(provenance.differences(self.base(), changed))
        for expected in ("different code: aaaaaaaaaa vs bbbbbbbbbb", "changed underneath the same name",
                         "GPU driver changed: 580.1 vs 590.0", "CUDA changed", "kernel changed", "Ollama changed",
                         "input /d/set.json differs"):
            self.assertIn(expected, text)

    def test_dirty_runs_are_flagged_because_their_sha_is_not_their_code(self):
        dirty = self.base(git={"sha": "a" * 40, "dirty": True, "dirty_files": ["x.py"], "diff_sha256": "d1"})
        notes = provenance.differences(dirty, self.base())
        self.assertTrue(any("job A ran with uncommitted changes" in n for n in notes))

    def test_same_commit_different_edits(self):
        a = self.base(git={"sha": "a" * 40, "dirty": True, "dirty_files": ["x"], "diff_sha256": "d1"})
        b = self.base(git={"sha": "a" * 40, "dirty": True, "dirty_files": ["x"], "diff_sha256": "d2"})
        self.assertTrue(any("same commit but different uncommitted" in n for n in provenance.differences(a, b)))

    def test_a_dataset_used_by_only_one_job_is_noticed(self):
        notes = provenance.differences(self.base(), self.base(inputs=[]))
        self.assertTrue(any("only used by job A" in n for n in notes))

    def test_missing_provenance_is_not_a_difference(self):
        self.assertEqual(provenance.differences(None, self.base()), [])


class JobProvenanceTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.fake = FakeOllama().start()
        self.addCleanup(self.fake.stop)
        self.box.set_env({"DGXQ_OLLAMA_URLS": self.fake.url, "DGXQ_BASELINE_S": "0.2", "DGXQ_BENCH_WAIT_S": "1"})
        self.box.smi_state.update({"power_w": 30.0, "util": 80, "apps": [], "throttle": "0x0"})
        self.box.save_smi()
        provenance._host_cache.clear()

    def run_job(self, argv=("true",), **kw):
        if self.worker.ident is None:
            self.start()
        return self.done(self.submit(list(argv), **kw), timeout=30)

    def test_a_job_records_code_host_model_and_input_hashes(self):
        repo = Repo(self)
        data = repo.path / "set.json"
        data.write_text('{"n": 413}')
        digest = hashlib.sha256(data.read_bytes()).hexdigest()
        job = self.run_job(cwd=str(repo.path), model="small:1b", require_inputs=[f"{data}:{digest}"],
                           env={"HF_TOKEN": "hunter2-do-not-store"})
        self.assertEqual(job["state"], "done", {k: job.get(k) for k in ("state", "reason")})
        p = job["metrics"]["provenance"]
        self.assertEqual((p["git"]["sha"], p["git"]["dirty"]), (repo.sha(), False))
        self.assertEqual(p["host"]["driver"], "580.126.09")
        self.assertEqual(p["host"]["gpu"], "NVIDIA GB10")
        self.assertEqual(p["host"]["cuda"], "13.0")
        self.assertEqual(p["host"]["ollama"][self.fake.url], "0.0-fake")
        self.assertEqual(p["model"]["name"], "small:1b")
        self.assertTrue(p["model"]["digest"].startswith("sha256:"))
        self.assertEqual([(i["path"], i["sha256"]) for i in p["inputs"]], [(str(data), digest)])
        self.assertEqual(p["env_names"], ["HF_TOKEN"])
        self.assertNotIn("hunter2", json.dumps(job["metrics"]), "environment values are never stored")

    def test_a_model_that_changes_under_the_same_name_is_visible(self):
        first = self.run_job(model="small:1b")
        self.fake.digests["small:1b"] = "sha256:" + "f" * 64
        provenance._host_cache.clear()
        second = self.done(self.submit(["true"], model="small:1b"), timeout=30)
        notes = provenance.differences(first["metrics"]["provenance"], second["metrics"]["provenance"])
        self.assertTrue(any("changed underneath the same name" in n for n in notes), notes)

    def test_a_missing_input_refuses_every_kind_of_job(self):
        job = self.run_job(require_inputs=["/definitely/not/here.json"])
        self.assertEqual(job["state"], "failed")
        self.assertIn("input validation", job["reason"])
        self.assertIn("missing", job["reason"])

    def test_a_wrong_hash_refuses_a_plain_gpu_job_and_a_light_job(self):
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
            f.write("data")
        self.addCleanup(lambda: Path(f.name).unlink(missing_ok=True))
        for kind in ("gpu", "light"):
            job = self.run_job(kind=kind, require_inputs=[f"{f.name}:{'0' * 64}"])
            self.assertEqual(job["state"], "failed", kind)
            self.assertIn("sha256", job["reason"], kind)
            self.assertNotIn("provenance", job["metrics"], "a refused job never ran")

    def test_a_bench_records_the_inputs_its_preflight_checked(self):
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
            f.write("bench data")
        self.addCleanup(lambda: Path(f.name).unlink(missing_ok=True))
        digest = hashlib.sha256(b"bench data").hexdigest()
        job = self.run_job(kind="bench", require_inputs=[f"{f.name}:{digest}"])
        self.assertEqual(job["state"], "done", {k: job.get(k) for k in ("state", "reason")})
        self.assertEqual(job["metrics"]["provenance"]["inputs"][0]["sha256"], digest)

    def test_a_job_outside_a_repo_still_runs_and_says_so(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = self.run_job(cwd=tmp)
        self.assertEqual(job["state"], "done")
        self.assertIsNone(job["metrics"]["provenance"]["git"])

    def test_a_provenance_failure_never_blocks_the_job(self):
        original = provenance.collect
        provenance.collect = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom"))
        self.addCleanup(lambda: setattr(provenance, "collect", original))
        job = self.run_job()
        self.assertEqual(job["state"], "done")
        self.assertNotIn("provenance", job["metrics"])


class ReportTest(unittest.TestCase):
    def job(self, **prov):
        p = {"git": {"sha": "c" * 40, "branch": "main", "dirty": True, "dirty_files": ["a.py", "b.py"],
                     "diff_sha256": "d" * 64},
             "host": {"hostname": "spark", "gpu": "NVIDIA GB10", "driver": "580.1", "cuda": "13.0",
                      "kernel": "6.1", "ollama": {"u": "0.5.1"}},
             "model": {"name": "qwen:122b", "digest": "sha256:abcdef1234567890", "parameters": "122B",
                       "quantization": "Q4_K_M"},
             "inputs": [{"path": "/d/qa.json", "sha256": "e" * 64}],
             "images": [{"container": "a", "image": "plato/api:1"}, {"container": "b", "image": "plato/api:1"}]}
        p.update(prov)
        return {"id": 1, "label": "x", "state": "done", "exit_code": 0, "argv": ["true"], "metrics": {
            "provenance": p}, "queued_at": 0, "started_at": 1, "run_started_at": 1, "ended_at": 5, "paused_s": 0}

    def test_the_report_has_a_provenance_section(self):
        text = report.render(self.job())
        for expected in ("## Provenance", "code: main @ cccccccccc **DIRTY** (2 changed files, diff dddddddddd)",
                         "host: spark, NVIDIA GB10, driver 580.1, CUDA 13.0, kernel 6.1", "Ollama: 0.5.1",
                         "model: qwen:122b digest sha256:abcde (122B, Q4_K_M)", "input: /d/qa.json sha256 eeeeeeeeeeee",
                         "2 containers were running: plato/api:1"):
            self.assertIn(expected, text)

    def test_a_job_without_provenance_has_no_section(self):
        j = self.job()
        j["metrics"] = {}
        self.assertNotIn("## Provenance", report.render(j))

    def test_compare_warns_that_the_code_changed(self):
        a = self.job(git={"sha": "a" * 40, "dirty": False})
        b = self.job(git={"sha": "b" * 40, "dirty": False})
        self.assertTrue(any("different code" in c for c in report.compare(a, b)["cautions"]))


class HttpTest(HttpQueue):
    def test_dgxq_report_shows_provenance_end_to_end(self):
        repo = Repo(self)
        provenance._host_cache.clear()
        self.start()
        job_id = self.submit(["true"], cwd=str(repo.path), label="prov")
        self.done(job_id, timeout=30)
        code, out, _ = self.run_cli("report", str(job_id))
        self.assertEqual(code, 0)
        self.assertIn(f"main @ {repo.sha()[:10]}", out)


if __name__ == "__main__":
    unittest.main()
