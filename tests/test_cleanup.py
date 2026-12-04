"""Cleanup and safety: reaper, janitor, admission, watchdogs, containers, and the schema upgrade path."""

import json
import sqlite3
import sys
import threading
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path

from dgxq import reaper
from dgxq.ollama import endpoints
from dgxq.reaper import Janitor
from dgxq.store import Store
from support.base import QueueBase, wait_for
from support.fake_ollama import FakeOllama

PY = sys.executable

LOAD_MODEL = (
    "import json,os,urllib.request\n"
    "req=urllib.request.Request(os.environ['OLLAMA_TEST_URL']+'/api/generate',"
    " data=json.dumps({'model':'small:1b','keep_alive':-1,'prompt':''}).encode(),"
    " headers={'Content-Type':'application/json'}, method='POST')\n"
    "urllib.request.urlopen(req, timeout=10).read()\n"
)


def load_then(tail_code):
    return [PY, "-c", LOAD_MODEL + tail_code]


class OllamaBase(QueueBase):
    def setUp(self):
        super().setUp()
        self.fake = FakeOllama().start()
        self.addCleanup(self.fake.stop)
        self.box.set_env({"DGXQ_OLLAMA_URLS": self.fake.url, "OLLAMA_TEST_URL": self.fake.url})


class ReaperTest(OllamaBase):
    def test_reaper_unloads_the_model_the_job_loaded(self):
        self.start()
        job = self.done(self.submit(load_then("pass"), model="small:1b", label="loader"))
        self.assertEqual(job["state"], "done")
        self.assertEqual(self.fake.resident, {})
        self.assertEqual(job["metrics"]["reaper"]["unloaded"][0]["model"], "small:1b")

    def test_killed_job_leaves_no_resident_model(self):
        self.start()
        job_id = self.submit(load_then("import time; time.sleep(60)"), model="small:1b", label="killed")
        wait_for(lambda: "small:1b" in self.fake.resident)
        self.assertEqual(self.store.request_cancel(job_id), "cancelling")
        job = self.done(job_id)
        self.assertEqual(job["state"], "cancelled")
        self.assertEqual(self.fake.resident, {})

    def test_model_resident_before_job_is_left_alone(self):
        # The reaper never unloads what was resident before the job. (A GPU job additionally starts on a clean
        # slate; see test_residue.CleanSlateTest. A light job has no GPU claim, so it leaves everything alone.)
        self.fake.resident["small:1b"] = 2**30
        self.start()
        job = self.done(self.submit(["sleep", "0.2"], kind="light"))
        self.assertEqual(job["metrics"]["reaper"]["unloaded"], [])
        self.assertIn("small:1b", self.fake.resident)

    def test_refused_unload_raises_alert_and_ended_at_excludes_reap_time(self):
        self.fake.refuse_unload = True
        self.start()
        job = self.done(self.submit(load_then("pass"), model="small:1b", label="stubborn"))
        self.assertEqual(job["state"], "done")
        self.assertEqual(job["metrics"]["reaper"]["unload_failed"][0]["model"], "small:1b")
        kinds = [e["kind"] for e in self.store.events()]
        self.assertIn("unload_failed", kinds)
        reap_s = job["metrics"]["phases"]["reaper_s"]
        self.assertGreaterEqual(reap_s, 2.0)
        # The job ends when its process ends: the reap (at least 2 s here) is not in ended_at. Compared with the
        # job's own phases rather than with the reap time, so a slow machine cannot make a long run look like a reap.
        phases = job["metrics"]["phases"]
        spent = (job["ended_at"] - job["started_at"]) - (phases.get("preflight_s", 0) + phases["run_s"])
        self.assertLess(spent, reap_s - 1.0, f"ended_at includes the reap: {spent:.2f}s unexplained")

    def test_unreachable_endpoint_is_reported_not_silent(self):
        self.box.set_env({"DGXQ_OLLAMA_URLS": "http://127.0.0.1:1"})
        self.start()
        job = self.done(self.submit(["true"]))
        self.assertEqual(job["state"], "done")
        self.assertEqual(job["metrics"]["reaper"]["unreachable"], ["http://127.0.0.1:1"])
        self.assertIn("endpoint_unreachable", [e["kind"] for e in self.store.events()])

    def test_container_started_during_job_is_stopped_and_old_one_is_kept(self):
        self.box.add_container("old-ollama", running=True, created="2020-01-01T00:00:00Z")
        state_file = self.box.root / "docker_state.json"
        code = (
            "import json,os,time\n"
            "from datetime import datetime,timezone\n"
            "p=os.environ['FAKE_DOCKER_STATE']\n"
            "s=json.load(open(p))\n"
            "s['containers'].append({'id':'id-new','name':'new-stack','image':'plato-privacy-embed',"
            "'created':datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ'),'running':True,"
            "'health':'none','ip':'','labels':{}})\n"
            "json.dump(s,open(p,'w'))\n"
            "time.sleep(1)\n"
        )
        self.start()
        job = self.done(self.submit([PY, "-c", code]))
        self.assertEqual(job["state"], "done")
        self.assertEqual(job["metrics"]["reaper"]["stopped"], ["new-stack"])
        state = json.loads(state_file.read_text())
        by_name = {c["name"]: c for c in state["containers"]}
        self.assertFalse(by_name["new-stack"]["running"])
        self.assertTrue(by_name["old-ollama"]["running"])


class AdmissionTest(OllamaBase):
    def test_memory_admission_refuses_below_floor(self):
        self.box.meminfo(available_mb=1000)
        self.box.set_env({"DGXQ_MEM_FLOOR_MB": "8000"})
        self.start()
        job = self.done(self.submit(["true"]))
        self.assertEqual(job["state"], "failed")
        self.assertIn("memory admission", job["reason"])

    def test_memory_watchdog_kills_job_when_memory_drops(self):
        self.box.set_env({"DGXQ_RUN_MEM_FLOOR_MB": "4000"})
        self.start()
        job_id = self.submit(["sleep", "30"])
        wait_for(lambda: self.store.get(job_id)["state"] == "running")
        time.sleep(0.6)
        self.box.meminfo(available_mb=1000)
        job = self.done(job_id)
        self.assertEqual(job["state"], "failed")
        self.assertIn("memory watchdog", job["reason"])
        self.assertLess(job["run_s"], 10)
        self.assertIn("memory_watchdog", job["metrics"])

    def test_log_size_cap_kills_chatty_job(self):
        self.box.set_env({"DGXQ_LOG_MAX_MB": "0.01"})
        code = ("import time,sys\nwhile True:\n    sys.stdout.write('x'*1000); sys.stdout.flush(); time.sleep(0.01)")
        self.start()
        job = self.done(self.submit([PY, "-c", code]))
        self.assertEqual(job["state"], "failed")
        self.assertIn("log size cap", job["reason"])

    def test_stall_watchdog_kills_silent_job(self):
        self.start()
        job = self.done(self.submit(["sleep", "30"], stall_timeout=1.0))
        self.assertEqual(job["state"], "failed")
        self.assertIn("stalled", job["reason"])

    def test_gpu_health_failure_refuses_gpu_job(self):
        self.box.smi_state["health"] = "fail"
        self.box.save_smi()
        self.start()
        job = self.done(self.submit(["true"]))
        self.assertEqual(job["state"], "failed")
        self.assertIn("gpu health preflight failed", job["reason"])

    def test_check_only_refuses_missing_command_before_running(self):
        self.start()
        job = self.done(self.submit(["/no/such/command"], check_only=True))
        self.assertEqual(job["state"], "failed")
        self.assertIn("preflight check", job["reason"])
        self.assertIsNone(job["pid"])

    def test_quick_failure_is_tagged_setup_failure(self):
        self.start()
        job = self.done(self.submit(["sh", "-c", "echo boom; exit 3"]))
        self.assertEqual(job["exit_code"], 3)
        self.assertEqual(job["tag"], "setup_failure")
        self.assertIn("boom", job["reason_tail"])


class JanitorTest(OllamaBase):
    def clocked(self):
        now = [1000.0]
        store = Store(Path(self.box.home) / "clocked.db", clock=lambda: now[0])
        self.addCleanup(store.close)
        return store, now

    def test_idle_model_unloaded_only_after_grace(self):
        self.box.set_env({"DGXQ_JANITOR_GRACE_S": "60"})
        self.fake.resident["small:1b"] = 2**30
        store, now = self.clocked()
        janitor = Janitor(store)
        janitor.sweep()
        now[0] += 30
        janitor.sweep()
        self.assertIn("small:1b", self.fake.resident)
        now[0] += 31
        report = janitor.sweep()
        self.assertEqual(report["unloaded"][0]["model"], "small:1b")
        self.assertEqual(self.fake.resident, {})

    def test_pinned_model_is_kept_until_unpinned(self):
        self.fake.resident["small:1b"] = 2**30
        store, now = self.clocked()
        reaper.pin(store, self.fake.url, "small:1b")
        janitor = Janitor(store)
        janitor.sweep()
        self.assertIn("small:1b", self.fake.resident)
        reaper.unpin(store, self.fake.url, "small:1b")
        janitor.sweep()
        self.assertEqual(self.fake.resident, {})

    def test_keep_warm_window_is_respected(self):
        self.fake.resident["small:1b"] = 2**30
        store, now = self.clocked()
        reaper.set_keep_warm(store, self.fake.url, "small:1b", now[0] + 100)
        janitor = Janitor(store)
        janitor.sweep()
        self.assertIn("small:1b", self.fake.resident)
        now[0] += 101
        janitor.sweep()
        self.assertEqual(self.fake.resident, {})

    def test_model_owned_by_running_job_is_kept(self):
        self.fake.resident["small:1b"] = 2**30
        store, now = self.clocked()
        job_id = store.submit(argv=["sleep", "1"], model="small:1b")
        store.claim(job_id)
        janitor = Janitor(store)
        janitor.sweep()
        self.assertIn("small:1b", self.fake.resident)

    def test_janitor_pauses_while_bench_runs(self):
        self.fake.resident["small:1b"] = 2**30
        store, now = self.clocked()
        job_id = store.submit(argv=["sleep", "1"], kind="bench")
        store.claim(job_id)
        report = Janitor(store).sweep()
        self.assertEqual(report["skipped"], ["bench running"])
        self.assertIn("small:1b", self.fake.resident)

    def test_unreachable_endpoint_is_reported(self):
        self.box.set_env({"DGXQ_OLLAMA_URLS": "http://127.0.0.1:1"})
        store, now = self.clocked()
        report = Janitor(store).sweep()
        self.assertEqual(report["unreachable"], ["http://127.0.0.1:1"])

    def test_endpoints_come_from_env_and_job_url(self):
        self.box.set_env({"DGXQ_OLLAMA_URLS": "http://a:11434/, http://b:11434"})
        self.assertEqual(endpoints("http://c:11434"),
                         ["http://a:11434", "http://b:11434", "http://c:11434"])
        self.box.set_env({"DGXQ_OLLAMA_URLS": ""})
        self.assertEqual(endpoints(), [])


class SchemaUpgradeTest(QueueBase):
    def test_version_one_database_is_upgraded_in_place(self):
        path = Path(self.box.home) / "v1.db"
        db = sqlite3.connect(str(path))
        db.executescript(
            "CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, project TEXT, owner TEXT, label TEXT,"
            " priority INTEGER NOT NULL DEFAULT 0, argv TEXT NOT NULL, cwd TEXT, env TEXT, timeout REAL,"
            " timed INTEGER NOT NULL DEFAULT 0, model TEXT, ollama_url TEXT, state TEXT NOT NULL, reason TEXT,"
            " exit_code INTEGER, pid INTEGER, pid_start TEXT, cancel_requested INTEGER NOT NULL DEFAULT 0,"
            " queued_at REAL NOT NULL, started_at REAL, ended_at REAL, metrics TEXT);"
            "INSERT INTO jobs (argv, state, queued_at, label) VALUES ('[\"true\"]', 'done', 1.0, 'old');")
        db.commit()
        db.close()
        store = Store(path)
        self.addCleanup(store.close)
        old = store.get(1)
        self.assertEqual(old["label"], "old")
        self.assertEqual(old["kind"], "gpu")
        self.assertEqual(old["attempts"], 0)
        self.assertTrue(store.integrity_ok())
        new_id = store.submit(argv=["true"], kind="bench")
        self.assertEqual(store.get(new_id)["kind"], "bench")


if __name__ == "__main__":
    unittest.main()
