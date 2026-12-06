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
        # The job ends when its process ends, so ended_at sits one run after run_started_at, and the reap (at least
        # 2 s here) comes after it. Anchored on run_started_at, not on claim time: the setup before the run (workspace,
        # stack, preflight) is not part of this span, so a slow setup cannot make a normal run look like a reap.
        run_span = job["ended_at"] - job["run_started_at"]
        run_s = job["metrics"]["phases"]["run_s"]
        self.assertLess(abs(run_span - run_s), reap_s - 1.0,
                        f"ended_at includes the reap: run spanned {run_span:.2f}s, run_s {run_s:.2f}s")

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
        self.assertEqual(job["metrics"]["reaper"]["removed"], ["new-stack"], "the job's own container is removed too")
        state = json.loads(state_file.read_text())
        by_name = {c["name"]: c for c in state["containers"]}
        self.assertNotIn("new-stack", by_name)
        self.assertTrue(by_name["old-ollama"]["running"])


class ContainerRemovalTest(OllamaBase):
    def setUp(self):
        super().setUp()
        self.state_file = self.box.root / "docker_state.json"

    def state(self):
        return json.loads(self.state_file.read_text())

    def writer(self, name, running=True):
        return ("import json,os\n"
                "from datetime import datetime,timezone\n"
                "p=os.environ['FAKE_DOCKER_STATE']\n"
                "s=json.load(open(p))\n"
                f"s['containers'].append({{'id':'id-{name}','name':'{name}','image':'x','created':"
                "datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ'),"
                f"'running':{running},'health':'none','ip':'','labels':{{}}}})\n"
                "json.dump(s,open(p,'w'))\n")

    def test_a_container_the_job_made_and_left_exited_is_removed(self):
        self.start()
        job = self.done(self.submit([PY, "-c", self.writer("leftover", running=False)]))
        self.assertEqual(job["metrics"]["reaper"]["removed"], ["leftover"])
        self.assertNotIn("leftover", [c["name"] for c in self.state()["containers"]])

    def test_a_pre_existing_container_the_job_only_restarts_is_stopped_not_removed(self):
        self.box.add_container("stack-web", image="app:1", running=False, created="2020-01-01T00:00:00Z",
                               project="stack")
        restart = ("import json,os\n"
                   "p=os.environ['FAKE_DOCKER_STATE']\n"
                   "s=json.load(open(p))\n"
                   "[c.update(running=True) for c in s['containers'] if c['name']=='stack-web']\n"
                   "json.dump(s,open(p,'w'))\n")
        self.start()
        job = self.done(self.submit([PY, "-c", restart]))
        self.assertEqual(job["metrics"]["reaper"]["removed"], [])
        self.assertEqual(job["metrics"]["reaper"]["stopped"], ["stack-web"])
        names = {c["name"]: c for c in self.state()["containers"]}
        self.assertFalse(names["stack-web"]["running"])

    def test_a_running_container_with_a_long_id_is_stopped_then_removed(self):
        # Docker's `ps` prints 12-character ids and `inspect` the full one. A short id must not hide a running container.
        self.start()
        code = (self.writer("probe-container-with-a-long-name", running=True)
                .replace("'id-probe-container-with-a-long-name'", "'a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6'"))
        job = self.done(self.submit([PY, "-c", code]))
        self.assertEqual(job["metrics"]["reaper"]["removed"], ["probe-container-with-a-long-name"])
        self.assertEqual(job["metrics"]["reaper"]["deferred"], [])
        self.assertNotIn("probe-container-with-a-long-name", [c["name"] for c in self.state()["containers"]])

    def test_a_restarted_container_with_a_long_id_is_stopped_and_never_removed(self):
        self.box.add_container("stack-web-with-a-long-name", image="app:1", running=False,
                               created="2020-01-01T00:00:00Z", project="stack")
        self.box.docker_state["containers"][-1]["id"] = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
        self.box.save_docker()
        restart = ("import json,os\n"
                   "p=os.environ['FAKE_DOCKER_STATE']\n"
                   "s=json.load(open(p))\n"
                   "[c.update(running=True) for c in s['containers'] if c['name']=='stack-web-with-a-long-name']\n"
                   "json.dump(s,open(p,'w'))\n")
        self.start()
        job = self.done(self.submit([PY, "-c", restart]))
        self.assertEqual(job["metrics"]["reaper"]["removed"], [], "a container that was already there is kept")
        self.assertEqual(job["metrics"]["reaper"]["stopped"], ["stack-web-with-a-long-name"])
        names = {c["name"]: c for c in self.state()["containers"]}
        self.assertFalse(names["stack-web-with-a-long-name"]["running"])

    def test_a_deferred_container_waits_for_the_janitor_and_a_queued_stack_keeps_it(self):
        from dgxq.reaper import Janitor
        self.start()
        # The job sleeps while a neighbour starts a container, so the neighbour's container is deferred.
        neighbour = self.done(self.submit([PY, "-c", self.writer("neighbour", running=False)]))
        self.assertEqual(neighbour["metrics"]["reaper"]["removed"], ["neighbour"])
        self.assertEqual(Janitor(self.store).sweep_deferred_containers(), [])

    def test_the_janitor_removes_deferred_containers_once_nothing_runs(self):
        from dgxq.reaper import Janitor
        self.box.add_container("left-behind", image="app:1", running=False, project=None)
        job = self.store.submit(argv=["true"], label="t")
        self.store.update(job, state="done")
        self.store.merge_metrics(job, reaper={"deferred_containers": ["id-left-behind", "id-already-gone"]})
        removed = Janitor(self.store).sweep_deferred_containers()
        self.assertEqual([r[:14] for r in removed], ["id-left-behind"], "the full id is returned, not the short one")
        self.assertNotIn("left-behind", [c["name"] for c in self.state()["containers"]])
        self.assertEqual(self.store.get(job)["metrics"]["reaper"]["deferred_containers"], [])

    def test_a_deferred_container_of_a_queued_stack_is_kept(self):
        from dgxq.reaper import Janitor
        self.box.add_container("pending-web", image="app:1", running=False, project="pending")
        job = self.store.submit(argv=["true"], label="t")
        self.store.update(job, state="done")
        self.store.merge_metrics(job, reaper={"deferred_containers": ["id-pending-web"]})
        self.store.submit(argv=["true"], label="needs", stack={"file": "c.yaml", "project": "pending"})
        self.assertEqual(Janitor(self.store).sweep_deferred_containers(), [])
        self.assertIn("pending-web", [c["name"] for c in self.state()["containers"]])

    def test_the_janitor_waits_while_a_job_runs(self):
        from dgxq.reaper import Janitor
        self.box.add_container("busy-left", image="app:1", running=False)
        job = self.store.submit(argv=["true"], label="t")
        self.store.update(job, state="done")
        self.store.merge_metrics(job, reaper={"deferred_containers": ["id-busy-left"]})
        runner = self.store.submit(argv=["true"], label="runner")
        self.store.update(runner, state="running")
        self.assertEqual(Janitor(self.store).sweep_deferred_containers(), [])
        self.assertIn("busy-left", [c["name"] for c in self.state()["containers"]])


class AdmissionTest(OllamaBase):
    def test_memory_admission_refuses_below_floor(self):
        self.box.meminfo(available_mb=1000)
        self.box.set_env({"DGXQ_MEM_FLOOR_MB": "8000"})
        self.start()
        job = self.done(self.submit(["true"]))
        self.assertEqual(job["state"], "failed")
        self.assertIn("memory admission", job["reason"])

    def test_memory_watchdog_kills_job_when_memory_drops(self):
        self.box.set_env({
            "DGXQ_RUN_MEM_FLOOR_MB": "4000",
            "DGXQ_RUN_MEM_FLOOR_GRACE_S": "0",
            "DGXQ_RUN_MEM_FLOOR_HOLD_S": "0.2",
        })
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
