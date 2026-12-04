"""Nothing a job started may outlive it, and a new job starts on a clean GPU.

Covers every way a job can end (done, failed, timeout, cancel), every kind of leftover (a process in the job's
group, a process that escaped it with setsid, a container the job restarted, a model loaded outside the queue),
and the verification afterwards (RAM that did not come back, a GPU process nobody can attribute).
"""

import json
import os
import signal
import subprocess
import sys
import time
import unittest
from pathlib import Path

from dgxq import reaper
from support.base import wait_for
from test_cleanup import OllamaBase

PY = sys.executable

# Spawns a long sleep. escape=True puts it in its own session (so it is outside the job's process group, like a
# daemonised vLLM server) and writes the fake /proc/<pid>/environ a real kernel would have: it inherited the run id.
SPAWN = (
    "import os, subprocess, pathlib\n"
    "escape = {escape}\n"
    "child = subprocess.Popen(['sleep', '300'], start_new_session=escape)\n"
    "pathlib.Path(os.environ['DGXQ_JOB_DIR'], 'child.pid').write_text(str(child.pid))\n"
    "if escape:\n"
    "    d = pathlib.Path(os.environ['DGXQ_PROC_ROOT'], str(child.pid)); d.mkdir(parents=True, exist_ok=True)\n"
    "    (d / 'environ').write_bytes(('DGXQ_RUN_ID=' + os.environ['DGXQ_RUN_ID'] + chr(0)).encode())\n"
)


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    # A zombie is as good as gone.
    try:
        out = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    except OSError:
        return True
    return bool(out) and not out.startswith("Z")


class ResidueBase(OllamaBase):
    def setUp(self):
        super().setUp()
        self.box.set_env({"DGXQ_RESIDUE_SETTLE_S": "0.3", "DGXQ_REAP_GRACE_S": "2"})

    def child_pid(self, job):
        return int((Path(job["job_dir"]) / "child.pid").read_text())

    @staticmethod
    def kill_and_wait(proc):
        proc.kill()
        proc.wait(timeout=10)

    def killer(self, pid):
        self.addCleanup(lambda: alive(pid) and os.kill(pid, signal.SIGKILL))


class StragglerTest(ResidueBase):
    """Processes a job leaves running are stopped on every end path."""

    def run_job(self, escape, tail, **kw):
        self.start()
        code = SPAWN.format(escape=escape) + tail
        job_id = self.submit([PY, "-c", code], kind="light", **kw)
        return job_id

    def assert_child_stopped(self, job_id):
        job = self.done(job_id, timeout=40)
        pid = self.child_pid(job)
        self.killer(pid)
        wait_for(lambda: not alive(pid), timeout=10)
        return job

    def test_process_in_the_job_group_is_stopped_after_a_normal_exit(self):
        job = self.assert_child_stopped(self.run_job(False, "pass\n"))
        self.assertEqual(job["state"], "done")
        self.assertTrue(job["metrics"]["reaper"]["group_stopped"])

    def test_escaped_process_is_stopped_after_a_normal_exit(self):
        job = self.assert_child_stopped(self.run_job(True, "pass\n"))
        self.assertEqual(job["state"], "done")
        self.assertEqual(len(job["metrics"]["reaper"]["processes_stopped"]), 1)

    def test_escaped_process_is_stopped_after_a_failure(self):
        job = self.assert_child_stopped(self.run_job(True, "import sys; sys.exit(3)\n"))
        self.assertEqual(job["state"], "failed")

    def test_escaped_process_is_stopped_after_a_timeout(self):
        job = self.assert_child_stopped(self.run_job(True, "import time; time.sleep(60)\n", timeout=1.5))
        self.assertEqual(job["state"], "failed")
        self.assertIn("timeout", job["reason"])

    def test_escaped_process_is_stopped_after_a_cancel(self):
        job_id = self.run_job(True, "import time; time.sleep(60)\n")
        wait_for(lambda: (self.store.get(job_id)["job_dir"] and
                          (Path(self.store.get(job_id)["job_dir"]) / "child.pid").exists()))
        self.store.request_cancel(job_id)
        job = self.assert_child_stopped(job_id)
        self.assertEqual(job["state"], "cancelled")

    def test_another_jobs_processes_are_left_alone(self):
        self.start()
        neighbour = self.submit([PY, "-c", SPAWN.format(escape=True) + "import time; time.sleep(30)\n"],
                                kind="light", label="neighbour")
        wait_for(lambda: self.store.get(neighbour)["job_dir"]
                 and (Path(self.store.get(neighbour)["job_dir"]) / "child.pid").exists())
        pid = self.child_pid(self.store.get(neighbour))
        self.killer(pid)
        mine = self.done(self.submit(["true"], kind="light", label="mine"))
        self.assertEqual(mine["metrics"]["reaper"]["processes_stopped"], [])
        self.assertTrue(alive(pid), "a neighbour's escaped process must survive someone else's reap")
        self.store.request_cancel(neighbour)
        self.done(neighbour, timeout=30)

    def test_a_lost_job_after_a_daemon_restart_still_has_its_processes_stopped(self):
        job_id = self.store.submit(argv=["true"], label="lost", kind="light")
        self.store.claim(job_id)
        self.store.set_pid(job_id, 2_000_000_001, "x")  # the runner is long gone
        self.store.set_metrics(job_id, {"run_id": "rid-lost"})
        orphan = subprocess.Popen(["sleep", "300"], start_new_session=True)
        self.addCleanup(self.kill_and_wait, orphan)
        d = self.box.proc / str(orphan.pid)
        d.mkdir(parents=True)
        (d / "environ").write_bytes(b"A=1\0DGXQ_RUN_ID=rid-lost\0")
        self.worker.reconcile()
        self.assertEqual(self.store.get(job_id)["state"], "lost")
        orphan.wait(timeout=10)
        self.assertIsNotNone(orphan.returncode)

    def test_a_similar_run_id_does_not_match(self):
        orphan = subprocess.Popen(["sleep", "300"], start_new_session=True)
        self.addCleanup(self.kill_and_wait, orphan)
        d = self.box.proc / str(orphan.pid)
        d.mkdir(parents=True)
        (d / "environ").write_bytes(b"DGXQ_RUN_ID=rid-12\0")
        self.assertEqual(reaper.job_processes("rid-1"), [])
        self.assertEqual(reaper.job_processes("rid-12"), [orphan.pid])


class ContainerRestartTest(ResidueBase):
    def test_a_container_the_job_restarted_is_stopped_even_though_it_is_old(self):
        self.box.add_container("stack-db", image="postgres:16", running=False, created="2020-01-01T00:00:00Z")
        self.box.add_container("old-ollama", running=True, created="2020-01-01T00:00:00Z")
        code = (
            "import json,os\n"
            "p=os.environ['FAKE_DOCKER_STATE']\n"
            "s=json.load(open(p))\n"
            "for c in s['containers']:\n"
            "    if c['name']=='stack-db': c['running']=True\n"
            "json.dump(s,open(p,'w'))\n")
        self.start()
        job = self.done(self.submit([PY, "-c", code], kind="light"))
        self.assertEqual(job["metrics"]["reaper"]["stopped"], ["stack-db"])
        by_name = {c["name"]: c for c in json.loads((self.box.root / "docker_state.json").read_text())["containers"]}
        self.assertFalse(by_name["stack-db"]["running"])
        self.assertTrue(by_name["old-ollama"]["running"], "the Ollama host is never the job's to stop")

    def test_an_ollama_container_restarted_during_a_job_is_not_stopped(self):
        self.box.add_container("ollama-host", image="ollama/ollama:latest", running=False,
                               created="2020-01-01T00:00:00Z")
        code = (
            "import json,os\n"
            "p=os.environ['FAKE_DOCKER_STATE']\n"
            "s=json.load(open(p))\n"
            "for c in s['containers']:\n"
            "    c['running']=True\n"
            "json.dump(s,open(p,'w'))\n")
        self.start()
        job = self.done(self.submit([PY, "-c", code], kind="light"))
        self.assertEqual(job["metrics"]["reaper"]["stopped"], [])


class CleanSlateTest(ResidueBase):
    """A GPU job starts with no models resident that it did not ask for."""

    PS = (
        "import json,os,pathlib,urllib.request\n"
        "r=urllib.request.urlopen(os.environ['OLLAMA_TEST_URL']+'/api/ps',timeout=10)\n"
        "names=[m['name'] for m in json.load(r)['models']]\n"
        "pathlib.Path(os.environ['DGXQ_JOB_DIR'],'ps.json').write_text(json.dumps(names))\n")

    def setUp(self):
        super().setUp()
        self.fake.available["other:3b"] = 2**30

    def resident_during(self, **kw):
        self.start()
        job = self.done(self.submit([PY, "-c", self.PS], **kw))
        self.assertEqual(job["state"], "done", job)
        return job, json.loads((Path(job["job_dir"]) / "ps.json").read_text())

    def test_a_model_loaded_outside_the_queue_is_unloaded_before_a_gpu_job(self):
        self.fake.resident["other:3b"] = 2**30
        job, seen = self.resident_during(kind="gpu")
        self.assertEqual(seen, [])
        self.assertEqual(job["metrics"]["clean_slate"]["unloaded"], [{"url": self.fake.url, "model": "other:3b"}])

    def test_a_bench_also_starts_clean_through_its_own_preflight(self):
        self.fake.resident["other:3b"] = 2**30
        job, seen = self.resident_during(kind="bench")
        self.assertNotIn("other:3b", seen)
        self.assertEqual(job["metrics"]["bench"]["unloaded_for_bench"], [{"url": self.fake.url, "model": "other:3b"}])

    def test_a_light_job_does_not_clean_the_slate(self):
        self.fake.resident["other:3b"] = 2**30
        job, seen = self.resident_during(kind="light")
        self.assertEqual(seen, ["other:3b"])

    def test_the_jobs_own_declared_model_is_kept(self):
        self.fake.resident["small:1b"] = 2**30
        self.fake.resident["other:3b"] = 2**30
        job, seen = self.resident_during(kind="gpu", model="small:1b")
        self.assertEqual(seen, ["small:1b"])

    def test_a_pinned_model_is_kept(self):
        self.fake.resident["other:3b"] = 2**30
        reaper.pin(self.store, self.fake.url, "other:3b")
        job, seen = self.resident_during(kind="gpu")
        self.assertEqual(seen, ["other:3b"])

    def test_a_keep_warm_model_is_kept(self):
        self.fake.resident["other:3b"] = 2**30
        reaper.set_keep_warm(self.store, self.fake.url, "other:3b", time.time() + 600)
        job, seen = self.resident_during(kind="gpu")
        self.assertEqual(seen, ["other:3b"])

    def test_a_model_a_running_job_declared_is_kept(self):
        self.fake.resident["other:3b"] = 2**30
        self.start()
        owner = self.submit(["sleep", "30"], kind="light", model="other:3b", label="owner")
        wait_for(lambda: self.store.get(owner)["state"] == "running")
        job = self.done(self.submit([PY, "-c", self.PS], kind="gpu"))
        self.assertEqual(json.loads((Path(job["job_dir"]) / "ps.json").read_text()), ["other:3b"])
        self.store.request_cancel(owner)
        self.done(owner, timeout=30)

    def test_it_can_be_switched_off(self):
        self.box.set_env({"DGXQ_CLEAN_SLATE": "0"})
        self.fake.resident["other:3b"] = 2**30
        job, seen = self.resident_during(kind="gpu")
        self.assertEqual(seen, ["other:3b"])

    def test_a_model_that_will_not_unload_is_reported(self):
        self.fake.resident["other:3b"] = 2**30
        self.fake.refuse_unload = True
        self.start()
        job = self.done(self.submit(["true"], kind="gpu"))
        self.assertEqual(job["metrics"]["clean_slate"]["unload_failed"], [{"url": self.fake.url, "model": "other:3b"}])
        self.assertIn("unload_failed", [e["kind"] for e in self.store.events()])


class ResidueCheckTest(ResidueBase):
    LEAK = (
        "import os, pathlib\n"
        "p = pathlib.Path(os.environ['DGXQ_PROC_ROOT'], 'meminfo')\n"
        "t = 124 * 1024 * 1024\n"
        "avail = {avail_kb}\n"
        "p.write_text(f'MemTotal: {{t}} kB\\nMemFree: {{avail}} kB\\nMemAvailable: {{avail}} kB\\n"
        "SwapTotal: 0 kB\\nSwapFree: 0 kB\\n')\n")

    def test_ram_that_did_not_come_back_raises_an_alert(self):
        self.start()
        code = self.LEAK.format(avail_kb=40 * 1024 * 1024)  # 64 GB at start, 40 GB at the end
        job = self.done(self.submit([PY, "-c", code], kind="gpu"))
        ram = job["metrics"]["reaper"]["residue"]["ram"]
        self.assertEqual(job["metrics"]["cleanup"], job["metrics"]["reaper"]["residue"])
        self.assertEqual(ram["start_mb"], 64 * 1024)
        self.assertEqual(ram["delta_mb"], 24 * 1024)
        self.assertIn("residue_left", [e["kind"] for e in self.store.events()])

    def test_normal_memory_noise_is_not_an_alert(self):
        self.start()
        code = self.LEAK.format(avail_kb=63 * 1024 * 1024)
        job = self.done(self.submit([PY, "-c", code], kind="gpu"))
        self.assertEqual(job["metrics"]["reaper"]["residue"]["ram"]["delta_mb"], 1024)
        self.assertNotIn("residue_left", [e["kind"] for e in self.store.events()])

    def test_a_gpu_process_nobody_can_attribute_is_reported_not_killed(self):
        self.start()
        stray = subprocess.Popen(["sleep", "300"], start_new_session=True)
        self.addCleanup(self.kill_and_wait, stray)
        code = (
            "import json, os\n"
            "p = os.environ['FAKE_SMI_STATE']\n"
            "s = json.load(open(p))\n"
            f"s['apps'].append([{stray.pid}, 'python', 9000, 'live'])\n"
            "json.dump(s, open(p, 'w'))\n")
        job = self.done(self.submit([PY, "-c", code], kind="gpu"))
        residue = job["metrics"]["reaper"]["residue"]
        self.assertEqual([p["pid"] for p in residue["gpu_processes"]], [stray.pid])
        self.assertIn("residue_left", [e["kind"] for e in self.store.events()])
        self.assertTrue(alive(stray.pid), "an unattributed process may be a person's; report it, never kill it")

    def test_a_clean_job_has_no_residue_event(self):
        self.start()
        job = self.done(self.submit(["true"], kind="gpu"))
        self.assertEqual(job["metrics"]["reaper"]["residue"].get("gpu_processes"), None)
        self.assertNotIn("residue_left", [e["kind"] for e in self.store.events()])


if __name__ == "__main__":
    unittest.main()


class KeepWarmTest(ResidueBase):
    """--keep-warm SECONDS leaves the job's model resident for the next job on it, and only for that long."""

    LOAD = (
        "import json,os,urllib.request\n"
        "req=urllib.request.Request(os.environ['OLLAMA_TEST_URL']+'/api/generate',"
        " data=json.dumps({'model':'small:1b','keep_alive':-1,'prompt':''}).encode(),"
        " headers={'Content-Type':'application/json'}, method='POST')\n"
        "urllib.request.urlopen(req, timeout=10).read()\n")

    def run_loading_job(self, **extra):
        return self.done(self.submit([PY, "-c", self.LOAD], kind="gpu", model="small:1b", **extra))

    def test_the_model_stays_after_the_job_and_a_following_gpu_job_keeps_it(self):
        self.start()
        first = self.run_loading_job(keep_warm=300.0)
        self.assertEqual(first["state"], "done")
        self.assertIn("small:1b", self.fake.resident, "the window keeps the model resident after the job")
        self.done(self.submit(["true"], kind="gpu", label="next"))
        self.assertIn("small:1b", self.fake.resident, "a keep-warm window survives the next job's clean slate")

    def test_the_window_ends_and_the_model_is_then_unloaded(self):
        self.start()
        self.run_loading_job(keep_warm=300.0)
        self.assertIn("small:1b", self.fake.resident)
        reaper.set_keep_warm(self.store, self.fake.url, "small:1b", time.time() - 1)  # the window has passed
        self.done(self.submit(["true"], kind="gpu", label="after"))
        self.assertEqual(self.fake.resident, {}, "once the window has passed the next clean slate unloads it")

    def test_without_it_the_model_is_unloaded_at_once(self):
        self.start()
        job = self.run_loading_job()
        self.assertEqual(job["state"], "done")
        self.assertEqual(self.fake.resident, {})

    def test_the_flag_reaches_the_job_and_is_validated(self):
        from dgxq.server import validate_submission
        self.assertEqual(validate_submission({"argv": ["x"], "keep_warm": 90})["keep_warm"], 90.0)
        self.assertEqual(validate_submission({"argv": ["x"]})["keep_warm"], 0.0)
        for bad in (-1, 90000, "soon", True):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                validate_submission({"argv": ["x"], "keep_warm": bad})
