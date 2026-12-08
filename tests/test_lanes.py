"""Job lanes: gpu is exclusive, light runs two at a time alongside gpu, bench runs alone for GPU work.

Stack-disjoint light may overlap a running bench; same-project light and every GPU stay blocked.

Also: the invariant checker used by every scheduling test, a seeded random job stream, and the reaper and
janitor rules that keep one lane's cleanup from touching another lane's work.
"""

import json
import random
import sys
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path

from dgxq import reaper
from dgxq.reaper import Janitor
from dgxq.server import validate_submission
from dgxq.store import Store
from support.base import QueueBase, wait_for
from support.fake_ollama import FakeOllama

PY = sys.executable
SEED = 20261203  # the random job stream below is reproducible; a failing seed is kept as a regression


def overlaps(a, b):
    return a["started_at"] < b["ended_at"] and b["started_at"] < a["ended_at"]


def check_invariants(testcase, jobs, light_cap=2):
    """Every finished job must obey the lane rules, judged from the recorded start and end times."""
    for job in jobs:
        testcase.assertIn(job["state"], ("done", "failed", "cancelled", "lost"), job["id"])
        testcase.assertIsNotNone(job["started_at"], job["id"])
        testcase.assertIsNotNone(job["ended_at"], job["id"])
    for i, a in enumerate(jobs):
        for b in jobs[i + 1:]:
            if not overlaps(a, b):
                continue
            kinds = {a["kind"], b["kind"]}
            # Bench may overlap stack-disjoint light; never GPU or another bench.
            if "bench" in kinds:
                testcase.assertEqual(kinds, {"bench", "light"},
                                     f"bench overlapped non-light job {a['id']} or {b['id']}")
            testcase.assertFalse(a["kind"] == "gpu" and b["kind"] == "gpu",
                                 f"gpu jobs {a['id']} and {b['id']} overlapped")
            testcase.assertFalse(a["kind"] == "bench" and b["kind"] == "bench",
                                 f"bench jobs {a['id']} and {b['id']} overlapped")
    # At any instant, at most light_cap light jobs run.
    edges = sorted({j["started_at"] for j in jobs})
    for t in edges:
        live = [j for j in jobs if j["started_at"] <= t < j["ended_at"] and j["kind"] == "light"]
        testcase.assertLessEqual(len(live), light_cap, f"{len(live)} light jobs at {t}")


class LanesTest(QueueBase):
    def test_light_jobs_run_two_at_a_time(self):
        self.start()
        ids = [self.submit(["sleep", "1"], kind="light", label=f"l{i}") for i in range(3)]
        jobs = [self.done(i) for i in ids]
        self.assertTrue(all(j["state"] == "done" for j in jobs))
        check_invariants(self, jobs)
        first_two = sorted(jobs, key=lambda j: j["started_at"])[:2]
        self.assertTrue(overlaps(*first_two), "two light jobs should overlap")
        third = sorted(jobs, key=lambda j: j["started_at"])[2]
        self.assertGreaterEqual(third["started_at"], min(j["ended_at"] for j in first_two))

    def test_light_job_overlaps_gpu_job(self):
        self.start()
        gpu = self.submit(["sleep", "1.2"], label="gpu")
        wait_for(lambda: self.store.get(gpu)["state"] == "running")
        light = self.submit(["sleep", "0.3"], kind="light", label="light")
        gpu_job, light_job = self.done(gpu), self.done(light)
        self.assertLess(light_job["started_at"], gpu_job["ended_at"])
        self.assertTrue(overlaps(gpu_job, light_job))
        check_invariants(self, [gpu_job, light_job])

    def test_gpu_jobs_never_overlap_each_other(self):
        self.start()
        a = self.submit(["sleep", "0.5"], label="gpu-a")
        b = self.submit(["sleep", "0.5"], label="gpu-b")
        jobs = [self.done(a), self.done(b)]
        self.assertFalse(overlaps(*jobs))
        check_invariants(self, jobs)

    def test_bench_waits_for_box_to_empty_and_blocks_what_follows(self):
        self.start()
        running = self.submit(["sleep", "1.0"], kind="light", label="busy")
        wait_for(lambda: self.store.get(running)["state"] == "running")
        bench = self.submit(["sleep", "0.4"], kind="bench", label="bench")
        after_light = self.submit(["sleep", "0.2"], kind="light", label="after-light")
        after_gpu = self.submit(["sleep", "0.2"], kind="gpu", label="after-gpu")
        jobs = {name: self.done(i) for name, i in
                [("busy", running), ("bench", bench), ("after-light", after_light), ("after-gpu", after_gpu)]}
        self.assertTrue(all(j["state"] == "done" for j in jobs.values()))
        self.assertGreaterEqual(jobs["bench"]["started_at"], jobs["busy"]["ended_at"])
        # Stack-disjoint light may run during a bench; GPU still waits for the bench to end.
        self.assertTrue(overlaps(jobs["bench"], jobs["after-light"])
                        or jobs["after-light"]["started_at"] >= jobs["bench"]["ended_at"])
        self.assertGreaterEqual(jobs["after-gpu"]["started_at"], jobs["bench"]["ended_at"])
        # Bench must not overlap GPU; light-during-bench is allowed when stacks are disjoint.
        self.assertFalse(overlaps(jobs["bench"], jobs["after-gpu"]))

    def test_bench_is_strict_timed_and_labelled(self):
        self.box.smi_state.update({"power_w": 25.0, "util": 90})
        self.box.save_smi()
        self.start()
        bench = self.done(self.submit(["sleep", "1.2"], kind="bench", label="power"))
        shared = self.done(self.submit(["true"], label="plain"))
        self.assertEqual(bench["isolation"], "strict")
        self.assertTrue(bench["timed"])
        self.assertIn("power", bench["metrics"])
        self.assertEqual(shared["isolation"], "shared")
        self.assertFalse(shared["timed"])

    def test_queued_light_behind_queued_bench_may_overlap_when_disjoint(self):
        self.start()
        holder = self.submit(["sleep", "0.8"], kind="gpu", label="holder")
        wait_for(lambda: self.store.get(holder)["state"] == "running")
        bench = self.submit(["sleep", "0.3"], kind="bench", label="bench")
        behind = self.submit(["true"], kind="light", label="behind")
        bench_job, behind_job = self.done(bench), self.done(behind)
        # No shared stack → light may start while the bench is still running.
        self.assertTrue(overlaps(bench_job, behind_job)
                        or behind_job["started_at"] >= bench_job["ended_at"])
        self.assertGreaterEqual(bench_job["started_at"], self.done(holder)["ended_at"])

    def test_random_mixed_stream_keeps_every_invariant(self):
        """Seeded random stream of kinds and durations. The seed is fixed so any failure reproduces."""
        rng = random.Random(SEED)
        self.start()
        ids = []
        for n in range(14):
            kind = rng.choices(["gpu", "light", "bench"], weights=[4, 5, 1])[0]
            ids.append(self.submit(["sleep", f"{rng.choice([0.05, 0.15, 0.3])}"], kind=kind,
                                   label=f"{kind}-{n}", priority=rng.choice([0, 0, 1])))
            if rng.random() < 0.4:
                time.sleep(rng.choice([0.02, 0.1]))
        jobs = [self.done(i, timeout=60) for i in ids]
        self.assertTrue(all(j["state"] == "done" for j in jobs), [j["reason"] for j in jobs])
        check_invariants(self, jobs)

    def test_status_reports_lane_occupancy(self):
        self.start()
        light = self.submit(["sleep", "1.5"], kind="light", label="l")
        gpu = self.submit(["sleep", "1.5"], kind="gpu", label="g")
        wait_for(lambda: len(self.store.lanes()["light"]) == 1 and self.store.lanes()["gpu"])
        lanes = self.store.lanes()
        self.assertEqual(lanes["gpu"]["id"], gpu)
        self.assertEqual([j["id"] for j in lanes["light"]], [light])
        self.assertIsNone(lanes["bench"])
        self.done(light)
        self.done(gpu)


class ValidationTest(QueueBase):
    def test_kind_must_be_known(self):
        with self.assertRaises(ValueError):
            validate_submission({"argv": ["true"], "kind": "turbo"})

    def test_default_kind_is_gpu_and_bench_implies_timed(self):
        self.assertEqual(validate_submission({"argv": ["true"]})["kind"], "gpu")
        clean = validate_submission({"argv": ["true"], "kind": "bench"})
        self.assertEqual(clean["kind"], "bench")
        self.assertTrue(clean["timed"])


class CleanupAcrossLanesTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.fake = FakeOllama().start()
        self.addCleanup(self.fake.stop)
        self.box.set_env({"DGXQ_OLLAMA_URLS": self.fake.url, "OLLAMA_TEST_URL": self.fake.url})

    def load_code(self, tail):
        return (
            "import json,os,urllib.request\n"
            "req=urllib.request.Request(os.environ['OLLAMA_TEST_URL']+'/api/generate',"
            " data=json.dumps({'model':'small:1b','keep_alive':-1,'prompt':''}).encode(),"
            " headers={'Content-Type':'application/json'}, method='POST')\n"
            "urllib.request.urlopen(req, timeout=10).read()\n" + tail)

    def test_undeclared_model_loaded_beside_another_job_is_deferred_then_cleaned(self):
        self.start()
        long_job = self.submit(["sleep", "2.5"], kind="light", label="long")
        wait_for(lambda: self.store.get(long_job)["state"] == "running")
        short = self.done(self.submit([PY, "-c", self.load_code("pass")], kind="light", label="short"))
        self.assertEqual(short["state"], "done")
        self.assertEqual(short["metrics"]["reaper"]["unloaded"], [])
        self.assertEqual(short["metrics"]["reaper"]["deferred"], [{"url": self.fake.url, "model": "small:1b"}])
        self.assertIn("small:1b", self.fake.resident)  # the long job's neighbour may own it
        long_done = self.done(long_job)
        self.assertEqual(long_done["state"], "done")
        self.assertEqual(self.fake.resident, {})  # nothing running now: the last reap clears it

    def test_janitor_does_not_sweep_while_any_job_runs(self):
        self.fake.resident["small:1b"] = 2**30
        self.box.set_env({"DGXQ_JANITOR_GRACE_S": "0"})
        store = Store(Path(self.box.home) / "janitor.db", clock=time.time)
        self.addCleanup(store.close)
        job_id = store.submit(argv=["sleep", "1"], kind="light")
        store.claim(job_id)
        report = Janitor(store).sweep()
        self.assertEqual(report["skipped"], ["jobs running"])
        self.assertIn("small:1b", self.fake.resident)
        store.finish(job_id, "done", 0)
        Janitor(store).sweep()
        self.assertEqual(self.fake.resident, {})

    def test_container_started_by_a_neighbour_is_not_stopped_by_this_job(self):
        self.box.add_container("old-ollama", running=True, created="2020-01-01T00:00:00Z")
        writer = (
            "import json,os,time\n"
            "from datetime import datetime,timezone\n"
            "p=os.environ['FAKE_DOCKER_STATE']\n"
            "s=json.load(open(p))\n"
            "s['containers'].append({'id':'id-%s','name':'%s','image':'x','created':"
            "datetime.now(timezone.utc).strftime('%%Y-%%m-%%dT%%H:%%M:%%S.%%fZ'),'running':True,"
            "'health':'none','ip':'','labels':{}})\n"
            "json.dump(s,open(p,'w'))\n"
            "time.sleep(%s)\n")
        self.start()
        state_file = self.box.root / "docker_state.json"
        long_job = self.submit([PY, "-c", writer % ("long", "long-stack", "2.5")], kind="light", label="long")
        wait_for(lambda: self.store.get(long_job)["state"] == "running")
        # Both jobs rewrite the same fake state file, so wait for the neighbour's container to land first.
        wait_for(lambda: "long-stack" in state_file.read_text())
        short = self.done(self.submit([PY, "-c", writer % ("short", "short-stack", "0.3")],
                                      kind="light", label="short"))
        self.assertEqual(short["metrics"]["reaper"]["stopped"], [])
        self.assertTrue(short["metrics"]["reaper"]["deferred"], "the short job defers it while the long job runs")
        state = json.loads((self.box.root / "docker_state.json").read_text())
        by_name = {c["name"]: c for c in state["containers"]}
        self.assertTrue(by_name["long-stack"]["running"])
        long_done = self.done(long_job)
        self.assertEqual(long_done["state"], "done")
        state = json.loads((self.box.root / "docker_state.json").read_text())
        by_name = {c["name"]: c for c in state["containers"]}
        self.assertNotIn("long-stack", by_name)  # its own job ends, so its reap stops and removes it
        self.assertNotIn("short-stack", by_name, "deferred by the short job, and the last job out removes it")
        self.assertTrue(by_name["old-ollama"]["running"])


if __name__ == "__main__":
    unittest.main()
