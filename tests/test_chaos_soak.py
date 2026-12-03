"""Chaos, soak, and property tests.

- A real SIGKILL of a daemon process in the middle of a job. The job's own process keeps running, and the next
  daemon adopts it from its exit record. (In-process restarts are covered in test_resilience.)
- Seeded random dependency graphs (--after). The expected outcome of every job is computed independently and
  compared with what the worker does. A failing seed stays in SEEDS as a regression.
- A concurrent multi-agent soak: many threads submit mixed lanes at once; every lane invariant must hold and every
  job must reach a terminal state.
"""

import os
import random
import signal
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path

from dgxq.store import TERMINAL
from support.base import QueueBase, wait_for
from test_lanes import check_invariants

REPO = Path(__file__).resolve().parent.parent
PY = sys.executable

CHILD = r'''
import sys, time
from pathlib import Path
from dgxq.store import Store
from dgxq.worker import Worker
home = Path(sys.argv[1])
store = Store(home / "queue.db")
worker = Worker(store, home / "logs", poll_s=0.05)
worker.start()
job = store.submit(argv=["sh", "-c", "sleep 2; echo survived > $DGXQ_JOB_DIR/proof.txt; exit 0"],
                   label="chaos-kill", kind="light")
worker.wake.set()
print(job, flush=True)
time.sleep(600)
'''

SEEDS = [11, 4242, 20261203]


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


class KillDaemonTest(QueueBase):
    def test_sigkill_daemon_mid_job_then_new_daemon_adopts_it(self):
        child = subprocess.Popen([PY, "-c", CHILD, str(self.box.home)], cwd=REPO, env=os.environ.copy(),
                                 stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        self.addCleanup(lambda: child.poll() is None and child.kill())
        self.addCleanup(child.stdout.close)
        job_id = int(child.stdout.readline().strip())

        job = wait_for(lambda: (j := self.store.get(job_id))["state"] == "running" and j["pid"] and j)
        job_pid = job["pid"]
        self.addCleanup(lambda: alive(job_pid) and os.kill(job_pid, signal.SIGKILL))

        child.send_signal(signal.SIGKILL)  # the daemon dies with no chance to clean up
        child.wait(timeout=10)
        self.assertTrue(alive(job_pid), "the job's own process should outlive the daemon")

        self.start()  # a new daemon in this process: reconcile adopts the live job
        done = self.done(job_id, timeout=30)
        self.assertEqual(done["state"], "done", done)
        self.assertEqual(done["exit_code"], 0)
        self.assertIn("job_adopted", [e["kind"] for e in self.store.events()])
        self.assertTrue((Path(done["job_dir"]) / "proof.txt").exists())


class DependencyPropertyTest(QueueBase):
    @staticmethod
    def graph(seed: int, n: int = 12):
        """Jobs in id order. Each may depend on up to two earlier jobs. About one in six fails on its own."""
        rng = random.Random(seed)
        jobs = []
        for i in range(n):
            deps = sorted(rng.sample(range(len(jobs)), k=min(len(jobs), rng.randint(0, 2)))) if jobs else []
            jobs.append({"deps": deps, "fails": rng.random() < 1 / 6})
        return jobs

    @staticmethod
    def expected(jobs):
        """What must happen, computed without the queue: a job runs only when all its dependencies are done."""
        state = []
        for job in jobs:
            if any(state[d] != "done" for d in job["deps"]):
                state.append("cancelled")
            elif job["fails"]:
                state.append("failed")
            else:
                state.append("done")
        return state

    def check_graph(self, seed: int) -> None:
        """Run one seeded graph and compare every job's outcome with what the rules say it must be."""
        self.start()
        jobs = self.graph(seed)
        ids = []
        for index, job in enumerate(jobs):
            cmd = ["false"] if job["fails"] else ["true"]
            after = [ids[d] for d in job["deps"]] or None
            ids.append(self.store.submit(argv=cmd, label=f"g{index}", after_ids=after))
        self.worker.wake.set()
        finished = [wait_for(lambda i=i: self.store.get(i)["state"] in TERMINAL and self.store.get(i),
                             timeout=60) for i in ids]
        got = [j["state"] for j in finished]
        self.assertEqual(got, self.expected(jobs), f"seed {seed}")
        for job, row in zip(jobs, finished):
            for dep in job["deps"]:
                dep_row = finished[dep]
                if row["state"] == "done":
                    self.assertGreaterEqual(row["started_at"], dep_row["ended_at"], f"seed {seed}")


# One test per seed, so the seeds run side by side. A failing seed stays in SEEDS as a regression.
for _seed in SEEDS:
    setattr(DependencyPropertyTest, f"test_random_dependency_graph_seed_{_seed}",
            lambda self, seed=_seed: self.check_graph(seed))


class MultiAgentSoakTest(QueueBase):
    def test_many_agents_submitting_at_once_keep_every_lane_rule(self):
        self.start()
        threads_n, per_thread = 6, 4
        lock = threading.Lock()
        ids = []
        errors = []

        def agent(n):
            rng = random.Random(900 + n)
            try:
                for k in range(per_thread):
                    kind = rng.choice(["gpu", "light", "light", "bench"] if n == 0 else ["gpu", "light", "light"])
                    job = self.store.submit(argv=["sh", "-c", "sleep 0.05"], label=f"a{n}-{k}", kind=kind,
                                            owner=f"agent{n}")
                    with lock:
                        ids.append(job)
                    self.worker.wake.set()
                    time.sleep(rng.random() * 0.02)
            except Exception as exc:  # pragma: no cover - reported below
                errors.append(exc)

        threads = [threading.Thread(target=agent, args=(n,)) for n in range(threads_n)]
        samples = []
        stop = threading.Event()

        def sampler():
            while not stop.is_set():
                running = self.store.running()
                samples.append([(j["kind"], j["id"]) for j in running])
                time.sleep(0.01)

        watcher = threading.Thread(target=sampler, daemon=True)
        watcher.start()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        jobs = [self.done(i, timeout=120) for i in ids]
        stop.set()
        watcher.join(timeout=5)

        self.assertEqual(errors, [])
        self.assertEqual(len(jobs), threads_n * per_thread)
        self.assertTrue(all(j["state"] == "done" for j in jobs), [j["state"] for j in jobs if j["state"] != "done"])
        check_invariants(self, jobs)
        for live in samples:
            kinds = [k for k, _ in live]
            if "bench" in kinds:
                self.assertEqual(len(live), 1, f"bench ran beside others: {live}")
            self.assertLessEqual(kinds.count("gpu"), 1, live)
            self.assertLessEqual(kinds.count("light"), int(os.environ.get("DGXQ_LIGHT_CONCURRENCY", "2")), live)


if __name__ == "__main__":
    unittest.main()
