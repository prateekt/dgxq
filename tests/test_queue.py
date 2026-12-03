import json
import os
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dgxq.server import Context, Handler  # noqa: E402
from dgxq.store import TERMINAL, Store  # noqa: E402
from dgxq.worker import Worker, pid_alive  # noqa: E402


def wait_for(predicate, timeout=20.0):
    end = time.time() + timeout
    while time.time() < end:
        value = predicate()
        if value:
            return value
        time.sleep(0.05)
    raise AssertionError("timed out waiting")


class QueueTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(Path(self.tmp.name) / "q.db")
        self.worker = Worker(self.store, Path(self.tmp.name) / "logs", poll_s=0.05)

    def start(self):
        self.worker.start()
        self.addCleanup(self.worker.stop)

    def submit(self, argv, **kw):
        job_id = self.store.submit(argv=argv, label=kw.pop("label", "t"), **kw)
        self.worker.wake.set()
        return job_id

    def done(self, job_id, timeout=20.0):
        return wait_for(lambda: (j := self.store.get(job_id))["state"] in TERMINAL and j, timeout)

    def test_serializes_and_orders_by_priority(self):
        self.start()
        blocker = self.submit(["sleep", "0.8"], label="blocker")
        wait_for(lambda: self.store.get(blocker)["state"] == "running")
        low = self.submit(["sleep", "0.2"], label="low", priority=0)
        high = self.submit(["sleep", "0.2"], label="high", priority=5)
        low2 = self.submit(["sleep", "0.2"], label="low2", priority=0)
        jobs = [self.done(i) for i in (blocker, high, low, low2)]
        self.assertTrue(all(j["state"] == "done" for j in jobs))
        for earlier, later in zip(jobs, jobs[1:]):
            self.assertLessEqual(earlier["ended_at"], later["started_at"])  # one slot, no overlap

    def test_cancel_running_job_kills_tree(self):
        self.start()
        pidfile = Path(self.tmp.name) / "child.pid"
        job_id = self.submit(["bash", "-c", f"sleep 60 & echo $! > {pidfile}; wait"])
        wait_for(lambda: self.store.get(job_id)["state"] == "running" and pidfile.exists()
                 and pidfile.read_text().strip())
        child = int(pidfile.read_text())
        self.assertEqual(self.store.request_cancel(job_id), "cancelling")
        job = self.done(job_id)
        self.assertEqual(job["state"], "cancelled")
        wait_for(lambda: not pid_alive(child, None))

    def test_cancel_queued_job(self):
        blocker = self.submit(["sleep", "5"])
        self.start()
        wait_for(lambda: self.store.get(blocker)["state"] == "running")
        queued = self.submit(["sleep", "1"])
        self.assertEqual(self.store.request_cancel(queued), "cancelled")
        self.store.request_cancel(blocker)
        self.done(blocker)
        self.assertEqual(self.store.get(queued)["state"], "cancelled")

    def test_timeout_kills_process_group(self):
        self.start()
        pidfile = Path(self.tmp.name) / "child.pid"
        job_id = self.submit(["bash", "-c", f"sleep 60 & echo $! > {pidfile}; wait"], timeout=1.5)
        job = self.done(job_id)
        self.assertEqual(job["state"], "failed")
        self.assertIn("timeout", job["reason"])
        wait_for(lambda: pidfile.exists() and pidfile.read_text().strip())
        wait_for(lambda: not pid_alive(int(pidfile.read_text()), None))

    def test_restart_marks_running_job_lost_and_queue_continues(self):
        survivor = subprocess.Popen(["sleep", "60"], start_new_session=True)
        self.addCleanup(survivor.kill)
        crashed = self.store.submit(argv=["sleep", "60"], label="crashed")
        self.store.claim(crashed)
        self.store.set_pid(crashed, survivor.pid, None)
        after = self.store.submit(argv=["true"], label="after")
        self.start()
        self.assertEqual(self.done(crashed)["state"], "lost")
        self.assertEqual(self.done(after)["state"], "done")
        survivor.wait(timeout=10)
        self.assertIsNotNone(survivor.returncode)

    def test_bad_command_fails_without_stopping_queue(self):
        self.start()
        bad = self.submit(["/no/such/binary"])
        good = self.submit(["true"])
        self.assertEqual(self.done(bad)["exit_code"], 127)
        self.assertEqual(self.done(good)["state"], "done")

    def test_timed_job_records_power(self):
        smi = Path(self.tmp.name) / "fake-smi"
        smi.write_text(
            "#!/bin/sh\n"
            'case "$*" in *power.limit*) echo "[N/A], [N/A]";; *) echo "30.0, 80";; esac\n')
        smi.chmod(smi.stat().st_mode | stat.S_IXUSR)
        os.environ["DGXQ_NVIDIA_SMI"] = str(smi)
        self.addCleanup(os.environ.pop, "DGXQ_NVIDIA_SMI", None)
        self.start()
        job = self.done(self.submit(["sleep", "2.5"], timed=True))
        power = job["metrics"]["power"]
        self.assertGreaterEqual(power["samples"], 2)
        self.assertEqual(power["avg_busy_power_w"], 30.0)
        self.assertEqual(power["max_power_w"], 30.0)
        self.assertFalse(job["metrics"]["power_cap_changed_by_dgxq"])
        self.assertGreater(job["run_s"], 2.0)
        self.assertIn("queue_wait_s", job)

    def test_http_requires_token_and_runs_jobs(self):
        self.start()
        ctx = Context(self.store, self.worker, "secret-token", ["127.0.0.1"])
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.ctx = ctx
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        base = f"http://127.0.0.1:{server.server_address[1]}"

        def call(method, path, body=None, auth="secret-token"):
            headers = {"Content-Type": "application/json"}
            if auth:
                headers["Authorization"] = f"Bearer {auth}"
            req = urllib.request.Request(base + path, method=method, headers=headers,
                                         data=json.dumps(body).encode() if body is not None else None)
            return json.load(urllib.request.urlopen(req, timeout=10))

        self.assertTrue(call("GET", "/healthz", auth=None)["ok"])
        with self.assertRaises(urllib.error.HTTPError) as caught:
            call("GET", "/v1/status", auth="wrong")
        self.assertEqual(caught.exception.code, 401)
        with self.assertRaises(urllib.error.HTTPError) as caught:
            call("POST", "/v1/jobs", {"argv": []})
        self.assertEqual(caught.exception.code, 400)

        job = call("POST", "/v1/jobs", {"argv": ["echo", "hello"], "label": "hi"})
        self.done(job["id"])
        logs = call("GET", f"/v1/jobs/{job['id']}/logs")
        self.assertEqual(logs["data"].strip(), "hello")
        self.assertTrue(logs["terminal"])
        status = call("GET", "/v1/status")
        self.assertIsNone(status["running"])
        self.assertEqual(status["recent"][0]["id"], job["id"])


if __name__ == "__main__":
    unittest.main()
