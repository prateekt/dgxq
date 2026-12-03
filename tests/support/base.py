"""Shared base for queue tests: a sandboxed store and worker, and polling helpers."""

import sys
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from dgxq.store import TERMINAL, Store  # noqa: E402
from dgxq.worker import Worker  # noqa: E402
from support.harness import Sandbox  # noqa: E402


def wait_for(predicate, timeout=20.0):
    end = time.time() + timeout
    while time.time() < end:
        value = predicate()
        if value:
            return value
        time.sleep(0.05)
    raise AssertionError("timed out waiting")


class QueueBase(unittest.TestCase):
    def setUp(self):
        self.box = Sandbox(self)
        self.store = Store(Path(self.box.home) / "queue.db")
        self.addCleanup(self.store.close)
        self.worker = Worker(self.store, Path(self.box.home) / "logs", poll_s=0.05)

    def start(self):
        self.worker.start()
        self.addCleanup(self._stop_worker)

    def _stop_worker(self):
        # Stop and wait, so no job thread is still writing to the store when it closes.
        self.worker.stop()
        self.worker.join(timeout=60)

    def submit(self, argv, **kw):
        kw.setdefault("label", "t")
        job_id = self.store.submit(argv=argv, **kw)
        self.worker.wake.set()
        return job_id

    def done(self, job_id, timeout=20.0):
        return wait_for(lambda: (j := self.store.get(job_id))["state"] in TERMINAL and j, timeout)
