"""Self-protection: worker supervisor, health, pause/drain/resume, backups, corruption recovery, systemd watchdog."""

import contextlib
import io
import json
import os
import shutil
import socket
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dgxq import cli, doctor, housekeeping, sdnotify
from dgxq.recovery import open_store
from dgxq.server import Context, Handler, supervise_once
from dgxq.store import Store
from dgxq.worker import Worker
from support.base import QueueBase, wait_for

DAY = 86400.0


class SdNotifyTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="sd", dir="/tmp")  # short path: AF_UNIX paths are length-limited
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.saved = os.environ.pop("NOTIFY_SOCKET", None)
        self.addCleanup(lambda: os.environ.pop("NOTIFY_SOCKET", None) if self.saved is None
                        else os.environ.__setitem__("NOTIFY_SOCKET", self.saved))

    def test_sends_state_to_the_notify_socket(self):
        path = os.path.join(self.dir, "notify.sock")
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        listener.bind(path)
        self.addCleanup(listener.close)
        os.environ["NOTIFY_SOCKET"] = path
        self.assertTrue(sdnotify.notify("WATCHDOG=1"))
        self.assertEqual(listener.recv(64), b"WATCHDOG=1")

    def test_is_a_no_op_outside_systemd(self):
        self.assertFalse(sdnotify.notify("READY=1"))

    def test_a_dead_socket_does_not_raise(self):
        os.environ["NOTIFY_SOCKET"] = os.path.join(self.dir, "missing.sock")
        self.assertFalse(sdnotify.notify("WATCHDOG=1"))


class BackupTest(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp(prefix="dgxq-bk-"))
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.now = [1_800_000_000.0]
        self.store = Store(self.dir / "queue.db", clock=lambda: self.now[0])
        self.addCleanup(self.store.close)

    def test_backup_is_a_full_readable_copy(self):
        self.store.submit(argv=["true"], label="one")
        self.store.submit(argv=["true"], label="two")
        target = self.store.backup(self.dir / "copy.db")
        copy = Store(target)
        self.addCleanup(copy.close)
        self.assertTrue(copy.integrity_ok())
        self.assertEqual(len(copy.queued()), 2)
        self.assertFalse((self.dir / "copy.db.tmp").exists())

    def test_one_backup_per_day_and_the_newest_are_kept(self):
        with mock.patch.dict(os.environ, {"DGXQ_BACKUP_KEEP": "2"}):
            names = []
            for day in range(3):
                names.append(housekeeping.backup_daily(self.store, self.dir, self.now[0] + day * DAY))
            again = housekeeping.backup_daily(self.store, self.dir, self.now[0] + 2 * DAY)
        self.assertEqual(names[0], time.strftime("queue-%Y%m%d.db", time.gmtime(self.now[0])))
        self.assertIsNone(again)
        kept = sorted(p.name for p in (self.dir / "backups").glob("queue-*.db"))
        self.assertEqual(kept, sorted(names[1:]))


class RecoveryTest(unittest.TestCase):
    def setUp(self):
        self.home = Path(tempfile.mkdtemp(prefix="dgxq-rec-"))
        self.addCleanup(shutil.rmtree, self.home, True)
        self.now = [1_800_000_000.0]

    def make_db(self, jobs):
        store = Store(self.home / "queue.db", clock=lambda: self.now[0])
        for i in range(jobs):
            store.submit(argv=["true"], label=f"j{i}")
        return store

    def corrupt(self):
        (self.home / "queue.db").write_bytes(b"this is not sqlite" * 200)

    def test_a_healthy_database_opens_untouched(self):
        self.make_db(2).close()
        store, detail = open_store(self.home, clock=lambda: self.now[0])
        self.addCleanup(store.close)
        self.assertEqual(detail, {"recovered": False})
        self.assertEqual(len(store.queued()), 2)

    def test_a_corrupt_database_is_moved_aside_and_restored_from_the_newest_backup(self):
        store = self.make_db(3)
        store.close()
        backups = self.home / "backups"
        backups.mkdir()
        shutil.copyfile(self.home / "queue.db", backups / "queue-20260101.db")
        self.corrupt()
        recovered, detail = open_store(self.home, clock=lambda: self.now[0])
        self.addCleanup(recovered.close)
        self.assertTrue(detail["recovered"])
        self.assertTrue(Path(detail["moved_aside"][0]).exists())
        self.assertTrue(detail["restored_from"].endswith("queue-20260101.db"))
        self.assertEqual(len(recovered.queued()), 3)
        self.assertIn("db_recovered", [e["kind"] for e in recovered.events()])

    def test_with_no_backup_a_corrupt_database_starts_empty_and_says_so(self):
        self.make_db(1).close()
        self.corrupt()
        store, detail = open_store(self.home, clock=lambda: self.now[0])
        self.addCleanup(store.close)
        self.assertTrue(detail["recovered"])
        self.assertIsNone(detail["restored_from"])
        self.assertEqual(store.queued(), [])
        event = [e for e in store.events() if e["kind"] == "db_recovered"][0]
        self.assertIn("started empty", event["message"])


class ControlTest(QueueBase):
    def test_paused_starts_nothing_and_resume_starts_queued_work(self):
        self.store.set_control("paused")
        self.start()
        job = self.submit(["true"], label="held")
        time.sleep(0.6)
        self.assertEqual(self.store.get(job)["state"], "queued")
        self.store.set_control("open")
        self.worker.wake.set()
        self.assertEqual(self.done(job)["state"], "done")

    def test_draining_lets_running_work_finish_but_starts_nothing_new(self):
        self.start()
        first = self.submit(["sleep", "1"], label="running")
        wait_for(lambda: self.store.get(first)["state"] == "running")
        self.store.set_control("draining")
        second = self.submit(["true"], label="after-drain")
        self.assertEqual(self.done(first)["state"], "done")
        time.sleep(0.6)
        self.assertEqual(self.store.get(second)["state"], "queued")
        self.store.set_control("open")
        self.worker.wake.set()
        self.assertEqual(self.done(second)["state"], "done")

    def test_an_unknown_control_state_is_refused(self):
        with self.assertRaises(ValueError):
            self.store.set_control("maybe")

    def test_doctor_reports_a_paused_queue_as_not_ready(self):
        self.store.set_control("paused")
        report = doctor.report(self.store, self.box.home)
        control = [c for c in report["checks"] if c["name"] == "control"][0]
        self.assertFalse(control["ok"])
        self.assertFalse(report["ok"])


class SupervisorTest(QueueBase):
    def dead_worker(self):
        worker = Worker(self.store, Path(self.box.home) / "logs", poll_s=0.05)

        def crash():
            raise RuntimeError("simulated crash in reconcile")

        worker.reconcile = crash
        with mock.patch("threading.excepthook"):
            worker.start()
            worker.join(5)
        return worker

    def context(self, worker):
        return Context(self.store, worker, "t", ["127.0.0.1"], home=self.box.home)

    def test_a_dead_worker_is_replaced_and_keeps_its_running_jobs(self):
        dead = self.dead_worker()
        self.assertFalse(dead.is_alive())
        dead.active[4242] = "gpu"  # a job whose thread the dead worker still owned
        ctx = self.context(dead)
        self.assertTrue(supervise_once(ctx))
        new = ctx.worker
        self.assertIsNot(new, dead)
        self.addCleanup(lambda: (new.stop(), new.join(10)))
        self.assertTrue(new.is_alive())
        self.assertTrue(new.inherited)
        self.assertIn(4242, new.active)  # the inherited job still holds the GPU lane
        queued = self.submit(["true"], label="waits-for-gpu")
        time.sleep(0.5)
        self.assertEqual(self.store.get(queued)["state"], "queued")
        new.active.pop(4242)
        new.wake.set()
        self.assertEqual(self.done(queued)["state"], "done")
        self.assertIn("worker_restarted", [e["kind"] for e in self.store.events()])

    def test_a_worker_that_is_running_or_stopping_is_left_alone(self):
        self.start()
        self.assertFalse(supervise_once(self.context(self.worker)))
        self.worker.stop()
        self.worker.join(10)
        self.assertFalse(supervise_once(self.context(self.worker)))

    def test_a_worker_never_started_is_not_restarted(self):
        idle = Worker(self.store, Path(self.box.home) / "logs", poll_s=0.05)
        self.assertFalse(supervise_once(self.context(idle)))


class HttpHealthTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.token = "self-protection-token"
        self.start()
        self.ctx = Context(self.store, self.worker, self.token, ["127.0.0.1"], home=self.box.home)
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.ctx = self.ctx
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        self.addCleanup(server.server_close)
        self.base = f"http://127.0.0.1:{server.server_address[1]}"
        self.box.set_env({"DGXQ_URL": self.base, "DGXQ_TOKEN": self.token})

    def call(self, method, path, body=None):
        req = urllib.request.Request(self.base + path, method=method,
                                     headers={"Authorization": f"Bearer {self.token}",
                                              "Content-Type": "application/json"},
                                     data=json.dumps(body).encode() if body is not None else None)
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.load(resp)

    def run_cli(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                code = cli.main(list(argv))
            except SystemExit as exc:
                code = exc.code
        return code, out.getvalue(), err.getvalue()

    def test_healthz_reports_worker_liveness_and_control(self):
        health = self.call("GET", "/healthz")
        self.assertTrue(health["ok"])
        self.assertTrue(health["worker_alive"])
        self.assertLess(health["last_tick_age_s"], 30)
        self.assertEqual(health["control"], "open")

    def test_healthz_is_503_when_the_worker_is_not_running(self):
        self.worker.stop()
        self.worker.join(10)
        with self.assertRaises(urllib.error.HTTPError) as caught:
            self.call("GET", "/healthz")
        self.assertEqual(caught.exception.code, 503)
        body = json.loads(caught.exception.read())
        caught.exception.close()
        self.assertFalse(body["worker_alive"])

    def test_control_endpoint_and_status_agree(self):
        self.assertEqual(self.call("POST", "/v1/control", {"action": "pause"})["control"], "paused")
        self.assertEqual(self.call("GET", "/v1/status")["control"], "paused")
        self.assertEqual(self.call("POST", "/v1/control", {"action": "resume"})["control"], "open")

    def test_control_rejects_unknown_actions(self):
        with self.assertRaises(urllib.error.HTTPError) as caught:
            self.call("POST", "/v1/control", {"action": "explode"})
        self.assertEqual(caught.exception.code, 400)
        caught.exception.close()

    def test_cli_pause_drain_and_resume(self):
        code, out, _ = self.run_cli("pause")
        self.assertEqual((code, out.strip()), (0, "queue paused"))
        code, out, _ = self.run_cli("drain", "--wait", "--timeout", "5")
        self.assertEqual(code, 0)
        self.assertIn("drained: the box is empty", out)
        code, out, _ = self.run_cli("resume")
        self.assertEqual((code, out.strip()), (0, "queue open"))


if __name__ == "__main__":
    unittest.main()
