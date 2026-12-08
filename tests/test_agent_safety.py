"""Agent safety: idempotent submits, quotas and rate limits, client leases and heartbeats, max-wait, owner-scoped
cancel, per-owner tokens, and an audit log of every change.
"""

import contextlib
import io
import json
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dgxq import auth, cli, durable
from dgxq.server import Context, Handler
from support.base import QueueBase, wait_for

ADMIN = "admin-token-for-tests"


class HttpQueue(QueueBase):
    """A real HTTP server over the sandboxed store, with the admin token and helpers for owner tokens."""

    def setUp(self):
        super().setUp()
        self.ctx = Context(self.store, self.worker, ADMIN, ["127.0.0.1"], home=self.box.home)
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.ctx = self.ctx
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        self.addCleanup(server.server_close)
        self.base = f"http://127.0.0.1:{server.server_address[1]}"
        self.box.set_env({"DGXQ_URL": self.base, "DGXQ_TOKEN": ADMIN})

    def call(self, method, path, body=None, token=ADMIN):
        req = urllib.request.Request(self.base + path, method=method,
                                     headers={"Authorization": f"Bearer {token}",
                                              "Content-Type": "application/json"},
                                     data=json.dumps(body).encode() if body is not None else None)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, json.load(resp), dict(resp.headers)
        except urllib.error.HTTPError as exc:
            payload = json.loads(exc.read() or b"{}")
            headers = dict(exc.headers)
            exc.close()
            return exc.code, payload, headers

    def run_cli(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                code = cli.main(list(argv))
            except SystemExit as exc:
                code = exc.code
        return code, out.getvalue(), err.getvalue()

    def body(self, **kw):
        return {"argv": ["true"], "label": "t", **kw}

    def audit(self):
        return durable.read_jsonl(Path(self.box.home) / "audit.jsonl")


class IdempotencyTest(HttpQueue):
    def test_a_retried_submit_with_the_same_key_returns_the_same_job(self):
        first = self.call("POST", "/v1/jobs", self.body(owner="alice", idem_key="k-1"))
        again = self.call("POST", "/v1/jobs", self.body(owner="alice", idem_key="k-1"))
        self.assertEqual(first[0], 201)
        self.assertEqual(again[0], 200)
        self.assertEqual(again[1]["id"], first[1]["id"])
        self.assertTrue(again[1]["replayed"])
        self.assertEqual(len(self.store.queued()), 1)

    def test_keys_are_scoped_to_the_owner(self):
        a = self.call("POST", "/v1/jobs", self.body(owner="alice", idem_key="same"))[1]["id"]
        b = self.call("POST", "/v1/jobs", self.body(owner="bob", idem_key="same"))[1]["id"]
        self.assertNotEqual(a, b)

    def test_an_over_long_key_is_refused(self):
        status, payload, _ = self.call("POST", "/v1/jobs", self.body(idem_key="x" * 200))
        self.assertEqual(status, 400)
        self.assertIn("idem_key", payload["error"])

    def test_cli_idem_flag_reaches_the_store(self):
        code, out, _ = self.run_cli("submit", "--idem", "cli-key", "-l", "x", "--", "true")
        self.assertEqual(code, 0)
        self.assertEqual(self.store.get(int(out))["idem_key"], "cli-key")


class QuotaTest(HttpQueue):
    def test_queued_quota_per_owner_is_enforced_with_429(self):
        self.box.set_env({"DGXQ_MAX_QUEUED_PER_OWNER": "2", "DGXQ_MAX_SUBMITS_PER_MIN": "100"})
        for i in range(2):
            self.assertEqual(self.call("POST", "/v1/jobs", self.body(owner="alice", label=f"q{i}"))[0], 201)
        status, payload, _ = self.call("POST", "/v1/jobs", self.body(owner="alice", label="q2"))
        self.assertEqual(status, 429)
        self.assertIn("quota is 2", payload["error"])
        self.assertEqual(self.call("POST", "/v1/jobs", self.body(owner="bob", label="q0"))[0], 201)

    def test_rate_limit_returns_429_with_retry_after(self):
        self.box.set_env({"DGXQ_MAX_QUEUED_PER_OWNER": "100", "DGXQ_MAX_SUBMITS_PER_MIN": "3"})
        for i in range(3):
            self.assertEqual(self.call("POST", "/v1/jobs", self.body(owner="carol", label=f"r{i}"))[0], 201)
        status, payload, headers = self.call("POST", "/v1/jobs", self.body(owner="carol", label="r3"))
        self.assertEqual(status, 429)
        self.assertIn("limit is 3", payload["error"])
        self.assertEqual(headers.get("Retry-After"), "60")


class LeaseTest(QueueBase):
    def test_a_queued_job_whose_client_stops_heartbeating_is_cancelled(self):
        job = self.store.submit(argv=["true"], label="orphan", lease_s=1.0)
        self.assertEqual(self.store.expire_leases(now=time.time() + 0.5), [])
        expired = self.store.expire_leases(now=time.time() + 5)
        self.assertEqual([e["id"] for e in expired], [job])
        self.assertEqual(self.store.get(job)["state"], "cancelled")
        self.assertIn("lease expired", self.store.get(job)["reason"])
        self.assertIn("lease_expired", [e["kind"] for e in self.store.events()])

    def test_a_heartbeat_keeps_the_lease_alive(self):
        job = self.store.submit(argv=["true"], label="beating", lease_s=2.0)
        self.store.heartbeat(job)
        beat = self.store.get(job)["heartbeat_at"]
        self.assertEqual(self.store.expire_leases(now=beat + 1.5), [])
        self.assertEqual(self.store.get(job)["state"], "queued")

    def test_max_wait_cancels_a_job_that_never_started(self):
        job = self.store.submit(argv=["true"], label="impatient", max_wait=2.0)
        expired = self.store.expire_leases(now=time.time() + 3)
        self.assertEqual(expired[0]["id"], job)
        self.assertIn("max wait exceeded", self.store.get(job)["reason"])

    def test_a_running_job_with_a_silent_client_is_cancelled_live(self):
        self.start()
        job = self.store.submit(argv=["sleep", "30"], label="silent", lease_s=1.0)
        self.worker.wake.set()
        wait_for(lambda: self.store.get(job)["state"] == "running")
        done = self.done(job, timeout=30)
        self.assertEqual(done["state"], "cancelled")

    def test_a_running_job_with_heartbeats_finishes(self):
        # The lease runs from submit, so the client must beat from submit too: a slow start under load must not
        # let it lapse. The job outlives the lease, so it only finishes if the beats really renew it.
        self.start()
        job = self.store.submit(argv=["sh", "-c", "sleep 3; echo ok"], label="beats", lease_s=2.0)
        self.store.heartbeat(job)
        stop = threading.Event()

        def beat():
            while not stop.wait(0.4):
                self.store.heartbeat(job)

        beater = threading.Thread(target=beat, daemon=True)
        beater.start()
        self.addCleanup(beater.join, 5)
        self.addCleanup(stop.set)
        self.worker.wake.set()
        done = self.done(job, timeout=30)
        stop.set()
        self.assertEqual(done["state"], "done", done["reason"])
        self.assertGreater(done["run_s"], 2.0, "it ran longer than one lease, so the beats are what kept it alive")



class HeartbeatCliTest(HttpQueue):
    def test_cli_heartbeat_renews_the_lease_over_http(self):
        job = self.store.submit(argv=["true"], label="cli-beat", lease_s=60.0)
        self.assertIsNone(self.store.get(job)["heartbeat_at"])
        code, out, _ = self.run_cli("heartbeat", str(job))
        self.assertEqual(code, 0)
        self.assertIn(f"#{job}: heartbeat", out)
        self.assertIsNotNone(self.store.get(job)["heartbeat_at"])

    def test_cli_lease_and_max_wait_flags_reach_the_store(self):
        code, out, _ = self.run_cli("submit", "--lease", "45", "--max-wait", "600", "-l", "f", "--", "true")
        self.assertEqual(code, 0)
        job = self.store.get(int(out))
        self.assertEqual(job["lease_s"], 45.0)
        self.assertEqual(job["max_wait"], 600.0)


class OwnerTokenTest(HttpQueue):
    def setUp(self):
        super().setUp()
        status, body, _ = self.call("POST", "/v1/owners", {"name": "alice"})
        self.assertEqual(status, 201)
        self.alice = body["token"]
        status, body, _ = self.call("POST", "/v1/owners", {"name": "bob"})
        self.bob = body["token"]

    def test_an_owner_token_submits_only_as_its_owner(self):
        status, job, _ = self.call("POST", "/v1/jobs", self.body(owner="someone-else"), token=self.alice)
        self.assertEqual(status, 201)
        self.assertEqual(job["owner"], "alice")

    def test_an_owner_cannot_cancel_another_owners_job(self):
        job = self.call("POST", "/v1/jobs", self.body(), token=self.bob)[1]["id"]
        status, payload, _ = self.call("POST", f"/v1/jobs/{job}/cancel", {}, token=self.alice)
        self.assertEqual(status, 403)
        self.assertIn("belongs to bob", payload["error"])
        self.assertEqual(self.store.get(job)["state"], "queued")

    def test_an_owner_can_cancel_its_own_job(self):
        job = self.call("POST", "/v1/jobs", self.body(), token=self.alice)[1]["id"]
        status, payload, _ = self.call("POST", f"/v1/jobs/{job}/cancel", {}, token=self.alice)
        self.assertEqual((status, payload["state"]), (200, "cancelled"))

    def test_the_admin_token_can_cancel_anyones_job(self):
        job = self.call("POST", "/v1/jobs", self.body(), token=self.bob)[1]["id"]
        self.assertEqual(self.call("POST", f"/v1/jobs/{job}/cancel", {})[0], 200)

    def test_heartbeat_is_scoped_to_the_owner(self):
        job = self.call("POST", "/v1/jobs", self.body(lease_s=30), token=self.bob)[1]["id"]
        self.assertEqual(self.call("POST", f"/v1/jobs/{job}/heartbeat", {}, token=self.alice)[0], 403)
        self.assertEqual(self.call("POST", f"/v1/jobs/{job}/heartbeat", {}, token=self.bob)[0], 200)

    def test_a_bad_token_is_refused(self):
        self.assertEqual(self.call("POST", "/v1/jobs", self.body(), token="nope")[0], 401)

    def test_a_revoked_token_stops_working(self):
        self.assertEqual(self.call("POST", "/v1/owners", {"name": "alice", "action": "revoke"})[1]["revoked"], True)
        self.assertEqual(self.call("POST", "/v1/jobs", self.body(), token=self.alice)[0], 401)

    def test_owner_management_needs_the_admin_token(self):
        status, _, _ = self.call("GET", "/v1/owners", token=self.alice)
        self.assertEqual(status, 403)
        status, body, _ = self.call("GET", "/v1/owners")
        self.assertEqual(sorted(o["name"] for o in body["owners"]), ["alice", "bob"])
        self.assertNotIn("token", json.dumps(body))

    def test_tokens_are_stored_hashed_and_the_file_is_private(self):
        path = Path(self.box.home) / "owners.json"
        text = path.read_text()
        self.assertNotIn(self.alice, text)
        self.assertEqual(oct(path.stat().st_mode & 0o777), "0o600")

    def test_an_owner_name_must_be_sane_and_unique(self):
        with self.assertRaises(ValueError):
            auth.create(self.box.home, "bad name!")
        with self.assertRaises(ValueError):
            auth.create(self.box.home, "alice")

    def test_cli_owner_add_prints_the_token_once(self):
        code, out, err = self.run_cli("owner", "add", "dana")
        token = out.strip()
        self.assertEqual(code, 0)
        self.assertTrue(auth.identify(self.box.home, token) == "dana")
        self.assertIn("shown once", err)
        code, out, _ = self.run_cli("owner", "list")
        self.assertIn("dana", out)


class AuditTest(HttpQueue):
    def test_every_change_is_logged_with_who_and_outcome(self):
        self.call("POST", "/v1/jobs", self.body(owner="zed"))
        self.call("GET", "/v1/status")
        self.call("POST", "/v1/jobs", self.body(), token="bad")
        entries = self.audit()
        self.assertEqual([(e["who"], e["method"], e["status"]) for e in entries],
                         [("admin", "POST", 201), ("unauthenticated", "POST", 401)])
        self.assertTrue(all("ts" in e and "path" in e for e in entries))

    def test_owner_management_is_audited_as_the_admin(self):
        self.call("POST", "/v1/owners", {"name": "amy"})
        entry = self.audit()[-1]
        self.assertEqual((entry["path"], entry["who"], entry["status"]), ("/v1/owners", "admin", 201))


if __name__ == "__main__":
    unittest.main()
