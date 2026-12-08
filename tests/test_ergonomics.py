"""Agent ergonomics: client retries and exit codes, --after dependencies, ETA from history, artifacts, list and search,
JSON output, metrics and dashboard, webhook alerts, and the memory-fit check."""

import contextlib
import io
import json
import os
import socket
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

from dgxq import cli, ergonomics, webhook
from dgxq.server import Context, Handler
from dgxq.worker import Worker
from support.base import QueueBase, wait_for
from support.fake_ollama import FakeOllama

ADMIN = "ergonomics-admin-token"


class HttpQueue(QueueBase):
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
        self.box.set_env({"DGXQ_URL": self.base, "DGXQ_TOKEN": ADMIN, "DGXQ_RETRIES": "0"})

    def raw(self, method, path, body=None, token=ADMIN):
        req = urllib.request.Request(self.base + path, method=method,
                                     headers={"Authorization": f"Bearer {token}",
                                              "Content-Type": "application/json"},
                                     data=json.dumps(body).encode() if body is not None else None)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, resp.read().decode(), dict(resp.headers)
        except urllib.error.HTTPError as exc:
            text = exc.read().decode()
            exc.close()
            return exc.code, text, dict(exc.headers)

    def run_cli(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                code = cli.main(list(argv))
            except SystemExit as exc:
                code = exc.code
        return code, out.getvalue(), err.getvalue()


class RetryAndExitCodeTest(HttpQueue):
    def test_a_read_is_retried_through_a_transient_outage(self):
        self.box.set_env({"DGXQ_RETRIES": "3"})
        calls = []

        def flaky(method, path, body):
            calls.append(path)
            if len(calls) < 3:
                raise cli._Transient("cannot reach: connection refused")
            return {"ok": True}

        with mock.patch.object(cli, "_request_once", side_effect=flaky), mock.patch("time.sleep"):
            self.assertEqual(cli.api("GET", "/v1/status"), {"ok": True})
        self.assertEqual(len(calls), 3)

    def test_a_submit_without_an_idempotency_key_is_not_retried(self):
        self.box.set_env({"DGXQ_RETRIES": "3"})
        calls = []

        def down(method, path, body):
            calls.append(path)
            raise cli._Transient("cannot reach: connection refused")

        with mock.patch.object(cli, "_request_once", side_effect=down), mock.patch("time.sleep"):
            with self.assertRaises(SystemExit) as caught:
                cli.api("POST", "/v1/jobs", {"argv": ["true"]})
        self.assertEqual(caught.exception.code, cli.EX_UNAVAILABLE)
        self.assertEqual(len(calls), 1)

    def test_an_unreachable_daemon_exits_69_with_a_clear_message(self):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            dead = f"http://127.0.0.1:{probe.getsockname()[1]}"
        self.box.set_env({"DGXQ_URL": dead})
        code, _, err = self.run_cli("status")
        self.assertEqual(code, cli.EX_UNAVAILABLE)
        self.assertIn("cannot reach", err)

    def test_a_wrong_token_exits_77(self):
        self.box.set_env({"DGXQ_TOKEN": "wrong"})
        code, _, err = self.run_cli("status")
        self.assertEqual(code, cli.EX_NOPERM)
        self.assertIn("HTTP 401", err)

    def test_an_unknown_job_exits_66(self):
        code, _, _ = self.run_cli("show", "999999")
        self.assertEqual(code, cli.EX_NOINPUT)

    def test_a_rate_limited_submit_exits_75(self):
        self.box.set_env({"DGXQ_MAX_QUEUED_PER_OWNER": "0"})
        code, _, err = self.run_cli("submit", "-l", "x", "--", "true")
        self.assertEqual(code, cli.EX_TEMPFAIL)
        self.assertIn("quota", err)

    def test_a_timed_out_job_exits_124(self):
        from dgxq.cli import exit_code_for
        self.assertEqual(exit_code_for({"state": "failed", "reason": "timeout after 2s", "exit_code": -15}), 124)
        self.assertEqual(exit_code_for({"state": "cancelled", "reason": None, "exit_code": None}), 130)
        self.assertEqual(exit_code_for({"state": "lost", "reason": None, "exit_code": None}), 125)


class JsonOutputTest(HttpQueue):
    def test_submit_json_prints_the_job_record(self):
        code, out, _ = self.run_cli("submit", "--json", "-l", "j", "--", "true")
        self.assertEqual(code, 0)
        record = json.loads(out)
        self.assertEqual(record["label"], "j")
        self.assertEqual(record["state"], "queued")

    def test_cancel_and_heartbeat_json(self):
        job = self.store.submit(argv=["true"], label="c", lease_s=30.0)
        code, out, _ = self.run_cli("heartbeat", str(job), "--json")
        self.assertEqual(json.loads(out)["id"], job)
        code, out, _ = self.run_cli("cancel", str(job), "--json")
        self.assertEqual(json.loads(out)["state"], "cancelled")

    def test_list_json_and_filters(self):
        self.store.submit(argv=["python", "train.py"], label="train-a")
        self.store.submit(argv=["python", "eval.py"], label="eval-b")
        code, out, _ = self.run_cli("list", "--match", "train", "--json")
        rows = json.loads(out)
        self.assertEqual([r["label"] for r in rows], ["train-a"])
        code, out, _ = self.run_cli("search", "eval")
        self.assertIn("eval-b", out)
        self.assertNotIn("train-a", out)

    def test_list_state_filter(self):
        queued = self.store.submit(argv=["true"], label="q1")
        done = self.store.submit(argv=["true"], label="d1")
        self.store.finish(done, "done", 0, ended_at=time.time())
        code, out, _ = self.run_cli("list", "--state", "queued", "--json")
        self.assertEqual([r["id"] for r in json.loads(out)], [queued])


class DependencyTest(QueueBase):
    def test_a_job_after_another_waits_then_runs_when_it_succeeds(self):
        self.start()
        first = self.submit(["sleep", "0.8"], label="first")
        second = self.submit(["true"], label="second", after_ids=[first])
        wait_for(lambda: self.store.get(first)["state"] == "running")
        self.assertEqual(self.store.get(second)["state"], "queued")
        self.assertEqual(self.done(second)["state"], "done")
        self.assertGreaterEqual(self.store.get(second)["started_at"], self.store.get(first)["ended_at"])

    def test_a_job_is_cancelled_when_its_dependency_fails(self):
        self.start()
        first = self.submit(["false"], label="fails")
        second = self.submit(["true"], label="never", after_ids=[first])
        done = self.done(second)
        self.assertEqual(done["state"], "cancelled")
        self.assertIn(f"dependency #{first} ended failed", done["reason"])

    def test_a_missing_dependency_blocks(self):
        job = self.store.submit(argv=["true"], label="orphan", after_ids=[987654])
        state, why = ergonomics.dependency_state(self.store, self.store.get(job))
        self.assertEqual(state, "blocked")
        self.assertIn("does not exist", why)

    def test_a_dependency_still_running_is_waiting_not_ready(self):
        first = self.store.submit(argv=["true"], label="a")
        self.store.claim(first)
        job = self.store.submit(argv=["true"], label="b", after_ids=[first])
        self.assertEqual(ergonomics.dependency_state(self.store, self.store.get(job))[0], "waiting")



class AfterFlagTest(HttpQueue):
    def test_cli_after_flag_parses_lists_and_repeats(self):
        first = self.store.submit(argv=["true"], label="a")
        code, out, _ = self.run_cli(
            "submit", "--strict-after", "--after", f"{first},7", "--after", "9", "-l", "x", "--", "true")
        self.assertEqual(code, 0)
        self.assertEqual(self.store.get(int(out))["after_ids"], [first, 7, 9])

    def test_cli_after_rejects_non_ids(self):
        code, _, err = self.run_cli("submit", "--after", "abc", "-l", "x", "--", "true")
        self.assertEqual(code, 2)
        self.assertIn("job ids", err)

    def test_cli_gpu_after_requires_strict_after(self):
        code, _, err = self.run_cli("submit", "--after", "1", "-l", "x", "--", "true")
        self.assertEqual(code, 2)
        self.assertIn("strict-after", err)

    def test_server_rejects_bad_after_ids(self):
        status, text, _ = self.raw("POST", "/v1/jobs", {"argv": ["true"], "after_ids": ["x"]})
        self.assertEqual(status, 400)


class EtaTest(QueueBase):
    def finished(self, label, run_s, kind="gpu"):
        job = self.store.submit(argv=["true"], label=label, kind=kind)
        now = time.time()
        self.store.update(job, state="done", started_at=now - run_s, run_started_at=now - run_s, ended_at=now,
                          exit_code=0)
        return job

    def test_run_estimate_is_the_median_of_the_same_label(self):
        for seconds in (10.0, 30.0, 20.0):
            self.finished("train", seconds)
        self.finished("other", 999.0)
        self.assertEqual(ergonomics.run_estimate(self.store, "train", "gpu"), 20.0)

    def test_run_estimate_falls_back_to_the_lane_then_none(self):
        self.finished("some-label", 7.0, kind="light")
        self.assertEqual(ergonomics.run_estimate(self.store, "unseen", "light"), 7.0)
        self.assertIsNone(ergonomics.run_estimate(self.store, "unseen", "gpu"))

    def test_queue_eta_adds_the_jobs_ahead(self):
        self.finished("step", 100.0)
        ahead = self.store.submit(argv=["true"], label="step")
        mine = self.store.submit(argv=["true"], label="unknown")
        queued = [self.store.get(ahead), self.store.get(mine)]
        eta = ergonomics.queued_eta(self.store, [], queued)
        self.assertEqual(eta[ahead], 0.0)
        self.assertEqual(eta[mine], 100.0)

    def test_status_shows_eta_for_queued_jobs(self):
        self.finished("step", 90.0)
        self.store.submit(argv=["true"], label="step")
        self.store.submit(argv=["true"], label="step")
        view = self.store.queued()
        eta = ergonomics.queued_eta(self.store, [], view)
        self.assertEqual(sorted(eta.values()), [0.0, 90.0])


class ArtifactsTest(HttpQueue):
    def test_files_a_job_writes_to_its_job_dir_are_listed(self):
        self.start()
        job = self.submit(["sh", "-c", 'echo hi > "$DGXQ_JOB_DIR/out.txt"; mkdir -p "$DGXQ_JOB_DIR/sub";'
                                       ' echo x > "$DGXQ_JOB_DIR/sub/deep.json"'], label="art")
        self.assertEqual(self.done(job)["state"], "done")
        code, out, _ = self.run_cli("artifacts", str(job), "--json")
        rows = {r["path"]: r["bytes"] for r in json.loads(out)}
        self.assertEqual(rows["out.txt"], 3)
        self.assertEqual(rows["sub/deep.json"], 2)

    def test_no_job_dir_means_no_artifacts(self):
        self.assertEqual(ergonomics.artifacts(None), [])


class MetricsAndDashboardTest(HttpQueue):
    def test_metrics_need_the_token_and_describe_the_queue(self):
        self.store.submit(argv=["true"], label="m")
        status, _, _ = self.raw("GET", "/metrics", token="nope")
        self.assertEqual(status, 401)
        status, text, headers = self.raw("GET", "/metrics")
        self.assertEqual(status, 200)
        self.assertIn('dgxq_jobs{state="queued"} 1', text)
        self.assertIn("dgxq_control_open 1", text)
        self.assertIn("dgxq_worker_alive", text)
        self.assertTrue(headers["Content-Type"].startswith("text/plain"))

    def test_dashboard_is_served_without_secrets_and_asks_for_the_token(self):
        status, html, headers = self.raw("GET", "/dashboard", token="")
        self.assertEqual(status, 200)
        self.assertIn("text/html", headers["Content-Type"])
        self.assertIn("/v1/status", html)
        self.assertNotIn(ADMIN, html)


class WebhookTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.received = []
        received = self.received

        class Receiver(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                pass

            def do_POST(self):
                length = int(self.headers.get("Content-Length", 0))
                received.append(json.loads(self.rfile.read(length)))
                self.send_response(204)
                self.end_headers()

        server = ThreadingHTTPServer(("127.0.0.1", 0), Receiver)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        self.addCleanup(server.server_close)
        self.url = f"http://127.0.0.1:{server.server_address[1]}/hook"

    def test_no_url_means_no_notifier(self):
        with mock.patch.dict(os.environ):
            os.environ.pop("DGXQ_WEBHOOK_URL", None)
            self.assertIsNone(webhook.notifier())

    def test_alerts_are_posted_and_info_is_not(self):
        self.store.on_event = webhook.notifier(self.url)
        self.store.add_event("info", "quiet", "not sent")
        self.store.add_event("alert", "thermal_pause", "job 3 paused at 95 C")
        wait_for(lambda: self.received)
        self.assertEqual([p["event"]["kind"] for p in self.received], ["thermal_pause"])

    def test_a_dead_receiver_never_breaks_the_write(self):
        self.store.on_event = webhook.notifier("http://127.0.0.1:1/nowhere")
        event = self.store.add_event("alert", "boom", "still recorded")
        self.assertTrue(event)
        self.assertEqual(self.store.events()[0]["message"], "still recorded")


class MemoryFitTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.fake = FakeOllama().start()
        self.addCleanup(self.fake.stop)
        self.box.set_env({"DGXQ_OLLAMA_URLS": self.fake.url})

    def test_a_model_larger_than_available_memory_is_refused(self):
        self.box.meminfo(available_mb=32 * 1024)
        job = self.store.submit(argv=["true"], label="big", model="qwen3.5:122b")
        ok, reason = self.worker.admit(self.store.get(job))
        self.assertFalse(ok)
        self.assertIn("qwen3.5:122b needs", reason)

    def test_a_model_that_fits_is_admitted(self):
        self.box.meminfo(available_mb=64 * 1024)
        job = self.store.submit(argv=["true"], label="small", model="small:1b")
        self.assertEqual(self.worker.admit(self.store.get(job)), (True, None))

    def test_a_model_already_resident_needs_no_room(self):
        self.box.meminfo(available_mb=1024)
        self.fake.resident["qwen3.5:122b"] = 80 * 2**30
        job = self.store.submit(argv=["true"], label="warm", model="qwen3.5:122b")
        self.assertEqual(self.worker.admit(self.store.get(job)), (True, None))


if __name__ == "__main__":
    unittest.main()
