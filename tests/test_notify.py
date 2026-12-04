"""Notifications, `dgxq last` and the away digest (phase 10 #3)."""

import json
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

from dgxq import notify, webhook
from support.base import QueueBase, wait_for
from test_agent_safety import HttpQueue

NOW = 1_800_000_000.0


class Receiver:
    """A real HTTP endpoint that records what the webhook posts."""

    def __init__(self):
        self.posts = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                outer.posts.append({"headers": dict(self.headers), "body": body})
                self.send_response(200)
                self.end_headers()

            def log_message(self, *a):
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/hook"

    def stop(self):
        self.server.shutdown()
        self.server.server_close()

    def kinds(self):
        out = []
        for p in self.posts:
            try:
                out.append(json.loads(p["body"])["event"]["kind"])
            except (ValueError, KeyError):
                out.append(None)
        return out


class FakeClockBase(QueueBase):
    def setUp(self):
        super().setUp()
        self.t = NOW
        self.store.clock = lambda: self.t

    def finished_job(self, label="j", owner="me", state="done", exit_code=0, run_s=10.0, wait_s=2.0,
                     metrics=None, reason=None, tail=None, kind="gpu", ended=None, **kw):
        job_id = self.store.submit(argv=["true"], label=label, owner=owner, kind=kind, **kw)
        ended = self.t if ended is None else ended
        self.store.update(job_id, queued_at=ended - run_s - wait_s)
        self.store.update(job_id, state="running", started_at=ended - run_s)
        if metrics:
            self.store.set_metrics(job_id, metrics)
        self.store.finish(job_id, state, exit_code, reason, reason_tail=tail, ended_at=ended)
        return job_id


class FinishEventsTest(FakeClockBase):
    def kinds(self, **kw):
        return [e["kind"] for e in self.store.events(limit=100)]

    def event(self, kind):
        return next(e for e in self.store.events(limit=100) if e["kind"] == kind)

    def test_a_finished_job_records_what_happened_and_who_asked(self):
        job_id = self.finished_job(label="train", owner="alice", run_s=42.0, wait_s=3.0, project="p")
        data = self.event("job_finished")["data"]
        self.assertEqual((data["job"], data["state"], data["owner"], data["label"], data["project"]),
                         (job_id, "done", "alice", "train", "p"))
        self.assertEqual((data["run_s"], data["queue_wait_s"], data["notify"]), (42.0, 3.0, False))
        self.assertEqual(self.event("job_finished")["severity"], "info")
        self.assertIn("job #%d train done after 42s" % job_id, self.event("job_finished")["message"])

    def test_failure_and_loss_are_warnings_with_the_reason_in_the_line(self):
        self.finished_job(label="bad", state="failed", exit_code=3, reason="OOM in step 4")
        failed = self.event("job_finished")
        self.assertEqual(failed["severity"], "warn")
        self.assertIn("(exit 3)", failed["message"])
        self.assertIn("OOM in step 4", failed["message"])
        self.finished_job(label="gone", state="lost", exit_code=None, reason="host reset while job was running")
        job_finished = [e for e in self.store.events(limit=100) if e["kind"] == "job_finished"]
        self.assertEqual(job_finished[0]["data"]["state"], "lost")  # newest first
        # warn, not alert: the paths that lose a job raise their own alert, and one incident must not page twice
        self.assertEqual(job_finished[0]["severity"], "warn")

    def test_queue_empty_fires_only_for_the_last_job_out(self):
        waiting = self.store.submit(argv=["true"], label="waiting")
        self.finished_job(label="first")
        self.assertNotIn("queue_empty", self.kinds(), "a job is still queued")
        self.store.update(waiting, state="running", started_at=self.t)
        self.store.finish(waiting, "done", 0, ended_at=self.t)
        self.assertEqual(self.kinds().count("queue_empty"), 1)
        self.assertEqual(self.event("queue_empty")["data"]["job"], waiting)

    def test_a_job_that_is_still_running_does_not_make_the_queue_empty(self):
        busy = self.store.submit(argv=["true"], label="busy")
        self.store.update(busy, state="running", started_at=self.t)
        self.finished_job(label="other")
        self.assertNotIn("queue_empty", self.kinds())

    def test_a_broken_notifier_never_breaks_finishing_a_job(self):
        def boom(event):
            raise RuntimeError("receiver exploded")

        self.store.on_event = boom
        job_id = self.finished_job(label="survives")
        self.assertEqual(self.store.get(job_id)["state"], "done")


class WebhookRoutingTest(unittest.TestCase):
    def ev(self, kind, severity="info", **data):
        return {"kind": kind, "severity": severity, "message": "m", "data": data or None}

    def test_alerts_always_go(self):
        self.assertTrue(webhook.wanted(self.ev("residue_left", "alert")))

    def test_routine_events_stay_home_unless_asked_for(self):
        self.assertFalse(webhook.wanted(self.ev("job_finished", "info", notify=False)))
        self.assertFalse(webhook.wanted(self.ev("queue_empty")))
        self.assertTrue(webhook.wanted(self.ev("queue_empty"), kinds=("queue_empty",)))
        self.assertTrue(webhook.wanted(self.ev("anything"), kinds=("*",)))

    def test_a_job_submitted_with_notify_is_always_announced(self):
        for state, severity in (("done", "info"), ("failed", "warn"), ("lost", "warn")):
            self.assertTrue(webhook.wanted(self.ev("job_finished", severity, notify=True, state=state)), state)

    def test_notify_on_another_kind_of_event_does_nothing(self):
        self.assertFalse(webhook.wanted(self.ev("clean_slate", "info", notify=True)))


class WebhookDeliveryTest(FakeClockBase):
    def setUp(self):
        super().setUp()
        self.rx = Receiver()
        self.addCleanup(self.rx.stop)

    def delivered(self, count, timeout=5.0):
        wait_for(lambda: len(self.rx.posts) >= count, timeout)

    def test_only_the_notify_job_is_announced_and_the_body_has_a_text_line(self):
        self.store.on_event = webhook.notifier(self.rx.url, kinds=[])
        self.finished_job(label="quiet")
        self.finished_job(label="loud", notify=True)
        self.delivered(1)
        time.sleep(0.3)
        self.assertEqual(len(self.rx.posts), 1)
        body = json.loads(self.rx.posts[0]["body"])
        self.assertEqual(body["event"]["data"]["label"], "loud")
        self.assertTrue(body["text"].startswith("[dgxq info] job #"), body["text"])
        self.assertIn("loud", body["text"])

    def test_a_failed_notify_job_is_announced_with_its_reason(self):
        self.store.on_event = webhook.notifier(self.rx.url, kinds=[])
        self.finished_job(label="doomed", state="failed", exit_code=1, reason="CUDA out of memory", notify=True)
        self.delivered(1)
        self.assertIn("CUDA out of memory", json.loads(self.rx.posts[0]["body"])["text"])

    def test_kinds_come_from_the_environment(self):
        self.box.set_env({"DGXQ_WEBHOOK_KINDS": "queue_empty, hold_expiring"})
        self.store.on_event = webhook.notifier(self.rx.url)
        self.finished_job(label="x")
        self.delivered(1)
        time.sleep(0.3)
        self.assertEqual(self.rx.kinds(), ["queue_empty"])

    def test_text_format_suits_ntfy(self):
        self.store.on_event = webhook.notifier(self.rx.url, kinds=[], fmt="text")
        self.store.add_event("alert", "lane_stuck", "job #9 is stuck")
        self.delivered(1)
        post = self.rx.posts[0]
        self.assertEqual(post["body"].decode(), "[dgxq alert] job #9 is stuck")
        self.assertTrue(post["headers"]["Content-Type"].startswith("text/plain"))
        self.assertEqual(post["headers"]["Title"], "dgxq lane_stuck")
        self.assertEqual(post["headers"]["Priority"], "high")

    def test_no_url_means_no_notifier(self):
        self.box.set_env({"DGXQ_WEBHOOK_URL": ""})
        self.assertIsNone(webhook.notifier())

    def test_an_unreachable_receiver_does_not_hurt_the_queue(self):
        self.rx.stop()
        self.store.on_event = webhook.notifier(self.rx.url, kinds=["*"])
        job_id = self.finished_job(label="still-fine")
        self.assertEqual(self.store.get(job_id)["state"], "done")


class TickTest(FakeClockBase):
    def kinds(self):
        return [e["kind"] for e in self.store.events(limit=100)]

    def test_hold_expiring_fires_once_when_close_to_the_end(self):
        self.store.set_hold("demo", 3600, by="prateek")
        self.assertEqual(notify.tick(self.store), [], "an hour left is not worth a message")
        self.t += 3600 - 300
        self.assertEqual(notify.tick(self.store), ["hold_expiring"])
        self.assertEqual(notify.tick(self.store), [], "once per hold")
        event = next(e for e in self.store.events() if e["kind"] == "hold_expiring")
        self.assertIn("demo", event["message"])
        self.assertIn("5m00s", event["message"])
        self.assertEqual(event["severity"], "warn")

    def test_a_new_hold_is_warned_about_again(self):
        self.store.set_hold("first", 400)
        self.assertEqual(notify.tick(self.store), ["hold_expiring"])
        self.store.release_hold()
        self.t += 10
        self.store.set_hold("second", 400)
        self.assertEqual(notify.tick(self.store), ["hold_expiring"])

    def test_a_job_that_cannot_start_for_no_reason_is_a_stuck_lane_alert(self):
        job_id = self.store.submit(argv=["true"], label="starved")
        self.assertEqual(notify.tick(self.store), [], "it has only just been queued")
        self.t += 301
        self.assertEqual(notify.tick(self.store), ["lane_stuck"])
        event = next(e for e in self.store.events() if e["kind"] == "lane_stuck")
        self.assertEqual(event["severity"], "alert")
        self.assertEqual(event["data"]["job"], job_id)
        self.assertEqual(notify.tick(self.store), [], "the same job is not reported again")

    def test_a_second_stuck_job_is_reported_when_the_first_is_gone(self):
        first = self.store.submit(argv=["true"], label="a")
        self.t += 400
        notify.tick(self.store)
        self.store.request_cancel(first)
        self.store.submit(argv=["true"], label="b")
        self.t += 400
        self.assertEqual(notify.tick(self.store), ["lane_stuck"])

    def test_waiting_for_a_good_reason_is_not_stuck(self):
        self.store.submit(argv=["true"], label="queued")
        self.t += 1000
        busy = self.store.submit(argv=["true"], label="busy")
        self.store.update(busy, state="running", started_at=self.t)
        self.assertEqual(notify.tick(self.store), [], "something is running")
        self.store.finish(busy, "done", 0)
        self.store.set_hold("person", 3600)
        self.assertEqual(notify.tick(self.store), [], "a person holds the box")
        self.store.release_hold()
        self.store.set_control("paused")
        self.assertEqual(notify.tick(self.store), [], "the queue is paused on purpose")
        self.store.set_control("open")
        self.assertEqual(notify.tick(self.store, quarantined=True), [], "quarantined after a crash loop")
        self.assertEqual(notify.tick(self.store), ["lane_stuck"], "and with none of that, it is stuck")

    def test_a_job_behind_an_unfinished_dependency_is_not_stuck(self):
        dep = self.store.submit(argv=["true"], label="dep")
        self.store.update(dep, state="running", started_at=self.t)
        child = self.store.submit(argv=["true"], label="child", after_ids=[dep])
        self.t += 1000
        self.store.finish(dep, "failed", 1)  # nothing running now, but the child's dependency did not succeed
        self.assertEqual(notify.stuck_job(self.store, self.t), None)
        self.assertIsNotNone(self.store.get(child))


class DigestTest(FakeClockBase):
    def digest(self, hours=12, **kw):
        return notify.digest(self.store, self.t - hours * 3600, **kw)

    def test_counts_owners_run_time_and_the_longest_wait(self):
        self.finished_job(owner="alice", run_s=100, wait_s=5)
        self.finished_job(owner="alice", state="failed", exit_code=2, run_s=50, wait_s=600, reason="boom")
        self.finished_job(owner="bob", run_s=30, wait_s=1)
        self.finished_job(owner="bob", state="cancelled", exit_code=None, run_s=1, wait_s=1)
        d = self.digest()
        t = d["totals"]
        self.assertEqual((t["jobs"], t["done"], t["failed"], t["cancelled"], t["lost"]), (4, 2, 1, 1, 0))
        self.assertEqual(t["run_s"], 181.0)
        self.assertEqual(t["max_queue_wait_s"], 600.0)
        self.assertEqual(d["by_owner"]["alice"]["jobs"], 2)
        self.assertEqual(d["by_owner"]["alice"]["run_s"], 150.0)
        self.assertEqual(d["by_owner"]["bob"]["cancelled"], 1)

    def test_the_window_is_by_when_a_job_ended_not_when_it_was_queued(self):
        self.finished_job(label="old", ended=self.t - 20 * 3600)
        self.finished_job(label="long", run_s=15 * 3600, wait_s=0, ended=self.t - 3600)  # queued 16h ago
        d = self.digest()
        self.assertEqual(d["totals"]["jobs"], 1)

    def test_owner_filter_narrows_jobs_but_not_alerts_about_the_box(self):
        self.finished_job(owner="alice")
        self.finished_job(owner="bob")
        self.store.add_event("alert", "residue_left", "job 1 left 2 GB behind")
        d = self.digest(owner="alice")
        self.assertEqual(d["totals"]["jobs"], 1)
        self.assertEqual([a["kind"] for a in d["attention"]], ["residue_left"])

    def test_failures_carry_the_reason_and_the_last_line_of_output(self):
        self.finished_job(label="trainer", state="failed", exit_code=1, reason="exit 1",
                          tail="step 1\nstep 2\n\nRuntimeError: CUDA error\n\n")
        self.finished_job(label="vanished", state="lost", exit_code=None, reason="host reset")
        failures = self.digest()["failures"]
        self.assertEqual([f["label"] for f in failures], ["trainer", "vanished"])
        self.assertEqual(failures[0]["last_line"], "RuntimeError: CUDA error")
        self.assertEqual(failures[1]["state"], "lost")

    def test_benchmarks_report_validity_and_why_not(self):
        self.finished_job(label="good", kind="bench", metrics={"bench": {"valid": True, "invalid_reasons": []}})
        self.finished_job(label="bad", kind="bench", metrics={"bench": {
            "valid": False, "invalid_reasons": ["foreign GPU process python (pid 7)", "thermal_limited"]}})
        b = self.digest()["benches"]
        self.assertEqual((b["total"], b["valid"]), (2, 1))
        self.assertEqual(b["invalid"][0]["label"], "bad")
        self.assertEqual(len(b["invalid"][0]["reasons"]), 2)

    def test_measured_energy_is_power_times_time_over_the_sampled_jobs_only(self):
        self.finished_job(run_s=3600, metrics={"power": {"avg_power_w": 100.0}})
        self.finished_job(run_s=1800, metrics={"power": {"avg_power_w": 200.0}})
        self.finished_job(run_s=9999)  # no power samples: not guessed
        e = self.digest()["energy"]
        self.assertEqual(e["jobs"], 2)
        self.assertEqual(e["measured_wh"], 200.0)

    def test_attention_groups_warnings_and_alerts_and_counts_the_rest_as_activity(self):
        for _ in range(3):
            self.store.add_event("alert", "unload_failed", "could not unload llama")
        self.store.add_event("warn", "thermal_pause", "paused at 91 C")
        self.store.add_event("info", "job_adopted", "job 5 adopted")
        self.store.add_event("info", "job_adopted", "job 6 adopted")
        d = self.digest()
        first = d["attention"][0]
        self.assertEqual((first["kind"], first["count"], first["severity"]), ("unload_failed", 3, "alert"))
        self.assertEqual([a["kind"] for a in d["attention"]], ["unload_failed", "thermal_pause"])
        self.assertEqual(d["activity"], {"job_adopted": 2})

    def test_routine_events_do_not_flood_the_digest(self):
        self.finished_job()
        d = self.digest()
        self.assertNotIn("job_finished", d["activity"])
        self.assertNotIn("queue_empty", d["activity"])

    def test_holds_and_the_state_of_the_box_now(self):
        self.store.set_hold("demo for the board", 3600, by="prateek")
        queued = self.store.submit(argv=["true"], label="q")
        d = self.digest()
        self.assertIn("demo for the board", d["holds"][0]["message"])
        self.assertEqual(d["now"]["queued"], 1)
        self.assertEqual(d["now"]["hold"]["reason"], "demo for the board")
        self.assertIsNotNone(queued)

    def test_an_empty_window_is_still_a_valid_digest(self):
        d = self.digest()
        self.assertEqual(d["totals"]["jobs"], 0)
        self.assertEqual((d["failures"], d["attention"], d["energy"]["jobs"]), ([], [], 0))


class ParseSinceTest(unittest.TestCase):
    def test_units(self):
        for text, secs in (("90s", 90), ("30m", 1800), ("8h", 28800), ("2d", 172800), ("1w", 604800), ("45", 45)):
            self.assertEqual(notify.parse_since(text, now=1_000_000.0), 1_000_000.0 - secs, text)

    def test_nonsense_is_a_clear_error(self):
        for text in ("soon", "-5h", "0", "h"):
            with self.assertRaises(ValueError, msg=text):
                notify.parse_since(text)


class HttpSurfaceTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.finished = []

    def finish_one(self, owner="me", state="done", **kw):
        job_id = self.store.submit(argv=["true"], label=kw.pop("label", "j"), owner=owner, **kw)
        self.store.claim(job_id)
        self.store.finish(job_id, state, 0 if state == "done" else 1, None if state == "done" else "it broke")
        return job_id

    def test_events_hide_routine_traffic_by_default_and_all_shows_it(self):
        self.finish_one()
        self.store.add_event("alert", "residue_left", "left behind")
        status, body, _ = self.call("GET", "/v1/events?limit=50")
        kinds = [e["kind"] for e in body["events"]]
        self.assertEqual(status, 200)
        self.assertIn("residue_left", kinds)
        self.assertNotIn("job_finished", kinds)
        _, everything, _ = self.call("GET", "/v1/events?limit=50&all=1")
        self.assertIn("job_finished", [e["kind"] for e in everything["events"]])

    def test_routine_events_cannot_push_alerts_out_of_the_limit(self):
        self.store.add_event("alert", "residue_left", "old alert")
        for _ in range(30):
            self.finish_one()
        _, body, _ = self.call("GET", "/v1/events?limit=5")
        self.assertIn("residue_left", [e["kind"] for e in body["events"]])

    def test_jobs_can_be_filtered_to_one_owner_and_to_finished(self):
        mine = self.finish_one(owner="me")
        self.finish_one(owner="you")
        queued = self.store.submit(argv=["true"], label="waiting", owner="me")
        _, body, _ = self.call("GET", "/v1/jobs?finished=1&owner=me&limit=10")
        self.assertEqual([j["id"] for j in body["jobs"]], [mine])
        _, body, _ = self.call("GET", "/v1/jobs?owner=me&limit=10")
        self.assertEqual({j["id"] for j in body["jobs"]}, {mine, queued})

    def test_submit_validates_notify_and_stores_it(self):
        status, body, _ = self.call("POST", "/v1/jobs", self.body(notify="yes"))
        self.assertEqual(status, 400)
        self.assertIn("notify", body["error"])
        status, job, _ = self.call("POST", "/v1/jobs", self.body(notify=True))
        self.assertEqual(status, 201)
        self.assertTrue(self.store.get(job["id"])["notify"])
        status, job, _ = self.call("POST", "/v1/jobs", self.body())
        self.assertFalse(self.store.get(job["id"])["notify"])

    def test_digest_endpoint_and_the_since_last_marker_per_caller(self):
        self.finish_one(label="before")
        status, report, _ = self.call("GET", "/v1/digest?since=2h&mark=1")
        self.assertEqual((status, report["totals"]["jobs"]), (200, 1))
        time.sleep(0.05)
        self.finish_one(label="after")
        _, report, _ = self.call("GET", "/v1/digest?since=last")
        self.assertEqual(report["totals"]["jobs"], 1, "only what finished since the marked digest")
        _, report, _ = self.call("GET", "/v1/digest?since=2h")
        self.assertEqual(report["totals"]["jobs"], 2, "the marker is only used by since=last")

    def test_digest_rejects_an_unreadable_window(self):
        status, body, _ = self.call("GET", "/v1/digest?since=whenever")
        self.assertEqual(status, 400)
        self.assertIn("whenever", body["error"])


class CliTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.box.set_env({"DGXQ_OWNER": "me"})

    def finish_one(self, owner="me", state="done", label="j", metrics=None, tail=None, reason=None):
        job_id = self.store.submit(argv=["true"], label=label, owner=owner, project="proj")
        self.store.claim(job_id)
        if metrics:
            self.store.set_metrics(job_id, metrics)
        self.store.finish(job_id, state, 0 if state == "done" else 7, reason, reason_tail=tail)
        return job_id

    def test_last_with_no_jobs_says_so_and_exits_66(self):
        code, out, _ = self.run_cli("last")
        self.assertEqual(code, 66)
        self.assertIn("no finished jobs", out)

    def test_last_shows_my_most_recent_job_not_someone_elses(self):
        self.finish_one(label="mine-old")
        mine = self.finish_one(label="mine-new")
        self.finish_one(owner="you", label="theirs")
        code, out, _ = self.run_cli("last")
        self.assertEqual(code, 0)
        self.assertIn(f"DONE #{mine} mine-new", out)
        self.assertNotIn("theirs", out)
        self.assertNotIn("mine-old", out)
        code, out, _ = self.run_cli("last", "--all")
        self.assertIn("theirs", out)

    def test_last_explains_a_failure_and_shows_power_and_bench_verdict(self):
        self.finish_one(label="flaky", state="failed", reason="exit 7", tail="loading\nValueError: bad shape\n",
                        metrics={"power": {"avg_power_w": 61.5, "max_power_w": 80.0, "avg_busy_power_w": 70.2},
                                 "bench": {"valid": False, "invalid_reasons": ["box not quiet at start"]}})
        code, out, _ = self.run_cli("last")
        self.assertIn("FAILED #", out)
        self.assertIn("(exit 7)", out)
        self.assertIn("reason: exit 7", out)
        self.assertIn("last output: ValueError: bad shape", out)
        self.assertIn("power avg 61.5 W, max 80 W, busy avg 70.2 W", out)
        self.assertIn("bench: INVALID", out)
        self.assertIn("box not quiet at start", out)

    def test_last_json_and_count(self):
        for i in range(3):
            self.finish_one(label=f"j{i}")
        code, out, _ = self.run_cli("last", "-n", "2", "--json")
        self.assertEqual([j["label"] for j in json.loads(out)], ["j2", "j1"])

    def test_digest_prints_a_readable_summary(self):
        self.finish_one(label="ok")
        self.finish_one(label="broken", state="failed", reason="exit 7", tail="Traceback\nKeyError: x\n")
        self.store.add_event("alert", "residue_left", "job 2 left 3 GB behind")
        code, out, _ = self.run_cli("digest", "--since", "1h")
        self.assertEqual(code, 0)
        self.assertIn("2 jobs: 1 done, 1 failed", out)
        self.assertIn("failures:", out)
        self.assertIn("broken failed (exit 7)", out)
        self.assertIn("last output: KeyError: x", out)
        self.assertIn("needs a look:", out)
        self.assertIn("residue_left x1", out)
        self.assertIn("now: 0 running, 0 queued", out)

    def test_digest_mine_leaves_out_other_owners(self):
        self.finish_one(label="mine")
        self.finish_one(owner="you", label="theirs", state="failed")
        _, out, _ = self.run_cli("digest", "--since", "1h", "--mine")
        self.assertIn("1 jobs: 1 done, 0 failed", out)
        self.assertNotIn("theirs", out)

    def test_digest_with_nothing_to_report(self):
        _, out, _ = self.run_cli("digest")
        self.assertIn("no jobs finished in this window", out)

    def test_digest_bad_window_is_a_usage_error(self):
        code, _, err = self.run_cli("digest", "--since", "whenever")
        self.assertNotEqual(code, 0)

    def test_submit_notify_reaches_the_job_record(self):
        code, out, _ = self.run_cli("submit", "--notify", "--json", "-l", "n", "--", "true")
        self.assertEqual(code, 0)
        self.assertTrue(self.store.get(json.loads(out)["id"])["notify"])

    def test_events_all_flag(self):
        self.finish_one()
        _, plain, _ = self.run_cli("events")
        _, everything, _ = self.run_cli("events", "--all")
        self.assertNotIn("job_finished", plain)
        self.assertIn("job_finished", everything)


class WorkerIntegrationTest(HttpQueue):
    def test_a_real_job_ends_with_one_webhook_for_a_notify_job_and_none_for_a_plain_one(self):
        rx = Receiver()
        self.addCleanup(rx.stop)
        self.store.on_event = webhook.notifier(rx.url, kinds=[])
        self.start()
        plain = self.submit(["true"], label="plain")
        self.done(plain)
        loud = self.submit(["sh", "-c", "exit 4"], label="loud", notify=True)
        self.done(loud)
        wait_for(lambda: rx.posts)
        time.sleep(0.4)
        self.assertEqual(len(rx.posts), 1)
        event = json.loads(rx.posts[0]["body"])["event"]
        self.assertEqual((event["data"]["job"], event["data"]["state"], event["data"]["exit_code"]),
                         (loud, "failed", 4))

    def test_the_scheduler_raises_time_based_events_on_its_own(self):
        self.box.set_env({"DGXQ_NOTIFY_TICK_S": "0"})
        self.store.set_hold("demo", 120)  # 120s is inside the default 600s warning window
        self.start()
        wait_for(lambda: any(e["kind"] == "hold_expiring" for e in self.store.events(limit=50)))


if __name__ == "__main__":
    unittest.main()
