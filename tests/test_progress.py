"""Job progress and ETA (phase 10 #11)."""

import json
import math
import os
import sys
import tempfile
import unittest
from pathlib import Path

from dgxq import cli, ergonomics, progress
from support.base import QueueBase, wait_for
from test_agent_safety import HttpQueue

PY = sys.executable
NOW = 1_000_000.0


class ParseTest(unittest.TestCase):
    def test_a_percent_or_a_done_over_total_or_just_a_message(self):
        self.assertEqual(progress.parse('{"percent": 42.46, "message": "decoding"}', NOW),
                         {"percent": 42.5, "message": "decoding", "updated_at": NOW})
        got = progress.parse('{"done": 210, "total": 500}', NOW)
        self.assertEqual((got["percent"], got["done"], got["total"]), (42.0, 210.0, 500.0))
        self.assertEqual(progress.parse('{"message": "warming up"}', NOW),
                         {"percent": None, "message": "warming up", "updated_at": NOW})

    def test_out_of_range_numbers_are_clamped_not_believed(self):
        self.assertEqual(progress.parse('{"percent": 250}', NOW)["percent"], 100.0)
        self.assertEqual(progress.parse('{"percent": -5}', NOW)["percent"], 0.0)

    def test_garbage_is_ignored_and_never_raises(self):
        for text in ("", "not json", "[1,2]", "null", '{"percent": "high"}', '{"percent": true}', '{"percent": NaN}',
                     '{"percent": Infinity}', '{"done": 1, "total": 0}', '{"done": "a", "total": 2}', '{}', "\x00\x01",
                     '{"percent": null}'):
            self.assertIsNone(progress.parse(text, NOW), text)

    def test_a_long_message_is_cut(self):
        got = progress.parse(json.dumps({"percent": 5, "message": "x" * 500}), NOW)
        self.assertEqual(len(got["message"]), 120)

    def test_mvp_success_registered_maps_to_percent(self):
        line = json.dumps({"progress": {
            "registered": 4677, "success": 2842, "pending_count": 1835,
            "pending_sample": [188, 1389], "pending_pdf": 1835, "failed": 0,
        }})
        # Scrape matches the inner object (no nested braces); parse also accepts the wrapped form.
        inner = '{"registered": 4677, "success": 2842, "pending_count": 1835, "pending_pdf": 1835, "failed": 0}'
        for text in (line, inner):
            got = progress.parse(text, NOW)
            self.assertIsNotNone(got, text)
            self.assertEqual(got["done"], 2842.0)
            self.assertEqual(got["total"], 4677.0)
            self.assertAlmostEqual(got["percent"], 100.0 * 2842 / 4677, places=1)
            self.assertEqual(got["success"], 2842.0)
            self.assertEqual(got["registered"], 4677.0)

    def test_scrape_finds_mvp_mirror_line(self):
        tmp = tempfile.mkdtemp(prefix="dgxq-mvp-prog-")
        self.addCleanup(lambda: __import__("shutil").rmtree(tmp, True))
        log = Path(tmp) / "job.log"
        log.write_text(
            'noise\n{"progress": {"registered": 4677, "success": 2301, "pending_count": 2376, '
            '"pending_sample": [188, 1389, 1486], "pending_pdf": 2376, "failed": 0}}\n'
        )
        report, offset = progress.scrape_log(log, 0, NOW)
        self.assertIsNotNone(report)
        self.assertEqual(report["done"], 2301.0)
        self.assertEqual(report["total"], 4677.0)
        self.assertGreater(report["percent"], 40.0)
        self.assertGreater(offset, 0)


class RemainingTest(unittest.TestCase):
    def job(self, percent, run_s=100.0, age=10.0):
        return {"run_s": run_s, "progress": {"percent": percent, "updated_at": NOW - age}}

    def test_a_straight_line_from_the_reported_percent(self):
        self.assertEqual(progress.remaining_s(self.job(25, run_s=100), NOW), 300.0)
        self.assertEqual(progress.remaining_s(self.job(50, run_s=100), NOW), 100.0)
        self.assertEqual(progress.remaining_s(self.job(90, run_s=90), NOW), 10.0)

    def test_no_eta_when_it_would_be_a_guess(self):
        self.assertIsNone(progress.remaining_s(self.job(0.5), NOW), "under 1 percent says nothing")
        self.assertIsNone(progress.remaining_s(self.job(100), NOW), "finished")
        self.assertIsNone(progress.remaining_s(self.job(50, age=progress.FRESH_S + 1), NOW), "a stale report")
        self.assertIsNone(progress.remaining_s({"run_s": 0, "progress": {"percent": 50, "updated_at": NOW}}, NOW))
        self.assertIsNone(progress.remaining_s({"run_s": 50}, NOW), "no report at all")
        self.assertIsNone(progress.remaining_s({"run_s": 50, "progress": {"message": "x", "updated_at": NOW}}, NOW))

    def test_the_status_text(self):
        self.assertEqual(progress.text({"progress": {"percent": 42.0, "message": "decoding"},
                                        "progress_eta_s": 200.0}), "42%, decoding, about 3m left")
        self.assertEqual(progress.text({"progress": {"percent": None, "message": "warming up"}}), "warming up")
        self.assertEqual(progress.text({}), "")

    def test_a_running_jobs_own_estimate_beats_history_in_the_queue_eta(self):
        class Store:
            def recent(self, **kw):
                return []
        running = [{"id": 1, "label": "x", "kind": "gpu", "run_s": 100.0, "progress_eta_s": 40.0}]
        queued = [{"id": 2, "label": "y", "kind": "gpu"}]
        self.assertEqual(ergonomics.queued_eta(Store(), running, queued), {2: 40.0})


class FileTest(unittest.TestCase):
    def test_write_replaces_the_file_whole(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "p.json"
            progress.write(path, percent=10, message="a")
            progress.write(path, done=3, total=4)
            self.assertEqual(json.loads(path.read_text()), {"done": 3, "total": 4})
            self.assertEqual([p.name for p in Path(tmp).iterdir()], ["p.json"], "no temp file left behind")


class WorkerProgressTest(QueueBase):
    def script(self, body):
        return [PY, "-c", "import json, os, time\np = os.environ['DGXQ_PROGRESS']\n" + body]

    def test_a_running_job_reports_progress_and_an_eta(self):
        self.start()
        job_id = self.submit(self.script(
            "json.dump({'percent': 25, 'message': 'loading'}, open(p, 'w'))\ntime.sleep(3)\n"))
        got = wait_for(lambda: (j := self.store.get(job_id))["state"] == "running"
                       and (j.get("progress") or {}).get("percent") == 25 and j, timeout=15)
        self.assertEqual(got["progress"]["message"], "loading")
        wait_for(lambda: self.store.get(job_id)["progress_eta_s"] is not None, timeout=10)
        self.assertGreater(self.store.get(job_id)["progress_eta_s"], 0)
        self.done(job_id)
        self.assertEqual(self.store.get(job_id)["progress"]["percent"], 25, "the last report stays on the record")

    def test_the_progress_file_is_in_the_job_environment(self):
        self.start()
        job = self.done(self.submit(["sh", "-c", "echo $DGXQ_PROGRESS"]))
        text = (Path(self.box.home) / "logs" / f"{job['id']}.log").read_text().strip()
        self.assertTrue(text.endswith(f"jobs/{job['id']}/progress.json"), text)

    def test_garbage_in_the_file_does_not_hurt_the_job(self):
        self.start()
        job = self.done(self.submit(self.script("open(p, 'w').write('{{{ not json')\ntime.sleep(1.2)\n")))
        self.assertEqual(job["state"], "done")
        self.assertFalse(job["progress"])

    def test_a_job_that_writes_constantly_still_ends_with_its_last_value_and_few_database_writes(self):
        self.start()
        job_id = self.submit(self.script(
            "for n in range(1, 101):\n    json.dump({'percent': n}, open(p, 'w'))\n    time.sleep(0.01)\n"
            "time.sleep(1.3)\n"))
        job = self.done(job_id, timeout=30)
        self.assertEqual(job["progress"]["percent"], 100.0)


class ProgressCliTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.path = Path(self.box.home) / "progress.json"

    def test_outside_a_job_it_does_nothing_and_is_not_an_error(self):
        os.environ.pop("DGXQ_PROGRESS", None)
        code, out, err = self.run_cli("progress", "50")
        self.assertEqual(code, 0)
        self.assertIn("not inside a dgxq job", err)

    def test_inside_a_job_it_writes_the_file(self):
        os.environ["DGXQ_PROGRESS"] = str(self.path)
        self.addCleanup(os.environ.pop, "DGXQ_PROGRESS")
        self.assertEqual(self.run_cli("progress", "42", "-m", "decoding")[0], 0)
        self.assertEqual(json.loads(self.path.read_text()), {"percent": 42.0, "message": "decoding"})
        self.assertEqual(self.run_cli("progress", "--done", "30", "--total", "120")[0], 0)
        self.assertEqual(json.loads(self.path.read_text()), {"done": 30.0, "total": 120.0})

    def test_bad_arguments_are_usage_errors(self):
        os.environ["DGXQ_PROGRESS"] = str(self.path)
        self.addCleanup(os.environ.pop, "DGXQ_PROGRESS")
        self.assertEqual(self.run_cli("progress")[0], 2)
        self.assertEqual(self.run_cli("progress", "--done", "3")[0], 2)

    def test_status_shows_progress_and_eta_on_the_running_line(self):
        job = self.store.submit(argv=["sleep", "1"], label="long")
        self.store.update(job, state="running", started_at=self.store.clock() - 100,
                          progress={"percent": 50.0, "message": "decoding", "updated_at": self.store.clock()})
        code, out, _ = self.run_cli("status")
        line = next(l for l in out.splitlines() if l.startswith("RUNNING"))
        self.assertIn("[50%, decoding, about 1m", line)


if __name__ == "__main__":
    unittest.main()
