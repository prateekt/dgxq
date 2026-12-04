"""Stage timers (phase 10 #4): marks, per-stage numbers, and the worker wiring."""

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

from dgxq import stages
from support.base import QueueBase, wait_for
from test_notify import HttpQueue

MARKER = ("import os,json,time\n"
          "f=os.environ['DGXQ_STAGE_FILE']\n"
          "def w(n): open(f,'a').write(json.dumps({'stage':n,'ts':time.time()})+'\\n')\n"
          "w('load'); time.sleep(1.2); w('decode'); time.sleep(1.2)\n")


class MarkTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.path = Path(self.dir.name) / "stages.jsonl"

    def test_mark_appends_one_json_line(self):
        self.assertTrue(stages.mark("load", str(self.path), now=100.0))
        self.assertTrue(stages.mark("decode", str(self.path), now=105.5))
        self.assertEqual([json.loads(l) for l in self.path.read_text().splitlines()],
                         [{"stage": "load", "ts": 100.0}, {"stage": "decode", "ts": 105.5}])

    def test_outside_a_job_there_is_nowhere_to_write(self):
        old = os.environ.pop("DGXQ_STAGE_FILE", None)
        self.addCleanup(lambda: os.environ.__setitem__("DGXQ_STAGE_FILE", old) if old else None)
        self.assertFalse(stages.mark("load"))

    def test_reading_survives_garbage_and_a_torn_last_line(self):
        self.path.write_text('{"stage":"b","ts":20}\nnot json\n{"stage":"a","ts":10}\n{"stage":"","ts":5}\n'
                             '{"nope":1}\n{"stage":"torn","ts"')
        self.assertEqual([m["stage"] for m in stages.read_marks(self.path)], ["a", "b"])

    def test_a_missing_file_is_no_marks(self):
        self.assertEqual(stages.read_marks(self.path), [])


class ComputeTest(unittest.TestCase):
    def samples(self, start, end, power=100.0, util=90, mem=50000.0, step=1.0):
        out, t = [], start
        while t < end:
            out.append({"ts": t, "power_w": power(t) if callable(power) else power, "util": util,
                        "mem_avail_mb": mem(t) if callable(mem) else mem})
            t += step
        return out

    def test_each_stage_runs_to_the_next_mark_and_the_last_to_the_end(self):
        rows = stages.compute([{"stage": "load", "ts": 100}, {"stage": "decode", "ts": 130}], [], 100, 160)
        self.assertEqual([(r["stage"], r["duration_s"]) for r in rows], [("load", 30.0), ("decode", 30.0)])
        self.assertEqual([r["share"] for r in rows], [0.5, 0.5])

    def test_time_before_the_first_mark_is_its_own_stage_when_it_matters(self):
        rows = stages.compute([{"stage": "a", "ts": 110}], [], 100, 120)
        self.assertEqual([r["stage"] for r in rows], [stages.LEAD, "a"])
        rows = stages.compute([{"stage": "a", "ts": 100.2}], [], 100, 120)
        self.assertEqual([r["stage"] for r in rows], ["a"], "a fraction of a second is not a stage")

    def test_marks_outside_the_run_are_clamped_or_dropped(self):
        rows = stages.compute([{"stage": "early", "ts": 50}, {"stage": "late", "ts": 500}], [], 100, 160)
        self.assertEqual([(r["stage"], r["start"], r["duration_s"]) for r in rows], [("early", 100.0, 60.0)])

    def test_power_energy_and_peak_ram_are_per_stage(self):
        marks = [{"stage": "load", "ts": 100}, {"stage": "decode", "ts": 120}]
        smp = self.samples(100, 140, power=lambda t: 50.0 if t < 120 else 150.0,
                           mem=lambda t: 100000.0 if t < 120 else 60000.0)
        rows = {r["stage"]: r for r in stages.compute(marks, smp, 100, 140, ram_start_mb=100000.0)}
        self.assertEqual((rows["load"]["avg_power_w"], rows["decode"]["avg_power_w"]), (50.0, 150.0))
        self.assertEqual(rows["decode"]["max_power_w"], 150.0)
        self.assertEqual(rows["load"]["energy_wh"], round(50.0 * 20 / 3600, 4))
        self.assertEqual((rows["load"]["peak_ram_mb"], rows["decode"]["peak_ram_mb"]), (0.0, 40000.0))
        self.assertEqual(rows["decode"]["avg_busy_power_w"], 150.0)

    def test_a_stage_with_no_samples_has_no_power_rather_than_a_guess(self):
        rows = stages.compute([{"stage": "blink", "ts": 100}], [], 100, 101)
        self.assertEqual((rows[0]["avg_power_w"], rows[0]["energy_wh"], rows[0]["peak_ram_mb"]), (None, None, None))

    def test_a_repeated_name_is_a_separate_stage_each_time(self):
        marks = [{"stage": "step", "ts": 100}, {"stage": "eval", "ts": 110}, {"stage": "step", "ts": 120}]
        rows = stages.compute(marks, [], 100, 130)
        self.assertEqual([r["stage"] for r in rows], ["step", "eval", "step"])

    def test_an_empty_or_inverted_run_has_no_stages(self):
        self.assertEqual(stages.compute([{"stage": "a", "ts": 1}], [], 10, 10), [])
        self.assertEqual(stages.compute([{"stage": "a", "ts": 1}], [], 10, 5), [])


class WorkerStagesTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.box.smi_state.update({"power_w": 40.0, "util": 80, "apps": [], "throttle": "0x0"})
        self.box.save_smi()
        self.box.set_env({"DGXQ_BENCH_SAMPLE_S": "0.1"})

    def run_marking(self, **kw):
        self.start()
        return self.done(self.submit([sys.executable, "-c", MARKER], **kw), timeout=60)

    def test_a_timed_job_gets_per_stage_time_power_and_ram(self):
        job = self.run_marking(timed=True)
        self.assertEqual(job["state"], "done", {k: job.get(k) for k in ("state", "reason")})
        rows = job["metrics"]["stages"]
        self.assertEqual([r["stage"] for r in rows][-2:], ["load", "decode"])
        by = {r["stage"]: r for r in rows}
        for name in ("load", "decode"):
            self.assertAlmostEqual(by[name]["duration_s"], 1.2, delta=0.5)
            self.assertEqual(by[name]["avg_power_w"], 40.0)
            self.assertGreater(by[name]["samples"], 0)
        self.assertNotIn("_samples", job["metrics"], "the raw samples are not stored")

    def test_a_bench_gets_its_stage_power_from_the_recorded_samples(self):
        self.box.set_env({"DGXQ_BASELINE_S": "0.2", "DGXQ_BENCH_WAIT_S": "1"})
        job = self.run_marking(kind="bench")
        self.assertEqual(job["state"], "done", {k: job.get(k) for k in ("state", "reason")})
        by = {r["stage"]: r for r in job["metrics"]["stages"]}
        self.assertEqual(by["decode"]["avg_power_w"], 40.0)

    def test_an_untimed_job_still_gets_stage_times_without_power(self):
        job = self.run_marking()
        by = {r["stage"]: r for r in job["metrics"]["stages"]}
        self.assertAlmostEqual(by["load"]["duration_s"], 1.2, delta=0.5)
        self.assertIsNone(by["load"]["avg_power_w"])

    def test_a_job_that_marks_nothing_has_no_stage_section(self):
        self.start()
        job = self.done(self.submit(["true"]))
        self.assertNotIn("stages", job["metrics"])

    def test_every_job_is_told_where_to_write_its_marks(self):
        self.start()
        job_id = self.submit(["sh", "-c", 'echo "$DGXQ_STAGE_FILE" > "$DGXQ_JOB_DIR/where.txt"'])
        job = self.done(job_id)
        where = (Path(job["job_dir"]) / "where.txt").read_text().strip()
        self.assertEqual(where, str(Path(job["job_dir"]) / "stages.jsonl"))


class StageCommandTest(HttpQueue):
    def test_dgxq_stage_writes_the_mark_for_the_job(self):
        path = Path(self.box.home) / "stages.jsonl"
        self.box.set_env({"DGXQ_STAGE_FILE": str(path)})
        code, _, _ = self.run_cli("stage", "warmup")
        self.assertEqual(code, 0)
        self.assertEqual([m["stage"] for m in stages.read_marks(path)], ["warmup"])

    def test_outside_a_job_it_is_a_quiet_no_op_so_the_same_script_runs_anywhere(self):
        self.box.set_env({"DGXQ_STAGE_FILE": ""})
        code, _, err = self.run_cli("stage", "warmup")
        self.assertEqual(code, 0)
        self.assertIn("not inside a dgxq job", err)

    def test_an_unwritable_file_is_reported(self):
        code, _, err = self.run_cli("stage", "x", "--file", "/nonexistent-dir/stages.jsonl")
        self.assertEqual(code, 1)
        self.assertIn("cannot write", err)


if __name__ == "__main__":
    unittest.main()
