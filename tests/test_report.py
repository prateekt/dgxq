"""dgxq report, compare and history (phase 10 #4)."""

import json
import unittest

from dgxq import report
from test_notify import HttpQueue

STAGES = [
    {"stage": "load", "start": 1000.0, "duration_s": 20.0, "share": 0.2, "samples": 20, "avg_power_w": 50.0,
     "max_power_w": 60.0, "avg_busy_power_w": None, "energy_wh": 0.2778, "peak_ram_mb": 20480.0},
    {"stage": "decode", "start": 1020.0, "duration_s": 80.0, "share": 0.8, "samples": 80, "avg_power_w": 150.0,
     "max_power_w": 170.0, "avg_busy_power_w": 155.0, "energy_wh": 3.3333, "peak_ram_mb": 51200.0},
]


def job(job_id=1, label="eval", state="done", run_s=100.0, wait_s=5.0, avg_w=120.0, stages=None, bench=None,
        model="llama3:70b", reason=None, tail=None, exit_code=0, **extra):
    metrics = {"phases": {"admission_s": 0.1, "reaper_s": 0.6}, "stages": STAGES if stages is None else stages}
    if avg_w is not None:
        metrics["power"] = {"samples": 100, "avg_power_w": avg_w, "max_power_w": avg_w + 20,
                            "avg_busy_power_w": avg_w + 5}
    if bench is not None:
        metrics["bench"] = bench
    metrics["reaper"] = {"unloaded": [{"url": "u", "model": model}], "processes_stopped": [],
                         "residue": {"ram": {"start_mb": 100000, "end_mb": 99900, "delta_mb": 100}}}
    base = {"id": job_id, "label": label, "owner": "alice", "project": "evals", "state": state,
            "exit_code": exit_code, "kind": "bench" if bench is not None else "gpu",
            "isolation": "strict" if bench is not None else "shared", "argv": ["python", "eval.py"],
            "queued_at": 1000.0 - wait_s, "started_at": 1000.0, "run_started_at": 1000.0,
            "ended_at": 1000.0 + run_s, "paused_s": 0, "model": model, "reason": reason, "reason_tail": tail,
            "metrics": metrics}
    base.update(extra)
    return base


class SummaryTest(unittest.TestCase):
    def test_the_numbers_a_person_compares(self):
        s = report.summary(job())
        self.assertEqual((s["run_s"], s["queue_wait_s"], s["avg_power_w"]), (100.0, 5.0, 120.0))
        self.assertEqual(s["energy_wh"], round(120 * 100 / 3600, 3))
        self.assertEqual(s["peak_ram_mb"], 51200.0, "the biggest of the stages")
        self.assertIsNone(s["bench_valid"])

    def test_no_power_means_no_energy_rather_than_zero(self):
        s = report.summary(job(avg_w=None))
        self.assertIsNone(s["energy_wh"])
        self.assertIsNone(s["avg_power_w"])

    def test_paused_time_does_not_count_as_run_time(self):
        self.assertEqual(report.summary(job(run_s=100.0, paused_s=30))["run_s"], 70.0)


class RenderTest(unittest.TestCase):
    def test_a_finished_job_reads_as_a_report(self):
        text = report.render(job())
        for expected in ("# Job #1: eval", "**DONE**", "- queue wait: 5.0s", "- run: 1m40s",
                         "average 120 W, max 140 W, busy average 125 W (100 samples)", "energy: 3.333 Wh",
                         "## Stages", "| load | 20s | 20% | 50 | 60 | 0.278 | 20.0 GB |",
                         "| decode | 1m20s | 80% | 150 | 170 | 3.333 | 50.0 GB |",
                         "Most time went to `decode` (1m20s, 80% of the run).", "## Cleanup",
                         "unloaded llama3:70b", "available RAM 99900 MB after, 100000 MB before"):
            self.assertIn(expected, text)

    def test_a_multi_line_script_stays_on_one_line_in_the_report(self):
        text = report.render(job(argv=["bash", "-lc", "python3 - <<EOF\nimport os\nprint(`x`)\nEOF"]))
        line = next(l for l in text.splitlines() if l.startswith("- command:"))
        self.assertEqual(line, "- command: `bash -lc python3 - <<EOF import os print('x') EOF`")
        long = report.render(job(argv=["echo", "a" * 500]))
        self.assertTrue(next(l for l in long.splitlines() if l.startswith("- command:")).endswith("...`"))

    def test_small_memory_is_shown_in_mb_not_as_zero_gb(self):
        self.assertEqual(report.fmt_mb(68.0), "68 MB")
        self.assertEqual(report.fmt_mb(0.0), "0 MB")
        self.assertEqual(report.fmt_mb(2048.0), "2.0 GB")
        self.assertEqual(report.fmt_mb(None), "-")

    def test_a_shared_measurement_says_so(self):
        self.assertIn("not a strict measurement", report.render(job()))

    def test_a_valid_bench_is_marked_valid_and_not_called_shared(self):
        text = report.render(job(bench={"valid": True, "invalid_reasons": []}))
        self.assertIn("VALID: quiet box", text)
        self.assertNotIn("not a strict measurement", text)

    def test_an_invalid_bench_is_loud_and_lists_every_reason(self):
        text = report.render(job(bench={"valid": False, "invalid_reasons": ["foreign GPU process", "swap grew"]}))
        self.assertIn("**INVALID**", text)
        self.assertIn("Do not report these numbers", text)
        self.assertIn("- foreign GPU process", text)
        self.assertIn("- swap grew", text)

    def test_a_failure_shows_the_reason_and_the_end_of_the_output(self):
        text = report.render(job(state="failed", exit_code=2, reason="exit 2", stages=[],
                                 tail="a\nb\nTraceback\nValueError: no\n"))
        self.assertIn("**FAILED** (exit 2): exit 2", text)
        self.assertIn("## Last output", text)
        self.assertIn("ValueError: no", text)
        self.assertNotIn("## Stages", text)

    def test_leftovers_are_called_out_as_problems(self):
        j = job()
        j["metrics"]["reaper"]["residue"]["problems"] = ["1200 MB less RAM available than before the job"]
        self.assertIn("PROBLEM: 1200 MB less RAM", report.render(j))


class CompareTest(unittest.TestCase):
    def test_delta_is_b_minus_a_and_improvement_is_labelled(self):
        a = job(1, run_s=100.0, avg_w=120.0)
        b = job(2, run_s=80.0, avg_w=150.0)
        rows = {r["key"]: r for r in report.compare(a, b)["rows"]}
        self.assertEqual((rows["run_s"]["delta"], rows["run_s"]["pct"], rows["run_s"]["verdict"]),
                         (-20.0, -20.0, "better"))
        self.assertEqual((rows["avg_power_w"]["delta"], rows["avg_power_w"]["verdict"]), (30.0, "worse"))

    def test_a_change_under_five_percent_is_not_called_better_or_worse(self):
        rows = {r["key"]: r for r in report.compare(job(1, run_s=100.0), job(2, run_s=103.0))["rows"]}
        self.assertIsNone(rows["run_s"]["verdict"])

    def test_a_metric_one_side_lacks_has_no_delta(self):
        rows = {r["key"]: r for r in report.compare(job(1), job(2, avg_w=None))["rows"]}
        self.assertIsNone(rows["avg_power_w"]["delta"])
        self.assertIsNone(rows["avg_power_w"]["verdict"])

    def test_stages_are_matched_by_name_even_when_one_side_lacks_one(self):
        slow = [{**STAGES[0], "duration_s": 40.0}, STAGES[1]]
        extra = [*STAGES, {**STAGES[1], "stage": "teardown", "duration_s": 3.0}]
        c = report.compare(job(1, stages=slow), job(2, stages=extra))
        rows = {r["stage"]: r for r in c["stages"]}
        self.assertEqual((rows["load"]["a_s"], rows["load"]["b_s"], rows["load"]["pct"]), (40.0, 20.0, -50.0))
        self.assertIsNone(rows["teardown"]["a_s"])

    def test_a_repeated_stage_is_summed(self):
        rep = [STAGES[0], STAGES[1], {**STAGES[0], "duration_s": 10.0}]
        by = report.by_stage(rep)
        self.assertEqual(by["load"]["duration_s"], 30.0)
        self.assertEqual(list(by), ["load", "decode"])

    def test_it_warns_when_the_comparison_is_not_fair(self):
        bad = job(1, bench={"valid": False, "invalid_reasons": ["x"]})
        unfinished = job(2, state="failed", exit_code=1, model="other:7b")
        notes = " | ".join(report.compare(bad, unfinished)["cautions"])
        self.assertIn("INVALID benchmark", notes)
        self.assertIn("did not finish", notes)
        self.assertIn("different models", notes)
        self.assertIn("shared box", " ".join(report.compare(job(1), job(2))["cautions"]))

    def test_the_rendered_table_reads_cleanly(self):
        text = report.render_compare(report.compare(job(1, run_s=100.0), job(2, run_s=80.0, avg_w=100.0)))
        self.assertIn("Delta is B minus A.", text)
        self.assertIn("| run time | 1m40s | 1m20s | -20.0s | -20.0% | better |", text)
        self.assertIn("| average power | 120 W | 100 W | -20 W | -16.7% | better |", text)


class HistoryTest(unittest.TestCase):
    def runs(self, run_times):
        return [job(100 - i, run_s=t) for i, t in enumerate(run_times)]  # newest first

    def test_the_latest_run_is_compared_to_the_median_of_the_earlier_ones(self):
        h = report.history(self.runs([120.0, 100.0, 90.0, 110.0]))
        self.assertEqual(h["trend"], {"median_run_s": 100.0, "latest_run_s": 120.0, "pct": 20.0})

    def test_not_enough_history_means_no_trend(self):
        self.assertIsNone(report.history(self.runs([120.0, 100.0]))["trend"])

    def test_a_failed_latest_run_has_no_trend_to_claim(self):
        runs = self.runs([5.0, 100.0, 100.0, 100.0])
        runs[0]["state"] = "failed"
        self.assertIsNone(report.history(runs)["trend"])

    def test_the_table_has_a_row_per_run(self):
        text = report.render_history("eval", report.history(self.runs([120.0, 100.0, 90.0])))
        self.assertIn("# eval: 3 runs", text)
        self.assertIn("| #100 | done | 2m00s |", text)
        self.assertIn("a median of", text)


class CliTest(HttpQueue):
    def finish(self, label="eval", run_s=2.0, avg_w=100.0, stages=None, owner="me"):
        job_id = self.store.submit(argv=["true"], label=label, owner=owner)
        self.store.claim(job_id)
        self.store.update(job_id, run_started_at=self.store.get(job_id)["started_at"])
        metrics = {"power": {"samples": 5, "avg_power_w": avg_w, "max_power_w": avg_w + 10}}
        if stages:
            metrics["stages"] = stages
        self.store.set_metrics(job_id, metrics)
        started = self.store.get(job_id)["started_at"]
        self.store.finish(job_id, "done", 0, ended_at=started + run_s)
        return job_id

    def test_report_prints_markdown_and_json(self):
        job_id = self.finish(stages=STAGES)
        code, out, _ = self.run_cli("report", str(job_id))
        self.assertEqual(code, 0)
        self.assertIn(f"# Job #{job_id}: eval", out)
        self.assertIn("## Stages", out)
        code, out, _ = self.run_cli("report", str(job_id), "--json")
        self.assertEqual(json.loads(out)["avg_power_w"], 100.0)

    def test_report_for_a_job_that_does_not_exist_is_66(self):
        code, _, _ = self.run_cli("report", "424242")
        self.assertEqual(code, 66)

    def test_compare_two_jobs(self):
        a, b = self.finish(run_s=10.0), self.finish(run_s=5.0, avg_w=80.0)
        code, out, _ = self.run_cli("compare", str(a), str(b))
        self.assertEqual(code, 0)
        self.assertIn("better", out)
        code, out, _ = self.run_cli("compare", str(a), str(b), "--json")
        self.assertEqual(json.loads(out)["b"]["id"], b)

    def test_history_is_for_one_exact_label_across_owners(self):
        for run_s in (10.0, 11.0, 12.0):
            self.finish(label="nightly", run_s=run_s, owner="someone-else")
        self.finish(label="nightly-other")
        code, out, _ = self.run_cli("history", "nightly")
        self.assertEqual(code, 0)
        self.assertIn("# nightly: 3 runs", out)
        self.assertNotIn("nightly-other", out)

    def test_history_of_an_unknown_label_is_66(self):
        code, out, _ = self.run_cli("history", "never-ran")
        self.assertEqual(code, 66)
        self.assertIn("no finished jobs labelled", out)


if __name__ == "__main__":
    unittest.main()
