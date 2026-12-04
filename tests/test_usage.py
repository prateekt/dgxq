"""The usage and energy ledger (phase 10 #10)."""

import json
import os
import unittest

from dgxq import cli, report, usage
from support.base import QueueBase
from test_agent_safety import HttpQueue

NOW = 1_800_000_000.0
H = 3600.0


class Ledger:
    """Finished jobs written straight into the store, so each figure can be worked out by hand."""

    def add(self, store, *, project="p", owner="alice", kind="gpu", hours=1.0, watts=None, state="done",
            ended_ago_h=1.0, wait_s=60.0, label="t", model=None, baseline_w=None, valid=True):
        job_id = store.submit(argv=["true"], label=label, project=project, owner=owner, kind=kind, model=model)
        ended = NOW - ended_ago_h * H
        metrics = {}
        if watts is not None:
            metrics["power"] = {"avg_power_w": watts, "samples": 100}
        if baseline_w is not None:
            metrics["bench"] = {"valid": valid, "phases": {"baseline_unloaded": {"avg_power_w": baseline_w}}}
        store.update(job_id, state=state, queued_at=ended - hours * H - wait_s, started_at=ended - hours * H,
                     ended_at=ended)
        if metrics:
            store.merge_metrics(job_id, **metrics)
        return job_id


class IdleTest(QueueBase, Ledger):
    def test_idle_power_is_the_median_of_valid_benchmark_baselines(self):
        for w in (30.0, 36.0, 33.0):
            self.add(self.store, kind="bench", watts=60, baseline_w=w)
        self.add(self.store, kind="bench", watts=60, baseline_w=99.0, valid=False)  # an invalid run says nothing
        watts, source = usage.idle_watts(self.store, NOW)
        self.assertEqual(watts, 33.0)
        self.assertIn("3 valid benchmark baselines", source)

    def test_the_environment_overrides_it_and_nothing_measured_means_none(self):
        self.assertEqual(usage.idle_watts(self.store, NOW), (None, None))
        os.environ["DGXQ_IDLE_W"] = "28.5"
        self.addCleanup(os.environ.pop, "DGXQ_IDLE_W")
        self.assertEqual(usage.idle_watts(self.store, NOW), (28.5, "DGXQ_IDLE_W"))

    def test_baselines_older_than_a_month_are_not_used(self):
        self.add(self.store, kind="bench", watts=60, baseline_w=30.0, ended_ago_h=24 * 40)
        self.assertEqual(usage.idle_watts(self.store, NOW), (None, None))


class BuildTest(QueueBase, Ledger):
    def build(self, **kw):
        return usage.build(self.store, NOW - 7 * 86400, NOW, **kw)

    def test_hours_and_energy_by_project_worked_out_by_hand(self):
        self.add(self.store, project="a", hours=2.0, watts=100.0)    # 0.200 kWh
        self.add(self.store, project="a", hours=1.0, watts=200.0)    # 0.200 kWh
        self.add(self.store, project="b", hours=0.5, watts=60.0)     # 0.030 kWh
        data = self.build()
        rows = {r["key"]: r for r in data["rows"]}
        self.assertEqual((rows["a"]["jobs"], rows["a"]["gpu_hours"], rows["a"]["energy_kwh"]), (2, 3.0, 0.4))
        self.assertEqual((rows["b"]["gpu_hours"], rows["b"]["energy_kwh"]), (0.5, 0.03))
        self.assertEqual([r["key"] for r in data["rows"]], ["a", "b"], "biggest user first")
        self.assertEqual((data["totals"]["gpu_hours"], data["totals"]["energy_kwh"]), (3.5, 0.43))

    def test_unsampled_jobs_count_as_hours_but_never_as_guessed_energy(self):
        self.add(self.store, hours=1.0, watts=100.0)
        self.add(self.store, hours=3.0)  # a plain job: no power
        data = self.build()
        row = data["rows"][0]
        self.assertEqual((row["gpu_hours"], row["measured_hours"], row["measured_share"]), (4.0, 1.0, 0.25))
        self.assertEqual(row["energy_kwh"], 0.1, "only the sampled hour has energy")

    def test_net_energy_takes_away_idle_and_never_goes_negative(self):
        os.environ["DGXQ_IDLE_W"] = "30"
        self.addCleanup(os.environ.pop, "DGXQ_IDLE_W")
        self.add(self.store, hours=2.0, watts=80.0)   # (80-30) * 2 = 0.1 kWh net
        self.add(self.store, hours=1.0, watts=20.0)   # below idle: adds nothing, does not subtract
        data = self.build()
        self.assertEqual(data["rows"][0]["net_kwh"], 0.1)
        self.assertEqual(data["rows"][0]["energy_kwh"], 0.18)
        self.assertEqual(data["idle_w"], 30.0)

    def test_without_an_idle_figure_net_energy_is_absent_not_zero(self):
        self.add(self.store, hours=1.0, watts=100.0)
        data = self.build()
        self.assertIsNone(data["rows"][0]["net_kwh"])
        self.assertIsNone(data["totals"]["net_kwh"])

    def test_light_jobs_are_counted_apart_and_failures_are_counted(self):
        self.add(self.store, kind="light", hours=2.0)
        self.add(self.store, kind="gpu", hours=1.0, state="failed")
        row = self.build()["rows"][0]
        self.assertEqual((row["gpu_hours"], row["light_hours"], row["jobs"], row["failed"]), (1.0, 2.0, 2, 1))

    def test_the_window_decides_which_jobs_count(self):
        self.add(self.store, hours=1.0, ended_ago_h=24 * 3)
        self.add(self.store, hours=1.0, ended_ago_h=24 * 10)
        self.assertEqual(self.build()["totals"]["jobs"], 1)
        self.assertEqual(usage.build(self.store, NOW - 30 * 86400, NOW)["totals"]["jobs"], 2)

    def test_grouping_by_owner_label_kind_and_model(self):
        self.add(self.store, owner="alice", label="nightly", kind="gpu", model="m1", hours=1.0)
        self.add(self.store, owner="bob", label="nightly", kind="bench", model="m2", hours=2.0)
        self.assertEqual([r["key"] for r in self.build(by="owner")["rows"]], ["bob", "alice"])
        self.assertEqual([(r["key"], r["jobs"]) for r in self.build(by="label")["rows"]], [("nightly", 2)])
        self.assertEqual(sorted(r["key"] for r in self.build(by="kind")["rows"]), ["bench", "gpu"])
        self.assertEqual(sorted(r["key"] for r in self.build(by="model")["rows"]), ["m1", "m2"])
        with self.assertRaises(ValueError):
            self.build(by="color")

    def test_a_job_with_no_value_for_the_grouping_is_still_counted(self):
        self.add(self.store, project=None, hours=1.0)
        self.assertEqual(self.build()["rows"][0]["key"], "(none)")

    def test_queue_wait_is_averaged(self):
        self.add(self.store, wait_s=60.0)
        self.add(self.store, wait_s=180.0)
        self.assertEqual(self.build()["rows"][0]["avg_wait_s"], 120.0)

    def test_the_energy_agrees_with_the_per_job_report(self):
        ids = [self.add(self.store, hours=h, watts=w) for h, w in ((1.5, 90.0), (0.25, 130.0), (2.0, 55.0))]
        total_wh = sum(report.summary(self.store.get(i))["energy_wh"] for i in ids)
        self.assertAlmostEqual(self.build()["totals"]["energy_kwh"], total_wh / 1000, places=3)

    def test_the_totals_are_the_sum_of_the_rows(self):
        for n in range(12):
            self.add(self.store, project=f"p{n % 4}", hours=0.5 + n / 10, watts=40.0 + n)
        data = self.build()
        for key in ("jobs", "gpu_hours", "energy_kwh"):
            self.assertAlmostEqual(data["totals"][key], sum(r[key] for r in data["rows"]), places=2, msg=key)

    def test_an_empty_ledger_is_empty_not_an_error(self):
        data = self.build()
        self.assertEqual((data["rows"], data["totals"]["jobs"], data["totals"]["measured_share"]), ([], 0, None))


class UsageCliTest(HttpQueue, Ledger):
    def setUp(self):
        super().setUp()
        import time
        self.real_now = time.time()

    def add_recent(self, **kw):
        job = self.add(self.store, **kw)
        shift = self.real_now - NOW
        row = self.store.get(job)
        self.store.update(job, queued_at=row["queued_at"] + shift, started_at=row["started_at"] + shift,
                          ended_at=row["ended_at"] + shift)

    def test_the_report_names_what_it_covers_and_what_it_does_not(self):
        os.environ["DGXQ_IDLE_W"] = "30"
        self.addCleanup(os.environ.pop, "DGXQ_IDLE_W")
        self.add_recent(project="plato", hours=2.0, watts=90.0)
        self.add_recent(project="plato", hours=2.0)
        code, out, _ = self.run_cli("usage", "--since", "7d", "--rate", "0.20")
        self.assertEqual(code, 0)
        self.assertIn("4.00 GPU-hours", out)
        self.assertIn("covering 50%", out)
        self.assertIn("only --timed and --bench jobs are sampled", out)
        self.assertIn("idle box: 30 W (DGXQ_IDLE_W)", out)
        self.assertIn("cost at 0.2 per kWh: 0.04 measured, 0.02 above idle", out)
        self.assertRegex(out, r"plato\s+2\s+0\s+4\.00")

    def test_without_an_idle_measurement_it_says_so(self):
        self.add_recent(hours=1.0, watts=90.0)
        code, out, _ = self.run_cli("usage")
        self.assertIn("idle box: not measured yet", out)

    def test_json_and_csv(self):
        self.add_recent(project="plato", hours=1.0, watts=100.0)
        code, out, _ = self.run_cli("usage", "--json", "--by", "owner")
        data = json.loads(out)
        self.assertEqual((data["by"], data["rows"][0]["key"], data["rows"][0]["energy_kwh"]), ("owner", "alice", 0.1))
        code, out, _ = self.run_cli("usage", "--csv")
        lines = out.strip().splitlines()
        self.assertEqual(lines[0].split(",")[0:3], ["key", "jobs", "failed"])
        self.assertTrue(lines[1].startswith("plato,1,0,1.0"))

    def test_a_bad_window_or_grouping_is_a_usage_error(self):
        self.assertEqual(self.run_cli("usage", "--since", "soon")[0], cli.EX_USAGE)
        code, payload, _ = self.call("GET", "/v1/usage?by=color")
        self.assertEqual(code, 400)


if __name__ == "__main__":
    unittest.main()
