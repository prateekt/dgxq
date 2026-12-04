"""Child oom_score_adj is raised above the inherited score, doctor reads the real daemon score, and advice drops what the
host already satisfies."""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
import unittest
from pathlib import Path

from dgxq import common, doctor, guardrails
from support.base import QueueBase

ROOT = Path(__file__).resolve().parent.parent


def _load_runner():
    spec = importlib.util.spec_from_file_location("dgxq_runner_under_test", ROOT / "dgxq" / "runner.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ChildTargetTest(unittest.TestCase):
    def test_target_is_above_the_inherited_score_and_never_lower(self):
        # The daemon's unit sets -900 and its children inherit it: the child must still rise above 0, not stay at -900.
        self.assertEqual(common.child_oom_target(-900), 300)
        self.assertEqual(common.child_oom_target(0), 300)
        self.assertEqual(common.child_oom_target(100), 400)
        for current in range(-1000, 1001, 37):
            target = common.child_oom_target(current)
            self.assertGreaterEqual(target, current, "an unprivileged process cannot lower its score")
            self.assertLessEqual(target, 1000)

    def test_cap_at_1000_and_custom_bump(self):
        self.assertEqual(common.child_oom_target(900), 1000)
        self.assertEqual(common.child_oom_target(0, bump=50), 50)
        self.assertEqual(common.child_oom_target(0, bump=-5), 0)

    def test_runner_copy_agrees_with_the_package(self):
        runner = _load_runner()
        for current in (-900, -1, 0, 100, 700, 1000):
            for bump in (0, 50, 300, 2000):
                self.assertEqual(runner.child_oom_target(current, bump),
                                 common.child_oom_target(current, bump), (current, bump))

    def test_runner_records_the_target_and_the_score_the_child_really_has(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            exit_file = Path(tmp) / "exit.json"
            proc = subprocess.run(
                [sys.executable, str(ROOT / "dgxq" / "runner.py"), str(exit_file), "--", sys.executable, "-c", "pass"],
                capture_output=True, text=True, timeout=60)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            record = json.loads(exit_file.read_text())
        self.assertIsInstance(record["child_oom_target"], int)
        self.assertTrue(0 <= record["child_oom_target"] <= 1000)
        self.assertIn("child_oom_adj", record)  # None on a host without /proc, an int where it is readable


class DoctorOomTest(QueueBase):
    def _checks(self):
        return {c["name"]: c for c in doctor.report(self.store, self.box.home)["checks"]}

    def test_daemon_score_above_zero_is_reported_and_is_advisory(self):
        (self.box.proc / "self").mkdir(parents=True, exist_ok=True)
        (self.box.proc / "self" / "oom_score_adj").write_text("100\n")
        check = self._checks()["daemon_oom_score"]
        self.assertFalse(check["ok"])
        self.assertTrue(check["advisory"])
        self.assertEqual(check["score"], 100)
        self.assertIn("OOMScoreAdjust=-900", check["detail"])
        # An advisory failure must not fail the box: the verdict is about hardware, not host advice.
        report = doctor.report(self.store, self.box.home)
        expected = all(c["ok"] for c in report["checks"]
                       if c["name"] not in ("gpu_users", "gpu_throttle") and not c.get("advisory"))
        self.assertEqual(report["ok"], expected)

    def test_protected_daemon_score_passes(self):
        (self.box.proc / "self").mkdir(parents=True, exist_ok=True)
        (self.box.proc / "self" / "oom_score_adj").write_text("-900\n")
        check = self._checks()["daemon_oom_score"]
        self.assertTrue(check["ok"])
        self.assertEqual(check["score"], -900)

    def test_earlyoom_is_found_by_process_name_in_proc(self):
        self.assertFalse(self._checks()["earlyoom"]["ok"])
        self.box.add_process(4242, ["earlyoom", "-m", "5"])
        (self.box.proc / "4242" / "comm").write_text("earlyoom\n")
        self.assertTrue(self._checks()["earlyoom"]["ok"])

    def test_unset_memory_floors_are_named(self):
        self.box.set_env({"DGXQ_MEM_FLOOR_MB": "0", "DGXQ_RUN_MEM_FLOOR_MB": "0"})
        checks = self._checks()
        self.assertFalse(checks["floor:DGXQ_MEM_FLOOR_MB"]["ok"])
        self.box.set_env({"DGXQ_MEM_FLOOR_MB": "4096", "DGXQ_RUN_MEM_FLOOR_MB": "2048"})
        self.assertTrue(self._checks()["floor:DGXQ_MEM_FLOOR_MB"]["ok"])
        self.assertTrue(self._checks()["floor:DGXQ_RUN_MEM_FLOOR_MB"]["ok"])

    def test_advice_drops_what_the_host_already_has(self):
        state = {"daemon_oom": -900, "earlyoom": True, "floors_set": True}
        ids = {r["id"] for r in guardrails.recommendations(state)}
        self.assertNotIn("daemon-oom-priority", ids)
        self.assertNotIn("earlyoom", ids)
        self.assertNotIn("mem-floors", ids)
        bare = {r["id"] for r in guardrails.recommendations({"daemon_oom": 100, "earlyoom": False,
                                                              "floors_set": False})}
        self.assertTrue({"daemon-oom-priority", "earlyoom", "mem-floors"} <= bare)
        # Without a state (the old call), every item is still offered.
        self.assertTrue({"daemon-oom-priority", "earlyoom", "mem-floors"} <= {r["id"] for r in guardrails.recommendations()})


if __name__ == "__main__":
    unittest.main()
