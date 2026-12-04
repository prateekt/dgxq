"""Every test module belongs to exactly one phase."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import phases
import run_all


class PhasesTest(unittest.TestCase):
    def test_every_test_module_is_in_exactly_one_phase(self):
        on_disk = {p.stem for p in Path(__file__).parent.glob("test_*.py")}
        listed = [m for phase in phases.PHASES for m in phase[3]]
        self.assertEqual(sorted(on_disk - set(listed)), [], "add the new module to tests/phases.py")
        self.assertEqual(sorted(set(listed) - on_disk), [], "a phase names a module that does not exist")
        self.assertEqual(len(listed), len(set(listed)), "a module is in two phases")

    def test_a_phase_can_be_found_by_key_or_by_words_in_its_title(self):
        self.assertEqual(phases.modules_of("early"), ["test_preflight", "test_preflight_shell", "test_agent_failures"])
        self.assertEqual(phases.modules_of("triage"), ["test_preflight", "test_preflight_shell", "test_agent_failures"])
        self.assertEqual(phases.modules_of("nothing like it"), [])
        self.assertEqual(phases.phase_of("test_bench")[0], "bench")


class RunnerTest(unittest.TestCase):
    def test_chunks_are_balanced_longest_first(self):
        timings = {"a": 10.0, "b": 9.0, "c": 1.0, "d": 1.0}
        chunks = run_all.pack(["a", "b", "c", "d"], timings, 2)
        loads = sorted(sum(timings[i] for i in chunk) for chunk in chunks)
        self.assertEqual(loads, [10.0, 11.0])
        self.assertEqual(sorted(i for chunk in chunks for i in chunk), ["a", "b", "c", "d"])

    def test_flakes_are_counted_within_the_window_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "flaky.json"
            now = 1_000_000_000.0
            old = now - (run_all.FLAKY_DAYS + 1) * 86400
            path.write_text(json.dumps({"t": [old, now - 100], "gone": [old]}))
            with mock.patch.object(run_all, "FLAKY", path):
                counts = run_all.record_flakes(["t", "new"], now)
            self.assertEqual(counts, {"t": 2, "new": 1})
            self.assertNotIn("gone", json.loads(path.read_text()))

    def test_a_bad_history_file_is_ignored(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "flaky.json"
            path.write_text("{not json")
            with mock.patch.object(run_all, "FLAKY", path):
                self.assertEqual(run_all.flaky_history(), {})

    def test_the_report_lists_phases_failures_and_flakes(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "r.md"
            ids = ["test_bench.BenchTest.a", "test_bench.BenchTest.b", "test_preflight.X.c"]
            run_all.write_report(out, ids=ids, failed_final=["test_bench.BenchTest.b"],
                                 flaky={"test_preflight.X.c": 2}, times={ids[0]: 1.0}, wall=3.0, cov_rows=None,
                                 ran=3, skipped=0, selected=False)
            text = out.read_text()
            self.assertIn("**1 FAILED**", text)
            self.assertIn("Lanes and the benchmark protocol (`bench`) | 2 | 1", text)
            self.assertIn("Preflight and failure triage (`early`) | 1 | none", text)
            self.assertIn("test_preflight.X.c`: 2 in the last", text)


if __name__ == "__main__":
    unittest.main()
