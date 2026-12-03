"""Run a list of test ids in this process and write the result as JSON. Used by run_all.py; not a test module.

    python3 tests/_shard.py OUT.json test_bench.BenchTest.test_x test_lanes.LanesTest.test_y ...
"""

import io
import json
import sys
import time
import unittest
from pathlib import Path

TESTS = Path(__file__).resolve().parent
sys.path.insert(0, str(TESTS))
sys.path.insert(0, str(TESTS.parent))


class TimedResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.times = {}
        self._started = {}

    def startTest(self, test):
        self._started[test.id()] = time.monotonic()
        super().startTest(test)

    def stopTest(self, test):
        super().stopTest(test)
        self.times[test.id()] = time.monotonic() - self._started.pop(test.id(), time.monotonic())


def main() -> int:
    out_path, ids = sys.argv[1], sys.argv[2:]
    stream = io.StringIO()
    runner = unittest.TextTestRunner(stream=stream, verbosity=0, resultclass=TimedResult)
    result = runner.run(unittest.defaultTestLoader.loadTestsFromNames(ids))
    Path(out_path).write_text(json.dumps({
        "ran": result.testsRun,
        "skipped": len(result.skipped),
        "ok": result.wasSuccessful(),
        "times": result.times,
        "output": stream.getvalue(),
    }))
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
