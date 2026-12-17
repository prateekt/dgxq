"""Chart renderer unit tests (fixture JSONL, no live plug)."""

from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dgxq.watchdog.chart import render_svg, write_chart
from dgxq.watchdog import metrics as metrics_mod


class WatchdogChartTest(unittest.TestCase):
    def test_empty_rows_still_svg(self):
        svg = render_svg([])
        self.assertIn("<svg", svg)
        self.assertIn("No numeric samples", svg)

    def test_write_chart_uses_metrics_file(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "watchdog_metrics.jsonl"
            now = time.time()
            path.write_text(
                "\n".join(
                    [
                        f'{{"ts": {now - 10}, "plug_watts": 5.0, "gpu_temp_c": 40}}',
                        f'{{"ts": {now}, "plug_watts": 50.0, "gpu_temp_c": 70}}',
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            with mock.patch.object(metrics_mod, "metrics_path", return_value=path):
                with mock.patch("dgxq.watchdog.chart.logs_dir", return_value=Path(td)):
                    out = write_chart(since_s=3600, out=Path(td) / "out.html")
            text = out.read_text(encoding="utf-8")
            self.assertIn("polyline", text)


if __name__ == "__main__":
    unittest.main()
