"""Unit tests for Linux systemd watchdog service and cross-platform helpers."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dgxq.watchdog import config as cfg_mod
from dgxq.watchdog import health as health_mod
from dgxq.watchdog import notify as notify_mod
from dgxq.watchdog import systemd_svc


class WatchdogSystemdTest(unittest.TestCase):
    def test_render_unit_contains_exec_start_and_restart(self):
        unit = systemd_svc.render_unit("/home/borg1/dgxq/.venv/bin/python3")
        self.assertIn("[Unit]", unit)
        self.assertIn("[Service]", unit)
        self.assertIn("ExecStart=/home/borg1/dgxq/.venv/bin/python3 -c", unit)
        self.assertIn("watchdog", unit)
        self.assertIn("Restart=always", unit)
        self.assertIn("WantedBy=default.target", unit)

    def test_unit_python_parses_exec_start(self):
        with tempfile.TemporaryDirectory() as td:
            fake_py = Path(td) / "python3"
            fake_py.write_text("#!/bin/sh\n", encoding="utf-8")
            unit_file = Path(td) / "dgxq-watchdog.service"
            unit_file.write_text(systemd_svc.render_unit(str(fake_py)), encoding="utf-8")
            self.assertEqual(systemd_svc._unit_python(unit_file), fake_py)

    def test_logs_dir_linux_defaults_to_xdg_state(self):
        with tempfile.TemporaryDirectory() as td:
            env = {k: v for k, v in os.environ.items() if k not in ("DGXQ_WATCHDOG_LOG_DIR", "XDG_STATE_HOME")}
            env["XDG_STATE_HOME"] = td
            with mock.patch.dict(os.environ, env, clear=True):
                with mock.patch.object(cfg_mod.sys, "platform", "linux"):
                    out = cfg_mod.logs_dir()
            self.assertEqual(out, Path(td) / "dgxq")
            self.assertTrue(out.is_dir())

    def test_ping_uses_seconds_on_linux(self):
        with mock.patch("socket.create_connection", side_effect=OSError("refused")):
            with mock.patch.object(health_mod.sys, "platform", "linux"):
                with mock.patch("subprocess.run") as mrun:
                    mrun.return_value = mock.Mock(returncode=0)
                    ok = health_mod._ping("100.87.224.30")
                    self.assertTrue(ok)
                    cmd = mrun.call_args[0][0]
                    self.assertEqual(cmd, ["ping", "-c", "1", "-W", "1", "100.87.224.30"])

    def test_mac_notify_skips_on_linux(self):
        with mock.patch.object(notify_mod.sys, "platform", "linux"):
            with mock.patch("subprocess.run") as mrun:
                notify_mod.mac_notify("title", "msg")
                mrun.assert_not_called()


if __name__ == "__main__":
    unittest.main()
