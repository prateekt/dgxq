"""0.19: watchdog tick during wait_for, job scope fallback, NVML skip init, No-data grace."""

from __future__ import annotations

import io
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from dgxq import __version__, stacks, worker


class VersionTest(unittest.TestCase):
    def test_version_at_least_019(self):
        self.assertGreaterEqual(tuple(int(p) for p in __version__.split(".")[:2]), (0, 19))


class NvmlSkipInitTest(unittest.TestCase):
    def test_ollama_init_container_is_not_probed(self):
        rows = [
            {"id": "init1", "name": "plato-privacy-mvp-s12-ollama-init-1", "service": "ollama-init",
             "image": "ollama/ollama:latest", "running": True, "ip": "172.18.0.9"},
            {"id": "run1", "name": "plato-privacy-mvp-s12-ollama-1", "service": "ollama",
             "image": "ollama/ollama:latest", "running": True, "ip": "172.18.0.2"},
        ]
        execs = []

        def fake_exec(cid, cmd):
            execs.append(cid)
            return (True, "GPU 0: NVIDIA") if cid == "run1" else (False, "nvidia-smi: not found")

        with mock.patch.object(stacks.docker, "project_containers", return_value=rows), \
             mock.patch.object(stacks.docker, "exec_in", side_effect=fake_exec), \
             mock.patch.object(stacks.docker, "ollama_urls_from_containers", return_value=[]):
            problems = stacks.ollama_gpu_problems("plato-privacy-mvp-s12")
        self.assertEqual(execs, ["run1"])
        self.assertEqual(problems, [])


class JobScopeFallbackTest(unittest.TestCase):
    def test_start_job_runner_falls_back_without_systemd_run(self):
        buf = io.BytesIO()

        class _LF:
            def write(self, b):
                return buf.write(b)

            def flush(self):
                pass

        with mock.patch.object(worker.shutil, "which", return_value=None), \
             mock.patch.dict(os.environ, {"DGXQ_JOB_SCOPE": "1"}, clear=False), \
             mock.patch.object(worker.subprocess, "Popen") as popen:
            popen.return_value = mock.Mock()
            worker.start_job_runner(42, Path("/tmp/exit"), ["true"], cwd=None, env={}, logfile=_LF())
        args = popen.call_args[0][0]
        self.assertEqual(args[0], worker.sys.executable)
        self.assertNotIn("systemd-run", args)


class WaitForHeartbeatTest(unittest.TestCase):
    def test_wait_for_advances_last_tick(self):
        """A parked wait_for loop must refresh last_tick so systemd keeps getting WATCHDOG=1."""
        w = worker.Worker.__new__(worker.Worker)
        w.last_tick = 0.0
        w.store = mock.Mock()
        w.store.is_cancel_requested.return_value = False
        w.store.cancel_reason.return_value = None
        w.store.timeout_of.return_value = None
        w.thermal = mock.Mock()
        w.thermal.tick.return_value = 0
        w.thermal.is_paused.return_value = False
        w.thermal.release = mock.Mock()
        w.stopping = threading.Event()
        w._publish_limit = mock.Mock()
        w._current_limit = mock.Mock(return_value=None)
        w._poll_progress = mock.Mock(return_value=False)
        w._scrape_progress = mock.Mock(return_value=False)
        w._check_progress_plateau = mock.Mock()
        w._log_stamp = mock.Mock(return_value=None)
        w._log_size = mock.Mock(return_value=0)
        w._check_crash_loop = mock.Mock(return_value=(None, None))
        w.job_dir = mock.Mock(return_value=Path(tempfile.mkdtemp()))
        w.log_path = mock.Mock(return_value=w.job_dir() / "log")
        w.terminate = mock.Mock()

        proc = mock.Mock()
        polls = {"n": 0}

        def poll():
            polls["n"] += 1
            return 0 if polls["n"] > 3 else None

        proc.poll.side_effect = poll
        proc.wait.side_effect = worker.subprocess.TimeoutExpired(cmd="x", timeout=0.25)
        proc.pid = 12345

        job = {"id": 1, "timeout": None, "kind": "gpu", "stall_timeout": None}
        before = time.monotonic()
        rc, state, reason = w.wait_for(job, proc, {})
        self.assertEqual(rc, 0)
        self.assertEqual(state, "done")
        self.assertGreaterEqual(w.last_tick, before)


if __name__ == "__main__":
    unittest.main()
