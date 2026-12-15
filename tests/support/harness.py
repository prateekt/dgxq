"""Shared test harness: fake hardware roots, fake tool wrappers, and environment isolation.

Every product code path that touches hardware reads its location from an environment variable,
so tests point those variables at fakes and run the real code unchanged:

  DGXQ_HOME            state directory (queue.db, logs, backups)
  DGXQ_PROC_ROOT       stands in for /proc   (meminfo, sys/boot_id)
  DGXQ_SYS_ROOT        stands in for /sys    (class/thermal)
  DGXQ_NVIDIA_SMI      nvidia-smi executable (fake wrapper written by make_smi)
  DGXQ_DOCKER          docker executable     (fake wrapper written by make_docker)
  DGXQ_OLLAMA_URLS     comma separated Ollama endpoints
"""

import json
import os
import shutil
import stat
import sys
import tempfile
from pathlib import Path

SUPPORT = Path(__file__).resolve().parent
SHARED_BIN = SUPPORT.parent / ".tmp" / "bin"


def shared_tool(name: str, script: str) -> Path:
    """One wrapper per tool for the whole run, not one per test. The first execution of a file the system has not seen
    costs ~120 ms (macOS assesses it, one file at a time, machine-wide), and a fresh pair of wrappers in every test's
    sandbox made that the largest cost of the suite. The wrapper holds no state: the state files come from the
    environment (FAKE_SMI_STATE, FAKE_DOCKER_STATE), which each sandbox sets for itself."""
    text = f"#!/bin/sh\nexec {sys.executable} {SUPPORT / script} \"$@\"\n"
    path = SHARED_BIN / name
    try:
        if path.read_text() == text:
            return path
    except OSError:
        pass
    SHARED_BIN.mkdir(parents=True, exist_ok=True)
    scratch = SHARED_BIN / f".{name}.{os.getpid()}"
    scratch.write_text(text)
    scratch.chmod(scratch.stat().st_mode | stat.S_IXUSR)
    os.replace(scratch, path)  # atomic: a parallel shard sees the old file or the whole new one
    return path


class Sandbox:
    """A temp directory with fake /proc, /sys, nvidia-smi and docker, restored on cleanup."""

    def __init__(self, testcase=None):
        self.root = Path(tempfile.mkdtemp(prefix="dgxq-test-"))
        self.home = self.root / "home"
        self.proc = self.root / "proc"
        self.sys_root = self.root / "sys"
        self.bin = self.root / "bin"
        for path in (self.home, self.proc / "sys", self.sys_root, self.bin):
            path.mkdir(parents=True, exist_ok=True)
        self._saved = {}
        self.set_env({
            "DGXQ_HOME": str(self.home),
            "DGXQ_PROC_ROOT": str(self.proc),
            "DGXQ_SYS_ROOT": str(self.sys_root),
            "DGXQ_CONFIG_DIR": str(self.root / "config"),
            "DGXQ_TOKEN_FILE": str(self.root / "config" / "token"),
            "DGXQ_OLLAMA_URLS": "",
            "DGXQ_OLLAMA_DISCOVER_CONTAINERS": "0",
            "DGXQ_MEM_FLOOR_MB": "0",
            "DGXQ_LOG_RETENTION_DAYS": "14",
            "DGXQ_THERMAL_HIGH_C": "90",
            "DGXQ_THERMAL_LOW_C": "75",
            "DGXQ_THERMAL_SUSTAIN_S": "0",
            "DGXQ_BASELINE_S": "0",
            # Production waits up to 10 s for the kernel to give memory back and 5 s for SIGTERM before SIGKILL.
            # Tests that exercise those windows set their own; the rest must not sit through them.
            "DGXQ_RESIDUE_SETTLE_S": "0.2",
            # Production samples power once a second; tests that count samples set their own interval.
            "DGXQ_BENCH_SAMPLE_S": "0.1",
            "DGXQ_REAP_GRACE_S": "0.5",
            "DGXQ_BENCH_WAIT_S": "2",
            "DGXQ_JANITOR_GRACE_S": "0",
            "DGXQ_JANITOR_INTERVAL_S": "0.2",
            "DGXQ_DISK_MIN_FREE_MB": "0",
            "DGXQ_DISK_WARN_FREE_MB": "0",
            "DGXQ_DISK_RUN_FLOOR_MB": "0",
            "DGXQ_DISK_WARN_USED_PCT": "0",
            "DGXQ_DISK_REFUSE_USED_PCT": "0",
            "DGXQ_DISK_KILL_USED_PCT": "0",
            "DGXQ_RECLAIM_SAFE_EVERY_H": "0",
            "DGXQ_LEASE_S": "600",
            "DGXQ_SETUP_FAIL_S": "3",
            "DGXQ_GPU_PREFLIGHT": "1",
            "DGXQ_PROBE_CACHE_S": "0",
            # The host's own load average must not decide a test's bench verdict; the CPU check is unit-tested.
            "DGXQ_BENCH_MAX_LOAD": "1000",
        })
        self.meminfo(available_mb=64 * 1024)
        self.boot("boot-test-0001")
        self.thermal(40)
        self.smi_state = {"power_w": 30.0, "util": 80, "temp_c": 40, "apps": [], "health": "ok"}
        self.smi = self.make_smi()
        self.docker_state = {"containers": [], "compose": {}, "fail": "none"}
        self.docker = self.make_docker()
        if testcase is not None:
            testcase.addCleanup(self.close)

    # environment --------------------------------------------------------

    def set_env(self, values):
        for key, value in values.items():
            if key not in self._saved:
                self._saved[key] = os.environ.get(key)
            os.environ[key] = str(value)

    def close(self):
        for key, value in self._saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        self._saved = {}
        shutil.rmtree(self.root, ignore_errors=True)

    # fake /proc and /sys ------------------------------------------------

    def meminfo(self, available_mb, swap_used_mb=0):
        total = 124 * 1024 * 1024
        avail = int(available_mb * 1024)
        swap_total = 16 * 1024 * 1024
        swap_free = swap_total - int(swap_used_mb * 1024)
        text = (f"MemTotal: {total} kB\nMemFree: {avail} kB\nMemAvailable: {avail} kB\n"
                f"SwapTotal: {swap_total} kB\nSwapFree: {swap_free} kB\n")
        (self.proc / "meminfo").write_text(text)

    def boot(self, boot_id):
        target = self.proc / "sys" / "kernel" / "random" / "boot_id"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(boot_id + "\n")

    def thermal(self, celsius, zones=1):
        for index in range(zones):
            zone = self.sys_root / "class" / "thermal" / f"thermal_zone{index}"
            zone.mkdir(parents=True, exist_ok=True)
            (zone / "temp").write_text(str(int(celsius * 1000)) + "\n")
            (zone / "type").write_text("x86_pkg_temp\n")

    # fake tools ----------------------------------------------------------

    def make_smi(self):
        path = shared_tool("nvidia-smi", "fake_smi.py")
        os.environ["FAKE_SMI_STATE"] = str(self.root / "smi_state.json")
        self.set_env({"DGXQ_NVIDIA_SMI": str(path)})
        self.save_smi()
        return path

    def save_smi(self):
        (self.root / "smi_state.json").write_text(json.dumps(self.smi_state))

    def make_docker(self):
        path = shared_tool("docker", "fake_docker.py")
        os.environ["FAKE_DOCKER_STATE"] = str(self.root / "docker_state.json")
        self.set_env({"DGXQ_DOCKER": str(path)})
        self.save_docker()
        return path

    def save_docker(self):
        (self.root / "docker_state.json").write_text(json.dumps(self.docker_state))

    def add_process(self, pid, args, env=None):
        """A process in the fake /proc, with its argument vector and environment."""
        directory = self.proc / str(pid)
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "cmdline").write_bytes(b"\0".join(a.encode() for a in args) + b"\0")
        (directory / "environ").write_bytes(b"\0".join(f"{k}={v}".encode() for k, v in (env or {}).items()) + b"\0")

    def add_container(self, name, image="ollama/ollama:latest", running=True, created="2026-12-03T10:00:00Z",
                      project=None, health="none", ip=""):
        container = {"id": f"id-{name}", "name": name, "image": image, "created": created,
                     "running": running, "health": health, "ip": ip, "labels": {}}
        if project:
            container["project"] = project
        self.docker_state["containers"].append(container)
        self.save_docker()
        return container


def write_job_script(directory, name, body):
    """Write a small shell script for a job. Returns its absolute path."""
    path = Path(directory) / name
    path.write_text("#!/bin/sh\n" + body + "\n")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return str(path)
