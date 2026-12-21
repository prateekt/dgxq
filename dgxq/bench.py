"""Strict bench protocol for `--bench` jobs.

Order, for one bench job (preflight is not counted in run time):

1. Inputs: every --require-input file exists and matches its sha256 when one is given.
2. Unload others: every resident model except the declared --model is unloaded and verified gone.
   An unreachable endpoint fails the bench, because cleanliness cannot be verified.
3. Quiet check: no GPU compute process outside Ollama and outside the job, CPU load under the limit.
   Waits up to the bench wait for the box to quiet down, then fails with the offender list, unless
   --allow-noisy, which runs anyway and marks the result invalid.
4. Baselines, recorded separately: stack up with the model unloaded; then, if --model, warm the
   model and record it resident and idle. This is the 122B rule from local-power-benchmarks.
5. Run. The job runs with the recorder sampling every second.
6. Postflight: the reaper runs (undeclared models and containers are cleaned up), expect-count is checked,
   and the verdict is written. `valid` is false when anything contaminated the run.

The recorder writes one JSON line per sample to `<job dir>/metrics.jsonl`, fsync'd, tagged with its phase.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import threading
import time
from pathlib import Path

from . import common, docker, ollama, runtimes, stacks, sysinfo

MAX_LOAD_PER_CPU = 0.5
BUSY_UTIL = 50
INVALID_SWAP_GROWTH_MB = 512
INVALID_SWAP_GROWTH_HARD_MB = 2048
SWAP_PRESSURE_MEM_AVAIL_MB = 8192
# Ignore swap growth for this long after run phase starts (122B load pages in on GB10).
SWAP_LOAD_GRACE_S = 600.0
HW_POWER_BRAKE_MASK = 0x80
HW_THERMAL_MASK = 0x08 | 0x40
HW_THROTTLE_MASK = HW_THERMAL_MASK | HW_POWER_BRAKE_MASK
SW_THERMAL_MASK = 0x20
SW_THERMAL_SUSTAIN_SAMPLES = 3
# GB10 often sits near 1% SW thermal for long runs; 1.0% invalidated completed #1806.
SW_THERMAL_MAX_PCT = 5.0
# GB10 emits occasional 1-sample 0x48/0x68 pulses during multi-hour 122B runs (#2260/#2461/#2496).
# Abort/invalidate only on sustained HW thermal streaks or >= 1% of samples (matching <1% bench rule).
HW_THERMAL_SUSTAIN_SAMPLES = 5
HW_THERMAL_MAX_PCT = 1.0
HW_THERMAL_MIN_SAMPLES = 60
# Transient nvidia-smi compute-apps misses (e.g. 2/4318 in #2507) should not invalidate a clean run.
UNREADABLE_MAX_STREAK = 3
UNREADABLE_MAX_COUNT = 5
UNREADABLE_MAX_PCT = 1.0
# Hard contamination kinds that abort a running bench mid-run (default on).
# swap_growth still invalidates at finish but must not abort mid-load (#1892/#1895).
HARD_CONTAMINATION_KINDS = frozenset({"foreign_gpu_process", "gpu_throttled"})
BENCH_COOL_TIMEOUT_S = 180.0
# Consecutive [No data] compute-app samples before foreign_gpu_process (#1509/#2125).
NODATA_FOREIGN_SAMPLES = 5
# Consecutive samples of an unexpected named GPU PID before aborting (skips 1-sample container
# startup/inspect races such as #1991 `python` during --stack-recreate).
FOREIGN_GPU_CONSECUTIVE_SAMPLES = 2
# Host-visible GPU workers from a job-owned vLLM container (cgroup miss during load).
_VLLM_OWNED_NAME = re.compile(r"(?i)^(?:VLLM::)?EngineCore$|^vllm$")

_env_float = common.env_float
pgrp_of = common.pgrp_of

# container id → DGXQ_RUN_ID from docker inspect (ad-hoc `docker run -e DGXQ_RUN_ID=…`).
# Only successful lookups are cached; a miss is re-probed next sample (Env may appear mid-load).
_container_run_ids: dict[str, str] = {}


def is_vllm_engine_name(name: str | None) -> bool:
    """True for VLLM::EngineCore / EngineCore / vllm process names nvidia-smi reports."""
    return bool(name and _VLLM_OWNED_NAME.match(str(name).strip()))


def _cid_matches(cid: str, owned: set[str]) -> bool:
    if not cid or not owned:
        return False
    if cid in owned:
        return True
    for item in owned:
        if not item:
            continue
        if cid.startswith(item) or item.startswith(cid):
            return True
    return False


def container_run_id_of(pid: int) -> str | None:
    """DGXQ_RUN_ID from the Docker container that hosts `pid`, or None for host processes.

    Ad-hoc `docker run -e DGXQ_RUN_ID=…` puts EngineCore inside a container whose Config.Env
    carries the id, even when the worker's own /proc/environ was cleared by multiprocessing.
    Compose stacks are handled separately via ``pids_in_projects``.
    """
    cid = stacks.container_of(pid)
    if not cid:
        return None
    if cid in _container_run_ids:
        return _container_run_ids[cid]
    rid = None
    full = ""
    for row in docker.inspect([cid]):
        full = str(row.get("id") or "")
        if full.startswith(cid) or cid.startswith(full[:12]):
            rid = row.get("run_id") or None
            break
    if rid:
        _container_run_ids[cid] = rid
        if full:
            _container_run_ids[full[:12]] = rid
            _container_run_ids[full] = rid
    return rid


def containers_with_run_id(job_run_id: str) -> set[str]:
    """Container ids (full + short) whose Config.Env has DGXQ_RUN_ID matching this job."""
    if not job_run_id:
        return set()
    ids = docker.all_ids() or []
    if not ids:
        return set()
    owned: set[str] = set()
    for row in docker.inspect(ids):
        if row.get("run_id") != job_run_id:
            continue
        full = str(row.get("id") or "")
        if full:
            owned.add(full)
            owned.add(full[:12])
            _container_run_ids[full[:12]] = job_run_id
            _container_run_ids[full] = job_run_id
    return owned


def owned_by_job(pid: int, job_pgid=None, job_run_id: str | None = None, max_depth: int = 32,
                 own_container_ids: set[str] | None = None, proc_name: str | None = None) -> bool:
    """True when `pid` or an ancestor belongs to the job (same pgrp or DGXQ_RUN_ID).

    VLLM/EngineCore and other multiprocessing GPU workers often leave the job process group and
    drop env; walking parents still attributes them to the bench that started them (#1164).
    Workers inside an ad-hoc docker container that was started with ``-e DGXQ_RUN_ID=…`` are
    owned via the container's Env (host /proc ancestor walk never reaches the job).
    When cgroup attribution misses during load, ``VLLM::EngineCore`` is still owned if this job
    has at least one live container carrying the matching ``DGXQ_RUN_ID``.
    """
    if job_pgid is None and not job_run_id and not own_container_ids:
        return False
    seen: set[int] = set()
    cur: int | None = int(pid)
    for _ in range(max_depth):
        if cur is None or cur <= 1 or cur in seen:
            break
        seen.add(cur)
        if job_pgid is not None and pgrp_of(cur) == job_pgid:
            return True
        if job_run_id is not None and runtimes.run_id_of(cur) == job_run_id:
            return True
        cur = runtimes.ppid_of(cur)
    if job_run_id is not None and container_run_id_of(pid) == job_run_id:
        return True
    cid = stacks.container_of(pid)
    if cid and own_container_ids and _cid_matches(cid, own_container_ids):
        return True
    # Host-visible EngineCore during container load: cgroup may be empty, but the job started
    # a matching DGXQ_RUN_ID container this run — treat as owned (#1892/#1895/#1899).
    if (proc_name and is_vllm_engine_name(proc_name) and own_container_ids
            and (job_run_id is not None or own_container_ids)):
        return True
    return False


def _parse_mask(raw) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw
    try:
        return int(str(raw).strip(), 0)
    except ValueError:
        return None


def _is_sw_thermal_only(mask_int: int | None) -> bool:
    return mask_int is not None and (mask_int & HW_THROTTLE_MASK) == 0 and (mask_int & SW_THERMAL_MASK) != 0


def _is_hw_thermal_only(mask_int: int | None) -> bool:
    """True for HwSlowdown / HwThermalSlowdown (0x08 | 0x40) without HwPowerBrake (0x80)."""
    return (mask_int is not None
            and (mask_int & HW_POWER_BRAKE_MASK) == 0
            and (mask_int & HW_THERMAL_MASK) != 0)


def _pid_vanished(pid: int) -> bool:
    """True on Linux when /proc exists and /proc/<pid> is already gone (stale NVML entry)."""
    return os.path.isdir("/proc") and not os.path.exists(f"/proc/{int(pid)}")


def is_ollama(name: str, pid: int | None = None) -> bool:
    """GPU processes from Ollama itself. dgxq manages those models directly, so they are not intruders."""
    return runtimes.is_ollama_process(pid, name)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def check_inputs(specs) -> tuple[bool, str | None, list]:
    """specs are 'path' or 'path:sha256'. Returns (ok, reason, details)."""
    details = []
    for spec in specs or []:
        path, want = spec, ""
        head, sep, tail = spec.rpartition(":")
        if sep and len(tail) == 64 and all(c in "0123456789abcdefABCDEF" for c in tail):
            path, want = head, tail
        entry = {"path": path, "sha256": None, "ok": False}
        p = Path(os.path.expanduser(path))
        if not p.is_file():
            entry["error"] = "missing"
            details.append(entry)
            return False, f"input validation: {path} is missing", details
        entry["sha256"] = sha256_file(p)
        if want and entry["sha256"].lower() != want.lower():
            entry["error"] = "sha256 mismatch"
            details.append(entry)
            return False, f"input validation: {path} sha256 is {entry['sha256'][:12]}, expected {want[:12]}", details
        entry["ok"] = True
        details.append(entry)
    return True, None, details


def allowed_projects(extra=()) -> set[str]:
    """Compose projects that are the stack under test: DGXQ_BENCH_ALLOW_PROJECTS (comma separated) plus `extra`."""
    allowed = {p.strip() for p in os.environ.get("DGXQ_BENCH_ALLOW_PROJECTS", "").split(",") if p.strip()}
    allowed.update(p for p in extra if p)
    return allowed


def other_stacks(allow=()) -> list[str]:
    """Running containers that belong to another stack. An Ollama container is the model host, not a stack.

    Compose projects named in DGXQ_BENCH_ALLOW_PROJECTS (comma separated) are the stack under test and allowed.
    """
    allowed = allowed_projects(allow)
    try:
        rows = docker.inspect(docker.running_ids() or [])
    except Exception:  # listing is a check; an unreadable docker reports nothing rather than failing a bench
        return []
    by_project: dict[str, list[str]] = {}
    loose = []
    for row in rows:
        if not row.get("running") or is_ollama(row.get("image", "")) or is_ollama(row.get("name", "")):
            continue
        project = row.get("project")
        if project and project in allowed:
            continue
        if not project and row.get("name") in allowed:
            continue
        if project:
            by_project.setdefault(project, []).append(row.get("name"))
        else:
            loose.append(row.get("name"))
    # One line per compose project: a 15 container stack is one offender, not fifteen.
    found = []
    for project, names in by_project.items():
        count = f"{len(names)} container{'s' if len(names) != 1 else ''}"
        found.append(f"other stack running: compose project {project} ({count})")
    for name in loose:
        found.append(f"other stack running: container {name} (no compose project)")
    return found


def quiet_check(own_pgid=None, max_load=None, allow_projects=(), own_run_id=None) -> list[str]:
    """Reasons the box is not quiet. An empty list means quiet."""
    limit = _env_float("DGXQ_BENCH_MAX_LOAD", MAX_LOAD_PER_CPU) if max_load is None else max_load
    offenders = []
    apps = sysinfo.compute_apps()
    if apps is None:
        offenders.append("GPU compute processes unreadable (nvidia-smi query failed)")
    else:
        from . import orphans  # local: orphans imports this module
        in_stack = stacks.pids_in_projects([pid for pid, _, _ in apps], allowed_projects(allow_projects))
        own_cids = containers_with_run_id(own_run_id) if own_run_id else set()
        def own(pid, name=None):
            return pid in in_stack or owned_by_job(
                pid, job_pgid=own_pgid, job_run_id=own_run_id,
                own_container_ids=own_cids, proc_name=name)
        for pid, name, _mem in apps:
            if is_ollama(name, pid) or own(pid, name):
                continue
            offenders.append(f"foreign GPU process {name} (pid {pid})")
        for orphan in orphans.find(apps, exclude=lambda p: own(p)):
            offenders.append(orphans.describe(orphan))
    load = sysinfo.load_per_cpu()
    if load is not None and load > limit:
        offenders.append(f"CPU load {load:.2f} per core above {limit:.2f}")
    offenders.extend(other_stacks(allow_projects))
    return offenders


# -- recorder ------------------------------------------------------------

def _new_acc():
    return {"samples": 0, "power_sum": 0.0, "power_n": 0, "power_max": None, "busy_sum": 0.0, "busy_n": 0,
            "util_max": None, "temp_max_c": None, "mem_min_mb": None, "swap_max_mb": None,
            "throttled_any": False, "throttled_samples": 0, "sw_thermal_samples": 0,
            "hw_throttled_samples": 0, "throttle_masks": {}, "foreign_any": False}


def _add(acc, sample):
    acc["samples"] += 1
    power = sample.get("power_w")
    if power is not None:
        acc["power_sum"] += power
        acc["power_n"] += 1
        acc["power_max"] = power if acc["power_max"] is None else max(acc["power_max"], power)
        util = sample.get("util")
        if util is not None and util >= BUSY_UTIL:
            acc["busy_sum"] += power
            acc["busy_n"] += 1
    for key, field, pick in (("util_max", "util", max), ("temp_max_c", "temp_c", max),
                             ("mem_min_mb", "mem_avail_mb", min), ("swap_max_mb", "swap_mb", max)):
        value = sample.get(field)
        if value is not None:
            acc[key] = value if acc[key] is None else pick(acc[key], value)
    if sample.get("throttled"):
        acc["throttled_any"] = True
        acc["throttled_samples"] += 1
        raw_mask = sample.get("throttle_mask")
        mask_key = str(raw_mask) if raw_mask is not None else "unknown"
        acc["throttle_masks"][mask_key] = acc["throttle_masks"].get(mask_key, 0) + 1
        mask_int = _parse_mask(raw_mask)
        if _is_sw_thermal_only(mask_int):
            acc["sw_thermal_samples"] += 1
        else:
            acc["hw_throttled_samples"] += 1
    acc["foreign_any"] = acc["foreign_any"] or bool(sample.get("foreign_apps"))


def _finish_acc(acc):
    def mean(total, n):
        return round(total / n, 2) if n else None

    samples = acc["samples"]
    throttled_n = acc["throttled_samples"]
    return {
        "samples": samples,
        "avg_power_w": mean(acc["power_sum"], acc["power_n"]),
        "max_power_w": None if acc["power_max"] is None else round(acc["power_max"], 2),
        "busy_samples": acc["busy_n"],
        "avg_busy_power_w": mean(acc["busy_sum"], acc["busy_n"]),
        "busy_util_threshold": BUSY_UTIL,
        "util_max": acc["util_max"],
        "temp_max_c": acc["temp_max_c"],
        "mem_min_mb": None if acc["mem_min_mb"] is None else round(acc["mem_min_mb"], 1),
        "swap_max_mb": None if acc["swap_max_mb"] is None else round(acc["swap_max_mb"], 1),
        "throttled_any": acc["throttled_any"],
        "throttled_samples": throttled_n,
        "throttled_pct": round(100.0 * throttled_n / samples, 2) if samples else 0.0,
        "hw_throttled_samples": acc["hw_throttled_samples"],
        "throttle_masks": dict(acc["throttle_masks"]),
        "foreign_any": acc["foreign_any"],
    }


class Recorder(threading.Thread):
    """Samples the box on an interval, writes each sample fsync'd to a JSONL file, and summarises by phase."""

    def __init__(self, path: Path, interval: float | None = None):
        super().__init__(daemon=True, name="dgxq-recorder")
        self.path = Path(path)
        self.interval = interval if interval is not None else _env_float("DGXQ_BENCH_SAMPLE_S", 1.0)
        self.phase = "preflight"
        self.job_pgid = None
        self.job_run_id: str | None = None
        self.own_projects: set[str] = set()  # the compose projects of the stack under test
        self.acc: dict[str, dict] = {}
        self.contamination: list[dict] = []
        self.baseline_swap = None
        self.unreadable = 0
        self.unreadable_streak = 0
        self.max_unreadable_streak = 0
        self._flagged = set()
        self._sw_thermal_streak: dict[str, int] = {}
        self._hw_thermal_streak: dict[str, int] = {}
        self._hw_thermal_max_streak: dict[str, int] = {}
        self._nodata_streak: dict[int, int] = {}
        self._foreign_streak: dict[int, int] = {}
        self.abort_reason: str | None = None  # set when hard contamination should stop the job
        self._run_phase_started: float | None = None  # monotonic; swap grace during model load
        self._own_container_ids: set[str] = set()
        self._own_cids_refreshed: float = 0.0
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._file = open(self.path, "a", encoding="utf-8")

    def run(self) -> None:
        while not self._stop_event.is_set():
            self.sample()
            self._stop_event.wait(self.interval)

    def sample(self) -> dict:
        tel = sysinfo.gpu_telemetry()
        mem_avail, swap_mb = sysinfo.mem_and_swap_mb()
        apps = sysinfo.compute_apps()
        with self._lock:
            own_projects = set(self.own_projects)
            job_pgid = self.job_pgid
            job_run_id = self.job_run_id
            prev_nodata = dict(self._nodata_streak)
            prev_foreign = dict(self._foreign_streak)
        foreign = []
        next_nodata: dict[int, int] = {}
        next_foreign: dict[int, int] = {}
        own_cids: set[str] = set()
        if apps is None:
            self.unreadable += 1
            self.unreadable_streak += 1
            if self.unreadable_streak > self.max_unreadable_streak:
                self.max_unreadable_streak = self.unreadable_streak
        else:
            self.unreadable_streak = 0
            # Refresh job-owned container ids periodically and whenever a VLLM name appears,
            # so Env that shows up mid-load is attributed before contamination abort.
            now_mono = time.monotonic()
            need_refresh = (job_run_id and (
                now_mono - self._own_cids_refreshed >= 5.0
                or any(is_vllm_engine_name(n) for _, n, _ in apps)))
            if need_refresh:
                own_cids = containers_with_run_id(job_run_id)
                with self._lock:
                    self._own_container_ids = own_cids
                    self._own_cids_refreshed = now_mono
            else:
                with self._lock:
                    own_cids = set(self._own_container_ids)
            in_stack = stacks.pids_in_projects([pid for pid, _, _ in apps], own_projects)
            req_foreign = max(1, int(_env_float("DGXQ_FOREIGN_GPU_SAMPLES", FOREIGN_GPU_CONSECUTIVE_SAMPLES)))
            req_nodata = max(1, int(_env_float("DGXQ_NODATA_FOREIGN_SAMPLES", NODATA_FOREIGN_SAMPLES)))
            recheck_pids = [pid for pid, name, _ in apps
                            if name != "[No data]" and pid in prev_foreign and pid not in in_stack]
            if recheck_pids and own_projects:
                # Bypass negative container-project cache on second sample for freshly started stack containers.
                in_stack = in_stack | stacks.pids_in_projects(recheck_pids, own_projects, refresh=True)
            for pid, name, mem in apps:
                if (is_ollama(name, pid)
                        or pid in in_stack
                        or owned_by_job(pid, job_pgid=job_pgid, job_run_id=job_run_id,
                                       own_container_ids=own_cids, proc_name=name)):
                    continue
                if name == "[No data]":
                    if _pid_vanished(pid):
                        continue
                    streak = prev_nodata.get(pid, 0) + 1
                    next_nodata[pid] = streak
                    if streak < req_nodata:
                        continue
                else:
                    fstreak = prev_foreign.get(pid, 0) + 1
                    next_foreign[pid] = fstreak
                    if fstreak < req_foreign:
                        continue
                foreign.append({"pid": pid, "name": name, "mem_mb": mem})
        sample = {
            "ts": round(time.time(), 3),
            "power_w": tel["power_w"],
            "util": tel["util"],
            "temp_c": tel["temp_c"],
            "throttled": tel["throttled"],
            "mem_avail_mb": mem_avail,
            "swap_mb": swap_mb,
            "load_per_cpu": sysinfo.load_per_cpu(),
            "foreign_apps": foreign,
        }
        if tel.get("throttle_mask") is not None:
            sample["throttle_mask"] = tel["throttle_mask"]
        with self._lock:
            self._nodata_streak = next_nodata
            self._foreign_streak = next_foreign
            if self._file.closed:
                return sample
            sample["phase"] = self.phase
            self._file.write(json.dumps(sample) + "\n")
            self._file.flush()
            os.fsync(self._file.fileno())
            _add(self.acc.setdefault(self.phase, _new_acc()), sample)
            self._check(sample)
        return sample

    def mark(self, phase: str) -> None:
        """Switch phase and take one sample right away, so every phase has at least one sample."""
        with self._lock:
            self.phase = phase
            if phase == "run" and self._run_phase_started is None:
                self._run_phase_started = time.monotonic()
        self.sample()

    def _check(self, sample) -> None:
        if self.phase == "preflight":
            return
        if self.baseline_swap is None and sample.get("swap_mb") is not None and self.phase == "baseline_unloaded":
            self.baseline_swap = sample["swap_mb"]
        for app in sample.get("foreign_apps") or []:
            self._flag(("foreign", app["pid"]), "foreign_gpu_process",
                       f"foreign GPU process {app['name']} (pid {app['pid']}) during {self.phase}",
                       hard=True)
        if sample.get("throttled") and self.phase != "postflight":
            raw_mask = sample.get("throttle_mask")
            mask_int = _parse_mask(raw_mask)
            if _is_sw_thermal_only(mask_int):
                # Track streak only. SW-only invalidates at finish via pct (and mid-run only after
                # enough samples so a first-sample 100% blip cannot abort a multi-hour run).
                self._hw_thermal_streak[self.phase] = 0
                streak = self._sw_thermal_streak.get(self.phase, 0) + 1
                self._sw_thermal_streak[self.phase] = streak
                max_pct = _env_float("DGXQ_BENCH_SW_THERMAL_MAX_PCT", SW_THERMAL_MAX_PCT)
                min_samples = max(30, int(_env_float("DGXQ_BENCH_SW_THERMAL_MIN_SAMPLES", 60)))
                acc = self.acc.get(self.phase) or {}
                samples = int(acc.get("samples") or 0)
                sw_n = int(acc.get("sw_thermal_samples") or 0)
                if (samples >= min_samples and max_pct > 0
                        and (100.0 * sw_n / samples) >= max_pct):
                    self._flag(("throttle", self.phase), "gpu_throttled",
                               f"GPU throttled during {self.phase} (mask {raw_mask}, "
                               f"{sw_n}/{samples} samples, {100.0 * sw_n / samples:.1f}%)",
                               hard=True)
            elif _is_hw_thermal_only(mask_int):
                # GB10 emits occasional 1-sample 0x48/0x68 thermal pulses during long 122B runs.
                # Abort mid-run only on sustained streaks or >= max_pct after min_samples.
                self._sw_thermal_streak[self.phase] = 0
                hw_streak = self._hw_thermal_streak.get(self.phase, 0) + 1
                self._hw_thermal_streak[self.phase] = hw_streak
                prev_max = self._hw_thermal_max_streak.get(self.phase, 0)
                if hw_streak > prev_max:
                    self._hw_thermal_max_streak[self.phase] = hw_streak
                sustain = max(1, int(_env_float("DGXQ_BENCH_HW_THERMAL_SUSTAIN_SAMPLES", HW_THERMAL_SUSTAIN_SAMPLES)))
                max_pct = _env_float("DGXQ_BENCH_HW_THERMAL_MAX_PCT", HW_THERMAL_MAX_PCT)
                min_samples = max(10, int(_env_float("DGXQ_BENCH_HW_THERMAL_MIN_SAMPLES", HW_THERMAL_MIN_SAMPLES)))
                acc = self.acc.get(self.phase) or {}
                samples = int(acc.get("samples") or 0)
                hw_n = int(acc.get("hw_throttled_samples") or 0)
                if hw_streak >= sustain:
                    self._flag(("throttle", self.phase), "gpu_throttled",
                               f"GPU throttled during {self.phase} (mask {raw_mask}, "
                               f"{hw_streak} consecutive samples)",
                               hard=True)
                elif (samples >= min_samples and max_pct > 0
                      and (100.0 * hw_n / samples) >= max_pct):
                    self._flag(("throttle", self.phase), "gpu_throttled",
                               f"GPU throttled during {self.phase} (mask {raw_mask}, "
                               f"{hw_n}/{samples} samples, {100.0 * hw_n / samples:.1f}%)",
                               hard=True)
            else:
                self._sw_thermal_streak[self.phase] = 0
                self._hw_thermal_streak[self.phase] = 0
                mask_note = f" (mask {raw_mask})" if raw_mask else ""
                self._flag(("throttle", self.phase), "gpu_throttled",
                           f"GPU throttled during {self.phase}{mask_note}", hard=True)
        else:
            self._sw_thermal_streak[self.phase] = 0
            self._hw_thermal_streak[self.phase] = 0
        if (self.phase != "postflight"
                and self.baseline_swap is not None
                and sample.get("swap_mb") is not None):
            # During early model load, GB10 often pages ~2 GB into swap without real mem pressure;
            # still record contamination after grace, but never mid-run abort on swap alone.
            grace = _env_float("DGXQ_BENCH_SWAP_LOAD_GRACE_S", SWAP_LOAD_GRACE_S)
            started = self._run_phase_started
            in_load_grace = (
                self.phase == "run"
                and started is not None
                and (time.monotonic() - started) < grace
            )
            if in_load_grace:
                return
            delta = sample["swap_mb"] - self.baseline_swap
            soft_limit = _env_float("DGXQ_BENCH_SWAP_GROWTH_MB", INVALID_SWAP_GROWTH_MB)
            hard_limit = _env_float("DGXQ_BENCH_SWAP_HARD_MB", max(INVALID_SWAP_GROWTH_HARD_MB, soft_limit))
            mem_pressure_mb = _env_float("DGXQ_BENCH_SWAP_MEM_AVAIL_MB", SWAP_PRESSURE_MEM_AVAIL_MB)
            mem_avail = sample.get("mem_avail_mb")
            under_pressure = mem_avail is None or mem_avail < mem_pressure_mb
            # Soft+pressure or hard growth: contaminate for finish invalidation (not abort).
            if (delta > soft_limit and under_pressure) or delta > hard_limit:
                self._flag(("swap", self.phase), "swap_growth",
                           f"swap grew {delta:.0f} MB during {self.phase}", hard=False)

    def _flag(self, key, kind, detail, *, hard: bool = True) -> None:
        if key in self._flagged:
            return
        self._flagged.add(key)
        self.contamination.append({"kind": kind, "phase": self.phase, "detail": detail, "ts": round(time.time(), 3)})
        if hard and kind in HARD_CONTAMINATION_KINDS and self.abort_reason is None:
            self.abort_reason = f"{kind}: {detail}"

    def start(self) -> None:
        self.sample()  # the first sample is taken now, so the preflight phase always has one
        super().start()

    def stop(self) -> None:
        self._stop_event.set()
        if self.is_alive():
            self.join(timeout=30)
        with self._lock:
            if not self._file.closed:
                self._file.close()

    def summary(self) -> dict:
        with self._lock:
            return {phase: _finish_acc(acc) for phase, acc in self.acc.items()}


# -- one bench job ---------------------------------------------------------

class BenchRun:
    def __init__(self, store, job: dict, job_dir: Path, should_stop):
        self.store = store
        self.job = job
        self.job_dir = Path(job_dir)
        self.should_stop = should_stop
        stack_project = (job.get("stack") or {}).get("project")
        stack_url = (stacks.ollama_url_for_project(stack_project)
                     if (stack_project and not job.get("ollama_url")) else None)
        effective_url = job.get("ollama_url") or stack_url
        self.url = effective_url or (ollama.endpoints()[0] if ollama.endpoints() else None)
        self.endpoints = ollama.endpoints(effective_url)
        self.model = job.get("model")
        self.recorder = Recorder(self.job_dir / "metrics.jsonl")
        self.report = {"isolation": "strict", "unloaded_for_bench": [], "inputs": [], "quiet": {},
                       "containers_running_at_start": [], "timings": {}, "invalid_reasons": []}
        self.quiet_offenders: list[str] = []
        self.started = False
        self.closed = False

    # lifecycle -------------------------------------------------------

    def start(self) -> None:
        self.started = True
        with self.recorder._lock:
            self.recorder.own_projects = allowed_projects([(self.job.get("stack") or {}).get("project")])
        self.recorder.start()

    def begin_run(self, pgid: int, run_id: str | None = None) -> None:
        with self.recorder._lock:
            self.recorder.job_pgid = pgid
            self.recorder.job_run_id = run_id
            self.recorder.own_projects = allowed_projects([(self.job.get("stack") or {}).get("project")])
        self.recorder.mark("run")

    def contamination_abort(self) -> str | None:
        """Hard contamination reason that should stop the running process mid-bench, if any.

        Default on for benches. Opt out with env DGXQ_BENCH_ABORT_ON_CONTAMINATION=0.
        `--allow-noisy` keeps the old mark-invalid-without-killing behaviour.
        """
        if self.job.get("allow_noisy"):
            return None
        if _env_float("DGXQ_BENCH_ABORT_ON_CONTAMINATION", 1.0) <= 0:
            return None
        return self.recorder.abort_reason

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        if self.started:
            self.recorder.mark("postflight")
        self.recorder.stop()

    # preflight -------------------------------------------------------

    def preflight(self) -> tuple[bool, str | None]:
        t0 = time.monotonic()
        ok, reason, details = check_inputs(self.job.get("require_inputs") or [])
        self.report["inputs"] = details
        if not ok:
            self.report["timings"]["preflight_s"] = round(time.monotonic() - t0, 3)
            return False, reason
        # Quiet → cool → re-quiet → unload: never unload a 122B while the box is still noisy/hot,
        # and re-check quiet after cool so a late foreign process cannot sneak in.
        own = [(self.job.get("stack") or {}).get("project")]
        allow = [p for p in own if p]
        if (not self.job.get("allow_noisy")
                and (self.job.get("bench_fail_fast") or (self.job.get("bench_wait") is None and not self._can_clear()))):
            blocking = other_stacks(allow)
            if blocking:
                ok, reason = self.wait_quiet()
                self.report["timings"]["preflight_s"] = round(time.monotonic() - t0, 3)
                if not ok:
                    return False, reason
        ok, reason = self.wait_quiet()
        if not ok:
            self.report["timings"]["preflight_s"] = round(time.monotonic() - t0, 3)
            return False, reason
        ok, reason = self.wait_cool()
        if not ok:
            self.report["timings"]["preflight_s"] = round(time.monotonic() - t0, 3)
            return False, reason
        ok, reason = self.wait_quiet()
        if not ok:
            self.report["timings"]["preflight_s"] = round(time.monotonic() - t0, 3)
            return False, reason
        ok, reason = self.unload_others()
        self.report["timings"]["preflight_s"] = round(time.monotonic() - t0, 3)
        if not ok:
            return False, reason
        if not self.run_baselines():
            return False, self.report.get("baseline_error") or "baseline failed"
        return True, None

    def wait_cool(self) -> tuple[bool, str | None]:
        """Optional pre-bench cooldown wait (--bench-cool-below C or DGXQ_BENCH_START_TEMP_C)."""
        target = self.job.get("bench_cool_below_c")
        if target is None:
            raw = os.environ.get("DGXQ_BENCH_START_TEMP_C")
            if raw:
                try:
                    target = float(raw)
                except ValueError:
                    target = None
        if target is None or float(target) <= 0:
            return True, None
        target = float(target)
        timeout_s = max(0.0, _env_float("DGXQ_BENCH_COOL_TIMEOUT_S", BENCH_COOL_TIMEOUT_S))
        started = time.monotonic()
        deadline = started + timeout_s
        first_temp = sysinfo.gpu_telemetry().get("temp_c")
        last_temp = first_temp
        while last_temp is not None and last_temp > target and time.monotonic() < deadline and not self.should_stop():
            time.sleep(min(2.0, max(0.1, deadline - time.monotonic())))
            last_temp = sysinfo.gpu_telemetry().get("temp_c")
        waited = round(time.monotonic() - started, 2)
        reached = last_temp is None or last_temp <= target
        self.report["timings"]["cooldown_s"] = waited
        self.report["cooldown"] = {
            "target_c": target, "start_temp_c": first_temp, "end_temp_c": last_temp,
            "waited_s": waited, "reached": reached,
        }
        if self.should_stop():
            return False, "stopped while waiting for GPU to cool"
        return True, None

    def unload_others(self) -> tuple[bool, str | None]:
        failed = []
        for url in self.endpoints:
            names = ollama.resident(url)
            if names is None:
                return False, f"Ollama at {url} is unreachable: cannot verify the box is clean"
            for name in names:
                if self.model and ollama._same(name, self.model):
                    continue
                if ollama.unload(url, name):
                    self.report["unloaded_for_bench"].append({"url": url, "model": name})
                else:
                    failed.append(f"{name} at {url}")
        if failed:
            return False, f"could not unload before bench: {', '.join(failed)}"
        try:
            self.report["containers_running_at_start"] = [
                row["name"] for row in docker.inspect(docker.running_ids() or [])]
        except Exception:  # container listing is informational; never fail the bench on it
            self.report["containers_running_at_start"] = []
        return True, None

    def wait_quiet(self) -> tuple[bool, str | None]:
        wait_s = self.job.get("bench_wait")
        if wait_s is None:
            wait_s = _env_float("DGXQ_BENCH_WAIT_S", 600)
        started = time.monotonic()
        deadline = started + float(wait_s)
        own = [(self.job.get("stack") or {}).get("project")]  # the stack this bench asked for is the system under test
        allow = [p for p in own if p]
        offenders = quiet_check(allow_projects=allow)
        # Waiting only helps when something will end. With --allow-noisy (already opting to run despite noise),
        # --bench-fail-fast, or with no --bench-wait given and nothing short-lived dgxq runs or holds, do not wait.
        if offenders and (
                self.job.get("allow_noisy")
                or self.job.get("bench_fail_fast")
                or (self.job.get("bench_wait") is None and not self._can_clear())):
            deadline = time.monotonic()
        while offenders and time.monotonic() < deadline and not self.should_stop():
            time.sleep(min(5.0, max(0.1, deadline - time.monotonic())))
            offenders = quiet_check(allow_projects=allow)
        self.quiet_offenders = offenders
        self.report["quiet"] = {"quiet": not offenders, "offenders": offenders,
                                "waited_s": round(time.monotonic() - started, 2)}
        if offenders and not self.job.get("allow_noisy"):
            held = self._held_sessions()
            held_text = f"; held by {held}" if held else ""
            if self.job.get("bench_fail_fast") or self.job.get("bench_wait") is None and not self._can_clear():
                why = ("--bench-fail-fast: not waiting" if self.job.get("bench_fail_fast") else
                       "nothing dgxq runs or holds will free it, so not waiting")
                return False, ("box not quiet: " + "; ".join(offenders) + held_text
                               + f" ({why}; `dgxq why-busy` names who holds the box)")
            return False, ("box not quiet: " + "; ".join(offenders) + held_text
                           + " (`dgxq why-busy` names who holds the GPU; "
                           f"--bench-wait S waits longer, now {float(wait_s):g}s)")
        if self.should_stop():
            return False, "stopped while waiting for a quiet box"
        return True, None

    def _can_clear(self) -> bool:
        """True when a non-hold dgxq job or a box hold could end soon and free the box.
        Held sessions stay up for hours until released by a person/agent, so waiting 10 minutes rarely helps."""
        try:
            others = [j for j in self.store.running()
                      if j["id"] != self.job["id"] and not (j.get("session") or {}).get("hold")]
            return bool(others) or self.store.hold() is not None
        except Exception:  # cannot tell: keep the patient behaviour, the wait is bounded anyway
            return True

    def _held_sessions(self) -> str:
        """Held sessions running now, as `#id owner (reason)`: the person to ask to release a stack that is in the way."""
        try:
            running = self.store.running()
        except Exception:
            return ""
        items = []
        for job in running:
            spec = job.get("session") or {}
            if spec.get("hold"):
                items.append(f"session #{job['id']} of {job.get('owner') or 'anon'} ({spec.get('reason') or 'no reason'})")
        return ", ".join(items)

    def run_baselines(self) -> bool:
        base_s = _env_float("DGXQ_BASELINE_S", 10)
        # Unload all resident models BEFORE marking baseline_unloaded so unload spikes do not pollute the baseline.
        for url in self.endpoints:
            names = ollama.resident(url)
            if names is None:
                self.report["baseline_error"] = f"Ollama at {url} is unreachable during unloaded baseline"
                return False
            for name in names:
                if not ollama.unload(url, name):
                    self.report["baseline_error"] = f"could not unload {name} for the unloaded baseline"
                    return False
        if self.should_stop():
            self.report["baseline_error"] = "stopped during unloaded baseline"
            return False
        self.recorder.mark("baseline_unloaded")
        self._sleep_sampled(base_s)
        if self.should_stop():
            self.report["baseline_error"] = "stopped during unloaded baseline"
            return False
        if self.model:
            if not self.url or not ollama.warm(self.url, self.model):
                self.report["baseline_error"] = f"could not warm {self.model}"
                return False
            if self.should_stop():
                self.report["baseline_error"] = "stopped after warming model"
                return False
            self.recorder.mark("baseline_resident")
            self._sleep_sampled(base_s)
            if self.should_stop():
                self.report["baseline_error"] = "stopped during resident baseline"
                return False
        return True

    def _sleep_sampled(self, seconds: float) -> None:
        end = time.monotonic() + seconds
        while time.monotonic() < end and not self.should_stop():
            time.sleep(min(self.recorder.interval, max(0.0, end - time.monotonic())))

    # verdict ---------------------------------------------------------

    def finish(self, state: str, exit_code) -> dict:
        """Close the recorder and produce the verdict. Safe to call once the job process has ended."""
        self.close()
        phases = self.recorder.summary()
        run = phases.get("run") or {}
        sw_max_pct = _env_float("DGXQ_BENCH_SW_THERMAL_MAX_PCT", SW_THERMAL_MAX_PCT)
        hw_max_pct = _env_float("DGXQ_BENCH_HW_THERMAL_MAX_PCT", HW_THERMAL_MAX_PCT)
        hw_sustain = max(1, int(_env_float("DGXQ_BENCH_HW_THERMAL_SUSTAIN_SAMPLES", HW_THERMAL_SUSTAIN_SAMPLES)))
        with self.recorder._lock:
            for phase, acc in self.recorder.acc.items():
                if phase in ("preflight", "postflight"):
                    continue
                samples = acc["samples"]
                sw_n = acc["sw_thermal_samples"]
                hw_n = acc["hw_throttled_samples"]
                hw_max_streak = self.recorder._hw_thermal_max_streak.get(phase, 0)
                if samples > 0 and hw_n > 0:
                    hw_pct = 100.0 * hw_n / samples
                    if ((hw_pct >= hw_max_pct or hw_max_streak >= hw_sustain)
                            and ("throttle", phase) not in self.recorder._flagged):
                        self.recorder._flagged.add(("throttle", phase))
                        hw_masks = [k for k in acc.get("throttle_masks") or {}
                                    if not _is_sw_thermal_only(_parse_mask(k))]
                        mask_label = "/".join(sorted(hw_masks)) or "hw"
                        self.recorder.contamination.append({
                            "kind": "gpu_throttled", "phase": phase,
                            "detail": f"GPU throttled during {phase} (mask {mask_label}, {hw_n}/{samples} samples, {hw_pct:.1f}%)",
                            "ts": round(time.time(), 3),
                        })
                if samples > 0 and sw_n > 0:
                    pct = 100.0 * sw_n / samples
                    if pct >= sw_max_pct and ("throttle", phase) not in self.recorder._flagged:
                        self.recorder._flagged.add(("throttle", phase))
                        self.recorder.contamination.append({
                            "kind": "gpu_throttled", "phase": phase,
                            "detail": f"GPU throttled during {phase} (mask 0x20, {sw_n}/{samples} samples, {pct:.1f}%)",
                            "ts": round(time.time(), 3),
                        })
            for item in self.recorder.contamination:
                if item.get("kind") == "gpu_throttled" and "samples," not in item.get("detail", ""):
                    p_acc = phases.get(item.get("phase")) or {}
                    n, total = p_acc.get("throttled_samples") or 0, p_acc.get("samples") or 0
                    if total > 0 and n > 0:
                        item["detail"] = f"{item['detail']} ({n}/{total} samples, {p_acc.get('throttled_pct', 0.0):.1f}%)"
        invalid = list(self.report.get("invalid_reasons") or [])
        job_exit_note = None
        if state != "done":
            job_exit_note = f"job ended {state} (exit {exit_code})"
        if not run.get("samples"):
            invalid.append("no run samples")
        elif run.get("avg_power_w") is None:
            invalid.append("power unreadable during run")
        for item in self.recorder.contamination:
            invalid.append(f"{item['kind']}: {item['detail']}")
        total_samples = sum(int(a.get("samples") or 0) for a in self.recorder.acc.values())
        unreadable = self.recorder.unreadable
        max_unreadable_streak = self.recorder.max_unreadable_streak
        if unreadable > 0:
            max_streak_lim = max(1, int(_env_float("DGXQ_BENCH_UNREADABLE_MAX_STREAK", UNREADABLE_MAX_STREAK)))
            max_count_lim = max(0, int(_env_float("DGXQ_BENCH_UNREADABLE_MAX_COUNT", UNREADABLE_MAX_COUNT)))
            max_pct_lim = _env_float("DGXQ_BENCH_UNREADABLE_MAX_PCT", UNREADABLE_MAX_PCT)
            unreadable_pct = (100.0 * unreadable / total_samples) if total_samples > 0 else 100.0
            if (max_unreadable_streak >= max_streak_lim
                    or unreadable > max_count_lim
                    or (max_pct_lim > 0 and unreadable_pct >= max_pct_lim)):
                invalid.append(
                    f"unreadable_gpu_apps: nvidia-smi compute-apps failed {unreadable} time(s) "
                    f"(max streak {max_unreadable_streak}, {unreadable_pct:.2f}%)"
                )
        if self.quiet_offenders:
            # Only a run that went ahead despite the offenders was "allowed"; a refused run just failed.
            allowed = " (allowed by --allow-noisy)" if self.job.get("allow_noisy") else ""
            invalid.append(f"box not quiet at start{allowed}: " + "; ".join(self.quiet_offenders))
        expect = self.job.get("expect_count")
        observed, result_keys = self._result_count_info()
        if expect is not None and observed != expect:
            keys_note = f" (result.json keys: {result_keys})" if observed is None and result_keys is not None else ""
            invalid.append(f"expected count {expect}, job reported {observed}{keys_note}")
        # Completed measured set (#1806): score/exit failure alone must not erase validity when
        # expect_count matched and nothing else contaminated the run.
        count_matched = expect is not None and observed == expect
        if job_exit_note is not None:
            if count_matched and not invalid:
                self.report["job_exit"] = job_exit_note
            else:
                invalid.append(job_exit_note)
        self.report.update({
            "valid": not invalid,
            "invalid_reasons": invalid,
            "phases": phases,
            "run": run,
            "contamination": list(self.recorder.contamination),
            "expect_count": expect,
            "observed_count": observed,
            "unreadable_samples": self.recorder.unreadable,
            "metrics_file": str(self.recorder.path),
        })
        return self.report

    def _result_count_info(self) -> tuple[object, list[str] | None]:
        """Read how many items the job finished from result.json.

        Accepts common shapes so a multi-hour success is not marked INVALID over a key alias
        (e.g. observed_count instead of count — overnight #963).
        """
        path = self.job_dir / "result.json"
        try:
            data = json.loads(path.read_text())
        except (OSError, ValueError):
            return None, None
        if not isinstance(data, dict):
            return None, None
        keys = sorted(str(k) for k in data.keys())
        # n_docs / n_ok: WC2200 router/hybrid result.json (#1174); n_docs before n_ok for doc totals.
        for name in ("count", "observed_count", "n", "total", "n_docs", "n_ok"):
            value = data.get(name)
            if value is None or isinstance(value, bool):
                continue
            if isinstance(value, int):
                return value, keys
            if isinstance(value, float) and value == int(value):
                return int(value), keys
            if isinstance(value, str):
                text = value.strip()
                if text.isdigit() or (text.startswith("-") and text[1:].isdigit()):
                    return int(text), keys
        items = data.get("items")
        if isinstance(items, (list, dict)):
            return len(items), keys
        return None, keys

    def _result_count(self):
        return self._result_count_info()[0]

    def power_view(self) -> dict:
        """The keys a timed job reports under metrics.power, taken from the run phase."""
        run = self.recorder.summary().get("run") or {}
        return {k: run.get(k) for k in ("samples", "avg_power_w", "max_power_w", "busy_samples",
                                        "avg_busy_power_w", "busy_util_threshold")}
