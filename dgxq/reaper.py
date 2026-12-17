"""Cleanup: the reaper runs when a job ends, the janitor runs on a timer.

Reaper (per job, on every end path): unload models that were not resident before the job started,
and stop containers created after the job started. Anything the job already found running is left
alone, because someone else put it there.

Janitor (strict policy): while no bench is running, any resident model that no running job owns,
that is not pinned, and that has no keep-warm window is unloaded after a grace period.
"""

from __future__ import annotations

import json
import os
import signal
import threading
import time
from pathlib import Path

from . import capture, common, docker, ollama, orphans, sessions, sysinfo
from .bench import is_ollama


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, str(default)))
    except ValueError:
        return default


def grace_s() -> float:
    return _env_float("DGXQ_JANITOR_GRACE_S", 120.0)


def interval_s() -> float:
    return max(0.1, _env_float("DGXQ_JANITOR_INTERVAL_S", 15.0))


def reap_grace_s() -> float:
    """Seconds a leftover process gets after SIGTERM before SIGKILL."""
    return max(0.0, _env_float("DGXQ_REAP_GRACE_S", 5.0))


def residual_ram_mb() -> float:
    """RAM that did not come back after a job, in MB, before it is reported as residue."""
    return max(0.0, _env_float("DGXQ_RESIDUAL_RAM_MB", 4096.0))


def residue_settle_s(job: dict | None = None) -> float:
    """How long to let the kernel give memory back after an unload before judging RAM.

    Stack jobs use a longer settle by default: containers and container-Ollama take longer to release RSS.
    """
    if job and job.get("stack"):
        return max(0.0, _env_float("DGXQ_STACK_RESIDUE_SETTLE_S", 30.0))
    return max(0.0, _env_float("DGXQ_RESIDUE_SETTLE_S", 10.0))


def unload_attempts() -> int:
    """Outer unload attempts in the reaper (each attempt already retries inside ollama.unload)."""
    return max(1, int(_env_float("DGXQ_UNLOAD_ATTEMPTS", 3)))


def unload_backoff_s() -> float:
    return max(0.0, _env_float("DGXQ_UNLOAD_BACKOFF_S", 2.0))


def unload_with_retries(store, url: str, name: str, job_id: int, *, phase: str = "after") -> tuple[bool, int]:
    """Try unload up to unload_attempts times with backoff. Returns (ok, attempts_used).

    Each outer attempt uses a single Ollama call (retries=1) so the backoff here is what the operator tunes,
    instead of nesting ollama.unload's own retry loop three times.
    """
    attempts = unload_attempts()
    pause = unload_backoff_s()
    for i in range(attempts):
        if ollama.unload(url, name, retries=1, pause=0.1):
            return True, i + 1
        if i + 1 < attempts and pause > 0:
            time.sleep(pause)
    store.add_event("alert", "unload_failed",
                    f"Could not unload {name} at {url} {phase} job {job_id} after {attempts} attempt(s)",
                    {"job": job_id, "model": name, "url": url, "attempts": attempts})
    return False, attempts


def clean_slate_enabled() -> bool:
    return os.environ.get("DGXQ_CLEAN_SLATE", "1") != "0"


def _pin_key(url, model):
    return f"pin|{url}|{model}"


def _warm_key(url, model):
    return f"keepwarm|{url}|{model}"


def pin(store, url, model):
    store.kv_set(_pin_key(url, model), "1")


def unpin(store, url, model):
    store.kv_del(_pin_key(url, model))


def pins(store):
    return [k.split("|", 2)[1:] for k in store.kv_prefix("pin|")]


def is_pinned(store, url, model) -> bool:
    return store.kv_get(_pin_key(url, model)) is not None


def set_keep_warm(store, url, model, until):
    store.kv_set(_warm_key(url, model), str(until))


def keep_warm_active(store, url, model, now) -> bool:
    value = store.kv_get(_warm_key(url, model))
    if value is None:
        return False
    try:
        return float(value) > now
    except (TypeError, ValueError):
        return False


def owned_models(store, exclude_job=None) -> list[str]:
    """Model names a running job declared. These are never unloaded out from under that job."""
    return [j["model"] for j in store.running() if j["model"] and j["id"] != exclude_job]


def _owned(name, owned) -> bool:
    return any(ollama._same(name, o) or ollama._same(o, name) for o in owned)


def snapshot(store, job_url=None) -> dict:
    """What was resident before a job started. Stored on the job so reaping is based on facts."""
    models = {}
    for url in ollama.endpoints(job_url):
        models[url] = ollama.resident(url)
    ids = docker.running_ids()
    everything = docker.all_ids()
    apps = sysinfo.compute_apps()
    return {"ts": store.clock(), "models": models, "containers": ids or [], "docker": ids is not None,
            "all_containers": everything or [],
            "gpu_pids": [pid for pid, _name, _mem in (apps or [])], "ram_mb": sysinfo.mem_available_mb()}


# -- processes a job leaves behind ---------------------------------------------------------------------------

def job_processes(run_id) -> list[int]:
    """Every process whose environment carries this run's DGXQ_RUN_ID.

    The worker puts a unique id in the job's environment. Children inherit it, and it survives setsid, nohup, and
    reparenting to init, which is how a daemonised vLLM server or a backgrounded loader is still tied to its job.
    Nothing else in the system has this exact id, so no other job's or person's process can match.
    """
    if not run_id:
        return []
    needle = f"DGXQ_RUN_ID={run_id}".encode()
    try:
        entries = list(sysinfo.proc_root().iterdir())
    except OSError:
        return []
    me = os.getpid()
    found = []
    for entry in entries:
        if not entry.name.isdigit() or int(entry.name) == me:
            continue
        try:
            environ = (entry / "environ").read_bytes()
        except OSError:
            continue  # gone, or not ours to read
        if needle in environ.split(b"\0"):
            found.append(int(entry.name))
    return sorted(found)


def _is_zombie(pid: int) -> bool:
    """True when /proc/<pid>/stat reports state Z (zombie) so reap loops do not spin 5s on unreaped zombies."""
    try:
        text = (sysinfo.proc_root() / str(pid) / "stat").read_text(errors="ignore")
        idx = text.rfind(")")
        if idx >= 0:
            fields = text[idx + 2:].split()
            return bool(fields and fields[0] == "Z")
    except OSError:
        pass
    return False


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return not _is_zombie(pid)


def _group_alive(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    # If the group leader itself is the only process and is a zombie, os.killpg still succeeds; check leader.
    if _is_zombie(pgid):
        try:
            for entry in sysinfo.proc_root().iterdir():
                if not entry.name.isdigit() or int(entry.name) == pgid:
                    continue
                text = (entry / "stat").read_text(errors="ignore")
                idx = text.rfind(")")
                if idx < 0:
                    continue
                fields = text[idx + 2:].split()
                if len(fields) >= 3 and fields[2] == str(pgid) and fields[0] != "Z":
                    return True
            return False
        except OSError:
            return False
    return True


def stop_pids(pids, grace=None) -> list[int]:
    """TERM, a grace period, then KILL. Returns the pids that were running when asked."""
    grace = reap_grace_s() if grace is None else grace
    live = [p for p in pids if _alive(p)]
    for pid in live:
        try:
            os.kill(pid, signal.SIGTERM)
        except OSError:
            pass
    end = time.monotonic() + grace
    while time.monotonic() < end and any(_alive(p) for p in live):
        time.sleep(0.05)
    for pid in live:
        if _alive(pid):
            try:
                os.kill(pid, signal.SIGKILL)  # also ends a process that thermal guard left stopped
            except OSError:
                pass
    return live


def stop_group(pgid, grace=None) -> bool:
    """Stop whatever is still in the job's process group after its runner exited. True if anything was."""
    if not pgid or pgid <= 1 or pgid == os.getpgrp() or not _group_alive(pgid):
        return False
    grace = reap_grace_s() if grace is None else grace
    try:
        os.killpg(pgid, signal.SIGTERM)
    except OSError:
        return False
    end = time.monotonic() + grace
    while time.monotonic() < end and _group_alive(pgid):
        time.sleep(0.05)
    if _group_alive(pgid):
        try:
            os.killpg(pgid, signal.SIGKILL)
        except OSError:
            pass
    return True


def stop_job_processes(job, group=True) -> dict:
    """Everything this run started that is still alive: its process group, and anything carrying its run id."""
    run_id = (job.get("metrics") or {}).get("run_id")
    pid = job.get("pid")
    # Brief settle so normal exiting subshells / short-lived children aren't falsely flagged as leftovers.
    time.sleep(0.1)
    safe_group = group and bool(pid)
    if safe_group and job.get("pid_start"):
        current_start = common.proc_start(pid)
        if current_start is not None and current_start != job["pid_start"]:
            safe_group = False  # PID recycled to an unrelated process
    stopped_group = stop_group(pid) if safe_group else False
    pids = stop_pids(job_processes(run_id))
    return {"pids": pids, "group": stopped_group}


# -- a clean slate before a GPU job ---------------------------------------------------------------------------

def clean_slate(store, job, now=None) -> dict:
    """Unload every model nobody owns, so a GPU job starts with the GPU memory to itself.

    Kept: the job's own declared model, models a running job declared, pinned models, and keep-warm windows.
    Whatever else is resident is idle by definition (it came from outside the queue, or from a job whose
    cleanup was skipped), and it would otherwise take memory from this job.
    """
    now = now or store.clock()
    actions = {"unloaded": [], "unload_failed": [], "unreachable": []}
    owned = [j["model"] for j in store.running() if j["model"] and j["id"] != job["id"]]
    for url in ollama.endpoints(job.get("ollama_url")):
        names = ollama.resident(url)
        if names is None:
            actions["unreachable"].append(url)
            continue
        for name in names:
            if job.get("model") and ollama._same(name, job["model"]):
                continue
            if _owned(name, owned) or is_pinned(store, url, name) or keep_warm_active(store, url, name, now):
                continue
            ok, _attempts = unload_with_retries(store, url, name, job["id"], phase="before")
            entry = {"url": url, "model": name}
            if ok:
                actions["unloaded"].append(entry)
            else:
                actions["unload_failed"].append(entry)
    return actions


def _known(full_id: str, short_ids) -> bool:
    """`docker ps` prints 12-character ids and `docker inspect` the full one, so compare by prefix."""
    return any(full_id.startswith(short) for short in short_ids if short)


def is_crash_looping(row: dict, threshold: int = 3) -> bool:
    restarts = int(row.get("restart_count") or 0)
    restarting = bool(row.get("restarting")) or str(row.get("status") or "").lower() == "restarting"
    return restarts >= threshold and (restarting or row.get("exit_code") not in (None, 0))


def _already_deferred_ids(store, exclude_job_id: int) -> set[str]:
    """Container IDs already tracked as deferred by an earlier finished job, so a later overlapping job
    does not misattribute another job's containers to itself."""
    raw = store.kv_get("deferred_job_ids")
    if not raw:
        return set()
    try:
        job_ids = json.loads(raw)
    except ValueError:
        return set()
    ids = set()
    for jid in job_ids:
        if jid == exclude_job_id:
            continue
        other = store.get(jid)
        if not other:
            continue
        for cid in ((other.get("metrics") or {}).get("reaper") or {}).get("deferred_containers") or []:
            ids.add(cid)
    return ids


def _reap_containers(store, job, snap, others, actions) -> None:
    """Stop and remove the containers this job created; leave the rest for their owners.

    Created = not in the snapshot taken when the job started. A container is deferred, not touched, when it began
    after another running job started, because that job may own it — EXCEPT when it is tagged with this job's
    DGXQ_RUN_ID or is actively crash-looping without another stack holder (so a crash-looping container never keeps
    spinning for hours after cancel). Containers already deferred by an earlier finished job are left to the janitor
    instead of being misattributed to this job.
    """
    before_running = snap.get("containers") or []
    before_all = snap.get("all_containers") or snap.get("containers") or []
    running_now = docker.running_ids()
    everything = docker.all_ids()
    if running_now is None or everything is None:
        return
    created = [cid for cid in everything if not _known(cid, before_all)]
    restarted_ids = [cid for cid in running_now if _known(cid, before_all) and not _known(cid, before_running)]
    rows = docker.inspect(created + restarted_ids)
    my_run_id = (job.get("metrics") or {}).get("run_id")
    other_run_ids = {
        (j.get("metrics") or {}).get("run_id")
        for j in others if (j.get("metrics") or {}).get("run_id")
    }
    other_deferred = _already_deferred_ids(store, job["id"])
    other_starts = [j["started_at"] for j in others if j.get("started_at")]
    stop_ids, remove_ids, stopped, removed, deferred = [], [], [], [], []
    for row in rows:
        if is_ollama(row["image"]) or is_ollama(row["name"]):
            continue
        if others and other_deferred and _known(row["id"], other_deferred):
            continue  # owned by an earlier job's deferred list while neighbours still run; let janitor/last-out clean it
        c_run_id = row.get("run_id")
        if c_run_id and c_run_id in other_run_ids:
            continue  # explicitly belongs to another active job
        mine_by_run_id = bool(my_run_id and c_run_id == my_run_id)
        # Began after another running job started, so it may be that job's container.
        began = row.get("started") or row["created"]
        neighbour = (not mine_by_run_id) and (
            any(began >= s - 1 for s in other_starts) if began is not None else bool(other_starts)
        )
        held = bool(row.get("project")) and bool(store.stack_holders(row["project"], exclude=job["id"]))
        crash_loop = is_crash_looping(row) and not held
        if (neighbour or held) and not crash_loop:
            deferred.append(row)
            continue
        if _known(row["id"], before_all):  # restarted: it was here before the job
            if row["running"] or row.get("restarting"):
                stop_ids.append(row["id"])
                stopped.append(row["name"])
            continue
        if row["running"] or row.get("restarting"):
            stop_ids.append(row["id"])
        remove_ids.append(row["id"])
        stopped.append(row["name"])
        removed.append(row["name"])
    # Capture logs & --collect BEFORE docker stop so `--rm` containers are not auto-deleted before capture.
    if remove_ids and job.get("job_dir"):
        to_capture = [r for r in rows if r["id"] in remove_ids]
        collect_specs = () if job.get("stack") else (job.get("collect") or ())
        cap = capture.capture_containers(job["job_dir"], to_capture, collect=collect_specs)
        if cap:
            actions["captured"] = cap
    if stop_ids:
        docker.stop(stop_ids)
    if remove_ids and not docker.remove(remove_ids):
        # Retry individually so one auto-removed `--rm` container does not defer the entire batch.
        still_present = {r["id"] for r in docker.inspect(remove_ids)}
        kept_removed = []
        for row in rows:
            cid = row["id"]
            if cid not in remove_ids:
                continue
            if cid not in still_present or docker.remove([cid]):
                kept_removed.append(row["name"])
            else:
                deferred.append(row)
        removed = kept_removed
    actions["stopped"] = stopped
    actions["removed"] = removed
    actions["deferred"].extend({"container": r["name"]} for r in deferred)
    actions["deferred_containers"] = [r["id"] for r in deferred]


def reap(store, job, snap, now=None, group=True) -> dict:
    """Clean up what this job left behind. Returns a record of every action, for the job's metrics.

    Other jobs may be running in the other lanes. Anything one of them could own is left alone and
    recorded under "deferred": an undeclared model that appeared during a shared run, or a container
    created after another running job started. The janitor or a later reap picks those up when the box is idle.
    """
    now = now or store.clock()
    actions = {"unloaded": [], "unload_failed": [], "stopped": [], "removed": [], "unreachable": [], "deferred": [],
               "deferred_containers": [],
               "processes_stopped": [], "group_stopped": False}
    # Processes first: a leftover server may be what holds the model or the memory.
    procs = stop_job_processes(job, group=group)
    actions["processes_stopped"] = procs["pids"]
    actions["group_stopped"] = procs["group"]
    if procs["pids"] or procs["group"]:
        if procs["pids"]:
            msg = (f"job {job['id']} left processes running; stopped "
                   f"{len(procs['pids'])} by run id"
                   + (" and its process group" if procs["group"] else ""))
        else:
            msg = f"job {job['id']} left processes running; stopped leftover process group"
        sev = "info" if (job.get("state") == "cancelled" or job.get("cancel_requested")
                         or store.is_cancel_requested(job["id"])) else "warn"
        store.add_event(sev, "processes_stopped", msg,
                        {"job": job["id"], "pids": procs["pids"]})
    others = [j for j in store.running() if j["id"] != job["id"]]
    owned = [j["model"] for j in others if j["model"]]
    before = (snap or {}).get("models", {})
    for url in ollama.endpoints(job.get("ollama_url")):
        names = ollama.resident(url)
        if names is None:
            actions["unreachable"].append(url)
            store.add_event("warn", "endpoint_unreachable", f"Ollama at {url} did not answer during reap",
                            {"job": job["id"], "url": url})
            continue
        known = set(before.get(url) or [])
        for name in names:
            if name in known or _owned(name, owned) or is_pinned(store, url, name):
                continue
            if keep_warm_active(store, url, name, now):
                continue
            declared = bool(job.get("model")) and ollama._same(name, job["model"])
            if others and not declared:
                actions["deferred"].append({"url": url, "model": name})
                continue
            ok, _attempts = unload_with_retries(store, url, name, job["id"], phase="after")
            entry = {"url": url, "model": name}
            if ok:
                actions["unloaded"].append(entry)
            else:
                # Stack-backed 122B jobs often need a longer post-teardown settle (#1077); one more
                # outer unload pass after an extended wait before we declare residue/sticky break.
                if job.get("stack"):
                    extra = max(5.0, _env_float("DGXQ_STACK_UNLOAD_RETRY_S", 20.0))
                    time.sleep(extra)
                    ok2, _a2 = unload_with_retries(store, url, name, job["id"], phase="after-stack-settle")
                    if ok2:
                        actions["unloaded"].append(entry)
                        actions.setdefault("unload_retried", []).append({**entry, "settle_s": extra})
                        continue
                actions["unload_failed"].append(entry)
    if (snap or {}).get("docker") and job.get("started_at"):
        _reap_containers(store, job, snap, others, actions)
    return actions


class Janitor(threading.Thread):
    """Unloads idle models on a timer. Pauses while a bench runs, because a bench owns the box."""

    def __init__(self, store, interval=None, home=None, housekeeping_s=None, coord_lock=None):
        super().__init__(daemon=True, name="dgxq-janitor")
        self.store = store
        self.interval = interval if interval is not None else interval_s()
        self.home = home
        self.housekeeping_s = housekeeping_s if housekeeping_s is not None else _env_float("DGXQ_HOUSEKEEPING_S", 3600.0)
        self.coord_lock = coord_lock or threading.RLock()
        self.last_housekeeping = 0.0
        self.idle_since: dict = {}
        self.orphans_seen: set = set()
        self.stopping = threading.Event()
        self.last_error = None

    def watch_orphans(self) -> list[dict]:
        """Alert once for each Ollama runner that holds GPU memory with nothing loaded. Never stops it: a person does."""
        apps = sysinfo.compute_apps()
        if apps is None:
            return []
        running = self.store.running()
        run_pids = {j["pid"] for j in running if j.get("pid")}
        run_pgids = {common.pgrp_of(p) for p in run_pids} - {None}
        active_run_ids = {(j.get("metrics") or {}).get("run_id") for j in running} - {None}

        def _owned(pid: int) -> bool:
            if pid in run_pids:
                return True
            pg = common.pgrp_of(pid)
            return pg is not None and pg in run_pgids

        found = orphans.find(apps, exclude=_owned, active_run_ids=active_run_ids)
        current = {o["pid"] for o in found}
        for orphan in found:
            if orphan["pid"] not in self.orphans_seen:
                self.store.add_event("alert", "orphan_runner", orphans.describe(orphan) + "; stop it by hand",
                                     orphan)
        self.orphans_seen = current
        return found

    def run(self):
        while not self.stopping.is_set():
            errors = []
            for name, fn in (
                ("sweep", self.sweep),
                ("sweep_stacks", self.sweep_stacks),
                ("sweep_deferred_containers", self.sweep_deferred_containers),
                ("watch_orphans", self.watch_orphans),
                ("housekeep", self.housekeep),
            ):
                try:
                    fn()
                except Exception as exc:  # one failing phase must never halt housekeeping or backups
                    errors.append(f"{name}: {exc!r}")
                    self.store.add_event("alert", "janitor_error", f"janitor {name} failed: {exc!r}")
            self.last_error = "; ".join(errors) if errors else None
            self.stopping.wait(self.interval)

    def sweep_stacks(self) -> list:
        """Take down stacks dgxq started that no job needs any more (a cancelled queue entry, a daemon that died).

        Checks bench state under coord_lock, then runs `stacks.sweep_orphans` outside coord_lock so slow
        `docker compose down` never starves the scheduler or systemd watchdog."""
        from . import stacks
        with self.coord_lock:
            if self.home is None or any(j["kind"] == "bench" for j in self.store.running()):
                return []
        gone = stacks.sweep_orphans(self.home, self.store)
        for item in gone:
            if item["action"] == "stopped":
                self.store.add_event("info", "stack_stopped", f"stack {item['project']} stopped: nothing needed it",
                                     item)
            elif item["action"] == "failed":
                self.store.add_event("warn", "stack_teardown_failed",
                                     f"stack {item['project']}: {item.get('why')}"[:300], item)
        return gone

    def _deferred_jobs(self) -> list[dict]:
        """O(1) lookup of jobs with deferred containers via kv['deferred_job_ids'], with one-time bootstrap."""
        raw = self.store.kv_get("deferred_job_ids")
        if raw is None:
            jobs = [j for j in self.store.recent(limit=200)
                    if ((j.get("metrics") or {}).get("reaper") or {}).get("deferred_containers")]
            self.store.kv_set("deferred_job_ids", json.dumps([j["id"] for j in jobs]))
            return jobs
        try:
            ids = json.loads(raw)
        except ValueError:
            ids = []
        if not ids:
            return []
        out = []
        for jid in ids:
            job = self.store.get(jid)
            if job and ((job.get("metrics") or {}).get("reaper") or {}).get("deferred_containers"):
                out.append(job)
        return out

    def sweep_deferred_containers(self) -> list:
        """Remove containers that a job deferred because another job was running when they started.

        Only once nothing is running, so no job can be using them. Runs slow docker stop/rm outside coord_lock."""
        with self.coord_lock:
            if self.store.running():
                return []
            jobs = self._deferred_jobs()
            pending = {}
            for job in jobs:
                for cid in ((job.get("metrics") or {}).get("reaper") or {}).get("deferred_containers") or []:
                    pending.setdefault(cid, job["id"])
            if not pending:
                if self.store.kv_get("deferred_job_ids") not in (None, "[]"):
                    self.store.kv_set("deferred_job_ids", "[]")
                return []
        found = {}
        rows = docker.inspect(list(pending))
        for row in rows:
            full = row.get("id") or ""
            for cid in pending:
                if full.startswith(cid):
                    found[cid] = row
        removable = []
        for cid, row in found.items():
            if row.get("project") and self.store.stack_holders(row["project"]):
                continue
            removable.append(row)
        gone = set()
        if removable and not self.store.running():
            docker.stop([r["id"] for r in removable if r["running"] or r.get("restarting")])
            if docker.remove([r["id"] for r in removable]):
                gone = {r["id"] for r in removable}
            else:
                for row in removable:
                    if docker.remove([row["id"]]):
                        gone.add(row["id"])
            if gone:
                removed_names = [r["name"] for r in removable if r["id"] in gone]
                self.store.add_event("info", "containers_removed",
                                     "removed containers left by earlier jobs: " + ", ".join(removed_names),
                                     {"containers": removed_names})
        still = {cid for cid, row in found.items() if row["id"] not in gone}
        remaining_jids = []
        for job in jobs:
            reaped = (job.get("metrics") or {}).get("reaper") or {}
            mine = reaped.get("deferred_containers") or []
            kept = [cid for cid in mine if cid in still]
            if kept:
                remaining_jids.append(job["id"])
            if kept != mine:
                self.store.merge_metrics(job["id"], reaper={**reaped, "deferred_containers": kept})
        self.store.kv_set("deferred_job_ids", json.dumps(remaining_jids))
        return sorted(gone)

    def housekeep(self, force=False) -> dict | None:
        """Retention, at most once per housekeeping interval. Only when a home directory is known."""
        if self.home is None:
            return None
        now_m = time.monotonic()
        if not force and self.last_housekeeping and now_m - self.last_housekeeping < self.housekeeping_s:
            return None
        from . import housekeeping, hostdisk, reclaim
        self.last_housekeeping = now_m
        report = housekeeping.run(self.store, self.home)
        parts = [f"removed {v} {k.replace('_removed', '')}" for k, v in report.items()
                 if v and k.endswith("_removed")]
        if report.get("backup"):  # `backup` is the file just written, not something deleted
            parts.append(f"backed up the database to {report['backup']}")
        if parts:
            self.store.add_event("info", "housekeeping", "retention: " + "; ".join(parts), report)
        # Host disk pressure + scheduled safe reclaim (models/bakeoffs handled post-job / refuse orphan).
        lvl = hostdisk.level(self.home)
        if lvl in ("warn", "refuse", "kill"):
            self.store.add_event(
                "warn" if lvl == "warn" else "alert", "disk_pressure",
                f"host disk pressure: {lvl}",
                {"level": lvl, **hostdisk.disk_stats(self.home)})
        bench_running = any(j.get("kind") == "bench" for j in self.store.running())
        try:
            auto = reclaim.auto_reclaim(self.store, Path(self.home), bench_running=bench_running)
        except Exception as exc:
            auto = None
            self.store.add_event("warn", "reclaim_auto", f"auto reclaim failed: {exc!r}", {})
        if auto:
            deleted_n = len(auto.get("deleted") or [])
            self.store.add_event(
                "info", "reclaim_auto",
                f"auto reclaim ({lvl}): {deleted_n} action(s), "
                f"~{auto.get('reclaimed_mb', 0):.0f} MB",
                {"level": lvl, "triggers": auto.get("triggers"),
                 "deleted_n": deleted_n, "reclaimed_mb": auto.get("reclaimed_mb"),
                 "errors_n": len(auto.get("errors") or [])})
            report["reclaim_auto"] = {
                "level": lvl, "deleted_n": deleted_n,
                "reclaimed_mb": auto.get("reclaimed_mb"),
            }
        return report

    def stop(self):
        self.stopping.set()

    def sweep(self, force=False, ignore_job=None) -> dict:
        """One pass. Runs while no non-hold job is running, so it cannot unload a model a job is using.

        Network Ollama calls run outside coord_lock so an unreachable endpoint never starves Worker.schedule()."""
        from . import reservations
        with self.coord_lock:
            now = self.store.clock()
            report = {"unloaded": [], "unload_failed": [], "unreachable": [], "skipped": []}
            running = [j for j in self.store.running() if j["id"] != ignore_job]
            if any(j["kind"] == "bench" for j in running):
                report["skipped"].append("bench running")
                self.idle_since.clear()
                return report
            # Normal light/gpu jobs pause janitor unload; long-lived held sessions (--hold) do not keep idle GPU models
            # resident forever, while still respecting any model they explicitly declared.
            non_hold = [j for j in running if not (j.get("kind") == "light" and sessions.is_hold(j))]
            if non_hold:
                report["skipped"].append("jobs running")
                if any((j.get("kind") or "gpu") != "light" for j in non_hold):
                    self.idle_since.clear()
                return report
            reserved = (
                self.store.hold(now) is not None
                or reservations.active(self.store, now) is not None
                or any(h["owner"] for h in self.store.active_holds())
            )
            if reserved and not force:
                report["skipped"].append("reservation active")
                return report
            owned = [j["model"] for j in running if j.get("model")]
            urls = ollama.endpoints()

        seen = set()
        candidates = []
        for url in urls:
            names = ollama.resident(url)
            if names is None:
                report["unreachable"].append(url)
                continue
            for name in names:
                key = (url, name)
                seen.add(key)
                if _owned(name, owned) or is_pinned(self.store, url, name):
                    self.idle_since.pop(key, None)
                    continue
                if keep_warm_active(self.store, url, name, now):
                    self.idle_since.pop(key, None)
                    continue
                first = self.idle_since.setdefault(key, now)
                if not force and now - first < grace_s():
                    continue
                candidates.append((url, name))
        for url, name in candidates:
            # Re-check right before unloading so a newly claimed job is never raced.
            now_running = [j for j in self.store.running() if j["id"] != ignore_job]
            if any(not (j.get("kind") == "light" and sessions.is_hold(j)) for j in now_running):
                break
            if ollama.unload(url, name):
                report["unloaded"].append({"url": url, "model": name})
                self.store.add_event("info", "janitor_unload", f"Unloaded idle {name} at {url}",
                                     {"url": url, "model": name})
            else:
                report["unload_failed"].append({"url": url, "model": name})
                self.store.add_event("alert", "unload_failed",
                                     f"Janitor could not unload {name} at {url}",
                                     {"url": url, "model": name})
            self.idle_since.pop((url, name), None)
        for key in list(self.idle_since):
            if key not in seen:
                self.idle_since.pop(key, None)
        return report


def wait_until_gone(url, model, timeout=60.0) -> bool:
    """Poll until a model is no longer resident. Used by bench preflight."""
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        names = ollama.resident(url)
        if names is not None and not any(ollama._same(n, model) for n in names):
            return True
        time.sleep(0.5)
    return False
