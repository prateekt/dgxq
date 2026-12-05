"""Ollama runner processes that hold GPU memory while Ollama has no model loaded.

Ollama's own runner is the process that loads a model. It exits when the model's keep-alive runs out. A runner that
stays up holding GPU memory after `/api/ps` reports nothing loaded is an orphan: nothing will use it, and it blocks
the GPU for every other user (the 77 GB runner that held the Spark's GPU after an earlier job is an example).

The rule is deliberately narrow, so it cannot blame a runner that is doing work:
  - nothing is reported while any model is resident, because the runner cannot be tied to a model (the manifests are
    root-only, and the command line names a blob, not the model);
  - nothing is reported while Ollama cannot be asked (an unanswering endpoint is unknown, not empty);
  - a runner owned by a running job is never an orphan;
  - a runner younger than DGXQ_ORPHAN_GRACE_S (default 300) is not one either: Ollama may be loading it right now;
  - a runner inside a container is not one either: the host's Ollama cannot see the container's models, so it would
    look empty even while the container is serving a model.

An orphan is reported, never killed. Stopping a process that is not the queue's needs a person.
"""

from __future__ import annotations

import os

from . import common, ollama, runtimes, sysinfo

DEFAULT_GRACE_S = 300.0


def grace_s() -> float:
    return common.env_float("DGXQ_ORPHAN_GRACE_S", DEFAULT_GRACE_S)


def process_age_s(pid: int) -> float | None:
    """Seconds since the process started, from /proc. None when it cannot be read (never a guess)."""
    fields = common.proc_stat_fields(pid)
    if not fields or len(fields) <= 19:
        return None
    try:
        uptime = float((sysinfo.proc_root() / "uptime").read_text().split()[0])
        ticks = int(fields[19])
    except (OSError, ValueError, IndexError):
        return None
    try:
        hz = os.sysconf("SC_CLK_TCK")
    except (ValueError, OSError):
        hz = 100
    return max(0.0, uptime - ticks / hz)


in_container = common.in_container


def _canon_url(url: str) -> str:
    return url.strip().rstrip("/").replace("://localhost:", "://127.0.0.1:")


def find(apps, exclude=None, endpoints=None, grace=None, active_run_ids=None) -> list[dict]:
    """Orphaned Ollama runners among the GPU compute processes `apps` (from sysinfo.compute_apps()).

    `exclude(pid)` is true for a process that belongs to a queue job. Returns [{pid, name, mb, age_s, why}], empty when
    there is nothing to report or nothing can be judged.
    """
    if not apps:
        return []
    active_runs = set(active_run_ids) if active_run_ids else set()

    def _excluded(pid: int) -> bool:
        if exclude and exclude(pid):
            return True
        if active_runs:
            rid = runtimes.run_id_of(pid)
            if rid and rid in active_runs:
                return True
        ppid = runtimes.ppid_of(pid)
        if ppid is not None:
            if exclude and exclude(ppid):
                return True
            if active_runs:
                prid = runtimes.run_id_of(ppid)
                if prid and prid in active_runs:
                    return True
        return False

    runners = [(pid, name, mem) for pid, name, mem in apps
               if runtimes.is_ollama_process(pid, name) and not _excluded(pid) and not in_container(pid)]
    if not runners:
        return []
    urls = ollama.configured_endpoints() if endpoints is None else list(endpoints)
    canon_configured = {_canon_url(u) for u in urls}
    resident_cache: dict[str, list | None] = {}

    def _resident(url: str):
        key = _canon_url(url)
        if key not in resident_cache:
            resident_cache[key] = ollama.resident(url)
        return resident_cache[key]

    default_empty: bool | None = None

    def _defaults_all_empty() -> bool:
        nonlocal default_empty
        if default_empty is not None:
            return default_empty
        if not urls:
            default_empty = False
            return False
        for url in urls:
            res = _resident(url)
            if res is None or res:
                default_empty = False
                return False
        default_empty = True
        return True

    limit = grace_s() if grace is None else grace
    found = []
    for pid, name, mem in runners:
        custom_url = runtimes.ollama_host_of(pid)
        if custom_url and _canon_url(custom_url) not in canon_configured:
            res = _resident(custom_url)
            if res is None or res:
                continue  # custom Ollama endpoint is serving a model or cannot be queried
        else:
            if not _defaults_all_empty():
                continue
        age = process_age_s(pid)
        if age is None or age < limit:
            continue
        item = {
            "pid": pid, "name": name, "mb": mem, "age_s": round(age, 1),
            "why": f"Ollama runner up {int(age // 60)} min with no model loaded",
        }
        if custom_url and _canon_url(custom_url) not in canon_configured:
            item["endpoint"] = custom_url
        found.append(item)
    return found


def describe(orphan: dict) -> str:
    mb = f", {orphan['mb']:.0f} MB" if orphan.get("mb") else ""
    return f"orphaned {orphan['name']} (pid {orphan['pid']}{mb}; {orphan['why']})"
