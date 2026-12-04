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
import re

from . import ollama, sysinfo
from .bench import is_ollama

DEFAULT_GRACE_S = 300.0


def grace_s() -> float:
    try:
        return float(os.environ.get("DGXQ_ORPHAN_GRACE_S", DEFAULT_GRACE_S))
    except ValueError:
        return DEFAULT_GRACE_S


def process_age_s(pid: int) -> float | None:
    """Seconds since the process started, from /proc. None when it cannot be read (never a guess)."""
    root = sysinfo.proc_root()
    try:
        stat = (root / str(pid) / "stat").read_text()
        uptime = float((root / "uptime").read_text().split()[0])
    except (OSError, ValueError, IndexError):
        return None
    try:
        ticks = int(stat.rsplit(")", 1)[1].split()[19])
    except (IndexError, ValueError):
        return None
    try:
        hz = os.sysconf("SC_CLK_TCK")
    except (ValueError, OSError):
        hz = 100
    return max(0.0, uptime - ticks / hz)


_CONTAINER_CGROUP = re.compile(r"docker-[0-9a-f]{12,}\.scope|/docker/[0-9a-f]{12,}|containerd|kubepods|libpod-")


def in_container(pid: int) -> bool:
    """True when the process runs inside a container (its cgroup says so). Such a runner belongs to that container's
    Ollama, which the host's endpoint cannot see, so it is never judged against the host."""
    try:
        text = (sysinfo.proc_root() / str(pid) / "cgroup").read_text()
    except OSError:
        return False
    return bool(_CONTAINER_CGROUP.search(text))


def find(apps, exclude=None, endpoints=None, grace=None) -> list[dict]:
    """Orphaned Ollama runners among the GPU compute processes `apps` (from sysinfo.compute_apps()).

    `exclude(pid)` is true for a process that belongs to a queue job. Returns [{pid, name, mb, age_s, why}], empty when
    there is nothing to report or nothing can be judged.
    """
    if not apps:
        return []
    runners = [(pid, name, mem) for pid, name, mem in apps
               if is_ollama(name) and not (exclude and exclude(pid)) and not in_container(pid)]
    if not runners:
        return []
    urls = ollama.endpoints() if endpoints is None else endpoints
    if not urls:
        return []
    for url in urls:
        resident = ollama.resident(url)
        if resident is None:
            return []  # cannot ask Ollama: unknown, so nothing is blamed
        if resident:
            return []  # a model is loaded: a runner cannot be tied to it, so none is called an orphan
    limit = grace_s() if grace is None else grace
    found = []
    for pid, name, mem in runners:
        age = process_age_s(pid)
        if age is None or age < limit:
            continue
        found.append({
            "pid": pid, "name": name, "mb": mem, "age_s": round(age, 1),
            "why": f"Ollama runner up {int(age // 60)} min with no model loaded",
        })
    return found


def describe(orphan: dict) -> str:
    mb = f", {orphan['mb']:.0f} MB" if orphan.get("mb") else ""
    return f"orphaned {orphan['name']} (pid {orphan['pid']}{mb}; {orphan['why']})"
