"""Who holds the GPU when a bench is refused as "not quiet": the process, where it runs, and the container it lives in.

Read-only. Nothing here signals a process. A process nobody can tie to a job may be a person's, so the answer is for the
person at the keyboard, and the queue never acts on it.
"""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

from . import common, docker

_CONTAINER_ID = re.compile(r"([0-9a-f]{64})")


def _read(path: str) -> bytes:
    try:
        return Path(path).read_bytes()
    except OSError:
        return b""


def _cmdline(pid: int, limit: int = 200) -> str:
    return _read(f"/proc/{pid}/cmdline").replace(b"\0", b" ").decode("utf-8", "replace").strip()[:limit]


def _parent(pid: int) -> int | None:
    """Parent pid from /proc/PID/stat. The command name may contain spaces or ')', so split after the last ')'."""
    fields = _read(f"/proc/{pid}/stat").decode("utf-8", "replace").rsplit(")", 1)[-1].split()
    try:
        return int(fields[1])
    except (IndexError, ValueError):
        return None


def _age_s(pid: int) -> int | None:
    try:
        out = subprocess.run(["ps", "-o", "etimes=", "-p", str(pid)], capture_output=True, text=True, timeout=5).stdout
        return int(out.strip())
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


def _container(pid: int) -> dict | None:
    """The container the process runs in, from its cgroup path (the full 64-character id appears there)."""
    text = _read(f"/proc/{pid}/cgroup").decode("utf-8", "replace")
    for match in _CONTAINER_ID.finditer(text):
        rows = docker.inspect([match.group(1)])
        if rows:
            row = rows[0]
            return {"name": row["name"], "image": row["image"], "project": row.get("project"),
                    "service": row.get("service"), "running": row["running"]}
    return None


def explain(pid: int) -> dict:
    cwd = None
    try:
        cwd = os.readlink(f"/proc/{pid}/cwd")
    except OSError:
        pass
    ppid = _parent(pid)
    return {
        "pid": pid,
        "cmdline": _cmdline(pid),
        "cwd": cwd,
        "parent_pid": ppid,
        "parent_cmdline": _cmdline(ppid, 120) if ppid and ppid > 1 else None,
        "age_s": _age_s(pid),
        "container": _container(pid),
    }


def sentence(info: dict) -> str:
    """One line a person can act on: the process, its container or directory, and how long it has run."""
    container = info.get("container")
    if container and container.get("project"):
        place = f"container {container['name']} (compose project {container['project']})"
    elif container:
        place = f"container {container['name']}"
    elif info.get("cwd"):
        place = f"outside any container, in {info['cwd']}"
    else:
        place = "outside any container"
    runtime = info.get("runtime") or info.get("cmdline", "")[:40] or "process"
    age = f", running {common.format_duration(info['age_s'])}" if info.get("age_s") is not None else ""
    return f"pid {info['pid']} ({runtime}) {place}{age}"


def report(store) -> dict:
    """Every foreign GPU process with its owner details. `readable` is False when nvidia-smi cannot be asked."""
    from . import runtimes
    apps, foreign = runtimes.classify_gpu_users(store)
    holders = []
    for row in foreign:
        info = explain(row["pid"])
        info.update({"runtime": row.get("name"), "mb": row.get("mb"), "orphan": bool(row.get("orphan")),
                     "why": row.get("why")})
        info["sentence"] = sentence(info)
        holders.append(info)
    return {"readable": apps is not None, "holders": holders}
