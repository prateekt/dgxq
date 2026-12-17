"""Provenance: what a result was produced from. Recorded at the start of every job in metrics.provenance, so a number
can be traced back to code, data, model and software, and two numbers can be told apart when one of those changed.

Recorded: git sha, branch and a dirty flag (with a hash of the uncommitted diff), host and driver versions, the Ollama
model digest, the images of running containers, and hashes of required inputs. Environment variable NAMES are kept,
never values: they hold tokens."""

from __future__ import annotations

import hashlib
import os
import re
import socket
import subprocess
import sys
import time
from pathlib import Path

from . import CAPABILITIES, __version__, docker, ollama, sysinfo, workspace

MAX_DIFF_BYTES = 50 * 1024 * 1024
HOST_TTL_S = 60.0
_host_cache: dict = {}


def _git(cwd, *args, timeout=5.0):
    try:
        out = subprocess.run(["git", "-C", str(cwd), *args], capture_output=True, timeout=timeout,
                             env=workspace.clean_env())
    except (OSError, subprocess.SubprocessError):
        return None
    return out.stdout if out.returncode == 0 else None


def _is_pycache_path(rel: str) -> bool:
    clean = rel.strip().strip('"').rstrip("/")
    if not clean:
        return False
    parts = clean.split("/")
    return "__pycache__" in parts or clean.endswith(".pyc")


def git_state(cwd, *, ignore_pycache: bool = False) -> dict | None:
    """The repository the job runs in, or None when cwd is not inside one."""
    if not cwd or not Path(cwd).is_dir():
        return None
    root = _git(cwd, "rev-parse", "--show-toplevel")
    if root is None:
        return None
    sha = _git(cwd, "rev-parse", "HEAD")
    branch = _git(cwd, "rev-parse", "--abbrev-ref", "HEAD")
    status = _git(cwd, "status", "--porcelain=v1")
    changed, untracked = [], []
    for line in (status or b"").decode("utf-8", "replace").splitlines():
        if line.startswith("??"):
            rel = line[3:]
            if ignore_pycache and _is_pycache_path(rel):
                continue
            untracked.append(rel)
        else:
            changed.append(line[3:])
    state = {
        "root": root.decode().strip(), "sha": sha.decode().strip() if sha else None,
        "branch": branch.decode().strip() if branch else None,
        "dirty": bool(changed), "dirty_files": changed[:20], "untracked": len(untracked),
    }
    if changed:
        diff = _git(cwd, "diff", "HEAD", timeout=15.0)
        if diff is not None and len(diff) <= MAX_DIFF_BYTES:
            state["diff_sha256"] = hashlib.sha256(diff).hexdigest()
    return state


def _cuda_version() -> str | None:
    rc, out = sysinfo._smi([], timeout=15.0)
    match = re.search(r"CUDA Version:\s*([0-9.]+)", out or "")
    return match.group(1) if rc == 0 and match else None


def host_facts(urls=None) -> dict:
    """Software the result depends on. Cached for a minute: it changes on upgrades, not between jobs."""
    urls = tuple(urls or ollama.endpoints())
    key = (sysinfo.smi_exe(), urls)
    cached = _host_cache.get(key)
    if cached and time.monotonic() - cached[0] < HOST_TTL_S:
        return cached[1]
    driver = sysinfo.driver_version()  # "<driver>, <gpu name>"
    parts = [p.strip() for p in (driver or "").split(",", 1)]
    facts = {
        "hostname": socket.gethostname(), "kernel": os.uname().release if hasattr(os, "uname") else None,
        "gpu": parts[1] if len(parts) > 1 else None, "driver": parts[0] or None, "cuda": _cuda_version(),
        "python": ".".join(map(str, sys.version_info[:3])), "dgxq": __version__,
        "ollama": {url: ollama.version(url) for url in urls},
    }
    _host_cache[key] = (time.monotonic(), facts)
    return facts


def model_info(job) -> dict | None:
    if not job.get("model"):
        return None
    for url in ollama.endpoints(job.get("ollama_url")):
        info = ollama.describe(url, job["model"])
        if info:
            return {"name": job["model"], "url": url, **info}
    return {"name": job["model"], "digest": None, "note": "not found on any configured Ollama endpoint"}


def images() -> list[dict]:
    """Images of the containers running as the job starts, since a job often talks to them."""
    try:
        rows = docker.inspect(docker.running_ids() or [])
    except Exception:  # container listing is informational; a docker hiccup must not block a job
        return []
    return [{"container": r["name"], "image": r["image"]} for r in rows if r.get("running")][:40]


def collect(job: dict, inputs=None) -> dict:
    """Everything above for one job. Each part is independent: one that cannot be read is None, not an error."""
    def safe(fn, *args):
        try:
            return fn(*args)
        except Exception:
            return None

    return {
        "git": safe(git_state, job.get("cwd")),
        "host": safe(host_facts, ollama.endpoints(job.get("ollama_url"))),
        "model": safe(model_info, job),
        "images": safe(images) or [],
        "inputs": list(inputs or []),
        "env_names": sorted((job.get("env") or {}).keys()),
        "capabilities": list(CAPABILITIES),
    }


def differences(a: dict | None, b: dict | None) -> list[str]:
    """What changed between two jobs' provenance, in words a person can act on. Empty when nothing relevant did."""
    if not a or not b:  # a job from before provenance existed has nothing to compare, which is not a difference
        return []
    notes = []
    ga, gb = a.get("git") or {}, b.get("git") or {}
    if ga.get("sha") and gb.get("sha") and ga["sha"] != gb["sha"]:
        notes.append(f"different code: {ga['sha'][:10]} vs {gb['sha'][:10]}")
    for tag, g in (("A", ga), ("B", gb)):
        if g.get("dirty"):
            notes.append(f"job {tag} ran with uncommitted changes ({len(g.get('dirty_files') or [])} files); "
                         "its sha does not identify its code")
    if (ga.get("diff_sha256") and gb.get("diff_sha256") and ga["diff_sha256"] != gb["diff_sha256"]
            and ga.get("sha") == gb.get("sha")):
        notes.append("same commit but different uncommitted changes")
    ma, mb = a.get("model") or {}, b.get("model") or {}
    if ma.get("digest") and mb.get("digest") and ma["digest"] != mb["digest"] and ma.get("name") == mb.get("name"):
        notes.append(f"model {ma['name']} changed underneath the same name: {ma['digest'][:12]} vs "
                     f"{mb['digest'][:12]}")
    ha, hb = a.get("host") or {}, b.get("host") or {}
    for key, label in (("driver", "GPU driver"), ("cuda", "CUDA"), ("kernel", "kernel")):
        if ha.get(key) and hb.get(key) and ha[key] != hb[key]:
            notes.append(f"{label} changed: {ha[key]} vs {hb[key]}")
    va, vb = ha.get("ollama") or {}, hb.get("ollama") or {}
    for url in va:
        if va.get(url) and vb.get(url) and va[url] != vb[url]:
            notes.append(f"Ollama changed: {va[url]} vs {vb[url]}")
    ia = {i["path"]: i.get("sha256") for i in a.get("inputs") or []}
    ib = {i["path"]: i.get("sha256") for i in b.get("inputs") or []}
    for path in sorted(set(ia) | set(ib)):
        if ia.get(path) != ib.get(path):
            notes.append(f"input {path} differs" if path in ia and path in ib else
                         f"input {path} was only used by job {'A' if path in ia else 'B'}")
    return notes
