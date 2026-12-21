"""Which inference runtime a GPU process is, so cleanup and reports are not Ollama-only.

nvidia-smi gives a pid and a process name, which for a Python server is just "python3". The command line says what it
really is. vLLM, llama.cpp, LM Studio and Ollama are told apart, and the model each was started with is read from its
arguments. Whether a process belongs to a job is a separate question, answered by the DGXQ_RUN_ID in its environment.
"""

from __future__ import annotations

import os
import pwd
from pathlib import Path

from . import common, stacks, sysinfo

LLAMA_BINARIES = ("llama-server", "llama-cli", "llama-bench", "llama-cpp", "llama.cpp", "llama-run", "llama-simple")
_UNSET = object()


def _arg_after(args, *names):
    for n, arg in enumerate(args):
        if arg in names and n + 1 < len(args):
            return args[n + 1]
        for name in names:
            if name.startswith("--") and arg.startswith(name + "="):
                return arg.split("=", 1)[1]
    return None


def classify(args: list[str], name: str = "") -> dict:
    """{runtime, model} for one process, from its argument vector. Unknown processes are runtime "other"."""
    args = [a for a in (args or []) if a]
    joined = " ".join(args).lower()
    exe = os.path.basename(args[0]).lower() if args else os.path.basename(name or "").lower()
    if "ollama" in exe or os.path.basename(name or "").lower().startswith("ollama"):
        return {"runtime": "ollama", "model": None}
    # Ollama's own runner is the binary /usr/lib/ollama/llama-server. It is Ollama's, not a separate llama.cpp server
    # somebody started. (A llama-server elsewhere that merely reads a blob from .ollama stays llama.cpp.)
    if args and "/ollama/" in args[0].lower():
        return {"runtime": "ollama", "model": None}
    if "vllm" in joined:
        model = _arg_after(args, "--model")
        if model is None:  # `vllm serve MODEL`
            for n, arg in enumerate(args):
                if arg == "serve" and n + 1 < len(args) and not args[n + 1].startswith("-"):
                    model = args[n + 1]
        return {"runtime": "vllm", "model": model}
    if exe in LLAMA_BINARIES or any(os.path.basename(a).lower() in LLAMA_BINARIES for a in args[:2]):
        return {"runtime": "llama.cpp", "model": _arg_after(args, "-m", "--model", "-hf", "--hf-repo")}
    if "lm studio" in joined or "lm-studio" in joined or exe in ("lms", "lm-studio"):
        return {"runtime": "lm-studio", "model": None}
    return {"runtime": "other", "model": None}


def read_cmdline(pid: int) -> list[str]:
    try:
        raw = (sysinfo.proc_root() / str(pid) / "cmdline").read_bytes()
    except OSError:
        return []
    return [a.decode("utf-8", "replace") for a in raw.split(b"\0") if a]


def env_of(pid: int, key: str) -> str | None:
    try:
        raw = (sysinfo.proc_root() / str(pid) / "environ").read_bytes()
    except OSError:
        return None
    prefix = (key + "=").encode("utf-8")
    for item in raw.split(b"\0"):
        if item.startswith(prefix):
            return item[len(prefix):].decode("utf-8", "replace")
    return None


def run_id_of(pid: int) -> str | None:
    return env_of(pid, "DGXQ_RUN_ID")


def ppid_of(pid: int) -> int | None:
    fields = common.proc_stat_fields(pid)
    if not fields or len(fields) < 2:
        return None
    try:
        ppid = int(fields[1])
        return ppid if ppid > 0 else None
    except ValueError:
        return None


def _normalize_ollama_host(raw: str | None) -> str | None:
    text = (raw or "").strip()
    if not text:
        return None
    if "://" not in text:
        if text.startswith(":"):
            text = "127.0.0.1" + text
        elif text.startswith("0.0.0.0:"):
            text = "127.0.0.1:" + text.split(":", 1)[1]
        elif text == "0.0.0.0":
            text = "127.0.0.1:11434"
        elif ":" not in text:
            text = f"{text}:11434"
        text = "http://" + text
    else:
        text = text.replace("://0.0.0.0:", "://127.0.0.1:").replace("://0.0.0.0/", "://127.0.0.1/")
    return text.rstrip("/")


def ollama_host_of(pid: int) -> str | None:
    """Normalized HTTP base URL from OLLAMA_HOST on `pid` or its parent process, or None."""
    host = _normalize_ollama_host(env_of(pid, "OLLAMA_HOST"))
    if host:
        return host
    ppid = ppid_of(pid)
    if ppid is not None:
        return _normalize_ollama_host(env_of(ppid, "OLLAMA_HOST"))
    return None


def holders(store=None) -> list[dict] | None:
    """Every process holding GPU memory: pid, name, MB, runtime, model, and the dgxq job that owns it (if any).
    None when nvidia-smi cannot be read."""
    apps = sysinfo.compute_apps()
    if apps is None:
        return None
    by_run = {}
    if store is not None:
        for job in store.running():
            run_id = (job.get("metrics") or {}).get("run_id")
            if run_id:
                by_run[run_id] = job["id"]
    out = []
    for pid, name, mem in apps:
        args = read_cmdline(pid)
        info = classify(args, name)
        run_id = run_id_of(pid)
        out.append({"pid": pid, "name": name, "mb": mem, "runtime": info["runtime"], "model": info["model"],
                    "job": by_run.get(run_id) if run_id else None, "from_a_job": bool(run_id),
                    "cmd": " ".join(args)[:160]})
    return out


_OLLAMA_UID_UNSET = object()
_ollama_uid_cache: object = _OLLAMA_UID_UNSET


def _ollama_uid() -> int | None:
    global _ollama_uid_cache
    if _ollama_uid_cache is _OLLAMA_UID_UNSET:
        try:
            _ollama_uid_cache = pwd.getpwnam("ollama").pw_uid
        except (KeyError, OSError):
            _ollama_uid_cache = None
    return _ollama_uid_cache  # type: ignore[return-value]


def read_comm(pid: int) -> str:
    try:
        return Path(f"/proc/{int(pid)}/comm").read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return ""


def read_uid(pid: int) -> int | None:
    try:
        for line in Path(f"/proc/{int(pid)}/status").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("Uid:"):
                parts = line.split()
                if len(parts) >= 2:
                    return int(parts[1])
                break
    except (OSError, ValueError):
        pass
    return None


def is_ollama_process(pid: int | None, name: str = "") -> bool:
    """True if a GPU process belongs to Ollama itself (by /proc cmdline, comm, ollama uid, or name)."""
    args = read_cmdline(pid) if pid is not None else []
    if args:
        return classify(args, name)["runtime"] == "ollama"
    if pid is not None:
        comm = read_comm(pid).lower()
        if comm and ("ollama" in comm or comm == "llama-server"):
            return True
        ouid = _ollama_uid()
        if ouid is not None and read_uid(pid) == ouid:
            return True
    return "ollama" in (name or "").lower()


def classify_gpu_users(store, apps=_UNSET) -> tuple[list | None, list[dict]]:
    """Single source of truth for GPU compute process ownership across freeness, doctor, and bench.

    Returns (apps, foreign) where `apps` is None if nvidia-smi is unreadable, and `foreign` lists every
    GPU compute process not owned by a running GPU/bench job (nor its compose stack) and not an active
    Ollama runner, plus any orphaned Ollama runners. Light (`--no-gpu`) jobs never own GPU processes.
    """
    from . import orphans
    if apps is _UNSET:
        apps = sysinfo.compute_apps()
    if apps is None:
        return None, []
    running = store.running()
    gpu_jobs = [j for j in running if (j.get("kind") or "gpu") in ("gpu", "bench")]
    own_pids = {j["pid"] for j in gpu_jobs if j.get("pid")}
    own_pgids = {common.pgrp_of(pid) for pid in own_pids} - {None}
    own_run_ids = {(j.get("metrics") or {}).get("run_id") for j in gpu_jobs} - {None}
    in_stack = stacks.owned_gpu_pids(store, [pid for pid, _, _ in apps]) if apps else set()

    def ours(pid: int) -> bool:
        if pid in own_pids or pid in in_stack:
            return True
        pg = common.pgrp_of(pid)
        if pg is not None and pg in own_pgids:
            return True
        if own_run_ids:
            rid = run_id_of(pid)
            if rid and rid in own_run_ids:
                return True
        return False

    foreign: list[dict] = []
    for pid, name, mem in apps:
        if ours(pid) or is_ollama_process(pid, name):
            continue
        foreign.append({"pid": pid, "name": name, "mb": mem})
    for orphan in orphans.find(apps, exclude=ours, active_run_ids=own_run_ids):
        foreign.append({"pid": orphan["pid"], "name": orphan["name"], "orphan": True,
                        "why": orphan["why"], "mb": orphan["mb"]})
    return apps, foreign


def describe(holder: dict) -> str:
    """One phrase for a report: "vllm (pid 42, 61000 MB, model meta/llama)"."""
    bits = [f"pid {holder['pid']}"]
    if holder.get("mb"):
        bits.append(f"{holder['mb']:.0f} MB")
    if holder.get("model"):
        bits.append(f"model {holder['model']}")
    runtime = holder["runtime"] if holder["runtime"] != "other" else holder.get("name") or "process"
    return f"{runtime} ({', '.join(bits)})"
