"""The model inventory and the fit check, from what the box can see right now."""

from __future__ import annotations

import os

from . import ollama, orphans, reaper, runtimes, sysinfo


def _mb(size_bytes) -> int:
    return round((size_bytes or 0) / (1024 * 1024))


def inventory(store) -> dict:
    """Installed and resident Ollama models per endpoint (with pin and keep-warm state), plus every GPU process by
    runtime, which also covers vLLM, llama.cpp and LM Studio servers that Ollama's API knows nothing about."""
    now = store.clock()
    endpoints = []
    for url in ollama.endpoints():
        installed = ollama.available(url)
        resident = ollama.resident(url)
        if installed is None or resident is None:
            endpoints.append({"url": url, "reachable": False, "models": []})
            continue
        names = set(installed) | set(resident)
        models = []
        for name in sorted(names):
            is_resident = any(ollama._same(r, name) for r in resident)
            models.append({"name": name, "size_mb": _mb(installed.get(name)), "installed": name in installed,
                           "resident": is_resident, "pinned": reaper.is_pinned(store, url, name),
                           "keep_warm": reaper.keep_warm_active(store, url, name, now)})
        endpoints.append({"url": url, "reachable": True, "models": models})
    gpu = runtimes.holders(store)
    if gpu:
        # An Ollama runner with no model loaded is an orphan: say so, and never hide it as "Ollama's own".
        orphan_pids = {o["pid"]: o for o in orphans.find(
            [(h["pid"], h["name"], h["mb"]) for h in gpu],
            exclude=lambda pid: any(h["pid"] == pid and h.get("job") for h in gpu))}
        for h in gpu:
            if h["pid"] in orphan_pids:
                h["orphan"] = True
                h["why"] = orphan_pids[h["pid"]]["why"]
    return {"endpoints": endpoints, "gpu_processes": gpu, "ram_available_mb": _round(sysinfo.mem_available_mb())}


def _round(value):
    return None if value is None else round(value)


def fit(model: str, url: str | None = None, extra_mb: float = 0.0) -> dict:
    """Would this model fit in the memory available now? The same rule job admission applies: a model already resident
    needs no room, otherwise its size must be less than available RAM. `extra_mb` adds room for context (KV cache).
    verdict: fits | already_resident | does_not_fit | unknown_model | unreachable | unknown."""
    result = {"model": model, "url": None, "size_mb": None, "available_mb": _round(sysinfo.mem_available_mb()),
              "extra_mb": extra_mb, "headroom_mb": None, "verdict": "unreachable"}
    reached = False
    for endpoint in ([url] if url else ollama.endpoints()):
        installed = ollama.available(endpoint)
        if installed is None:
            continue
        reached = True
        result["url"] = endpoint
        if ollama.is_loaded(endpoint, model):
            result["verdict"] = "already_resident"
            return result
        size = next((s for n, s in installed.items() if ollama._same(n, model)), None)
        if size is None:
            result["verdict"] = "unknown_model"
            continue
        result["size_mb"] = _mb(size)
        avail = sysinfo.mem_available_mb()
        if avail is None:
            result["verdict"] = "unknown"
            return result
        result["headroom_mb"] = round(avail - result["size_mb"] - extra_mb)
        result["verdict"] = "fits" if result["headroom_mb"] >= 0 else "does_not_fit"
        return result
    if not reached:
        result["verdict"] = "unreachable"
    return result


def admission_refusal(model: str, url: str | None = None) -> str | None:
    """The refusal text job admission gives, or None. One rule for the check and for `dgxq fit`.

    When the job names an ollama_url, only that endpoint is considered — never "any endpoint fits".
    """
    endpoints = [url.rstrip("/")] if url else ollama.endpoints()
    for endpoint in endpoints:
        report = fit(model, endpoint)
        if report["verdict"] == "does_not_fit":
            return f"model {model} needs {report['size_mb']} MB, {report['available_mb']} MB available"
        if report["verdict"] in ("already_resident", "fits"):
            return None
    return None
