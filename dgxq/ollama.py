"""Ollama endpoints: discovery, residency, verified unload, and warm-up.

An endpoint that cannot be reached is reported as None, never as "not loaded", so callers cannot
mistake an outage for a clean state.
"""

from __future__ import annotations

import ipaddress
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

DEFAULT_URL = "http://127.0.0.1:11434"
_NO_PROXY_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
_LOOPBACK = {"127.0.0.1", "localhost", "::1"}


DISCOVER_TTL_S = 30.0
_DISCOVER_LOCK = threading.Lock()
_DISCOVERED = {"at": None, "urls": []}


def discover_enabled() -> bool:
    """Enabled by default (opt-out with DGXQ_OLLAMA_DISCOVER_CONTAINERS=0/false/no/off):
    treat running Ollama containers as endpoints so doctor/models catch container CPU fallback early."""
    raw = os.environ.get("DGXQ_OLLAMA_DISCOVER_CONTAINERS", "").strip().lower()
    if not raw:
        return True
    return raw not in ("0", "false", "no", "off")


def invalidate_discovery() -> None:
    """Drop the cached container Ollama list after stack start/stop/recreate so fresh IPs are seen immediately."""
    with _DISCOVER_LOCK:
        _DISCOVERED["at"] = None


def discovered_urls() -> list[str]:
    """http://IP:11434 for running Ollama containers. Cached for DISCOVER_TTL_S so a `docker ps` is not paid per call."""
    with _DISCOVER_LOCK:
        now = time.monotonic()
        if _DISCOVERED["at"] is not None and now - _DISCOVERED["at"] < DISCOVER_TTL_S:
            return list(_DISCOVERED["urls"])
        from . import docker
        try:
            urls = [u.rstrip("/") for u in docker.ollama_urls_from_containers()]
        except Exception:  # discovery is best effort; a docker problem must not take the configured endpoints down
            urls = []
        _DISCOVERED.update(at=time.monotonic(), urls=urls)
        return list(urls)


def configured_endpoints(extra=None) -> list[str]:
    """Host/explicitly configured endpoints only (no container discovery)."""
    if "DGXQ_OLLAMA_URLS" in os.environ:
        configured = [u.strip().rstrip("/") for u in os.environ["DGXQ_OLLAMA_URLS"].split(",") if u.strip()]
    else:
        configured = [DEFAULT_URL]
    out = []
    for url in [*configured, *([extra] if extra else [])]:
        url = url.rstrip("/")
        if url not in out:
            out.append(url)
    return out


def endpoints(extra=None) -> list[str]:
    """Configured endpoints (DGXQ_OLLAMA_URLS, comma separated; empty string means none), plus containers when
    discovery is on, plus extra."""
    configured = configured_endpoints()
    if discover_enabled():
        configured = [*configured, *discovered_urls()]
    out = []
    for url in [*configured, *([extra] if extra else [])]:
        url = url.rstrip("/")
        if url not in out:
            out.append(url)
    return out


def _is_direct_host(host: str) -> bool:
    if host in _LOOPBACK:
        return True
    try:
        addr = ipaddress.ip_address(host)
        return addr.is_loopback or addr.is_private or addr.is_link_local
    except ValueError:
        return False


def _call(url, path, payload=None, timeout=10.0):
    data = json.dumps(payload).encode() if payload is not None else None
    full = url.rstrip("/") + path
    req = urllib.request.Request(full, data=data,
                                 headers={"Content-Type": "application/json"},
                                 method="POST" if payload is not None else "GET")
    host = (urllib.parse.urlsplit(full).hostname or "").lower()
    direct = _is_direct_host(host)
    try:
        with (_NO_PROXY_OPENER.open(req, timeout=timeout) if direct else urllib.request.urlopen(req, timeout=timeout)) as resp:
            return json.load(resp)
    except (urllib.error.URLError, OSError, ValueError):
        return None


def _same(name, wanted) -> bool:
    """Symmetric tag match: a bare name matches its ':latest' tag in either direction."""
    if not name or not wanted:
        return False
    if name == wanted:
        return True
    a = name if ":" in name else f"{name}:latest"
    b = wanted if ":" in wanted else f"{wanted}:latest"
    return a == b


def resident(url) -> list[str] | None:
    """Names of resident models, or None when the endpoint does not answer."""
    data = _call(url, "/api/ps", timeout=5.0)
    if data is None:
        return None
    return [m.get("name") or m.get("model") or "" for m in data.get("models", [])]


def resident_details(url) -> list[dict] | None:
    """Resident models with their size and the bytes of that size held in VRAM, or None when unreachable."""
    data = _call(url, "/api/ps", timeout=5.0)
    if data is None:
        return None
    return [{"name": m.get("name") or m.get("model") or "",
             "size": int(m.get("size") or 0),
             "size_vram": int(m.get("size_vram") or 0)} for m in data.get("models", [])]


def cpu_fallback(url) -> list[str] | None:
    """Resident models that hold bytes in RAM but none in VRAM. Ollama does this when it cannot reach the GPU
    (for example NVML failing inside a container), so the model runs on CPU at a fraction of the speed.
    None when the endpoint does not answer."""
    details = resident_details(url)
    if details is None:
        return None
    return [d["name"] for d in details if d["size"] > 0 and d["size_vram"] == 0]


def available(url) -> dict | None:
    """name -> size bytes for models installed on the endpoint, or None when unreachable."""
    data = _call(url, "/api/tags", timeout=10.0)
    if data is None:
        return None
    return {m.get("name", ""): int(m.get("size") or 0) for m in data.get("models", [])}


def is_loaded(url, model) -> bool | None:
    names = resident(url)
    if names is None:
        return None
    return any(_same(n, model) for n in names)


def unload(url, model, retries=3, pause=1.0) -> bool:
    """Ask Ollama to unload a model (keep_alive 0) and verify it is gone. Returns True when verified."""
    for _ in range(retries):
        resp = _call(url, "/api/generate", {"model": model, "keep_alive": 0}, timeout=60.0)
        if resp is None:
            # Embedding-only models reject /api/generate with HTTP 400; try /api/embed too.
            _call(url, "/api/embed", {"model": model, "input": "", "keep_alive": 0}, timeout=60.0)
        names = resident(url)
        if names is not None and not any(_same(n, model) for n in names):
            return True
        time.sleep(pause)
    return False


def warm(url, model, timeout=900.0) -> bool:
    """Load a model and keep it resident (keep_alive -1) without generating text."""
    data = _call(url, "/api/generate", {"model": model, "prompt": "", "keep_alive": -1}, timeout=timeout)
    return data is not None


def version(url) -> str | None:
    data = _call(url, "/api/version", timeout=5.0)
    return None if data is None else data.get("version")


def describe(url, model) -> dict | None:
    """Digest, size and family of an installed model, or None when it is not installed or the endpoint is down."""
    data = _call(url, "/api/tags", timeout=10.0)
    for item in (data or {}).get("models", []):
        if _same(item.get("name", ""), model):
            details = item.get("details") or {}
            return {"digest": item.get("digest"), "size_bytes": int(item.get("size") or 0),
                    "family": details.get("family"), "parameters": details.get("parameter_size"),
                    "quantization": details.get("quantization_level")}
    return None


def model_size(url, model) -> int | None:
    names = available(url)
    if names is None:
        return None
    for name, size in names.items():
        if _same(name, model):
            return size
    return None
