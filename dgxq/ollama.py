"""Minimal Ollama probes so a job can restore the model state it found."""

from __future__ import annotations

import json
import urllib.request

DEFAULT_URL = "http://127.0.0.1:11434"


def _match(name: str, wanted: str) -> bool:
    return name == wanted or name.split(":")[0] == wanted or name == f"{wanted}:latest"


def is_loaded(url: str, model: str) -> bool | None:
    """True or False if Ollama answered, None if it could not be reached."""
    try:
        with urllib.request.urlopen(url.rstrip("/") + "/api/ps", timeout=5) as resp:
            data = json.load(resp)
    except Exception:
        return None
    return any(_match(m.get("name", ""), model) or _match(m.get("model", ""), model)
               for m in data.get("models", []))


def unload(url: str, model: str) -> bool:
    body = json.dumps({"model": model, "keep_alive": 0}).encode()
    req = urllib.request.Request(url.rstrip("/") + "/api/generate", data=body,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=60):
            return True
    except Exception:
        return False
