"""Per-owner tokens. The admin token (config token) can do anything. An owner token can submit, heartbeat and cancel
only its own jobs, and its submissions are stamped with the owner's name whatever the body claims.

Owner tokens are stored as SHA-256 hashes in <home>/owners.json (mode 600). A token is shown once, at creation.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import secrets
import threading
import time
from pathlib import Path

from .workspace import _lock

NAME = re.compile(r"^[A-Za-z0-9_.@-]{1,64}$")
_cache_lock = threading.Lock()
_owners_cache: dict[str, tuple[tuple[int, int] | None, list[dict]]] = {}


def _path(home) -> Path:
    return Path(home) / "owners.json"


def _hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def load(home) -> list[dict]:
    path = _path(home)
    key = str(path)
    try:
        st = path.stat()
        stamp = (st.st_mtime_ns, st.st_size)
    except OSError:
        with _cache_lock:
            _owners_cache.pop(key, None)
        return []
    with _cache_lock:
        cached = _owners_cache.get(key)
        if cached is not None and cached[0] == stamp:
            return [dict(o) for o in cached[1]]
    try:
        data = json.loads(path.read_text())
        if not isinstance(data, list):
            data = []
    except (OSError, ValueError):
        return []
    with _cache_lock:
        _owners_cache[key] = (stamp, data)
    return [dict(o) for o in data]


def _save(home, owners: list[dict]) -> None:
    path = _path(home)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        json.dump(owners, handle, indent=2)
        handle.flush()
        os.fsync(handle.fileno())
    tmp.replace(path)
    with _cache_lock:
        _owners_cache.pop(str(path), None)


def create(home, name: str) -> str:
    if not NAME.match(name or ""):
        raise ValueError("owner name must be 1-64 letters, digits, and . _ @ -")
    with _lock(_path(home)):
        owners = load(home)
        if any(o["name"] == name and not o.get("revoked") for o in owners):
            raise ValueError(f"owner {name} already has an active token; revoke it first")
        token = secrets.token_urlsafe(32)
        owners.append({"name": name, "sha256": _hash(token), "created": time.time(), "revoked": False})
        _save(home, owners)
    return token


def revoke(home, name: str) -> bool:
    with _lock(_path(home)):
        owners = load(home)
        changed = False
        for owner in owners:
            if owner["name"] == name and not owner.get("revoked"):
                owner["revoked"] = True
                owner["revoked_at"] = time.time()
                changed = True
        if changed:
            _save(home, owners)
    return changed


def identify(home, token: str) -> str | None:
    """The owner name for an active token, or None."""
    if not token or home is None:
        return None
    digest = _hash(token)
    for owner in load(home):
        if not owner.get("revoked") and hmac.compare_digest(owner["sha256"], digest):
            return owner["name"]
    return None


def public(home) -> list[dict]:
    return [{"name": o["name"], "created": o["created"], "revoked": bool(o.get("revoked"))} for o in load(home)]
