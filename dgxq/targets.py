"""Named targets: the machines that run a dgxq daemon (the Spark, another GPU box, a laptop).

A client picks one with `dgxq --target NAME ...` or DGXQ_TARGET. Each target is its own daemon with its own queue, so
one box being busy never blocks another. The registry is ~/.config/dgxq/targets.json and holds addresses and the
*location* of a token (a file or an environment variable name), never a token.
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from urllib.parse import urlparse

NAME_OK = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,39}$")


class TargetError(Exception):
    pass


def path(config_dir) -> Path:
    return Path(config_dir) / "targets.json"


def load(config_dir) -> dict:
    try:
        data = json.loads(path(config_dir).read_text())
    except OSError:
        return {}
    except ValueError:
        raise TargetError(f"{path(config_dir)} is not valid JSON") from None
    targets = data.get("targets") if isinstance(data, dict) else None
    return targets if isinstance(targets, dict) else {}


def save(config_dir, targets: dict) -> None:
    target = path(config_dir)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f"{target.name}.{os.getpid()}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write(json.dumps({"targets": targets}, indent=2, sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, target)


def check(name: str, url: str, token_file=None, token_env=None) -> dict:
    if not NAME_OK.match(name or ""):
        raise TargetError("a target name is letters, digits, . _ - (up to 40 characters)")
    parsed = urlparse(url or "")
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise TargetError(f"{url!r} is not an http(s) URL such as http://host:7878")
    if token_file and token_env:
        raise TargetError("give a token file or a token environment variable, not both")
    if token_env and not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", token_env):
        raise TargetError(f"{token_env!r} is not an environment variable name")
    entry = {"url": url.rstrip("/")}
    if token_file:
        entry["token_file"] = str(Path(token_file).expanduser())
    if token_env:
        entry["token_env"] = token_env
    return entry


def add(config_dir, name, url, token_file=None, token_env=None, note=None) -> dict:
    targets = load(config_dir)
    entry = check(name, url, token_file, token_env)
    if note:
        entry["note"] = note[:200]
    targets[name] = entry
    save(config_dir, targets)
    return entry


def remove(config_dir, name) -> bool:
    targets = load(config_dir)
    if name not in targets:
        return False
    del targets[name]
    save(config_dir, targets)
    return True


def resolve(config_dir, name: str) -> dict:
    targets = load(config_dir)
    if name not in targets:
        known = ", ".join(sorted(targets)) or "none registered"
        raise TargetError(f"unknown target {name!r} (known: {known}). Add one with `dgxq targets add NAME URL`")
    return targets[name]


def token_for(entry: dict) -> str:
    """The token a target's entry points at. Raises TargetError saying where it looked."""
    if entry.get("token_env"):
        value = os.environ.get(entry["token_env"], "").strip()
        if not value:
            raise TargetError(f"environment variable {entry['token_env']} is empty or not set")
        return value
    location = Path(entry.get("token_file") or "").expanduser() if entry.get("token_file") else None
    if location is None:
        raise TargetError("this target has no token file or token environment variable")
    try:
        return location.read_text().strip()
    except OSError:
        raise TargetError(f"cannot read the token file {location}") from None
