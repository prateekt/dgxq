"""The queue token in the macOS login Keychain, so no file holds it and no agent needs to be told where it is.

Only a Mac has a Keychain. Elsewhere `available()` is False and the environment and file sources still work. The secret
is written to `security -i` on standard input, never on a command line, where `ps` would show it to every user.
Lookups are cached for the life of the process: the client asks for the token on every request.
"""

from __future__ import annotations

import os
import subprocess
import sys

_cache: dict[tuple[str, str, str], str | None] = {}


def service() -> str:
    return os.environ.get("DGXQ_KEYCHAIN_SERVICE", "dgxq")


def binary() -> str:
    return os.environ.get("DGXQ_SECURITY", "/usr/bin/security")


def available() -> bool:
    if os.environ.get("DGXQ_SECURITY"):
        return True  # tests and other tools point this at a stand-in with the same arguments
    return sys.platform == "darwin" and os.path.exists(binary())


def _key(account: str) -> tuple[str, str, str]:
    return (binary(), service(), account)


def get(account: str) -> str | None:
    """The stored token for this account, or None. Never raises: a Keychain that cannot be asked is simply empty."""
    if not available():
        return None
    key = _key(account)
    if key not in _cache:
        try:
            out = subprocess.run([binary(), "find-generic-password", "-s", service(), "-a", account, "-w"],
                                 capture_output=True, text=True, timeout=15)
            value = out.stdout.strip() if out.returncode == 0 else ""
        except (OSError, subprocess.SubprocessError):
            value = ""
        _cache[key] = value or None
    return _cache[key]


def has(account: str) -> bool:
    """Whether a token is stored, without reading it."""
    if not available():
        return False
    try:
        return subprocess.run([binary(), "find-generic-password", "-s", service(), "-a", account],
                              capture_output=True, text=True, timeout=15).returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def put(account: str, secret: str) -> None:
    """Store (or replace) the token. Raises ValueError for a value that cannot be a token, RuntimeError if refused."""
    if not secret or any(ch.isspace() for ch in secret):
        raise ValueError("the token must be one non-empty word with no spaces")
    quoted = '"' + secret.replace("\\", "\\\\").replace('"', '\\"') + '"'
    line = f"add-generic-password -U -s {service()} -a {account} -w {quoted}\n"
    try:
        out = subprocess.run([binary(), "-i"], input=line, capture_output=True, text=True, timeout=15)
    except (OSError, subprocess.SubprocessError) as exc:
        raise RuntimeError(f"cannot reach the Keychain: {exc}") from None
    if out.returncode != 0:
        raise RuntimeError(f"the Keychain refused the token (exit {out.returncode}): {out.stderr.strip()[-200:]}")
    _cache[_key(account)] = secret


def remove(account: str) -> bool:
    try:
        rc = subprocess.run([binary(), "delete-generic-password", "-s", service(), "-a", account],
                            capture_output=True, text=True, timeout=15).returncode
    except (OSError, subprocess.SubprocessError):
        rc = 1
    _cache[_key(account)] = None
    return rc == 0
