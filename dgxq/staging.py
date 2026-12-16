"""Files a job brings with it, so nobody has to scp them to the Spark first.

`dgxq submit --script FILE` and `--stage LOCAL[:NAME]` send files in the submit request. The daemon checks each name
and size, writes them under home/staging/<random id>/ (mode 0600, or 0700 for a script), and records their sha256 on
the job. `{staged}` in a command is replaced with that directory when the job starts, so the same command runs on a
laptop and on the Spark. `--checkout-local` uses the same store for a git bundle and a patch of uncommitted changes.

`dgxq retry` copies the files from the earlier job's directory, after checking each sha256, so a retry replays
exactly what the first attempt ran.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import os
import re
import shutil
import time
import uuid
from pathlib import Path

MAX_FILES = 32
CHECKOUT_BUNDLE = ".dgxq-checkout.bundle"  # written only for a --checkout-local submission
CHECKOUT_PATCH = ".dgxq-checkout.patch"
RESERVED = (CHECKOUT_BUNDLE, CHECKOUT_PATCH)
NAME_OK = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9._+-]{0,127}$")
DIR_OK = re.compile(r"^staging/[0-9a-f]{32}$")
PLACEHOLDER = "{staged}"


class StageError(ValueError):
    """A file the job brings cannot be accepted. The message says which and why, and goes back to the submitter."""


def limit_bytes() -> int:
    try:
        mb = float(os.environ.get("DGXQ_STAGE_MAX_MB", 64))
    except ValueError:
        mb = 64.0
    return int(max(1.0, mb) * 1024 * 1024)


def body_limit() -> int:
    """The largest submit body: base64 grows content by a third, plus room for the JSON around it."""
    return int(limit_bytes() * 4 / 3) + (1 << 20)


def validate_files(items, allow_reserved: bool = False) -> list[dict]:
    """Check the files a client sent: {name, data (base64), mode: 'x' for an executable}. Reserved names are only
    accepted with a checkout bundle. Returns the decoded files, each with its sha256."""
    if not isinstance(items, list) or not 1 <= len(items) <= MAX_FILES:
        raise StageError(f"files must be a list of 1 to {MAX_FILES} files")
    out, seen, total = [], set(), 0
    for item in items:
        if not isinstance(item, dict):
            raise StageError("each file must be an object with name and data")
        name, data = item.get("name"), item.get("data")
        if not isinstance(name, str):
            raise StageError("a file name must be a string")
        if name in RESERVED:
            if not allow_reserved:
                raise StageError(f"{name} is reserved for --checkout-local")
        elif not NAME_OK.match(name) or ".." in name:
            raise StageError(f"file name {name!r} must be a plain name: letters, digits, . _ + - (no slashes)")
        if name in seen:
            raise StageError(f"file {name!r} is given twice")
        seen.add(name)
        if not isinstance(data, str):
            raise StageError(f"file {name!r} has no data")
        try:
            raw = base64.b64decode(data, validate=True)
        except (binascii.Error, ValueError):
            raise StageError(f"file {name!r} is not valid base64") from None
        total += len(raw)
        if total > limit_bytes():
            raise StageError(f"the files total more than {limit_bytes() // (1024 * 1024)} MB "
                             "(the daemon's DGXQ_STAGE_MAX_MB)")
        if len(raw) == 0:
            raise StageError(f"file {name!r} is empty (0 bytes) — refuse before GPU claim")
        lower = name.lower()
        if lower.endswith((".tar", ".tgz", ".tar.gz", ".tar.bz2", ".tar.xz")):
            bad = _staged_tar_problem(name, raw)
            if bad:
                raise StageError(bad)
        mode = "x" if item.get("mode") == "x" else ""
        out.append({"name": name, "data": raw, "mode": mode, "bytes": len(raw),
                    "sha256": hashlib.sha256(raw).hexdigest()})
    return out


def _staged_tar_problem(name: str, raw: bytes) -> str | None:
    """Refuse empty/corrupt staged tar payloads before they burn a GPU wait."""
    if not raw:
        return f"file {name!r} is an empty tar archive"
    if raw.startswith(b"\x1f\x8b") or raw.startswith(b"BZh") or raw.startswith(b"\xfd7zXZ"):
        return None
    if len(raw) >= 262 and raw[257:262] == b"ustar":
        return None
    if len(raw) >= 512 and any(raw[:512]):
        return None
    return f"file {name!r} looks empty or corrupt (not a readable tar/compressed-tar)"


def _root(home) -> Path:
    return Path(home) / "staging"


def directory(home, meta: dict) -> Path:
    """The absolute directory a staged set lives in. Refuses anything that is not a staging directory."""
    rel = (meta or {}).get("dir") or ""
    if not DIR_OK.match(rel):
        raise StageError("the staged files record names no staging directory")
    return Path(home) / rel


def write(home, files: list[dict]) -> dict:
    """Store validated files in a new staging directory. Returns the record kept on the job."""
    rel = f"staging/{uuid.uuid4().hex}"
    target = Path(home) / rel
    try:
        target.mkdir(parents=True, mode=0o700)
        os.chmod(target, 0o700)
        records = []
        for item in files:
            path = target / item["name"]
            file_mode = 0o700 if item["mode"] == "x" else 0o600
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, file_mode)
            try:
                with os.fdopen(fd, "wb") as handle:
                    handle.write(item["data"])
            except Exception:
                raise
            os.chmod(path, file_mode)
            records.append({"name": item["name"], "sha256": item["sha256"], "bytes": item["bytes"],
                            "mode": item["mode"]})
    except OSError as exc:
        shutil.rmtree(target, ignore_errors=True)
        raise StageError(f"cannot store the files: {exc}") from None
    return {"dir": rel, "files": records}


def copy(home, meta: dict) -> dict:
    """Copy an earlier job's staged files into a new directory for a retry, checking every sha256 first."""
    source = directory(home, meta)
    records = []
    for item in meta.get("files") or []:
        name = str(item.get("name", ""))
        if name not in RESERVED and not NAME_OK.match(name):
            raise StageError(f"staged file name {name!r} is not one this daemon wrote")
        path = source / name
        if not path.is_file():
            raise StageError(f"staged file {name!r} is gone, so the job cannot be retried with it")
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != item.get("sha256"):
            raise StageError(f"staged file {item['name']!r} changed on disk; submit the files again")
        records.append({"name": item["name"], "data": data, "mode": item.get("mode", ""), "bytes": len(data),
                        "sha256": item["sha256"]})
    return write(home, records)


def discard(home, meta: dict | None) -> None:
    """Remove a staged set that was never used (a refused or replayed submission)."""
    if not meta:
        return
    try:
        shutil.rmtree(directory(home, meta), ignore_errors=True)
    except StageError:
        pass


def expand(argv: list[str], staged_dir: str) -> list[str]:
    """Replace the {staged} placeholder in each argument with the job's staging directory."""
    return [arg.replace(PLACEHOLDER, staged_dir) for arg in argv]


def sweep(home, store, ttl_s: float, now: float | None = None) -> int:
    """Remove staging directories older than ttl_s that no queued or running job still uses. Returns how many."""
    root = _root(home)
    if not root.is_dir():
        return 0
    now = time.time() if now is None else now
    in_use = {(j.get("staged") or {}).get("dir") for j in [*store.queued(), *store.running()]}
    removed = 0
    for path in root.iterdir():
        rel = f"staging/{path.name}"
        if not path.is_dir() or not DIR_OK.match(rel) or rel in in_use:
            continue
        try:
            if now - path.stat().st_mtime > ttl_s:
                shutil.rmtree(path, ignore_errors=True)
                removed += 1
        except FileNotFoundError:
            pass
    return removed
