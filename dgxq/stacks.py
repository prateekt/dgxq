"""Stack leases: a job that needs a compose stack asks for it, and dgxq brings it up, waits until it is healthy,
and takes it down again only when it was the one that started it and nobody else needs it.

State lives in home/stacks/<project>.json under a file lock, so two jobs starting at once bring the stack up once.
The owner is the stack, not a job: job A starts it, job B joins, A ends and leaves it for B, and whoever is last
out takes it down. A stack that was already running when the first job asked (a person's own) is never touched.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
from pathlib import Path

from . import docker
from .workspace import _lock

PROJECT_OK = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
WAIT_DEFAULT_S = 300.0


class StackError(Exception):
    """The stack cannot be brought up. The message says why, and is shown to the person who asked."""


def validate(stack: dict, has_checkout: bool) -> dict:
    file, project = stack.get("file"), stack.get("project")
    if not isinstance(file, str) or not file or "\0" in file or file.startswith("-"):
        raise ValueError("needs-stack: the compose file must be a path")
    if has_checkout and (Path(file).is_absolute() or ".." in Path(file).parts):
        raise ValueError("needs-stack: with --checkout the compose file is a relative path inside it")
    if not isinstance(project, str) or not PROJECT_OK.match(project):
        raise ValueError("needs-stack: --stack-project must be a compose project name (lowercase letters, digits, - _)")
    wait = stack.get("wait", WAIT_DEFAULT_S)
    if isinstance(wait, bool) or not isinstance(wait, (int, float)) or not 5 <= wait <= 3600:
        raise ValueError("needs-stack: --stack-wait must be between 5 and 3600 seconds")
    return {"file": file, "project": project, "wait": float(wait)}


def _state_path(home, project) -> Path:
    return Path(home) / "stacks" / f"{project}.json"


def read_state(home, project):
    try:
        return json.loads(_state_path(home, project).read_text())
    except (OSError, ValueError):
        return None


def _write_state(home, project, state) -> None:
    path = _state_path(home, project)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state))
    os.replace(tmp, path)


def _is_up(project, file) -> tuple[bool, bool]:
    """(everything running, anything running)."""
    rows = docker.compose_rows(project, file)
    if not rows:
        return False, False
    running = [r for r in rows if str(r.get("State", "")).lower() == "running"
               and str(r.get("Health", "") or "none").lower() in ("", "none", "healthy")]
    return len(running) == len(rows), any(str(r.get("State", "")).lower() == "running" for r in rows)


def acquire(home, store, job_id: int, stack: dict, base: Path | None) -> dict:
    """Make sure the stack is up and healthy. Returns what was done. Raises StackError."""
    t0 = time.monotonic()
    project = stack["project"]
    file = Path(stack["file"])
    file = file if file.is_absolute() else (Path(base) if base else Path.cwd()) / file
    if not file.is_file():
        raise StackError(f"compose file not found: {stack['file']}")
    digest = hashlib.sha256(file.read_bytes()).hexdigest()
    with _lock(_state_path(home, project)):
        state = read_state(home, project)
        up, any_running = _is_up(project, str(file))
        holders = store.stack_holders(project, exclude=job_id)
        if up:
            if state and state.get("compose_sha256") != digest and any(h["state"] == "running" for h in holders):
                raise StackError(
                    f"stack {project} is running from a different compose file (held by job "
                    f"{[h['id'] for h in holders if h['state'] == 'running'][0]}); wait for that job to finish")
            started_now = False
            ours = bool(state and state.get("started_by_dgxq"))
        else:
            wait = float(stack.get("wait") or WAIT_DEFAULT_S)
            rc, out, err = docker.compose_full(project, str(file), "up", ["-d", "--wait"], timeout=wait + 60)
            if rc != 0:
                detail = (err or out or "no output").strip().splitlines()
                docker.compose_full(project, str(file), "down", timeout=300)  # do not leave a half-started stack
                why = "no response" if rc is None else f"exit {rc}"
                raise StackError(f"bringing up stack {project} failed ({why}): " + " | ".join(detail[-4:])[-500:])
            started_now = True
            ours = not any_running  # a partly running stack belongs to somebody
            _write_state(home, project, {"project": project, "file": str(file), "compose_sha256": digest,
                                         "started_by_dgxq": ours, "started_at": time.time(), "started_by_job": job_id})
        if up and not state:
            _write_state(home, project, {"project": project, "file": str(file), "compose_sha256": digest,
                                         "started_by_dgxq": False, "started_at": None, "started_by_job": None})
    return {"project": project, "file": str(file), "started_now": started_now, "owned": ours,
            "up_s": round(time.monotonic() - t0, 2)}


def release(home, store, project: str, exclude_job=None) -> dict:
    """Take the stack down if dgxq started it and no queued or running job still needs it."""
    with _lock(_state_path(home, project)):
        state = read_state(home, project)
        if not state:
            return {"project": project, "action": "none", "why": "not a stack dgxq started"}
        holders = store.stack_holders(project, exclude=exclude_job)
        if holders:
            return {"project": project, "action": "kept", "why": f"needed by job {holders[0]['id']}"}
        if not state.get("started_by_dgxq"):
            _state_path(home, project).unlink(missing_ok=True)
            return {"project": project, "action": "left", "why": "it was already running before dgxq"}
        rc, _, err = docker.compose_full(project, state["file"], "down", timeout=300)
        if rc == 0:
            _state_path(home, project).unlink(missing_ok=True)
            return {"project": project, "action": "stopped"}
        return {"project": project, "action": "failed", "why": (err or "docker compose down failed").strip()[-300:]}


def sweep_orphans(home, store) -> list[dict]:
    """Stacks dgxq started that no job needs, left behind by a cancelled queue entry or a daemon that died."""
    out = []
    root = Path(home) / "stacks"
    if not root.is_dir():
        return out
    for path in root.glob("*.json"):
        project = path.stem
        if store.stack_holders(project):
            continue
        result = release(home, store, project)
        if result["action"] in ("stopped", "failed", "left"):
            out.append(result)
    return out


def listing(home, store) -> list[dict]:
    rows = []
    root = Path(home) / "stacks"
    for path in sorted(root.glob("*.json")) if root.is_dir() else []:
        state = read_state(home, path.stem) or {}
        holders = store.stack_holders(path.stem)
        rows.append({**state, "project": path.stem, "holders": holders})
    return rows
