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
import threading
import time
from collections import OrderedDict
from pathlib import Path

from . import common, docker, sysinfo
from .workspace import _lock

PROJECT_OK = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
WAIT_DEFAULT_S = 300.0
_CONTAINER_ID = re.compile(
    r"(?:docker|cri-containerd|libpod)-([0-9a-f]{12,64})\.scope"
    r"|/(?:docker|containerd)/([0-9a-f]{12,64})"
)
_PROJECT_CACHE_MAX = 4096
_project_lock = threading.Lock()
_project_of: OrderedDict[str, str] = OrderedDict()  # container id -> compose project ("" for none)


class StackError(Exception):
    """The stack cannot be brought up. The message says why, and is shown to the person who asked."""


class StackMismatchError(StackError):
    """Caller asked for a compose file or --stack-env-file that differs from the already-running healthy stack."""


def is_mismatch_error(exc_or_reason) -> bool:
    if isinstance(exc_or_reason, StackMismatchError):
        return True
    text = str(exc_or_reason or "").lower()
    return "different --stack-env-file" in text or "different compose file" in text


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
    recreate = bool(stack.get("recreate"))
    allow_partial = bool(stack.get("allow_partial"))
    # Default: never build/pull during GPU-lane acquire. Opt in with build=True / --stack-build.
    build = bool(stack.get("build"))
    out = {"file": file, "project": project, "wait": float(wait),
           "recreate": recreate, "allow_partial": allow_partial, "build": build}
    env_file = stack.get("env_file")
    if env_file is not None:
        if not isinstance(env_file, str) or not env_file or "\0" in env_file or "\n" in env_file \
                or env_file.startswith("-"):
            raise ValueError("stack-env-file must be a path")
        if has_checkout and (Path(env_file).is_absolute() or ".." in Path(env_file).parts):
            raise ValueError("stack-env-file: with --checkout the env file is a relative path inside it")
        out["env_file"] = env_file
    return out


def _state_path(home, project) -> Path:
    return Path(home) / "stacks" / f"{project}.json"


def read_state(home, project):
    try:
        return json.loads(_state_path(home, project).read_text())
    except (OSError, ValueError):
        return None


def is_owned_by_dgxq(home, project: str) -> bool:
    """True only when dgxq itself brought this compose project up (never a pre-existing or shared stack)."""
    state = read_state(home, project)
    return bool(state and state.get("started_by_dgxq"))


def _write_state(home, project, state) -> None:
    path = _state_path(home, project)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state))
    os.replace(tmp, path)


def _row_ok(row: dict) -> bool:
    state = str(row.get("State", "")).lower()
    health = str(row.get("Health", "") or "none").lower()
    if state == "running":
        return health in ("", "none", "healthy")
    return state == "exited" and row.get("ExitCode") == 0


def _row_failed(row: dict) -> str | None:
    name = row.get("Service") or row.get("Name") or "container"
    state = str(row.get("State", "")).lower()
    health = str(row.get("Health", "") or "none").lower()
    if health == "unhealthy":
        return f"{name} is unhealthy"
    if state in ("dead", "exited") and row.get("ExitCode") != 0:
        return f"{name} {state} (exit {row.get('ExitCode')})"
    if state == "restarting" and row.get("ExitCode") not in (None, 0):
        return f"{name} crash-looping (restarting, exit {row.get('ExitCode')})"
    return None


def _detect_crash_loop(project: str, threshold: int = 3) -> str | None:
    """Return a concise error string if any container in `project` is stuck in a crash-restart loop."""
    if threshold <= 0:
        return None
    for row in docker.project_containers(project):
        restarts = int(row.get("restart_count") or 0)
        restarting = bool(row.get("restarting")) or str(row.get("status") or "").lower() == "restarting"
        exit_code = row.get("exit_code")
        if restarts >= threshold and (restarting or exit_code not in (None, 0)):
            name = row.get("name") or row.get("service") or row.get("id", "")[:12]
            tail_txt = docker.logs(row["id"], tail=10, max_bytes=4096, timeout=5.0)
            last_lines = [l.strip() for l in tail_txt.splitlines() if l.strip()]
            hint = f": {last_lines[-1][:180]}" if last_lines else ""
            return f"container crash-loop: {name} restarted {restarts}x (exit {exit_code}){hint}"
    return None


def _is_up(project, file, env_file=None) -> tuple[bool, bool, bool]:
    """(everything running/healthy or cleanly exited 0, anything running, docker answered)."""
    rows = docker.compose_rows(project, file, env_file=env_file)
    if rows is None:
        # `compose ps` cannot read the file here (a checkout with no .env fails to interpolate). Ask docker
        # which containers of the project run, so a stack that is already up is still seen as up.
        running = docker.project_running(project)
        if running is None:
            return False, False, False
        return False, bool(running), True
    if not rows:
        return False, False, True
    any_running = any(str(r.get("State", "")).lower() == "running" for r in rows)
    return bool(any_running and all(_row_ok(r) for r in rows)), any_running, True


def _has_clean_init_exit(project, file, env_file=None) -> bool:
    """True if compose ps -a shows at least one container exited cleanly (0) and none failed."""
    rows = docker.compose_rows(project, file, include_all=True, env_file=env_file)
    if not rows:
        return False
    if any(_row_failed(r) for r in rows):
        return False
    return any(str(r.get("State", "")).lower() == "exited" and r.get("ExitCode") == 0 for r in rows)


def _wait_after_init_exit(project, file, deadline: float, env_file=None, stop_wanted=None) -> tuple[bool, str | None]:
    """Docker Compose `--wait` exits 1 when a one-shot init container finishes with code 0.
    Wait until every long-lived service is running/healthy and every init container exited 0."""
    while True:
        if stop_wanted is not None and stop_wanted():
            return False, "cancelled by request"
        loop_err = _detect_crash_loop(project)
        if loop_err:
            return False, loop_err
        rows = docker.compose_rows(project, file, include_all=True, env_file=env_file)
        if rows:
            bad = [msg for r in rows if (msg := _row_failed(r))]
            if bad:
                return False, "; ".join(bad[:4])
            any_running = any(str(r.get("State", "")).lower() == "running" for r in rows)
            if any_running and all(_row_ok(r) for r in rows):
                return True, None
        if time.monotonic() >= deadline:
            pending = [f"{r.get('Service') or r.get('Name')} ({r.get('State')}/{r.get('Health') or 'none'})"
                       for r in (rows or []) if not _row_ok(r)]
            return False, "timed out waiting for: " + (", ".join(pending[:6]) or "containers")
        time.sleep(min(2.0, max(0.1, deadline - time.monotonic())))


def _partial_down_services(project: str, file: str, env_file: str | None = None) -> list[str]:
    """Return human-readable descriptions of any exited/unhealthy/non-running services in a partly-up stack."""
    down: list[str] = []
    rows = docker.compose_rows(project, file, include_all=True, env_file=env_file)
    if rows:
        for row in rows:
            if not _row_ok(row):
                svc = row.get("Service") or row.get("Name") or "container"
                state = str(row.get("State") or "unknown").lower()
                health = str(row.get("Health") or "").lower()
                exit_code = row.get("ExitCode")
                detail = state
                if state == "exited" and exit_code is not None:
                    detail = f"exited {exit_code}"
                elif health and health != "healthy":
                    detail = f"{state}/{health}"
                down.append(f"{svc} ({detail})")
        return down
    for row in docker.project_containers(project):
        if not row.get("running") or (row.get("health") and row.get("health") not in ("healthy", "none", "")):
            svc = row.get("service") or row.get("name") or row.get("id", "")[:12]
            if not row.get("running"):
                ec = row.get("exit_code")
                detail = f"exited {ec}" if ec is not None else "stopped"
            else:
                detail = f"running/{row.get('health')}"
            down.append(f"{svc} ({detail})")
    return down


def _tear_down_project(home, project: str, compose_file: str | None = None, env_file: str | None = None) -> dict:
    """Bring the compose project fully down and clear dgxq state. Used by force_down / recreate."""
    from . import ollama
    state = read_state(home, project) or {}
    file = compose_file or state.get("file") or ""
    env = env_file if env_file is not None else state.get("env_file")
    err = None
    if file and Path(file).is_file():
        rc, _, err = docker.compose_full(project, file, "down", ["--remove-orphans"], timeout=300, env_file=env)
        if rc == 0:
            _state_path(home, project).unlink(missing_ok=True)
            Path(str(_state_path(home, project)) + ".lock").unlink(missing_ok=True)
            ollama.invalidate_discovery()
            return {"project": project, "action": "stopped"}
    rows = docker.project_containers(project)
    if rows:
        running = [r["id"] for r in rows if r["running"]]
        if running:
            docker.stop(running)
        if not docker.remove([r["id"] for r in rows]):
            return {"project": project, "action": "failed",
                    "why": (err or "container removal failed").strip()[-300:]}
    _state_path(home, project).unlink(missing_ok=True)
    Path(str(_state_path(home, project)) + ".lock").unlink(missing_ok=True)
    ollama.invalidate_discovery()
    return {"project": project, "action": "stopped"}


def force_down(home, store, project: str, *, force: bool = False, compose_file: str | None = None,
               env_file: str | None = None, exclude_job=None) -> dict:
    """Tear down a compose project for agents. Refuses while another job holds it unless force=True."""
    if not isinstance(project, str) or not PROJECT_OK.match(project):
        raise StackError("project must be a compose project name")
    with _lock(_state_path(home, project)):
        holders = store.stack_holders(project, exclude=exclude_job)
        running_holders = [h for h in holders if h["state"] == "running"]
        if running_holders and not force:
            raise StackError(
                f"stack {project} is held by running job {running_holders[0]['id']}; "
                "wait for it, or pass --force to tear it down anyway")
        if holders and not force and not running_holders:
            # Queued holders: tearing down is fine (they will bring it back up), but warn in the result.
            pass
        result = _tear_down_project(home, project, compose_file=compose_file, env_file=env_file)
        if holders and not force:
            result["queued_holders"] = [h["id"] for h in holders]
        return result


def acquire(home, store, job_id: int, stack: dict, base: Path | None, stop_wanted=None,
            mem_floor_mb: float | None = None) -> dict:
    """Make sure the stack is up and healthy. Returns what was done. Raises StackError."""
    from . import ollama
    t0 = time.monotonic()
    project = stack["project"]
    raw_file = Path(os.path.expanduser(str(stack["file"])))
    file = raw_file if raw_file.is_absolute() else (Path(base) if base else Path.cwd()) / raw_file
    if base is not None and not raw_file.is_absolute():
        resolved_base = Path(base).resolve()
        resolved_file = file.resolve()
        if not resolved_file.is_relative_to(resolved_base):
            raise StackError(f"compose file escapes checkout directory: {stack['file']}")
    if not file.is_file():
        raise StackError(f"compose file not found: {stack['file']}")
    env_file = None
    if stack.get("env_file"):
        raw_env = Path(os.path.expanduser(str(stack["env_file"])))
        env_file = str(raw_env if raw_env.is_absolute() else (Path(base) if base else Path.cwd()) / raw_env)
        if base is not None and not raw_env.is_absolute() and not Path(env_file).resolve().is_relative_to(
                Path(base).resolve()):
            raise StackError(f"env file escapes checkout directory: {stack['env_file']}")
        if not Path(env_file).is_file():
            raise StackError(f"env file not found: {stack['env_file']}")
    digest = hashlib.sha256(file.read_bytes()).hexdigest()
    recreate = bool(stack.get("recreate"))
    allow_partial = bool(stack.get("allow_partial"))
    with _lock(_state_path(home, project)):
        if recreate:
            holders = store.stack_holders(project, exclude=job_id)
            running_holders = [h for h in holders if h["state"] == "running"]
            if running_holders:
                raise StackError(
                    f"cannot --stack-recreate {project}: held by running job {running_holders[0]['id']}")
            _tear_down_project(home, project, compose_file=str(file), env_file=env_file)
        state = read_state(home, project)
        up, any_running, known = _is_up(project, str(file), env_file)
        holders = store.stack_holders(project, exclude=job_id)
        partial = bool(any_running and not up)
        if partial and not allow_partial and not recreate:
            down = _partial_down_services(project, str(file), env_file)
            detail = f" ({', '.join(down[:6])})" if down else ""
            raise StackError(
                f"stack {project} is only partly running{detail}; refuse reuse so overnight jobs do not "
                f"inherit a half-up stack. Run `dgxq stacks recreate {project}` or submit with "
                f"--stack-recreate (or --allow-partial-stack to keep the old warn-only behavior)")
        # A fully-up stack, or an explicitly allowed partial stack, is used as it is.
        if up or (any_running and allow_partial):
            # Digest/env must match whenever the stack is already up — not only when a running
            # job holds it (queued holders or orphaned dgxq-started stacks still pin the compose).
            if state and (up or any_running):
                holder_id = next((h["id"] for h in holders if h["state"] == "running"), None)
                holder_id = holder_id or next((h["id"] for h in holders), None)
                held_by = f" (held by job {holder_id})" if holder_id is not None else ""
                if state.get("compose_sha256") != digest:
                    active_file = state.get("file") or "unknown"
                    raise StackMismatchError(
                        f"stack {project} is running from a different compose file{held_by} "
                        f"(active={active_file}, requested={file}); wait for holders to finish or recreate")
                if (state.get("env_file") or None) != (env_file or None):
                    active_env = state.get("env_file") or "none"
                    req_env = env_file or "none"
                    raise StackMismatchError(
                        f"stack {project} is running with a different --stack-env-file{held_by} "
                        f"(active={active_env}, requested={req_env}); wait for holders to finish or recreate")
            started_now = False
            ours = bool(state and state.get("started_by_dgxq"))
            if (up or any_running) and not state:
                _write_state(home, project, {"project": project, "file": str(file), "compose_sha256": digest,
                                             "env_file": env_file, "started_by_dgxq": False, "started_at": None,
                                             "started_by_job": None})
            partial_down = _partial_down_services(project, str(file), env_file) if partial else []
            return {"project": project, "file": str(file), "started_now": started_now, "owned": ours,
                    "partial": partial, "partial_down": partial_down, "recreated": recreate,
                    "up_s": round(time.monotonic() - t0, 2)}
        # Nothing usable is up: bring it up (also the path after --stack-recreate).
        # Default --no-build: image builds must not occupy the exclusive GPU lane (overnight #1023/#1026).
        mem_why = cold_start_mem_refusal(project, recreate=recreate, already_up=False, floor_mb=mem_floor_mb)
        if mem_why:
            raise StackError(mem_why)
        contract = host_contract_problems(project, str(file), env_file)
        if contract:
            raise StackError(
                f"host contract for {project}: " + "; ".join(contract[:6])
                + ("…" if len(contract) > 6 else ""))
        allow_build = bool(stack.get("build"))
        if not allow_build:
            missing = missing_images(project, str(file), env_file)
            if missing:
                raise StackError(
                    f"stack {project} needs images that are not on the box ({', '.join(missing[:6])}"
                    f"{'…' if len(missing) > 6 else ''}). Build/pull off the GPU lane first: "
                    f"`dgxq stacks build {project} --file {file}` (or submit with --stack-build)")
        wait = float(stack.get("wait") or WAIT_DEFAULT_S)
        deadline = time.monotonic() + wait
        up_args = ["-d", "--wait"] if allow_build else ["-d", "--wait", "--no-build"]
        rc, out, err = docker.compose_full(
            project, str(file), "up", up_args, timeout=wait + 60, env_file=env_file,
            stop_wanted=stop_wanted, on_poll=lambda: _detect_crash_loop(project),
        )
        if rc != 0 and ("exited (0)" in (err or out or "") or _has_clean_init_exit(project, str(file), env_file)):
            ok, why_wait = _wait_after_init_exit(project, str(file), deadline, env_file, stop_wanted=stop_wanted)
            if ok:
                rc = 0
            elif why_wait:
                err = why_wait
        if rc != 0:
            detail = (err or out or "no output").strip().splitlines()
            blob = "\n".join(detail).lower()
            if known and not any_running:
                docker.compose_full(project, str(file), "down", ["--remove-orphans"], timeout=300,
                                    env_file=env_file)
                ollama.invalidate_discovery()
            why = "no response" if rc is None else f"exit {rc}"
            if not allow_build and any(tok in blob for tok in (
                    "no such image", "pull access denied", "build", "failed to solve", "must be built")):
                raise StackError(
                    f"bringing up stack {project} failed ({why}): images missing or need a build. "
                    f"Run `dgxq stacks build {project} --file {file}` off the GPU lane, then retry "
                    f"(or pass --stack-build). Last lines: " + " | ".join(detail[-3:])[-400:])
            raise StackError(f"bringing up stack {project} failed ({why}): " + " | ".join(detail[-4:])[-500:])
        started_now = True
        ours = True
        _write_state(home, project, {"project": project, "file": str(file), "compose_sha256": digest,
                                     "env_file": env_file, "started_by_dgxq": ours, "started_at": time.time(),
                                     "started_by_job": job_id})
        ollama.invalidate_discovery()
    return {"project": project, "file": str(file), "started_now": started_now, "owned": ours,
            "partial": False, "partial_down": [], "recreated": recreate,
            "up_s": round(time.monotonic() - t0, 2)}


def release(home, store, project: str, exclude_job=None) -> dict:
    """Take the stack down if dgxq started it and no queued or running job still needs it."""
    from . import ollama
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
        compose_file = state.get("file") or ""
        if compose_file and Path(compose_file).is_file():
            rc, _, err = docker.compose_full(project, compose_file, "down", ["--remove-orphans"], timeout=300,
                                             env_file=state.get("env_file"))
            if rc == 0:
                _state_path(home, project).unlink(missing_ok=True)
                ollama.invalidate_discovery()
                return {"project": project, "action": "stopped"}
            return {"project": project, "action": "failed",
                    "why": (err or "docker compose down failed").strip()[-300:]}
        # Checkout worktree or compose file already deleted: tear down containers by compose project label.
        rows = docker.project_containers(project)
        if rows:
            running = [r["id"] for r in rows if r["running"]]
            if running:
                docker.stop(running)
            if not docker.remove([r["id"] for r in rows]):
                return {"project": project, "action": "failed",
                        "why": "compose file missing and fallback container removal failed"}
        _state_path(home, project).unlink(missing_ok=True)
        ollama.invalidate_discovery()
        return {"project": project, "action": "stopped"}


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


def _project_ollama_containers(project: str) -> list[dict]:
    """Running non-init Ollama containers belonging to compose `project`."""
    rows: list[dict] = []
    for row in docker.project_containers(project):
        if not row.get("running"):
            continue
        image = (row.get("image") or "").lower()
        name = (row.get("name") or row.get("service") or "").lower()
        if "ollama" not in image and "ollama" not in name:
            continue
        # Init/sidecar containers often match "ollama" in the name but have no nvidia-smi
        # (#1579 plato-privacy-mvp-s12-ollama-init-1). Only probe runtime Ollama services.
        service = (row.get("service") or "").lower()
        if "init" in name.split("-") or "init" in service.split("-") or name.endswith("-init"):
            continue
        rows.append(row)
    return rows


def ollama_urls_for_project(project: str) -> list[str]:
    """Ollama HTTP endpoints served by running runtime Ollama containers in `project`."""
    if not project:
        return []
    project_ips = {row["ip"] for row in _project_ollama_containers(project) if row.get("ip")}
    if not project_ips:
        return []
    urls: list[str] = []
    for url in docker.ollama_urls_from_containers():
        host = url.split("://", 1)[-1].split(":")[0]
        clean = url.rstrip("/")
        if host in project_ips and clean not in urls:
            urls.append(clean)
    for ip in sorted(project_ips):
        candidate = f"http://{ip}:11434"
        if candidate not in urls:
            urls.append(candidate)
    return urls


def ollama_url_for_project(project: str) -> str | None:
    """First Ollama HTTP endpoint belonging to `project`, or None when the stack has no Ollama."""
    urls = ollama_urls_for_project(project)
    return urls[0] if urls else None


def ollama_gpu_problems(project: str, ollama_url: str | None = None) -> list[str]:
    """Problems that mean this project's Ollama would silently run on CPU. Empty when healthy or no Ollama."""
    from . import ollama as ollama_mod
    problems = []
    project_ips: set[str] = set()
    for row in _project_ollama_containers(project):
        if row.get("ip"):
            project_ips.add(row["ip"])
        ok, tail = docker.exec_in(row["id"], ["nvidia-smi", "-L"])
        if not ok:
            detail = (tail or "nvidia-smi failed").strip()[:200]
            problems.append(
                f"NVML unavailable in {row.get('name') or row['id'][:12]}: {detail}; "
                f"recreate with `dgxq stacks recreate {project}` to refresh NVIDIA runtime mounts")
    urls: list[str] = []
    if ollama_url:
        urls.append(ollama_url.rstrip("/"))
    for url in docker.ollama_urls_from_containers():
        # Only endpoints whose IP belongs to an ollama container in this project.
        host = url.split("://", 1)[-1].split(":")[0]
        if host in project_ips and url not in urls:
            urls.append(url)
    for url in urls:
        fallen = ollama_mod.cpu_fallback(url)
        if fallen:
            problems.append(
                f"Ollama at {url} has models on CPU only ({', '.join(fallen[:4])}, size_vram=0); "
                f"recreate the stack (`dgxq stacks recreate {project}`) before trusting GPU numbers")
            break
    return problems


def listing(home, store) -> list[dict]:
    rows = []
    root = Path(home) / "stacks"
    for path in sorted(root.glob("*.json")) if root.is_dir() else []:
        state = read_state(home, path.stem) or {}
        holders = store.stack_holders(path.stem)
        rows.append({**state, "project": path.stem, "holders": holders})
    return rows


def compose_image_names(project: str, compose_file: str, env_file: str | None = None) -> list[str]:
    """Image names `docker compose config --images` reports. Raises StackError on compose config failure."""
    rc, out, err = docker.compose_full(project, compose_file, "config", ["--images"], timeout=60.0,
                                       env_file=env_file)
    if rc != 0:
        detail = (err or out or "no output").strip().splitlines()
        why = "no response" if rc is None else f"exit {rc}"
        raise StackError(
            f"compose config failed for {project} ({why}): " + " | ".join(detail[-4:])[-400:])
    return [line.strip() for line in (out or "").splitlines() if line.strip()]


def missing_images(project: str, compose_file: str, env_file: str | None = None) -> list[str]:
    """Local image tags the compose file needs that are not present. Empty when all present.

    Raises StackError when compose config itself fails (must not look like 'no images missing').
    """
    names = compose_image_names(project, compose_file, env_file)
    missing = []
    for name in names:
        if not docker.image_present(name):
            missing.append(name)
    return missing


_HOST_FILE_ENV_RE = re.compile(
    r"(?:MMPROJ|GGUF|BLOB|PATH|DIR|FILE|MODEL_PATH|WEIGHTS)$", re.I)
_OLLAMA_BLOB_ROOTS = (
    "/usr/share/ollama/.ollama/models/blobs",
    "/usr/share/ollama/models/blobs",
    os.path.expanduser("~/.ollama/models/blobs"),
    "/var/lib/ollama/models/blobs",
    # Compose named volume used by plato-privacy / mvp stacks (host mountpoint).
    "/var/lib/docker/volumes/plato-privacy_ollama-models/_data/models/blobs",
)
_CONTAINER_BLOB_RE = re.compile(
    r"^/root/\.ollama/models/blobs/(sha256-[0-9a-f]+)$", re.I)


def _compose_config_json(project: str, compose_file: str, env_file: str | None = None) -> dict:
    """Parsed `docker compose config --format json`. Raises StackError on failure."""
    rc, out, err = docker.compose_full(
        project, compose_file, "config", ["--format", "json"], timeout=90.0, env_file=env_file)
    if rc != 0 or not (out or "").strip():
        detail = (err or out or "no output").strip().splitlines()
        why = "no response" if rc is None else f"exit {rc}"
        raise StackError(
            f"compose config failed for {project} ({why}): " + " | ".join(detail[-4:])[-400:])
    try:
        data = json.loads(out)
    except ValueError as exc:
        raise StackError(f"compose config JSON for {project} is unreadable: {exc}") from exc
    if not isinstance(data, dict):
        raise StackError(f"compose config for {project} is not an object")
    return data


def _env_file_values(path: str | None) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path:
        return out
    try:
        text = Path(path).read_text(encoding="utf-8", errors="replace")
    except OSError:
        return out
    for line in text.splitlines():
        raw = line.strip()
        if not raw or raw.startswith("#") or "=" not in raw:
            continue
        key, _, val = raw.partition("=")
        key = key.strip()
        val = val.strip().strip("'").strip('"')
        if key:
            out[key] = val
    return out


def _looks_like_host_path(value: str) -> bool:
    if not value or value.startswith(("http://", "https://", "tcp://")):
        return False
    if value.startswith(("/", "~", "./", "../")):
        return True
    return False


def _blob_exists(name: str) -> bool:
    """True when an Ollama sha256-* blob exists under known model roots or compose volumes."""
    blob = name if name.startswith("sha256-") else f"sha256-{name}" if name.startswith("sha256:") else name
    if blob.startswith("sha256:"):
        blob = "sha256-" + blob.split(":", 1)[1]
    for root in _OLLAMA_BLOB_ROOTS:
        try:
            if (Path(root) / blob).is_file():
                return True
        except OSError:
            continue
    # Host /var/lib/docker is root-only; agents in the docker group can still probe the volume.
    for vol in ("plato-privacy_ollama-models", "plato-privacy-mvp-s12_ollama-models"):
        try:
            rc, _ = docker._run(
                ["run", "--rm", "-v", f"{vol}:/models:ro", "alpine:3.20",
                 "test", "-f", f"/models/models/blobs/{blob}"],
                timeout=45.0)
            if rc == 0:
                return True
        except Exception:
            continue
    return False


def _container_or_host_file_ok(val: str) -> bool | None:
    """Return True/False when we can judge, or None to skip (not a file contract).

    Container paths like `/root/.ollama/models/blobs/sha256-…` are judged via blob
    roots / docker volumes — not the host `/root` tree (which agents cannot read).
    """
    m = _CONTAINER_BLOB_RE.match(val.strip())
    if m:
        return _blob_exists(m.group(1))
    if val.startswith("/root/"):
        # Other container-only paths: cannot verify on host; do not false-fail.
        return None
    return None


def host_contract_problems(project: str, compose_file: str, env_file: str | None = None,
                           *, require_config: bool = False) -> list[str]:
    """Host-side readiness before `compose up`: bind sources, env files, MMPROJ/BLOB paths.

    Returns human-readable problems (empty = ok). When ``require_config`` is true (CLI
    ``stacks check``), a failed ``compose config`` is itself a problem; acquire keeps
    bind checks best-effort so unit-test mocks that only stub up/down still work.
    """
    problems: list[str] = []
    try:
        data = _compose_config_json(project, compose_file, env_file)
    except StackError as exc:
        if require_config:
            return [str(exc)]
        data = {}
    env_vals = _env_file_values(env_file)

    # Top-level and per-service env_file entries.
    for ef in data.get("env_file") or []:
        path = ef if isinstance(ef, str) else (ef.get("path") if isinstance(ef, dict) else None)
        if path and not Path(os.path.expanduser(path)).is_file():
            problems.append(f"compose env_file missing: {path}")

    services = data.get("services") or {}
    if isinstance(services, dict):
        for svc_name, svc in services.items():
            if not isinstance(svc, dict):
                continue
            for ef in svc.get("env_file") or []:
                path = ef if isinstance(ef, str) else (ef.get("path") if isinstance(ef, dict) else None)
                if path and not Path(os.path.expanduser(path)).is_file():
                    problems.append(f"service {svc_name} env_file missing: {path}")
            for vol in svc.get("volumes") or []:
                src = None
                target = None
                if isinstance(vol, str) and ":" in vol:
                    src, _, rest = vol.partition(":")
                    target = rest.split(":", 1)[0]
                elif isinstance(vol, dict) and vol.get("type", "bind") == "bind":
                    src = vol.get("source")
                    target = vol.get("target")
                if not src or src.startswith(("$", "{")):
                    continue
                # Named volumes are not host paths.
                if not _looks_like_host_path(src) and not Path(src).is_absolute():
                    continue
                expanded = Path(os.path.expanduser(src))
                if not expanded.exists():
                    problems.append(
                        f"bind mount source missing for {svc_name}: {src}"
                        + (f" -> {target}" if target else ""))
                elif target and str(target).rstrip("/").endswith((".gguf", ".bin", ".pt", ".safetensors")):
                    if not expanded.is_file():
                        problems.append(
                            f"bind mount for {svc_name} expected a file at {src} (got a directory); "
                            f"Docker may have created an empty dir")

    # Env-file keys that look like host file contracts (mmproj / blobs / paths).
    for key, val in env_vals.items():
        if not _HOST_FILE_ENV_RE.search(key):
            continue
        ku = key.upper()
        if not val:
            # Empty VISION_LLAMA_MMPROJ is fine when VISION_LLAMA_MMPROJ_BLOB is set
            # (entrypoint resolves /root/.ollama/models/blobs/$BLOB inside the container).
            sibling_blob = env_vals.get(f"{key}_BLOB") or env_vals.get(key.replace("MMPROJ", "MMPROJ_BLOB"))
            if ku.endswith("MMPROJ") and not ku.endswith("MMPROJ_BLOB") and sibling_blob:
                continue
            problems.append(f"stack env {key} is empty")
            continue
        if "BLOB" in ku and (val.startswith("sha256") or len(val) >= 32):
            if not _blob_exists(val) and not (Path(os.path.expanduser(val)).is_file() if _looks_like_host_path(val) else False):
                problems.append(f"stack env {key} blob not found under Ollama model roots: {val}")
            continue
        if _looks_like_host_path(val):
            container_ok = _container_or_host_file_ok(val)
            if container_ok is True:
                continue
            if container_ok is False:
                problems.append(
                    f"stack env {key} container blob not found under Ollama model roots: {val}")
                continue
            if container_ok is None and val.startswith("/root/"):
                continue
            path = Path(os.path.expanduser(val))
            try:
                exists = path.exists()
            except OSError:
                problems.append(f"stack env {key} path not readable on host: {val}")
                continue
            if not exists:
                problems.append(f"stack env {key} path missing: {val}")
            elif path.is_file() and path.stat().st_size == 0:
                problems.append(f"stack env {key} file is empty: {val}")
    return problems


def cold_start_mem_refusal(project: str, *, recreate: bool = False, already_up: bool = False,
                           floor_mb: float | None = None) -> str | None:
    """Refuse cold stack bring-up / recreate when host RAM is below the privacy-stack floor."""
    if already_up and not recreate:
        return None
    floor = float(floor_mb) if floor_mb is not None else common.env_float("DGXQ_STACK_COLD_START_FLOOR_MB", 12288.0)
    if floor <= 0:
        return None
    avail = sysinfo.mem_available_mb()
    if avail is None:
        return None
    if avail < floor:
        return (f"stack cold-start memory: {avail:.0f} MB available < "
                f"{floor:.0f} MB floor for {project} "
                f"(DGXQ_STACK_COLD_START_FLOOR_MB); free RAM or wait — do not recreate under pressure")
    return None


def is_config_class_error(reason: str | None) -> bool:
    """True when the stack failure is host/config (mount, mmproj, env) not infra."""
    text = (reason or "").lower()
    needles = (
        "bind mount", "env_file missing", "stack env ", "mmproj", "blob not found",
        "path missing", "host contract", "cold-start memory",
    )
    return any(n in text for n in needles)


def build(project: str, compose_file: str, env_file: str | None = None,
          timeout: float = 3600.0, stop_wanted=None) -> dict:
    """Build (and pull) compose images without claiming the GPU lane. Returns {project, action, ...}."""
    file = Path(os.path.expanduser(compose_file))
    if not file.is_file():
        raise StackError(f"compose file not found: {compose_file}")
    env = None
    if env_file:
        env_path = Path(os.path.expanduser(env_file))
        if not env_path.is_file():
            raise StackError(f"env file not found: {env_file}")
        env = str(env_path)
    t0 = time.monotonic()
    rc, out, err = docker.compose_full(
        project, str(file), "build", [], timeout=timeout, env_file=env, stop_wanted=stop_wanted)
    if rc != 0:
        detail = (err or out or "no output").strip().splitlines()
        why = "no response" if rc is None else f"exit {rc}"
        raise StackError(f"building stack {project} failed ({why}): " + " | ".join(detail[-6:])[-600:])
    # Best-effort pull of remaining non-build images so --no-build up can start.
    docker.compose_full(project, str(file), "pull", ["--ignore-buildable"], timeout=min(900.0, timeout),
                        env_file=env, stop_wanted=stop_wanted)
    still = missing_images(project, str(file), env)
    return {"project": project, "action": "built", "file": str(file),
            "build_s": round(time.monotonic() - t0, 2), "still_missing": still}


def container_of(pid: int) -> str | None:
    """The Docker container a process runs in, from its cgroup. None for a process on the host."""
    try:
        text = (sysinfo.proc_root() / str(pid) / "cgroup").read_text()
    except OSError:
        return None
    match = _CONTAINER_ID.search(text)
    return (match.group(1) or match.group(2)) if match else None


def projects_of_pids(pids, *, refresh: bool = False) -> dict[int, str]:
    """Compose project of the container each pid runs in. Host processes, and containers docker cannot name, are left out.

    When `refresh=True`, bypass negative (empty-string) cache entries so freshly started containers
    whose inspect raced at startup are re-queried.
    """
    by_pid = {}
    for pid in pids:
        cid = container_of(pid)
        if cid:
            by_pid[pid] = cid
    with _project_lock:
        missing = sorted({c for c in by_pid.values() if c not in _project_of or (refresh and not _project_of.get(c))})
    if missing:
        rows = docker.inspect(missing)
        found = {}
        for row in rows:
            full = row.get("id") or ""
            for cid in missing:
                if full.startswith(cid):
                    found[cid] = row.get("project") or ""
        with _project_lock:
            for cid, proj in found.items():
                _project_of[cid] = proj
                _project_of.move_to_end(cid)
                while len(_project_of) > _PROJECT_CACHE_MAX:
                    _project_of.popitem(last=False)
    with _project_lock:
        return {pid: _project_of[cid] for pid, cid in by_pid.items() if _project_of.get(cid)}


def pids_in_projects(pids, projects, *, refresh: bool = False) -> set[int]:
    """The pids that run inside one of the compose `projects`."""
    projects = set(projects)
    if not projects:
        return set()
    return {pid for pid, project in projects_of_pids(pids, refresh=refresh).items() if project in projects}


def owned_gpu_pids(store, pids) -> set[int]:
    """GPU processes inside a stack that a running gpu or bench job holds. They are the queue's own, not foreign.

    A stack held only by a light job does not count: a light job does not use the GPU, so its containers are foreign.
    """
    projects = {job["stack"]["project"] for job in store.running()
                if (job.get("kind") or "gpu") in ("gpu", "bench") and isinstance(job.get("stack"), dict)
                and job["stack"].get("project")}
    return pids_in_projects(pids, projects)
