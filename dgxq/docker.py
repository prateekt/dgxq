"""Docker and Compose access through the docker CLI. Every call fails soft: None or empty results when
docker is missing or hangs, so the reaper can report that instead of crashing.
"""

from __future__ import annotations

import json
import os
import re
import select
import subprocess
import time
from datetime import datetime


def exe() -> str:
    return os.environ.get("DGXQ_DOCKER", "docker")


def _run(args, timeout=30.0):
    try:
        out = subprocess.run([exe(), *args], capture_output=True, text=True, errors="replace", timeout=timeout)
        return out.returncode, out.stdout
    except (OSError, subprocess.SubprocessError):
        return None, ""


def _run_full(args, timeout=30.0, stop_wanted=None, on_poll=None, poll_s: float = 2.0):
    """(returncode, stdout, stderr), or (None, "", reason) when docker is missing, hangs, or is aborted."""
    if stop_wanted is None and on_poll is None:
        try:
            out = subprocess.run([exe(), *args], capture_output=True, text=True, errors="replace", timeout=timeout)
            return out.returncode, out.stdout, out.stderr
        except subprocess.TimeoutExpired:
            return None, "", f"docker {args[0]} timed out after {timeout:.0f}s"
        except OSError as exc:
            return None, "", f"cannot run docker: {exc}"
    try:
        proc = subprocess.Popen(
            [exe(), *args], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, errors="replace", start_new_session=True,
        )
    except OSError as exc:
        return None, "", f"cannot run docker: {exc}"
    deadline = time.monotonic() + float(timeout)
    next_poll = time.monotonic() + max(0.2, float(poll_s))
    abort_reason = None
    while proc.poll() is None:
        now = time.monotonic()
        if now >= deadline:
            abort_reason = f"docker {args[0]} timed out after {timeout:.0f}s"
            break
        if stop_wanted is not None and stop_wanted():
            # stop_wanted may return a reason string ("daemon stopping") or True/any truthy cancel.
            why = stop_wanted()
            if isinstance(why, str) and why.strip():
                abort_reason = why.strip()
            else:
                abort_reason = "cancelled by request"
            break
        if on_poll is not None and now >= next_poll:
            next_poll = now + max(0.2, float(poll_s))
            try:
                hit = on_poll()
            except Exception:
                hit = None
            if hit:
                abort_reason = str(hit)
                break
        try:
            proc.wait(timeout=min(0.25, max(0.05, deadline - time.monotonic())))
        except subprocess.TimeoutExpired:
            pass
    if abort_reason is not None:
        try:
            os.killpg(proc.pid, 15)
        except OSError:
            pass
        try:
            out, err = proc.communicate(timeout=3.0)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, 9)
            except OSError:
                pass
            out, err = proc.communicate(timeout=2.0)
        return 1, out or "", abort_reason
    out, err = proc.communicate()
    return proc.returncode, out or "", err or ""


def all_ids() -> list[str] | None:
    """Every container, stopped ones too. None when docker cannot be asked."""
    rc, out = _run(["ps", "-aq"])
    if rc != 0:
        return None
    return [line.strip() for line in out.splitlines() if line.strip()]


def available() -> bool:
    rc, _ = _run(["version"], timeout=10.0)
    return rc == 0


def running_ids() -> list[str] | None:
    rc, out = _run(["ps", "-q"])
    if rc != 0:
        return None
    return [line.strip() for line in out.splitlines() if line.strip()]


_RFC3339 = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2})?$")


def _epoch(text: str) -> float | None:
    """Parse RFC3339 timestamps. Docker writes nanoseconds, which Python's parser rejects, so trim them."""
    match = _RFC3339.match(text or "")
    if not match:
        return None
    base, frac, zone = match.groups()
    frac = (frac or "0")[:6].ljust(6, "0")
    try:
        return datetime.fromisoformat(f"{base}.{frac}{(zone or 'Z').replace('Z', '+00:00')}").timestamp()
    except (ValueError, OverflowError, OSError):  # "0001-01-01" is what Docker writes for never started
        return None


def _container_ip(net: dict) -> str:
    ip = (net or {}).get("IPAddress") or ""
    if ip:
        return ip
    networks = (net or {}).get("Networks") or {}
    fallback = ""
    for net_name, info in networks.items():
        if not isinstance(info, dict) or not info.get("IPAddress"):
            continue
        addr = str(info["IPAddress"])
        # Prefer host-reachable networks over Docker internal-only bridges.
        if "internal" in str(net_name).lower() or info.get("Internal"):
            if not fallback:
                fallback = addr
            continue
        return addr
    return fallback


def _env_value(env_list, key: str) -> str | None:
    prefix = f"{key}="
    for entry in env_list or ():
        if isinstance(entry, str) and entry.startswith(prefix):
            return entry[len(prefix):]
    return None


def inspect(ids) -> list[dict]:
    ids = list(ids)
    if not ids:
        return []
    rc, out = _run(["inspect", *ids])
    # `docker inspect id1 id2` exits 1 if one ID vanished, while still printing valid JSON for the surviving IDs.
    if rc is None or not (out or "").strip():
        return []
    try:
        raw = json.loads(out)
    except ValueError:
        return []
    if not isinstance(raw, list):
        return []
    rows = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        cfg = item.get("Config") or {}
        labels = cfg.get("Labels") or {}
        state = item.get("State") or {}
        rows.append({
            "id": item.get("Id", ""),
            "name": (item.get("Name") or "").lstrip("/"),
            "image": cfg.get("Image", ""),
            "created": _epoch(item.get("Created", "")),
            "started": _epoch(state.get("StartedAt", "")),
            "running": bool(state.get("Running")),
            "restarting": bool(state.get("Restarting")),
            "status": str(state.get("Status") or ""),
            "restart_count": int(item.get("RestartCount") or 0),
            "health": (state.get("Health") or {}).get("Status", "none"),
            "ip": _container_ip(item.get("NetworkSettings") or {}),
            "project": labels.get("com.docker.compose.project"),
            "service": labels.get("com.docker.compose.service"),
            "exit_code": state.get("ExitCode"),
            "run_id": _env_value(cfg.get("Env"), "DGXQ_RUN_ID"),
        })
    return rows


def container_restart_states(ids=None, project: str | None = None) -> list[dict]:
    """Return inspect rows with restart_count/status for the given ids, compose project, or all containers."""
    if project is not None:
        return project_containers(project)
    target = list(ids) if ids is not None else (all_ids() or [])
    return inspect(target) if target else []


def logs(container_id: str, tail: int = 500, max_bytes: int = 262_144, timeout: float = 30.0) -> str:
    """Recent stdout+stderr from one container, tail-capped so a chatty service cannot fill the disk."""
    try:
        proc = subprocess.Popen(
            [exe(), "logs", "--tail", str(int(tail)), container_id],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        )
    except OSError:
        return ""
    # Read in chunks keeping only a rolling tail window so huge single-line `\r` bars cannot spike RAM.
    # Use select + os.read so a stalled `docker logs` honors `timeout` instead of blocking inside read(65536).
    cap = max(1024, int(max_bytes))
    keep = cap * 2
    buf = bytearray()
    truncated = False
    deadline = time.monotonic() + timeout
    timed_out = False
    try:
        assert proc.stdout is not None
        fd = proc.stdout.fileno()
        while True:
            rem = deadline - time.monotonic()
            if rem <= 0:
                timed_out = True
                break
            ready, _, _ = select.select([fd], [], [], min(rem, 0.5))
            if not ready:
                continue
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            buf.extend(chunk)
            if len(buf) > keep:
                del buf[:-cap]
                truncated = True
        if timed_out:
            proc.kill()
            proc.wait(timeout=2)
            return ""
        rc = proc.wait(timeout=max(0.5, deadline - time.monotonic()))
    except (OSError, subprocess.SubprocessError):
        try:
            proc.kill()
            proc.wait(timeout=2)
        except Exception:
            pass
        return ""
    finally:
        if proc.stdout is not None:
            try:
                proc.stdout.close()
            except OSError:
                pass
    if rc != 0:
        return ""
    data = bytes(buf)
    if truncated or len(data) > cap:
        data = b"... (truncated to tail) ...\n" + data[-cap:]
    return data.decode("utf-8", errors="replace")


def copy_from(container_id: str, src_path: str, dest, timeout: float = 60.0) -> tuple[bool, str]:
    """Copy a file or directory out of a container before teardown (`docker cp`)."""
    rc, _out, err = _run_full(["cp", f"{container_id}:{src_path}", str(dest)], timeout=timeout)
    if rc == 0:
        return True, ""
    return False, (err or f"docker cp failed (rc={rc})").strip()[-300:]


def project_containers(project: str) -> list[dict]:
    """Inspect every container (running or stopped) belonging to compose `project`."""
    rc, out = _run(["ps", "-aq", "--filter", f"label=com.docker.compose.project={project}"])
    if rc != 0:
        return []
    ids = [line.strip() for line in out.splitlines() if line.strip()]
    if not ids:
        return []
    return [row for row in inspect(ids) if row.get("project") == project]


def remove(ids) -> bool:
    """Remove stopped containers. Never with -v: volumes belong to whoever made them, not to the job."""
    ids = list(ids)
    if not ids:
        return True
    rc, _ = _run(["rm", *ids], timeout=120.0)
    return rc == 0


def stop(ids) -> bool:
    ids = list(ids)
    if not ids:
        return True
    rc, _ = _run(["stop", *ids], timeout=120.0)
    return rc == 0


def image_present(name: str) -> bool:
    """True when `docker image inspect NAME` succeeds."""
    if not name:
        return False
    rc, _ = _run(["image", "inspect", name], timeout=15.0)
    return rc == 0


def compose_base(project, compose_file, env_file=None) -> list[str]:
    """`compose -p P -f FILE [--env-file E]`: the env file supplies the variables a checkout's .env would have."""
    args = ["compose", "-p", project, "-f", compose_file]
    if env_file:
        args += ["--env-file", env_file]
    return args


def compose(project, compose_file, action, extra=(), timeout=900.0, env_file=None):
    """Run `docker compose -p PROJECT -f FILE ACTION`. Returns (returncode, stdout)."""
    args = [*compose_base(project, compose_file, env_file), action, *extra]
    return _run(args, timeout=timeout)


def compose_full(project, compose_file, action, extra=(), timeout=900.0, env_file=None,
                 stop_wanted=None, on_poll=None, poll_s: float = 2.0):
    """Like compose(), with stderr, so a failure can say why."""
    return _run_full([*compose_base(project, compose_file, env_file), action, *extra], timeout=timeout,
                     stop_wanted=stop_wanted, on_poll=on_poll, poll_s=poll_s)


def project_running(project) -> bool | None:
    """True when a container of this compose project is running. Asks docker directly, by the
    compose project label, so it works when `compose ps` cannot parse the file (for example a
    checkout with no .env). None when docker cannot be asked."""
    rc, out = _run(["ps", "-q", "--filter", f"label=com.docker.compose.project={project}",
                    "--filter", "status=running"])
    if rc is None or rc != 0:
        return None
    return bool(out.strip())


def compose_rows(project, compose_file, include_all=False, env_file=None):
    extra = ["-a", "--format", "json"] if include_all else ["--format", "json"]
    rc, out = _run([*compose_base(project, compose_file, env_file), "ps", *extra])
    if rc != 0:
        return None
    text = (out or "").strip()
    if not text:
        return []
    if text.startswith("["):
        try:
            parsed = json.loads(text)
            return [r for r in parsed if isinstance(r, dict)] if isinstance(parsed, list) else []
        except ValueError:
            return []
    rows = []
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                rows.append(json.loads(line))
            except ValueError:
                continue
    return rows


def pause(ids, timeout: float = 60.0) -> bool:
    """Freeze containers (docker pause: cgroup freezer). False when docker refuses or cannot be asked."""
    ids = list(ids)
    if not ids:
        return True
    rc, _ = _run(["pause", *ids], timeout=timeout)
    return rc == 0


def unpause(ids, timeout: float = 60.0) -> bool:
    ids = list(ids)
    if not ids:
        return True
    rc, _ = _run(["unpause", *ids], timeout=timeout)
    return rc == 0


def exec_in(container_id: str, argv, timeout: float = 15.0) -> tuple[bool, str]:
    """Run a read-only command inside a running container. (ok, tail of the output)."""
    rc, out, err = _run_full(["exec", container_id, *argv], timeout=timeout)
    if rc is None:
        return False, (err or "docker unavailable")[-300:]
    return rc == 0, ((out or "") + (err or "")).strip()[-300:]


def _is_ollama_image(image: str, hint: str = "ollama") -> bool:
    """Match genuine Ollama server images (`ollama/ollama:latest`, `ollama`, `myreg/ollama:0.5`)
    without falsely matching sidecars/proxies/UIs like `open-webui-ollama` or `ollama-proxy`."""
    raw = (image or "").strip().lower()
    if not raw:
        return False
    hint_l = (hint or "ollama").strip().lower()
    if hint_l != "ollama":
        return hint_l in raw
    without_digest = raw.split("@", 1)[0]
    repo = without_digest.rsplit(":", 1)[0] if ":" in without_digest.rsplit("/", 1)[-1] else without_digest
    base = repo.rsplit("/", 1)[-1]
    return base == "ollama" or base.startswith("ollama-") and "proxy" not in base and "webui" not in base and "ui" not in base


def ollama_urls_from_containers(image_hint="ollama", port=11434) -> list[str]:
    """http://IP:PORT for running containers whose image is an Ollama server."""
    ids = running_ids() or []
    urls = []
    for row in inspect(ids):
        if _is_ollama_image(row["image"], image_hint) and row["ip"]:
            urls.append(f"http://{row['ip']}:{port}")
    return urls
