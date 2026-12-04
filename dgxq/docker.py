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


def _run_full(args, timeout=30.0):
    """(returncode, stdout, stderr), or (None, "", reason) when docker is missing or hangs."""
    try:
        out = subprocess.run([exe(), *args], capture_output=True, text=True, errors="replace", timeout=timeout)
        return out.returncode, out.stdout, out.stderr
    except subprocess.TimeoutExpired:
        return None, "", f"docker {args[0]} timed out after {timeout:.0f}s"
    except OSError as exc:
        return None, "", f"cannot run docker: {exc}"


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
    for info in ((net or {}).get("Networks") or {}).values():
        if isinstance(info, dict) and info.get("IPAddress"):
            return str(info["IPAddress"])
    return ""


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
        labels = (item.get("Config") or {}).get("Labels") or {}
        rows.append({
            "id": item.get("Id", ""),
            "name": (item.get("Name") or "").lstrip("/"),
            "image": (item.get("Config") or {}).get("Image", ""),
            "created": _epoch(item.get("Created", "")),
            "started": _epoch((item.get("State") or {}).get("StartedAt", "")),
            "running": bool((item.get("State") or {}).get("Running")),
            "health": ((item.get("State") or {}).get("Health") or {}).get("Status", "none"),
            "ip": _container_ip(item.get("NetworkSettings") or {}),
            "project": labels.get("com.docker.compose.project"),
            "service": labels.get("com.docker.compose.service"),
            "exit_code": (item.get("State") or {}).get("ExitCode"),
        })
    return rows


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


def compose_full(project, compose_file, action, extra=(), timeout=900.0, env_file=None):
    """Like compose(), with stderr, so a failure can say why."""
    return _run_full([*compose_base(project, compose_file, env_file), action, *extra], timeout=timeout)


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


def ollama_urls_from_containers(image_hint="ollama", port=11434) -> list[str]:
    """http://IP:PORT for running containers whose image name contains image_hint."""
    ids = running_ids() or []
    urls = []
    for row in inspect(ids):
        if image_hint in row["image"] and row["ip"]:
            urls.append(f"http://{row['ip']}:{port}")
    return urls
