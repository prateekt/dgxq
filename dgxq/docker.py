"""Docker and Compose access through the docker CLI. Every call fails soft: None or empty results when
docker is missing or hangs, so the reaper can report that instead of crashing.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
from datetime import datetime


def exe() -> str:
    return os.environ.get("DGXQ_DOCKER", "docker")


def _run(args, timeout=30.0):
    try:
        out = subprocess.run([exe(), *args], capture_output=True, text=True, timeout=timeout)
        return out.returncode, out.stdout
    except (OSError, subprocess.SubprocessError):
        return None, ""


def _run_full(args, timeout=30.0):
    """(returncode, stdout, stderr), or (None, "", reason) when docker is missing or hangs."""
    try:
        out = subprocess.run([exe(), *args], capture_output=True, text=True, timeout=timeout)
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


def inspect(ids) -> list[dict]:
    ids = list(ids)
    if not ids:
        return []
    rc, out = _run(["inspect", *ids])
    if rc != 0:
        return []
    try:
        raw = json.loads(out or "[]")
    except ValueError:
        return []
    rows = []
    for item in raw:
        labels = (item.get("Config") or {}).get("Labels") or {}
        rows.append({
            "id": item.get("Id", ""),
            "name": (item.get("Name") or "").lstrip("/"),
            "image": (item.get("Config") or {}).get("Image", ""),
            "created": _epoch(item.get("Created", "")),
            "started": _epoch((item.get("State") or {}).get("StartedAt", "")),
            "running": bool((item.get("State") or {}).get("Running")),
            "health": ((item.get("State") or {}).get("Health") or {}).get("Status", "none"),
            "ip": (item.get("NetworkSettings") or {}).get("IPAddress", ""),
            "project": labels.get("com.docker.compose.project"),
            "service": labels.get("com.docker.compose.service"),
            "exit_code": (item.get("State") or {}).get("ExitCode"),
        })
    return rows


def logs(container_id: str, tail: int = 500, max_bytes: int = 262_144, timeout: float = 30.0) -> str:
    """Recent stdout+stderr from one container, tail-capped so a chatty service cannot fill the disk."""
    rc, out, err = _run_full(["logs", "--tail", str(int(tail)), container_id], timeout=timeout)
    if rc != 0:
        return ""
    combined = (out or "") + (("\n" + err) if out and err else (err or ""))
    data = combined.encode("utf-8", errors="replace")
    if len(data) > max_bytes:
        data = b"... (truncated to tail) ...\n" + data[-max_bytes:]
    return data.decode("utf-8", errors="replace")


def copy_from(container_id: str, src_path: str, dest, timeout: float = 60.0) -> tuple[bool, str]:
    """Copy a file or directory out of a container before teardown (`docker cp`)."""
    rc, _out, err = _run_full(["cp", f"{container_id}:{src_path}", str(dest)], timeout=timeout)
    if rc == 0:
        return True, ""
    return False, (err or f"docker cp failed (rc={rc})").strip()[-300:]


def project_containers(project: str) -> list[dict]:
    """Inspect every container (running or stopped) belonging to compose `project`."""
    ids = all_ids()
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


def compose(project, compose_file, action, extra=(), timeout=900.0):
    """Run `docker compose -p PROJECT -f FILE ACTION`. Returns (returncode, stdout)."""
    args = ["compose", "-p", project, "-f", compose_file, action, *extra]
    return _run(args, timeout=timeout)


def compose_full(project, compose_file, action, extra=(), timeout=900.0):
    """Like compose(), with stderr, so a failure can say why."""
    return _run_full(["compose", "-p", project, "-f", compose_file, action, *extra], timeout=timeout)


def compose_rows(project, compose_file, include_all=False):
    extra = ["-a", "--format", "json"] if include_all else ["--format", "json"]
    rc, out = _run(["compose", "-p", project, "-f", compose_file, "ps", *extra])
    if rc != 0:
        return None
    rows = []
    for line in out.splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                rows.append(json.loads(line))
            except ValueError:
                continue
    return rows


def ollama_urls_from_containers(image_hint="ollama", port=11434) -> list[str]:
    """http://IP:PORT for running containers whose image name contains image_hint."""
    ids = running_ids() or []
    urls = []
    for row in inspect(ids):
        if image_hint in row["image"] and row["ip"]:
            urls.append(f"http://{row['ip']}:{port}")
    return urls
