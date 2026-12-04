"""Capture container logs, state, and declared files into $DGXQ_JOB_DIR before teardown.

When a job or session ends (done, failed, timed out, or cancelled), containers are torn down so the next job gets a
clean box. Saving `containers/ps.json`, tail-capped `containers/<service>.log`, and any `--collect CONTAINER:PATH`
files beforehand lets an agent inspect results and failures via `dgxq artifacts <id>` without keeping containers alive.
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

from . import docker

MAX_COLLECT = 32
DEFAULT_LOG_TAIL = 500
DEFAULT_LOG_BYTES = 262_144
DEFAULT_READ_BYTES = 2 * 1024 * 1024
_SAFE = re.compile(r"[^A-Za-z0-9._-]+")


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except ValueError:
        return default


def _safe_name(text: str) -> str:
    cleaned = _SAFE.sub("_", (text or "").strip()).strip("._-")
    return cleaned or "item"


def validate_collect(specs) -> list[str]:
    """Validate `--collect CONTAINER:PATH` specs. Each names a container or compose service and an absolute path."""
    if not specs:
        return []
    if not isinstance(specs, list) or len(specs) > MAX_COLLECT:
        raise ValueError(f"collect must be a list of at most {MAX_COLLECT} CONTAINER:PATH entries")
    out = []
    for raw in specs:
        if not isinstance(raw, str) or ":" not in raw or "\0" in raw:
            raise ValueError("collect entries must look like CONTAINER:/path/in/container")
        target, src = raw.split(":", 1)
        if not target.strip() or target.strip().startswith("-") or not src.startswith("/"):
            raise ValueError(f"invalid collect spec {raw!r}: expected CONTAINER:/absolute/path")
        out.append(f"{target.strip()}:{src}")
    return out


def _match_container(target: str, rows: list[dict]) -> dict | None:
    for row in rows:
        if row.get("name") == target or row.get("service") == target:
            return row
    for row in rows:
        cid = row.get("id") or ""
        if cid and cid.startswith(target):
            return row
    return None


def capture_containers(job_dir, rows: list[dict], collect=(), tail: int | None = None,
                       max_bytes: int | None = None) -> dict:
    """Save container state, logs, and any `--collect` files into `job_dir`. Never raises: teardown must still run."""
    if not job_dir or not rows:
        return {}
    root = Path(job_dir)
    cdir = root / "containers"
    cdir.mkdir(parents=True, exist_ok=True)
    tail = _env_int("DGXQ_CAPTURE_LOG_TAIL", DEFAULT_LOG_TAIL) if tail is None else tail
    max_bytes = _env_int("DGXQ_CAPTURE_LOG_BYTES", DEFAULT_LOG_BYTES) if max_bytes is None else max_bytes

    ps_path = cdir / "ps.json"
    existing_ps = []
    if ps_path.is_file():
        try:
            existing_ps = json.loads(ps_path.read_text())
        except (OSError, ValueError):
            existing_ps = []
    seen_ids = {r.get("id") for r in existing_ps if isinstance(r, dict)}

    used_names: set[str] = set()
    captured = []
    for row in rows:
        label = _safe_name(row.get("service") or row.get("name") or (row.get("id") or "")[:12])
        if label in used_names:
            label = _safe_name(row.get("name") or f"{label}_{(row.get('id') or '')[:8]}")
        used_names.add(label)
        if row.get("id") not in seen_ids:
            existing_ps.append({
                "id": (row.get("id") or "")[:12],
                "name": row.get("name"),
                "service": row.get("service"),
                "project": row.get("project"),
                "image": row.get("image"),
                "running": row.get("running"),
                "health": row.get("health"),
                "exit_code": row.get("exit_code"),
            })
            seen_ids.add(row.get("id"))
        text = docker.logs(row["id"], tail=tail, max_bytes=max_bytes)
        (cdir / f"{label}.log").write_text(text, encoding="utf-8", errors="replace")
        captured.append(label)

    ps_path.write_text(json.dumps(existing_ps, indent=2), encoding="utf-8")

    collected = []
    errors = []
    for spec in collect or ():
        target, src = spec.split(":", 1)
        match = _match_container(target, rows)
        if match is None:
            errors.append({"spec": spec, "error": f"no container matched {target!r}"})
            continue
        dest_dir = root / "collected" / _safe_name(target)
        dest_dir.mkdir(parents=True, exist_ok=True)
        leaf = _safe_name(Path(src).name or "file")
        dest = dest_dir / leaf
        n = 1
        while dest.exists():
            dest = dest_dir / f"{n}_{leaf}"
            n += 1
        ok, err = docker.copy_from(match["id"], src, dest)
        if ok:
            collected.append({"spec": spec, "container": match.get("name"),
                              "artifact": str(dest.relative_to(root))})
        else:
            errors.append({"spec": spec, "container": match.get("name"), "error": err})

    summary: dict = {"captured": captured}
    if collected:
        summary["collected"] = collected
    if errors:
        summary["collect_errors"] = errors
    return summary


def read_artifact(job_dir, rel_path: str, max_bytes: int = DEFAULT_READ_BYTES) -> tuple[bytes, bool]:
    """Read one artifact file inside `job_dir`. Refuses path traversal outside `job_dir`."""
    if not job_dir or not rel_path or "\0" in rel_path:
        raise ValueError("invalid artifact path")
    root = Path(job_dir).resolve()
    target = (root / rel_path).resolve()
    if not target.is_relative_to(root) or target == root:
        raise ValueError("artifact path escapes job directory")
    if not target.is_file():
        raise FileNotFoundError(f"artifact not found: {rel_path}")
    with open(target, "rb") as handle:
        data = handle.read(max_bytes + 1)
    truncated = len(data) > max_bytes
    return (data[:max_bytes] if truncated else data), truncated
