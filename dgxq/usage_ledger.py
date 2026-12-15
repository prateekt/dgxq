"""Model/path usage ledger: pins and non-bakeoff jobs keep workhorses; bakeoff-only artifacts can go."""

from __future__ import annotations

import json
import os
import re
import time
from pathlib import Path

from . import reaper


def keep_days() -> float:
    try:
        return max(0.0, float(os.environ.get("DGXQ_MODEL_KEEP_DAYS", "14")))
    except ValueError:
        return 14.0


def grace_days() -> float:
    try:
        return max(0.0, float(os.environ.get("DGXQ_RECLAIM_GRACE_D", "7")))
    except ValueError:
        return 7.0


def _key(kind: str, name: str) -> str:
    return f"model_usage|{kind}|{name}"


def normalize_model(name: str) -> str:
    return (name or "").strip()


def record(store, *, key: str, kind: str = "ollama", bakeoff: bool = False,
           now: float | None = None) -> None:
    """Bump usage for a model/path. Non-bakeoff uses protect against bakeoff reclaim."""
    name = normalize_model(key)
    if not name:
        return
    now = store.clock() if now is None else now
    raw = store.kv_get(_key(kind, name))
    row = {"key": name, "kind": kind, "last_used": now, "use_count": 0,
           "non_bakeoff_count": 0, "last_non_bakeoff": None}
    if raw:
        try:
            row.update(json.loads(raw))
        except (TypeError, ValueError):
            pass
    row["last_used"] = now
    row["use_count"] = int(row.get("use_count") or 0) + 1
    row["kind"] = kind
    if bakeoff:
        row["last_bakeoff"] = now
    else:
        row["non_bakeoff_count"] = int(row.get("non_bakeoff_count") or 0) + 1
        row["last_non_bakeoff"] = now
    store.kv_set(_key(kind, name), json.dumps(row))


def record_job_models(store, job: dict, models: list[str], *, now: float | None = None) -> None:
    bakeoff = bool(job.get("bakeoff"))
    for name in models:
        if name:
            record(store, key=name, kind="ollama", bakeoff=bakeoff, now=now)


def get(store, kind: str, name: str) -> dict | None:
    raw = store.kv_get(_key(kind, normalize_model(name)))
    if not raw:
        return None
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return None


def all_rows(store) -> list[dict]:
    rows = []
    for k in store.kv_prefix("model_usage|"):
        raw = store.kv_get(k)
        if not raw:
            continue
        try:
            row = json.loads(raw)
        except (TypeError, ValueError):
            continue
        parts = k.split("|", 2)
        if len(parts) == 3:
            row.setdefault("kind", parts[1])
            row.setdefault("key", parts[2])
        rows.append(row)
    return rows


def keep_file_patterns() -> list[re.Pattern]:
    path = os.environ.get("DGXQ_RECLAIM_KEEP_FILE")
    if not path:
        default = Path(os.environ.get("DGXQ_HOME") or Path.home() / ".local" / "state" / "dgxq") / "reclaim-keep.txt"
        path = str(default)
    patterns = []
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError:
        return patterns
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        try:
            patterns.append(re.compile(line, re.I))
        except re.error:
            continue
    return patterns


def hard_keep_path(path: str) -> bool:
    p = path.replace("\\", "/")
    name = Path(p).name
    if name.startswith("plato-privacy") or "/plato-privacy" in p:
        return True
    if "/ai/ComfyUI" in p or p.endswith("/ComfyUI") or "ComfyUI_old_" in p:
        return True
    return False


def is_pinned_anywhere(store, model: str) -> bool:
    model = normalize_model(model)
    if not model:
        return False
    for pair in reaper.pins(store):
        if len(pair) < 2:
            continue
        url, pinned = pair[0], pair[1]
        if pinned == model or reaper.is_pinned(store, url, model):
            return True
    return False


def is_protected(store, *, key: str, kind: str = "ollama", now: float | None = None) -> bool:
    """True when bakeoff/orphan reclaim must not delete this artifact."""
    key = normalize_model(key)
    if not key:
        return True
    now = time.time() if now is None else now
    if kind == "path" and hard_keep_path(key):
        return True
    for pat in keep_file_patterns():
        if pat.search(key):
            return True
    if kind == "ollama" and is_pinned_anywhere(store, key):
        return True
    row = get(store, kind, key)
    if not row:
        return False
    window = keep_days() * 86400.0
    last_nb = row.get("last_non_bakeoff")
    if last_nb is not None and window >= 0 and (now - float(last_nb)) <= window:
        return True
    if int(row.get("non_bakeoff_count") or 0) >= 2 and last_nb is not None and (now - float(last_nb)) <= window:
        return True
    # Hot path: any non-bakeoff use in last 3 days
    if last_nb is not None and (now - float(last_nb)) <= 3 * 86400.0:
        return True
    return False


def models_from_job(job: dict) -> list[str]:
    """Models this job declared or recorded in metrics."""
    names = []
    if job.get("model"):
        names.append(job["model"])
    metrics = job.get("metrics") or {}
    for key in ("models_used", "bakeoff_models"):
        for item in metrics.get(key) or []:
            if isinstance(item, str) and item not in names:
                names.append(item)
    # pull:label
    label = job.get("label") or ""
    if label.startswith("pull:") and label[5:]:
        names.append(label[5:])
    return names
