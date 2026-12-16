"""Job progress: a job writes how far along it is, and the queue turns that into an ETA.

The job writes JSON to $DGXQ_PROGRESS (or runs `dgxq progress 42`): {"percent": 42, "message": "decoding"}, or
{"done": 210, "total": 500}. The worker reads it while the job runs. An ETA is shown only while the report is fresh,
because a job that said 50% an hour ago and has said nothing since has no honest estimate.
"""

from __future__ import annotations

import json
import math
import os
import re
from pathlib import Path

FRESH_S = 600.0  # a report older than this gives no ETA
# Flat JSON objects only (no nested braces). Mirror progress lines put counts in one object; pending_sample
# arrays can push past 800 bytes, so allow a wider window.
_JSON_OBJECT = re.compile(rb"\{[^{}]{0,2000}\}")


def parse(text: str, now: float) -> dict | None:
    """A sanitized report, or None when the text says nothing usable. Never raises."""
    try:
        raw = json.loads(text)
    except (ValueError, TypeError):
        return None
    return _from_obj(raw, now)


def _from_obj(raw, now: float) -> dict | None:
    if not isinstance(raw, dict):
        return None
    # Nested {"progress": {...}} (common in mirror/eval stdout) unwraps once.
    nested = raw.get("progress")
    if isinstance(nested, dict) and not any(k in raw for k in ("percent", "done", "total", "message")):
        raw = nested
    percent = raw.get("percent")
    done, total = raw.get("done"), raw.get("total")
    # MVP mirror / ingest fleets: {"success": N, "registered": M, "pending_count": ...}.
    if (not _num(done) or not _num(total)) and _num(raw.get("success")):
        success = float(raw["success"])
        registered = raw.get("registered")
        pending = raw.get("pending_count")
        if _num(registered) and float(registered) > 0:
            done, total = success, float(registered)
        elif _num(pending) and success + float(pending) > 0:
            done, total = success, success + float(pending)
    if percent is None and _num(done) and _num(total) and total > 0:
        percent = 100.0 * done / total
    if percent is not None and not _num(percent):
        percent = None
    if percent is None and not raw.get("message"):
        return None
    out = {"percent": None if percent is None else round(min(100.0, max(0.0, float(percent))), 1),
           "message": str(raw["message"])[:120] if raw.get("message") else None, "updated_at": now}
    if _num(done) and _num(total) and total > 0:
        out["done"], out["total"] = float(done), float(total)
    # Keep raw mirror counts when present so status/when-idle can show them.
    for key in ("success", "registered", "pending_count", "failed"):
        if _num(raw.get(key)):
            out[key] = float(raw[key])
    return out


def scrape_log(path, offset: int, now: float, *, max_bytes: int = 64_000) -> tuple[dict | None, int]:
    """Scan new log bytes for a JSON object that looks like a progress report.

    Returns (report_or_None, new_offset). Explicit $DGXQ_PROGRESS file writes still win in the worker.
    Only whole-line-ish brace objects are considered — no unstructured prose parsing.
    """
    try:
        with open(path, "rb") as handle:
            handle.seek(0, 2)
            size = handle.tell()
            start = max(0, min(max(offset, 0), size))
            if size - start > max_bytes:
                start = size - max_bytes
            handle.seek(start)
            data = handle.read(max_bytes)
    except OSError:
        return None, offset
    new_offset = start + len(data)
    report = None
    for match in _JSON_OBJECT.finditer(data):
        try:
            text = match.group(0).decode("utf-8", errors="replace")
        except Exception:
            continue
        hit = parse(text, now)
        if hit is not None:
            report = hit  # last progress-looking object in the window wins
    return report, new_offset


def _num(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def from_result_artifacts(job_dir, now: float) -> dict | None:
    """Best-effort progress from result.json or per-arm summary dirs when $DGXQ_PROGRESS is unused.

    Multi-arm benches often only write finals; scraping count / arm folders lets status show ETA.
    """
    root = Path(job_dir)
    # result.json with common count keys
    for name in ("result.json", "scores.json", "score.json"):
        path = root / name
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            continue
        if not isinstance(data, dict):
            continue
        hit = _from_obj(data, now)
        if hit:
            hit.setdefault("message", hit.get("message") or f"from {name}")
            return hit
        for key in ("count", "observed_count", "n", "n_ok", "n_docs", "total", "items", "done"):
            if _num(data.get(key)):
                done = float(data[key])
                total = None
                for tk in ("total", "expect_count", "n_total", "registered"):
                    if _num(data.get(tk)) and float(data[tk]) > 0:
                        total = float(data[tk])
                        break
                if total and total > 0:
                    return _from_obj({"done": done, "total": total, "message": f"from {name}"}, now)
                # Count alone → message only (no fake percent).
                return {"percent": None, "message": f"{name}: {int(done)}", "updated_at": now,
                        "done": done}
    # Arm / shard summary directories: count child dirs or *.json results
    for sub in ("arms", "results", "shards", "outputs"):
        folder = root / sub
        if not folder.is_dir():
            continue
        try:
            children = [p for p in folder.iterdir() if p.is_dir() or p.suffix == ".json"]
        except OSError:
            continue
        if not children:
            continue
        done = float(len(children))
        return {"percent": None, "message": f"{sub}/: {int(done)} artifacts",
                "updated_at": now, "done": done}
    return None


def write(path, percent=None, message=None, done=None, total=None) -> None:
    """Atomically replace the progress file, so the worker never reads half of it."""
    body = {k: v for k, v in (("percent", percent), ("message", message), ("done", done), ("total", total))
            if v is not None}
    target = Path(path)
    tmp = target.with_name(target.name + ".tmp")
    tmp.write_text(json.dumps(body))
    os.replace(tmp, target)


def write_checkpoint(path, updates: dict) -> dict:
    """Merge updates into checkpoint.json (durable across --resumable requeues). Returns the full record."""
    target = Path(path)
    existing: dict = {}
    try:
        raw = json.loads(target.read_text())
        if isinstance(raw, dict):
            existing = raw
    except (OSError, ValueError):
        pass
    existing.update({str(k): v for k, v in updates.items()})
    if "resume" not in existing:
        existing["resume"] = True
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".tmp")
    tmp.write_text(json.dumps(existing))
    os.replace(tmp, target)
    return existing


def read_checkpoint(path) -> dict | None:
    """Parsed checkpoint.json, or None when absent/unreadable."""
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def remaining_s(job: dict, now: float) -> float | None:
    """Seconds left by a straight line from the reported percent, or None when it would be a guess."""
    report = job.get("progress") or {}
    percent, updated = report.get("percent"), report.get("updated_at")
    run_s = job.get("run_s")
    if not _num(percent) or percent < 1 or percent >= 100 or not run_s or run_s <= 0:
        return None
    if updated is None or now - updated > FRESH_S:
        return None
    return round(run_s * (100.0 - percent) / percent, 1)


def text(job: dict) -> str:
    """'42%, decoding, about 3m left' for a status line, or ''."""
    report = job.get("progress") or {}
    if not report:
        return ""
    parts = []
    if report.get("percent") is not None:
        parts.append(f"{report['percent']:.0f}%")
    if report.get("message"):
        parts.append(report["message"])
    left = job.get("progress_eta_s")
    if left is not None:
        parts.append(f"about {_dur(left)} left")
    return ", ".join(parts)


def _dur(seconds: float) -> str:
    seconds = int(max(0, seconds))
    if seconds < 90:
        return f"{seconds}s"
    if seconds < 90 * 60:
        return f"{seconds // 60}m"
    return f"{seconds // 3600}h{(seconds % 3600) // 60:02d}m"
