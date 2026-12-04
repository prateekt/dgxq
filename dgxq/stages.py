"""Stage timers. A job marks where it is (`dgxq stage load`, `dgxq stage decode` ...) by appending one JSON line to
$DGXQ_STAGE_FILE. When the job ends, each stage gets its time, its share of the run, and, when the job was sampled
(--timed or --bench), its average and peak power, energy, and the most RAM it took from the box.

The marks are plain lines, so any language can write them without the dgxq client:
    {"stage": "load", "ts": 1796341753.2}
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

LEAD = "(before first stage)"
MIN_LEAD_S = 0.5


def mark(name: str, path: str | None = None, now: float | None = None) -> bool:
    """Append a stage mark. False when there is nowhere to write (the process is not inside a dgxq job)."""
    path = path or os.environ.get("DGXQ_STAGE_FILE")
    if not path:
        return False
    line = json.dumps({"stage": name, "ts": round(time.time() if now is None else now, 3)})
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(line + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    return True


def read_marks(path) -> list[dict]:
    """Marks in time order. A torn or foreign line is skipped; a half-written last line must not lose the rest."""
    marks = []
    try:
        text = Path(path).read_text(encoding="utf-8", errors="replace")
    except OSError:
        return marks
    for line in text.splitlines():
        try:
            item = json.loads(line)
            name, ts = str(item["stage"]).strip(), float(item["ts"])
        except (ValueError, KeyError, TypeError):
            continue
        if name:
            marks.append({"stage": name[:80], "ts": ts})
    marks.sort(key=lambda m: m["ts"])
    return marks


def read_jsonl_samples(path, phase: str | None = "run") -> list[dict]:
    """Samples from a bench's metrics.jsonl, restricted to one phase (the measured run)."""
    out = []
    try:
        lines = Path(path).read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return out
    for line in lines:
        try:
            sample = json.loads(line)
        except ValueError:
            continue
        if isinstance(sample, dict) and (phase is None or sample.get("phase") == phase):
            out.append(sample)
    return out


def compute(marks: list[dict], samples: list[dict], start: float, end: float, ram_start_mb=None) -> list[dict]:
    """One row per stage. Each stage runs from its mark to the next mark, and the last one to the job's end.

    samples are dicts with ts, power_w, util and mem_avail_mb. peak_ram_mb is how far available memory fell below
    what the box had when the job started. Power and RAM are None for a stage with no sample in its window."""
    if end <= start:
        return []
    inside = [m for m in marks if m["ts"] < end]
    bounds = []
    if inside and inside[0]["ts"] - start > MIN_LEAD_S:
        bounds.append((LEAD, start))
    for m in inside:
        bounds.append((m["stage"], max(m["ts"], start)))
    rows = []
    for i, (name, t0) in enumerate(bounds):
        t1 = bounds[i + 1][1] if i + 1 < len(bounds) else end
        if t1 <= t0:
            continue
        window = [s for s in samples if t0 <= s.get("ts", 0) < t1]
        powers = [s["power_w"] for s in window if s.get("power_w") is not None]
        utils = [s for s in window if s.get("power_w") is not None and s.get("util") is not None]
        busy = [s["power_w"] for s in utils if s["util"] >= 50]
        mems = [s["mem_avail_mb"] for s in window if s.get("mem_avail_mb") is not None]
        dur = t1 - t0
        avg = sum(powers) / len(powers) if powers else None
        rows.append({
            "stage": name, "start": round(t0, 3), "duration_s": round(dur, 2),
            "share": round(dur / (end - start), 4),
            "samples": len(window),
            "avg_power_w": None if avg is None else round(avg, 2),
            "max_power_w": round(max(powers), 2) if powers else None,
            "avg_busy_power_w": round(sum(busy) / len(busy), 2) if busy else None,
            "energy_wh": None if avg is None else round(avg * dur / 3600, 4),
            "peak_ram_mb": (round(max(0.0, ram_start_mb - min(mems)), 1)
                            if mems and ram_start_mb is not None else None),
        })
    return rows
