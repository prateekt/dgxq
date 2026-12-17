"""JSONL metrics sampler with simple rotation."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

from .config import WatchdogConfig, metrics_path


def append_metric(row: dict[str, Any], cfg: WatchdogConfig | None = None) -> None:
    cfg = cfg or WatchdogConfig.load()
    path = metrics_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    row = dict(row)
    row.setdefault("ts", time.time())
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(row) + "\n")
    _rotate(path, cfg)


def _rotate(path: Path, cfg: WatchdogConfig) -> None:
    try:
        if path.stat().st_size < cfg.metrics_max_bytes:
            # Still trim by age periodically when file is large enough to care.
            if path.stat().st_size < 200_000:
                return
        cutoff = time.time() - cfg.metrics_max_age_s
        lines = path.read_text(encoding="utf-8").splitlines()
        kept = []
        for line in lines:
            try:
                row = json.loads(line)
                if float(row.get("ts", 0)) >= cutoff:
                    kept.append(line)
            except (ValueError, TypeError):
                continue
        # Also enforce size roughly by keeping last N lines if still huge.
        raw = "\n".join(kept) + ("\n" if kept else "")
        while len(raw.encode("utf-8")) > cfg.metrics_max_bytes and kept:
            kept = kept[len(kept) // 10 or 1:]
            raw = "\n".join(kept) + ("\n" if kept else "")
        path.write_text(raw, encoding="utf-8")
    except OSError:
        pass


def read_metrics(since_s: float | None = None) -> list[dict[str, Any]]:
    path = metrics_path()
    if not path.exists():
        return []
    cutoff = time.time() - since_s if since_s else 0.0
    out: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if float(row.get("ts", 0)) >= cutoff:
            out.append(row)
    return out
