"""Stdlib SVG/HTML charts from watchdog metrics JSONL."""

from __future__ import annotations

import html
import time
from pathlib import Path
from typing import Any

from .config import logs_dir
from .metrics import read_metrics


def _series(rows: list[dict[str, Any]], key: str) -> list[tuple[float, float]]:
    out: list[tuple[float, float]] = []
    for row in rows:
        v = row.get(key)
        if v is None:
            continue
        try:
            out.append((float(row["ts"]), float(v)))
        except (TypeError, ValueError, KeyError):
            continue
    return out


def _polyline(points: list[tuple[float, float]], width: int, height: int, pad: int = 40) -> str:
    if len(points) < 2:
        return ""
    xs = [p[0] for p in points]
    ys = [p[1] for p in points]
    xmin, xmax = min(xs), max(xs)
    ymin, ymax = min(ys), max(ys)
    if xmax <= xmin:
        xmax = xmin + 1
    if ymax <= ymin:
        ymax = ymin + 1
    coords = []
    for x, y in points:
        px = pad + (x - xmin) / (xmax - xmin) * (width - 2 * pad)
        py = height - pad - (y - ymin) / (ymax - ymin) * (height - 2 * pad)
        coords.append(f"{px:.1f},{py:.1f}")
    return " ".join(coords)


def render_svg(rows: list[dict[str, Any]], width: int = 900, height: int = 420) -> str:
    watts = _series(rows, "plug_watts")
    volts = _series(rows, "plug_voltage")
    gpu = _series(rows, "gpu_temp_c")
    acpi = _series(rows, "acpi_temp_c")
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="#0f1419"/>',
        '<text x="20" y="28" fill="#e7ecf3" font-family="system-ui,sans-serif" font-size="16">'
        "dgxq watchdog — watts / thermals</text>",
    ]
    legend_y = 48
    for label, color, pts in (
        ("watts", "#5b9cff", watts),
        ("voltage", "#9b7bff", volts),
        ("gpu °C", "#ff6b6b", gpu),
        ("acpi °C", "#ffa94d", acpi),
    ):
        poly = _polyline(pts, width, height)
        if not poly:
            continue
        parts.append(f'<polyline fill="none" stroke="{color}" stroke-width="2" points="{poly}"/>')
        parts.append(
            f'<text x="20" y="{legend_y}" fill="{color}" font-family="system-ui,sans-serif" '
            f'font-size="12">{html.escape(label)} ({len(pts)} pts)</text>'
        )
        legend_y += 16
    if legend_y == 48:
        parts.append(
            '<text x="20" y="80" fill="#8899aa" font-family="system-ui,sans-serif" font-size="14">'
            "No numeric samples in range</text>"
        )
    parts.append("</svg>")
    return "\n".join(parts)


def render_html(rows: list[dict[str, Any]]) -> str:
    svg = render_svg(rows)
    n = len(rows)
    since = ""
    if rows:
        age_h = (time.time() - float(rows[0].get("ts", time.time()))) / 3600.0
        since = f" (~{age_h:.1f}h window, {n} samples)"
    return (
        "<!DOCTYPE html><html><head><meta charset='utf-8'>"
        "<title>dgxq watchdog chart</title></head><body "
        "style='margin:0;background:#0f1419;color:#e7ecf3;font-family:system-ui,sans-serif'>"
        f"<main style='padding:16px'><h1 style='font-size:18px;margin:0 0 12px'>Watchdog metrics{html.escape(since)}</h1>"
        f"{svg}</main></body></html>\n"
    )


def write_chart(since_s: float = 21600.0, out: Path | None = None, fmt: str = "html") -> Path:
    rows = read_metrics(since_s=since_s)
    if out is None:
        stamp = time.strftime("%Y%m%d-%H%M%S")
        ext = "svg" if fmt == "svg" else "html"
        out = logs_dir() / f"watchdog_chart_{stamp}.{ext}"
    out.parent.mkdir(parents=True, exist_ok=True)
    if fmt == "svg":
        out.write_text(render_svg(rows), encoding="utf-8")
    else:
        out.write_text(render_html(rows), encoding="utf-8")
    return out
