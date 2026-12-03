"""Queue order: front first, then priority (with aging), then owner round-robin, then submission order.

Aging adds one priority level for every DGXQ_AGING_S seconds a job has waited (default 1800; 0 turns it off).
It is whole levels, not a smooth ramp, so jobs of equal age and priority still share the queue by owner.
Round-robin: among jobs at the same level, the owner who has started the fewest jobs in the last day goes first.
"""

from __future__ import annotations

import os

DAY_S = 86400.0


def aging_s() -> float:
    try:
        return float(os.environ.get("DGXQ_AGING_S", "1800"))
    except ValueError:
        return 1800.0


def level(job: dict, now: float, aging: float) -> int:
    base = int(job.get("priority") or 0)
    if aging > 0 and job.get("queued_at") is not None:
        base += int(max(0.0, now - job["queued_at"]) // aging)
    return base


def order(jobs: list[dict], now: float, starts_by_owner: dict, aging: float | None = None) -> list[dict]:
    """Return jobs in the order they should be started. Pure: nothing is read from the store."""
    aging = aging_s() if aging is None else aging
    return sorted(
        jobs,
        key=lambda j: (
            0 if j.get("front") else 1,
            -level(j, now, aging),
            starts_by_owner.get(j.get("owner"), 0),
            j["id"],
        ),
    )
