"""Host guardrail recommendations. Advice only: dgxq never applies these, and `doctor` only shows them."""

from __future__ import annotations

import os

RECOMMENDATIONS = [
    {
        "id": "daemon-oom-priority",
        "text": "Keep the dgxq daemon out of the OOM killer's way. deploy/dgxq.service sets OOMScoreAdjust=-900; "
                "check it is in effect with `systemctl --user show dgxq -p OOMScoreAdjust`.",
        "command": "systemctl --user show dgxq -p OOMScoreAdjust",
    },
    {
        "id": "earlyoom",
        "text": "Install earlyoom so a runaway process is killed before the whole host freezes. Memory pressure "
                "was the cause of the earlier crashes, and the kernel OOM killer reacts too late on unified memory.",
        "command": "sudo apt install earlyoom && sudo systemctl enable --now earlyoom",
    },
    {
        "id": "background-gpu-services",
        "text": "Review user services that hold GPU memory or video encoders and stop them while benchmarks run "
                "(set DGXQ_WATCH_SERVICES to list specific units to check).",
        "command": "systemctl --user list-units --type=service --state=running",
    },
]


def recommendations() -> list[dict]:
    items = [dict(item) for item in RECOMMENDATIONS]
    extra = [s.strip() for s in os.environ.get("DGXQ_WATCH_SERVICES", "").split(",") if s.strip()]
    for unit in extra:
        items.append({
            "id": f"watch-service:{unit}",
            "text": f"Check configured background service {unit} before running benchmarks.",
            "command": f"systemctl --user status {unit}",
        })
    return items
