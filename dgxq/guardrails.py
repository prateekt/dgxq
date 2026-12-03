"""Host guardrail recommendations. Advice only: dgxq never applies these, and `doctor` only shows them."""

from __future__ import annotations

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
        "id": "background-video",
        "text": "Background video services compete with GPU jobs for memory and GPU time. Review "
                "playmypokopia-host-video.service and stop it while benchmarks run, or mask it if it is not needed.",
        "command": "systemctl --user status playmypokopia-host-video.service",
    },
]


def recommendations() -> list[dict]:
    return [dict(item) for item in RECOMMENDATIONS]
