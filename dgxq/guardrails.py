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
        "id": "mem-floors",
        "text": "Set memory floors in ~/.config/dgxq/env so a job is refused, not started, when RAM is short: "
                "DGXQ_MEM_FLOOR_MB=4096 (admission) and DGXQ_RUN_MEM_FLOOR_MB=2048 (run-time watchdog). "
                "Do not set the run floor to 4096 with privacy stacks — stack RSS + rerank dips will kill mid-job; "
                "0.13 also subtracts DGXQ_STACK_MEM_SLACK_MB (default 1024) under --needs-stack.",
        "command": "echo 'DGXQ_MEM_FLOOR_MB=4096' >> ~/.config/dgxq/env && echo 'DGXQ_RUN_MEM_FLOOR_MB=2048' >> ~/.config/dgxq/env",
    },
    {
        "id": "background-gpu-services",
        "text": "Review user services that hold GPU memory or video encoders and stop them while benchmarks run "
                "(set DGXQ_WATCH_SERVICES to list specific units to check).",
        "command": "systemctl --user list-units --type=service --state=running",
    },
]


def _satisfied(item_id: str, state: dict) -> bool:
    if item_id == "daemon-oom-priority":
        score = state.get("daemon_oom")
        return score is not None and score < 0
    if item_id == "earlyoom":
        return bool(state.get("earlyoom"))
    if item_id == "mem-floors":
        return bool(state.get("floors_set"))
    return False


def recommendations(state: dict | None = None) -> list[dict]:
    """Advice for this host. With `state` (the live readings `doctor` took), items the host already satisfies are
    dropped: a negative daemon OOM score, earlyoom running, and memory floors set."""
    items = [dict(item) for item in RECOMMENDATIONS]
    if state is not None:
        items = [i for i in items if not _satisfied(i["id"], state)]
        if state.get("earlyoom") and state.get("earlyoom_prefer") is False:
            items.append({
                "id": "earlyoom-prefer",
                "text": "Include llama-server and EngineCore in earlyoom --prefer (and -m 5,2 -s 20,10) so "
                        "runaway GPU servers are killed before all 16 GB swap wedges NVRM, while letting "
                        "high-RAM jobs use ~115 GiB RAM.",
                "command": "sudo sed -i \"s|^EARLYOOM_ARGS=.*|EARLYOOM_ARGS=\\\"-r 3600 -m 5,2 -s 20,10 "
                           "--prefer '(ollama|vllm|llama-server|EngineCore|python3)' "
                           "--avoid '(systemd|sshd|dgxq)'\\\"|\" /etc/default/earlyoom "
                           "&& sudo systemctl restart earlyoom",
            })
    extra = [s.strip() for s in os.environ.get("DGXQ_WATCH_SERVICES", "").split(",") if s.strip()]
    for unit in extra:
        items.append({
            "id": f"watch-service:{unit}",
            "text": f"Check configured background service {unit} before running benchmarks.",
            "command": f"systemctl --user status {unit}",
        })
    return items
