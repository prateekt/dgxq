"""dgxq: a shared job queue for the DGX Spark."""

from __future__ import annotations

from pathlib import Path as _Path

__version__ = "0.23.0"


def build_sha() -> str | None:
    """The commit this tree was staged from, written as VERSION by deploy/push.sh. None for a tree that was not
    deployed (a checkout on a laptop). /v1/status reports it, so a deploy can be checked against what is running."""
    try:
        value = (_Path(__file__).resolve().parent.parent / "VERSION").read_text(encoding="utf-8").strip()
    except OSError:
        return None
    return value or None

# What this build of the daemon can do, advertised in /v1/status. The client refuses a flag the daemon it is talking
# to does not list: an older daemon ignores fields it does not know, so --bench would run as a plain GPU job with
# no isolation and no power sampling, and --after would start at once. Add a name here when a feature needs the
# daemon to honor it, and map the flag to it in cli._needs.
CAPABILITIES = ("lanes", "bench", "inputs", "after", "idem", "lease", "resumable", "stall",
                "hold", "free", "list", "artifacts", "keepwarm", "notify", "last", "digest", "stages", "history",
                "checkout", "stack", "models", "usage", "progress", "reserve", "check", "session", "collect",
                "retry", "why-busy", "bench-clean", "held-session", "notes", "amend",
                "staging", "checkout-local", "stack-env", "bench-fail-fast", "containers", "artifact-pull",
                "manifest", "crash-loop-guard", "bench-cool", "after-any", "retry-v2",
                "stack-lifecycle", "stack-recreate", "bulk-cancel", "forget", "disk",
                "bulk-retry", "label-breaker", "stack-no-build", "checkpoint",
                "control-attr", "stack-unblock", "strict-after", "label-inflight",
                "bakeoff", "reclaim", "host-disk",
                "stack-check", "stack-mem-gate", "label-fingerprint", "artifact-pin",
                "vllm-own", "reason-tail", "swap-load-grace", "progress-advise",
                "blocks", "actor", "mem-flags")
