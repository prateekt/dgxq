"""dgxq: a shared job queue for the DGX Spark."""

__version__ = "0.5.0"

# What this build of the daemon can do, advertised in /v1/status. The client refuses a flag the daemon it is talking
# to does not list: an older daemon ignores fields it does not know, so --bench would run as a plain GPU job with
# no isolation and no power sampling, and --after would start at once. Add a name here when a feature needs the
# daemon to honor it, and map the flag to it in cli._needs.
CAPABILITIES = ("lanes", "bench", "inputs", "after", "idem", "lease", "resumable", "stall",
                "hold", "free", "list", "artifacts", "keepwarm", "notify", "last", "digest", "stages", "history",
                "checkout", "stack", "models", "usage", "progress", "reserve", "check", "session", "collect",
                "retry", "why-busy", "bench-clean", "held-session", "notes", "amend")
