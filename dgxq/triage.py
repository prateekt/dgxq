"""Why a job failed, in a sentence, and what to try. Read from the failure reason and the tail of its log.

The queue already marks a job that dies within a few seconds as a setup failure. This names the cause when the log
makes it plain (a missing package, a missing file, out of memory, a port in use) so the person or agent reading the
result fixes the right thing instead of re-reading 200 lines. It never guesses: no match, no triage.
"""

from __future__ import annotations

import re
from pathlib import Path

# (kind, pattern over the log tail, summary, hint). First match wins, so specific patterns come first.
TAIL_RULES = [
    ("ollama_upgrade_needed", re.compile(
        r"pull model manifest:\s*412|412:\s*the model you are attempting to pull requires a newer version of ollama|"
        r"ollama.*HTTP\s*412", re.I),
     "Ollama rejected the model manifest (HTTP 412: host Ollama is too old)",
     "upgrade Ollama on the Spark to a version that supports this model manifest, then retry `dgxq pull`"),
    ("ingest_failed", re.compile(r"Failed to ingest\s+\d+\s+file|RuntimeError: Failed to ingest", re.I),
     "document ingest failed",
     "fix the dataset (Office lockfiles like ~$, bad SharePoint paths) before resubmitting"),
    ("env_missing", re.compile(
        r"PRIVACY_MODE requires\s+\w+|requires AWS_ENDPOINT_URL|Missing required env|"
        r"Environment variable \w+ is not set", re.I),
     "required environment variable is missing",
     "set the named env (or `--stack-env-file`) before the next submit"),
    ("missing_package", re.compile(r"(?:ModuleNotFoundError: No module named|ImportError: No module named) '?([\w.\-]+)"),
     "missing Python package {0}",
     "the Python that ran the job does not have it. Use --checkout REPO@REF --requirements FILE so a virtualenv with "
     "your packages is built once and reused, rather than installing on the Spark by hand"),
    ("out_of_memory", re.compile(r"CUDA out of memory|OutOfMemoryError|cudaErrorMemoryAllocation|std::bad_alloc|"
                                 r"MemoryError|Cannot allocate memory"),
     "ran out of memory",
     "`dgxq fit MODEL --extra-mb N` before queueing shows whether it fits; `dgxq models` shows what is resident and "
     "which GPU processes hold memory"),
    ("appledouble", re.compile(r"FileDataError:.*\._|/(\._[^/\s'\"]+)|cannot open.*\._", re.I),
     "AppleDouble sidecar (._*) was opened as a document",
     "skip ._* files in dataset discovery; remove macOS resource forks from the Spark copy"),
    ("worktree_pruned", re.compile(r"fatal: not a git repository:\s*\S+/dgxq/repos/\S+/worktrees/", re.I),
     "git ran inside a copied dgxq worktree whose backing worktree was pruned",
     "do not copy an ephemeral dgxq worktree for later git commands; use `git clone` or pass `--checkout` on the new job"),
    ("not_found", re.compile(r"FileNotFoundError: \[Errno 2\] No such file or directory: '([^']+)'|"
                             r"(?:bash|sh|zsh): (?:line \d+: )?([^\s:]+): (?:command not found|No such file or directory)"),
     "file or command not found: {0}",
     ""),  # the hint depends on the path; classify() fills it in
    ("permission", re.compile(
        r"PermissionError: \[Errno (?:1|13)\]|Operation not permitted|Permission denied", re.M),
     "permission denied",
     "the file is not readable or executable by the user the queue runs as"),
    ("schema_mapper", re.compile(
        r"sqlalchemy\.exc\.(?:InvalidRequestError|NoReferencedTableError)|"
        r"One or more mappers failed to initialize|Foreign key associated with column", re.I),
     "database schema / SQLAlchemy mapper init failed",
     "migrate or restore the DB before ingest; do not keep resubmitting the same label"),
    ("port_in_use", re.compile(r"Address already in use|\[Errno 98\]"),
     "a port is already in use",
     "another process on the Spark holds it; `dgxq models` and `docker ps` show what is running"),
    ("disk_full", re.compile(r"No space left on device|\[Errno 28\]"),
     "the disk is full",
     "run `dgxq disk` then `dgxq forget --mine --older-than 6h` (or free other volumes); `dgxq doctor` shows free disk"),
    ("workspace_resolution_too_deep", re.compile(r"ResolutionTooDeep|max_rounds", re.I),
     "pip could not resolve the requirements (resolution too deep)",
     "pin/constrain the requirements, discard the bad venv if incomplete, and retry; avoid open-ended dependency trees"),
    ("service_down", re.compile(r"ConnectionRefusedError|Connection refused|Max retries exceeded with url"),
     "a service the job calls is not answering",
     "if it is a compose stack, use --needs-stack so dgxq brings it up first; if it is Ollama, `dgxq models` shows "
     "whether the endpoint answers"),
    ("gpu_error", re.compile(r"NVIDIA-SMI has failed|CUDA error: (?:unknown error|no CUDA-capable device)|"
                             r"Failed to initialize NVML"),
     "the GPU driver is not answering",
     "this is the box, not your code; `dgxq doctor` and tell the user"),
    ("syntax_error", re.compile(r"(?:SyntaxError|IndentationError|TabError): ([^\n]*)"),
     "a Python syntax error: {0}",
     "a mistake in the code, not the environment"),
]

REASON_RULES = [
    ("appledouble", re.compile(r"FileDataError:.*\._|/(\._[^/\s'\"]+)|cannot open.*\._", re.I),
     "AppleDouble sidecar (._*) was opened as a document",
     "skip ._* files in dataset discovery; remove macOS resource forks from the Spark copy"),
    ("ingest_failed", re.compile(r"Failed to ingest\s+\d+\s+file|RuntimeError: Failed to ingest", re.I),
     "document ingest failed",
     "fix the dataset (Office lockfiles like ~$, bad SharePoint paths) before resubmitting; "
     "do not keep retrying the same label"),
    # stack_env_missing before generic env_missing: compose interpolation failures must not be
    # classified as a job-env miss (wrong hint, wrong breaker family signal).
    ("stack_env_missing", re.compile(
        r"stack:.*(?:interpolating|required variable|FERNET_KEY|environment\.\w+.*required|"
        r"invalid interpolation|unset variable)", re.I),
     "the compose stack is missing required env vars",
     "pass `--stack-env-file PATH` (or set the vars the compose file interpolates) and retry"),
    ("env_missing", re.compile(
        r"PRIVACY_MODE requires\s+\w+|requires AWS_ENDPOINT_URL|Missing required env|"
        r"Environment variable \w+ is not set|required variable \w+ is missing", re.I),
     "required environment variable is missing",
     "set the named env (or `--stack-env-file`) and smoke the stack before the next bench"),
    ("staged_path_footgun", re.compile(r"DGXQ_JOB_DIR/staged|\$DGXQ_JOB_DIR/staged|wrong staged", re.I),
     "the command pointed at $DGXQ_JOB_DIR/staged instead of the staging directory",
     "use `{staged}/NAME` or `$DGXQ_STAGED` / `$DGXQ_STAGED_DIR`, not `$DGXQ_JOB_DIR/staged`"),
    ("stack_partial", re.compile(r"stack:.*partly running|only partly running", re.I),
     "the compose stack was only partly up",
     "run `dgxq stacks recreate PROJECT --file COMPOSE` or submit with `--stack-recreate` (default refuses partial stacks)"),
    ("nvml_container", re.compile(r"NVML unavailable|size_vram=0|models on CPU only", re.I),
     "the stack's Ollama cannot see the GPU (NVML / CPU fallback)",
     "run `dgxq stacks recreate PROJECT --file COMPOSE` to refresh NVIDIA runtime mounts, then retry"),
    ("retry_missing_secret_env", re.compile(r"secret environment variables", re.I),
     "retry needs secret env vars re-supplied",
     "pass each named variable again with `-e NAME=VALUE`, or drop it with `--unset-env NAME`"),
    ("preflight", re.compile(r"^preflight check: "), "something it needs was not there when it reached the front of the queue",
     "the reason names it; `--dry-run` before queueing reports the same"),
    ("workspace_resolution_too_deep", re.compile(r"^workspace:.*ResolutionTooDeep|^workspace:.*max_rounds", re.I | re.S),
     "pip could not resolve the requirements (resolution too deep)",
     "pin/constrain the requirements file and retry; a failed build leaves no venv to reuse"),
    ("workspace_venv_timeout", re.compile(r"^workspace:.*virtualenv took longer than", re.I),
     "building the virtualenv timed out",
     "slim the requirements, raise DGXQ_SETUP_TIMEOUT_S on the daemon, or use a prebuilt environment"),
    ("bench_throttled", re.compile(r"^bench contamination abort:\s*gpu_throttled", re.I),
     "bench aborted due to sustained GPU thermal/power throttling",
     "let the Spark cool (`dgxq status`), check thermal limits, or tune DGXQ_BENCH_HW_THERMAL_MAX_PCT / "
     "DGXQ_BENCH_HW_THERMAL_SUSTAIN_SAMPLES if investigating transient pulses"),
    ("bench_contamination", re.compile(r"^bench contamination abort:", re.I),
     "bench aborted due to run contamination",
     "check `dgxq show ID` contamination details (foreign GPU process or throttling) before retrying"),
    ("model_warm_failed", re.compile(r"^could not warm\s+", re.I),
     "could not warm the declared Ollama model before the run",
     "check `dgxq models` and free RAM/VRAM (`dgxq fit MODEL`), or verify the stack's Ollama container is healthy"),
    ("box_not_quiet", re.compile(r"^box not quiet:", re.I),
     "box was not quiet enough to start a strict --bench",
     "wait for background CPU/GPU activity to settle (`dgxq doctor`), or pass --allow-noisy for a non-strict run"),
    ("memory_watchdog", re.compile(r"^memory watchdog:", re.I),
     "the job was stopped because available RAM dipped below the run floor",
     "free resident models (`dgxq models`) or wait for a quieter box; stack RSS and brief dips are normal—"
     "grace is DGXQ_RUN_MEM_FLOOR_GRACE_S (default 120s) and hold DGXQ_RUN_MEM_FLOOR_HOLD_S (15s, ≥30s with a stack)"),
    ("schema_mapper", re.compile(
        r"sqlalchemy\.exc\.(?:InvalidRequestError|NoReferencedTableError)|"
        r"One or more mappers failed to initialize|Foreign key associated with column", re.I),
     "database schema / SQLAlchemy mapper init failed",
     "migrate or restore the DB before ingest; do not keep resubmitting the same label"),
    ("stack_cascade", re.compile(r"^stack_cascade:", re.I),
     "cancelled because the compose stack failed on another job",
     "clear the sticky break with `dgxq stacks unblock PROJECT` (or recreate/build), fix the stack, then retry; "
     "use --after-any for soft fleets"),
    ("workspace", re.compile(r"^workspace: "), "the checkout could not be made",
     "see the reason for which ref, repository or requirements failed"),
    ("stack_images_missing", re.compile(
        r"^stack:.*(?:needs images that are not on the box|images missing or need a build)", re.I),
     "compose images are missing; the GPU lane will not build them",
     "run `dgxq stacks build PROJECT --file COMPOSE` (light/off-GPU), then retry; only use `--stack-build` if you must build during up"),
    ("stack_mount_missing", re.compile(
        r"^stack:.*(?:host contract|bind mount|mmproj|blob not found|stack env \w+ path missing)", re.I),
     "the stack's host contract failed (missing mount, mmproj, blob, or env path)",
     "fix the env/volume paths (`dgxq stacks check PROJECT --file COMPOSE`); do not recreate under low RAM"),
    ("stack_cold_start_mem", re.compile(r"^stack:.*(?:cold-start memory|post-up memory)", re.I),
     "not enough free RAM to bring up or keep the stack",
     "free resident models / wait for headroom; do not cold-recreate a heavy privacy stack under pressure"),
    ("crash_loop", re.compile(r"crash-?loop|restart loop", re.I),
     "a container kept restarting",
     "read the container log tail in the reason; fix the entrypoint/config (e.g. mmproj) — recreate alone will not help"),
    ("stack", re.compile(r"^stack: "), "the compose stack could not be brought up",
     "see the reason; if images are missing use `dgxq stacks build PROJECT --file COMPOSE` (not the GPU lane); "
     "otherwise `dgxq stacks recreate PROJECT --file COMPOSE` or `docker compose -f FILE config`"),
    ("ollama_upgrade_needed", re.compile(
        r"pull model manifest:\s*412|412:\s*the model you are attempting to pull requires a newer version of ollama|"
        r"ollama.*HTTP\s*412", re.I),
     "Ollama rejected the model manifest (HTTP 412: host Ollama is too old)",
     "upgrade Ollama on the Spark to a version that supports this model manifest, then retry `dgxq pull`"),
    ("refused_memory", re.compile(r"^memory admission|^model .* needs \d+ MB"), "not enough memory to start",
     "`dgxq models` shows what holds memory; `dgxq fit MODEL` says what fits"),
    ("refused_disk", re.compile(r"^disk admission"), "not enough disk space to start",
     "`dgxq disk --host` and `dgxq reclaim --dry-run`; forget finished jobs if state dirs are large"),
    ("disk_watchdog", re.compile(r"^disk watchdog:", re.I),
     "the job was stopped because free disk dipped below the run floor",
     "`dgxq reclaim --dry-run` / `--apply --yes`, or free host model caches; floors are "
     "DGXQ_DISK_RUN_FLOOR_MB and DGXQ_DISK_KILL_USED_PCT"),
    ("session_ttl", re.compile(r"session TTL reached", re.I),
     "the session reached its lifetime limit",
     "start a new session with a longer --ttl, or extract artifacts before the limit"),
    ("missing_package", re.compile(
        r"(?:ModuleNotFoundError: No module named|ImportError: No module named) '?([\w.\-]+)", re.I),
     "missing Python package {0}",
     "the Python that ran the job does not have it. Use --checkout REPO@REF --requirements FILE so a virtualenv "
     "with your packages is built once and reused"),
    ("timeout", re.compile(r"timed out|timeout", re.I), "it ran past its time limit",
     "raise --timeout, or use `dgxq progress` and `--stall-timeout` so a slow job can be told from a stuck one"),
    # Word-boundary: bare "stall" falsely matches "installed" inside ModuleNotFound lines (#1037 promotion).
    ("stalled", re.compile(r"\bstalled:|no output for\b", re.I), "it stopped writing output",
     "it hung; the log's last lines show where"),
    ("lost", re.compile(r"lost|daemon restart|reboot", re.I), "the job was lost to a restart",
     "add --resumable to jobs that can safely run again"),
]


def _not_found_hint(name: str, command: bool) -> str:
    """A missing command, a laptop path, and a relative dataset path are three different mistakes."""
    if command:
        return ("that command is not on the Spark. Use a program that exists there, and `--dry-run` catches this "
                "before queueing")
    if name.startswith(("/Users/", "C:", "c:\\")):
        return ("a path on your laptop does not exist on the Spark. Use --checkout-local or --checkout so the code "
                "is there, or an absolute path on the Spark")
    if name.startswith("/"):
        return f"{name} is not on the Spark. Use a path that exists there; `--dry-run` checks paths before queueing"
    return (f"{name} is missing under the job's directory. It is a dataset file, not a laptop path. Point the job's "
            "data directory at the folder that contains it, or pass --require-manifest MANIFEST so a missing file is "
            "refused before the job is queued")


_AUTH_HINT = ("the Spark cannot read that repository. Use --checkout-local to send this machine's checkout, or install "
              "a mode-600 read-only token at ~/.config/dgxq/github_token on the Spark. `dgxq doctor` checks that "
              "file's mode and never reads the token")


def classify(job: dict) -> dict | None:
    """{kind, summary, hint, fast} for a failed or lost job, or None when nothing clear can be said."""
    if job.get("state") not in ("failed", "lost"):
        return None
    reason = (job.get("reason") or "").strip()
    tail = (job.get("reason_tail") or "")[-3000:]
    fast = job.get("tag") == "setup_failure"
    for kind, pattern, summary, hint in REASON_RULES:
        found = pattern.search(reason) if reason else None
        if found:
            if kind == "workspace" and re.search(r"Authentication failed|Repository not found", reason):
                hint = _AUTH_HINT
            groups = [g for g in found.groups() if g]
            if groups and "{0}" in summary:
                summary = summary.format(groups[0].strip()[:80])
            return {"kind": kind, "summary": summary, "hint": hint, "fast": fast}
    for kind, pattern, summary, hint in TAIL_RULES:
        found = pattern.search(tail)
        if found:
            groups = [g for g in found.groups() if g] or ["?"]
            if kind == "not_found":
                file_path, command = found.groups()
                hint = _not_found_hint((file_path or command or "").strip(), bool(command and not file_path))
            return {"kind": kind, "summary": summary.format(groups[0].strip()[:80]), "hint": hint, "fast": fast}
    if job.get("exit_code") in (137, -9):
        code = job["exit_code"]
        return {"kind": "killed", "summary": f"killed (exit {code})",
                "hint": "usually the kernel's out-of-memory killer (SIGKILL); `dgxq fit MODEL` before queueing",
                "fast": fast}
    if fast:
        return {"kind": "setup", "summary": "it failed within seconds, before doing any work",
                "hint": "look at the first lines of the log; `--check` (`--dry-run`) catches a missing command, directory or "
                        "input before the job is queued", "fast": True}
    return None


def checkpoint_note(job: dict) -> dict | None:
    """When a mid-run death left checkpoint.json, tell agents how to resume without restarting from zero."""
    if job.get("state") not in ("failed", "lost", "cancelled"):
        return None
    job_dir = job.get("job_dir")
    if not job_dir:
        return None
    from . import progress as progress_mod
    data = progress_mod.read_checkpoint(Path(job_dir) / "checkpoint.json")
    if not data:
        return None
    keys = ", ".join(sorted(str(k) for k in data.keys())[:8])
    return {
        "kind": "checkpoint",
        "summary": f"checkpoint.json present ({keys})",
        "hint": "rerun with --resumable; the app should read $DGXQ_CHECKPOINT / checkpoint.json "
                "(same job dir keeps the file across requeues)",
    }


def cleanup_note(job: dict) -> dict | None:
    """Unload / RAM residue from metrics.cleanup — even when the job reason was an app exit code."""
    metrics = job.get("metrics") or {}
    cleanup = metrics.get("cleanup") if isinstance(metrics, dict) else None
    if not isinstance(cleanup, dict):
        return None
    problems = cleanup.get("problems") or []
    if not problems:
        return None
    summary = "cleanup left residue: " + "; ".join(str(p) for p in problems[:3])
    hint = (cleanup.get("unload_hint")
            or "run `dgxq models` / `dgxq stacks recreate PROJECT --file COMPOSE` before the next "
               "same-project job; sticky stack_broken may already refuse admit")
    return {"kind": "cleanup_residue", "summary": summary[:200], "hint": hint}


def items(job: dict) -> list[dict]:
    """Structured triage objects (stable for JSON consumers / agents)."""
    out = []
    found = classify(job)
    if found:
        out.append({"kind": found["kind"], "summary": found["summary"], "hint": found["hint"]})
    residue = cleanup_note(job)
    if residue:
        out.append(residue)
    ckpt = checkpoint_note(job)
    if ckpt:
        out.append(ckpt)
    return out


def primary(job: dict) -> dict | None:
    """First triage entry whether the job carries a list (0.9+) or a legacy single object."""
    found = job.get("triage")
    if isinstance(found, list):
        return found[0] if found else None
    if isinstance(found, dict):
        return found
    found = classify(job)
    if found:
        return found
    return checkpoint_note(job)


def attach(job: dict) -> dict:
    """Return a shallow copy of job with triage attached when useful."""
    out = dict(job)
    found = items(job)
    if found:
        out["triage"] = found
    return out


def lines(job: dict) -> list[str]:
    """Short lines for a result: why, and what to try (including checkpoint resume hints)."""
    entries = job.get("triage") if isinstance(job.get("triage"), list) else items(job)
    if not entries:
        return []
    out = []
    for found in entries:
        fast = found.get("fast")
        if fast is None:
            fast = job.get("tag") == "setup_failure"
        why = found["summary"] + (" (a setup failure: it died within seconds)"
                                  if fast and found.get("kind") != "setup" else "")
        prefix = "why" if found.get("kind") != "checkpoint" else "checkpoint"
        out.append(f"{prefix}: {why}")
        out.append(f"try: {found['hint']}")
    return out
