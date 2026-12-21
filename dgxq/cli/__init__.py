"""dgxq command line client and daemon entry point."""

from __future__ import annotations

import argparse
import os

from .. import __version__, presets
from .admin import (
    cmd_ack_boot,
    cmd_block,
    cmd_control,
    cmd_hold,
    cmd_owner,
    cmd_pin,
    cmd_reserve,
    cmd_serve,
    cmd_stop_all,
    cmd_targets,
)
from .client import (
    DEFAULT_URL,
    EX_CONFIG,
    EX_NOINPUT,
    EX_NOPERM,
    EX_SOFTWARE,
    EX_TEMPFAIL,
    EX_UNAVAILABLE,
    EX_USAGE,
    FORWARD_ENV,
    _Transient,
    _request_once,
    _target_entry,
    api,
    base_url,
    base_url_safe,
    config_dir,
    default_owner,
    default_project,
    describe,
    die,
    duration,
    exit_code_for,
    is_local,
    parse_duration,
    require_capabilities,
    token,
    workspace_project,
)
from .inspect import (
    _probe,
    cmd_why_busy,
    cmd_watch,
    cmd_artifacts,
    cmd_containers,
    cmd_compare,
    cmd_digest,
    cmd_disk,
    cmd_reclaim,
    cmd_doctor,
    cmd_events,
    cmd_fit,
    cmd_free,
    cmd_history,
    cmd_last,
    cmd_list,
    cmd_models,
    cmd_pins,
    cmd_pull,
    cmd_report,
    cmd_show,
    cmd_stacks,
    cmd_status,
    cmd_status_all,
    cmd_usage,
    cmd_wait_free,
    job_outcome,
    probe_targets,
    render_digest,
    render_usage,
)
from .session import (
    cmd_session_end,
    cmd_session_exec,
    cmd_session_list,
    cmd_session_show,
    cmd_session_start,
)
from .login import cmd_login
from .watchdog import cmd_power, cmd_watchdog
from .submit import (
    cmd_retry,
    _follow_with_lease,
    _needs,
    cmd_cancel,
    cmd_extend,
    cmd_forget,
    cmd_heartbeat,
    cmd_logs,
    cmd_priority,
    cmd_progress,
    cmd_stage,
    cmd_submit,
    cmd_wait,
    follow,
)

ACTIVE_TARGET: str | None = None  # set by main() from --target or DGXQ_TARGET


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="dgxq", description="Shared job queue for the DGX Spark.")
    parser.add_argument("--version", action="version", version=f"dgxq {__version__}")
    parser.add_argument("--target", default=os.environ.get("DGXQ_TARGET"), metavar="NAME",
                        help="which machine's queue to use (see dgxq targets). Goes before the command: "
                             "dgxq --target hiren run ... Default: DGXQ_TARGET, else the usual URL and token")
    sub = parser.add_subparsers(dest="cmd", required=True)

    def add_submit(name: str, help_text: str):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("-l", "--label", help="short name for the job")
        p.add_argument("--project", help="project name (default: git repo or directory name)")
        p.add_argument("--owner", help="who submitted it (default: user@host)")
        p.add_argument("--actor", help="optional caller/session tag (default: $DGXQ_ACTOR) for attribution and actor-scoped reservations")
        p.add_argument("--mem-floor-mb", type=int, dest="mem_floor_mb", metavar="MB",
                       help="override admission free-RAM floor in MB (raise to require more free RAM, or lower to start tighter)")
        p.add_argument("--run-mem-floor-mb", type=int, dest="run_mem_floor_mb", metavar="MB",
                       help="override mid-run watchdog free-RAM floor in MB (clamped at DGXQ_RUN_MEM_FLOOR_MIN_MB unless admin --force)")
        p.add_argument("--stack-mem-floor-mb", type=int, dest="stack_mem_floor_mb", metavar="MB",
                       help="override stack cold-start free-RAM floor in MB (default DGXQ_STACK_COLD_START_FLOOR_MB)")
        p.add_argument("--max-mem-mb", type=int, dest="max_mem_mb", metavar="MB",
                       help="optional per-job systemd scope MemoryMax cap in MB (omit for host default/unlimited)")
        p.add_argument("--force", action="store_true",
                       help="admin only: allow lowering --run-mem-floor-mb below DGXQ_RUN_MEM_FLOOR_MIN_MB or exceeding DGXQ_HARD_JOB_MEMORY_MAX_MB")
        p.add_argument("--priority", type=int, default=0, help="higher runs first (default 0)")
        p.add_argument("--timeout", type=float, help="kill the job after this many seconds (default per lane)")
        p.add_argument("--stall-timeout", type=float, dest="stall_timeout",
                       help="kill the job when its log has been silent this many seconds")
        p.add_argument("--timed", action="store_true",
                       help="sample nvidia-smi power during the job (labelled shared unless --bench)")
        lane = p.add_mutually_exclusive_group()
        lane.add_argument("--bench", action="store_true",
                          help="strict benchmark: runs alone on an empty box, implies --timed, result isolation=strict")
        lane.add_argument("--no-gpu", action="store_true",
                          help="non-GPU work (for example pytest): may run alongside a GPU job, never alongside a bench")
        p.add_argument("--model", help="Ollama model the job needs; its loaded state is recorded and restored")
        p.add_argument("--bakeoff", action="store_true",
                       help="candidate/try-once job: reclaim models this job used after it ends "
                            "(unless pinned or also used by non-bakeoff jobs)")
        p.add_argument("--allow-noisy", action="store_true",
                       help="bench only: run even if the box is not quiet, and mark the result invalid")
        p.add_argument("--bench-wait", type=float, default=None,
                       help="bench only: seconds to wait for a quiet box before failing (default 600)")
        p.add_argument("--bench-cool-below", type=float, default=None, dest="bench_cool_below", metavar="C",
                       help="bench only: wait before baselines until GPU temp is at or below C degrees "
                            "(timeout DGXQ_BENCH_COOL_TIMEOUT_S, default 180s)")
        p.add_argument("--expect-count", type=int, default=None,
                       help="bench only: result.json in $DGXQ_JOB_DIR must report this count "
                            "(count/observed_count/n/total/n_docs/n_ok or len(items)), or the bench is invalid")
        p.add_argument("--require-input", action="append", metavar="PATH[:SHA256]",
                       help="refuse the job unless this file exists (and matches the sha256 when given); repeatable")
        p.add_argument("--require-manifest", metavar="MANIFEST",
                       help="refuse the job unless every relative file this JSON manifest names exists under "
                            "--manifest-root (default: the job directory). A bom-eval manifest uses sets[].files[].path; "
                            "sets with source=fixture are skipped")
        p.add_argument("--manifest-root", metavar="DIR",
                       help="with --require-manifest: the directory those relative paths are under")
        p.add_argument("--idem", metavar="KEY", help="idempotency key: a retried submit returns the same job")
        p.add_argument("--lease", type=float, metavar="SECONDS",
                       help="client lease: the job is cancelled if nobody heartbeats for this long. "
                            "`run` heartbeats while attached; a detached submit must call `dgxq heartbeat`")
        p.add_argument("--max-wait", type=float, dest="max_wait", metavar="SECONDS",
                       help="cancel the job if it is still queued after this many seconds")
        p.add_argument("--keep-warm", type=float, dest="keep_warm", metavar="SECONDS",
                       help="leave --model resident this long after the job ends, so the next job on it "
                            "does not reload it (default: unload at once)")
        p.add_argument("--checkout", metavar="REPO@REF|REPO#PR",
                       help="run in a clean checkout of this commit (a path or URL the Spark can read; REF is a sha, "
                            "branch or tag; REPO#12 is pull request 12). --cwd becomes a path inside it")
        p.add_argument("--requirements", metavar="FILE",
                       help="with --checkout: a requirements file inside it; its virtualenv is built once and reused")
        p.add_argument("--needs-stack", metavar="COMPOSE_FILE",
                       help="bring this compose file up before the job (healthy: `up -d --wait`) and take it down "
                            "after, but only if dgxq started it and no other job needs it. With --checkout the "
                            "file is a path inside the checkout; otherwise relative to --cwd")
        p.add_argument("--stack-project", metavar="NAME", help="the compose project name for --needs-stack")
        p.add_argument("--stack-wait", type=float, default=None, metavar="S",
                       help="seconds to wait for the stack to be healthy (default 300; a preset may set it)")
        p.add_argument("--stack-build", action="store_true", default=False, dest="stack_build",
                       help="with --needs-stack: allow compose to build/pull images during acquire "
                            "(default refuses and points at `dgxq stacks build` so builds stay off the GPU lane)")
        p.add_argument("--stack-recreate", action="store_true", default=False,
                       help="tear the compose project down and bring it up fresh before the job "
                            "(clears partial/broken stacks and refreshes NVIDIA mounts)")
        p.add_argument("--allow-partial-stack", action="store_true", default=False,
                       help="allow reusing a partly-up stack (default: refuse so overnight jobs do not inherit "
                            "exited services)")
        p.add_argument("--preset", choices=sorted(presets.PRESETS), metavar="NAME",
                       help="fill the stack options for a known job kind: " + "; ".join(
                           f"{name}: {spec['summary']}" for name, spec in sorted(presets.PRESETS.items())))
        p.add_argument("--collect", action="append", metavar="CONTAINER:PATH",
                       help="copy this file out of a container into $DGXQ_JOB_DIR/collected/ before teardown; repeatable")
        p.add_argument("--check", action="store_true",
                       help="preflight at submit time (this is the default now; the flag is kept for old scripts)")
        p.add_argument("--no-check", action="store_true", dest="no_check",
                       help="skip the submit-time preflight. Only for a job you know the daemon cannot judge")
        p.add_argument("--dry-run", action="store_true", dest="dry_run",
                       help="run the --check preflight, print the result, and queue nothing")
        p.add_argument("--notify", action="store_true",
                       help="send the webhook (DGXQ_WEBHOOK_URL on the daemon) when this job ends, "
                            "whether it succeeded, failed or was lost. On by default for benches and for jobs "
                            "with --timeout over 10 minutes")
        p.add_argument("--no-notify", action="store_true", dest="no_notify",
                       help="do not notify, even for a bench or a long job")
        p.add_argument("--after", action="append", metavar="ID[,ID]",
                       help="start only after these jobs finish successfully; cancelled if one fails. "
                            "On GPU/bench jobs this requires --strict-after (prefer --after-any overnight)")
        p.add_argument("--after-any", action="append", dest="after_any", metavar="ID[,ID]",
                       help="start only after these jobs finish (whether done, failed, or cancelled); "
                            "expresses ordering without cascade cancellation")
        p.add_argument("--strict-after", action="store_true", dest="strict_after",
                       help="allow hard --after on a GPU/bench job (intentional success gate). "
                            "Overnight fleets should use --after-any instead")
        p.add_argument("--json", action="store_true", help="print the job record as JSON instead of its id")
        p.add_argument("--resumable", action="store_true",
                       help="if the job is lost to a daemon restart or host reset, requeue it at the front "
                            "(the job must checkpoint itself; read $DGXQ_ATTEMPT)")
        p.add_argument("--max-attempts", type=int, default=None, dest="max_attempts",
                       help="total attempts for a resumable job (default 3)")
        p.add_argument("--ollama-url", help="Ollama base URL on the Spark (default http://127.0.0.1:11434)")
        p.add_argument("--cwd", help="working directory on the Spark (default: current directory when local)")
        p.add_argument("-e", "--env", action="append", help="KEY=VALUE for the job, repeatable")
        p.add_argument("--shell", action="store_true", help="run the command through bash -lc")
        p.add_argument("--wait", action="store_true", help="stream logs and exit with the job's exit code")
        p.add_argument("--script", metavar="FILE",
                       help="upload this local file into the job's $DGXQ_STAGED_DIR (use {staged}/NAME in the command). "
                            "With no command, a .py runs with python3 and a .sh with bash. '-' reads stdin and needs a command")
        p.add_argument("--stage", action="append", metavar="LOCAL[:NAME]",
                       help="upload a local file into the job's staging directory as NAME (default: its basename); "
                            "repeatable, 16 MB in all by default")
        p.add_argument("--checkout-local", nargs="?", const=".", default=None, dest="checkout_local", metavar="DIR",
                       help="run on this machine's commit (default: the current repository): a git bundle of HEAD is "
                            "uploaded, and uncommitted changes as a patch. The job is checked out on the Spark")
        p.add_argument("--allow-dirty", action="store_true", dest="allow_dirty",
                       help="with --checkout-local: run even with uncommitted changes; a bench is then marked invalid")
        p.add_argument("--stack-env-file", metavar="PATH", dest="stack_env_file",
                       help="with --needs-stack: the env file docker compose reads (its variables, like a checkout's .env)")
        p.add_argument("--bench-fail-fast", action="store_true", dest="bench_fail_fast",
                       help="bench only: fail at once if the box is not quiet, instead of waiting for it")
        p.add_argument("--no-crash-loop-guard", action="store_true", dest="no_crash_loop_guard",
                       help="do not auto-fail the job if a container it starts enters a crash-restart loop")
        p.add_argument("--override-breaker", action="store_true", dest="override_breaker",
                       help="submit even if this label's circuit breaker tripped (same-family 3× or any-kind "
                            "4× in 2h) or another job with this label is already queued/running; "
                            "fix the root cause first when you can")
        p.add_argument("command", nargs=argparse.REMAINDER, help="-- command and arguments")
        return p

    add_submit("submit", "queue a job and print its id").set_defaults(func=cmd_submit)
    p = sub.add_parser("list", help="recent and current jobs, filterable")
    p.add_argument("--state", help="queued, running, done, failed, cancelled or lost")
    p.add_argument("--match", help="only jobs whose label, command, or project contains this text")
    p.add_argument("-n", "--limit", type=int, default=20)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_list)
    p = sub.add_parser("search", help="find jobs by label, command, or project text")
    p.add_argument("match", metavar="text")
    p.add_argument("-n", "--limit", type=int, default=20)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_list, state=None)
    p = sub.add_parser("artifacts", help="files a job left in $DGXQ_JOB_DIR (including captured container logs)")
    p.add_argument("id", type=int)
    p.add_argument("--cat", metavar="PATH", help="read and print one artifact file (e.g. containers/api.log)")
    p.add_argument("--out", metavar="FILE", help="with --cat: write the artifact to this local file")
    p.add_argument("--pull", metavar="LOCAL_DIR",
                   help="copy every artifact into LOCAL_DIR, binary-safe (xlsx, images, anything)")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_artifacts)
    p = sub.add_parser("containers", help="read-only: the Spark's containers, or one service's recent logs")
    p.add_argument("--project", metavar="NAME", help="only the containers of this compose project")
    p.add_argument("--logs", metavar="SERVICE", help="print this service's recent logs (needs --project)")
    p.add_argument("--tail", type=int, default=200, help="log lines per container (default 200, at most 2000)")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_containers)
    add_submit("run", "queue a job, stream its output, exit with its exit code").set_defaults(
        func=lambda a: cmd_submit(a, wait=True))

    p = sub.add_parser("wait", help="wait for one or more jobs and stream output")
    p.add_argument("id", nargs="+", type=int, help="job id(s) to wait for")
    p.add_argument("-q", "--quiet", action="store_true", help="do not stream output")
    p.add_argument("--slice", type=float, metavar="S", default=None,
                   help="wait at most S seconds, then exit 75 if the job is still running (poll again with the same "
                        "command). Keeps a single shell call short")
    p.set_defaults(func=cmd_wait)

    p = sub.add_parser("logs", help="print a job's output")
    p.add_argument("id", type=int)
    p.add_argument("-f", "--follow", action="store_true")
    p.add_argument("-n", "--tail", type=int, default=None, metavar="N",
                   help="show only the last N lines of output")
    p.set_defaults(func=cmd_logs)

    p = sub.add_parser("show", help="print a job record as JSON, including power metrics")
    p.add_argument("id", type=int)
    p.add_argument("--json", action="store_true", help="output JSON (default)")
    p.set_defaults(func=cmd_show)

    p = sub.add_parser("cancel", help="cancel queued or running job(s)")
    p.add_argument("id", nargs="*", type=int, help="job id(s) to cancel")
    p.add_argument("--mine", action="store_true", help="with --queued: cancel my queued jobs (filtered by owner and optional --actor)")
    p.add_argument("--all", action="store_true", help="admin only, with --queued: cancel matching queued jobs across all owners/actors")
    p.add_argument("--queued", action="store_true", help="with --mine or --all: cancel queued jobs (not running)")
    p.add_argument("--match", help="with --mine/--all --queued: only labels/commands containing this text")
    p.add_argument("--owner", help="with --mine --queued: override owner filter (default: user@host)")
    p.add_argument("--actor", help="caller tag recorded in cancel reason/audit (default: $DGXQ_ACTOR)")
    p.add_argument("--reason", help="why the job is being cancelled (recorded on the job and in audit/events)")
    p.add_argument("--force", action="store_true", help="cancel another owner's job or a running job under another --actor")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_cancel)

    p = sub.add_parser("forget", help="delete bulky job dirs/logs for finished jobs (keeps slim metrics by default)")
    p.add_argument("id", nargs="*", type=int, help="finished job id(s) to forget")
    p.add_argument("--mine", action="store_true",
                   help="forget my finished jobs (optionally filter with --older-than / --match)")
    p.add_argument("--older-than", type=parse_duration, dest="older_than", metavar="DURATION",
                   help="with --mine: only jobs that finished at least this long ago (e.g. 6h, 2d)")
    p.add_argument("--match", help="with --mine: only labels/commands containing this text")
    p.add_argument("--purge-row", action="store_true",
                   help="also delete the DB row (history gone); default keeps slim metrics for show/report")
    p.add_argument("--force", action="store_true",
                   help="forget even if a queued --after waiter still depends on this job; "
                        "with a pinned bench also requires --i-pulled")
    p.add_argument("--i-pulled", action="store_true", dest="i_pulled",
                   help="confirm artifacts were pulled before forgetting a pinned expensive/bench job")
    p.add_argument("--dry-run", action="store_true", help="list bytes that would be freed without deleting")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_forget)

    p = sub.add_parser("extend", help="ask for more time for a job that is queued or running (default: this job)")
    p.add_argument("id", nargs="?", type=int,
                   help="the job (default: the job this command runs inside, $DGXQ_JOB_ID)")
    how = p.add_mutually_exclusive_group()
    how.add_argument("--by", type=parse_duration, metavar="DURATION",
                     help="add this much to the job's time limit, e.g. 2h (a bare number is minutes)")
    how.add_argument("--to", type=parse_duration, metavar="DURATION",
                     help="set the job's total time limit, e.g. 10h. Safe to repeat; a running job's limit can only grow")
    p.add_argument("--max-wait", type=parse_duration, dest="max_wait", metavar="DURATION",
                   help="queued job: how long in total it may wait in the queue before it is cancelled")
    p.add_argument("--reason", help="why, recorded on the job and in the events log")
    p.add_argument("--force", action="store_true", help="admin only: go past the owner limits (DGXQ_MAX_TIMEOUT_S)")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_extend)

    p = sub.add_parser("priority", help="change the priority of a queued job (higher starts first)")
    p.add_argument("id", type=int)
    p.add_argument("value", nargs="?", type=int, help="the new priority")
    p.add_argument("--by", type=int, metavar="N", help="move it up (positive) or down (negative) from where it is")
    p.add_argument("--reason", help="why, recorded on the job and in the events log")
    p.add_argument("--force", action="store_true", help="admin only: go past DGXQ_MAX_PRIORITY")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_priority)

    p = sub.add_parser("status", help="show the running job, the queue, and recent jobs")
    p.add_argument("--json", action="store_true")
    p.add_argument("--brief", action="store_true",
                   help="one line; exit code is the free/busy code (see dgxq free)")
    p.add_argument("--all", action="store_true", help="one line per registered target (see dgxq targets)")
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("targets", help="the machines running a dgxq daemon: list, add, remove")
    p.add_argument("action", nargs="?", choices=("list", "add", "remove"), default="list")
    p.add_argument("name", nargs="?")
    p.add_argument("url", nargs="?")
    p.add_argument("--token-file", help="file holding this target's token (the token itself is never stored)")
    p.add_argument("--token-env", help="environment variable holding this target's token")
    p.add_argument("--note")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_targets)

    p = sub.add_parser("free", help="is the GPU free? exit 0 free, 20 busy, 21 foreign GPU use, 22 held, 23 unknown, 24 reserved")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_free)

    p = sub.add_parser("why-busy", help="who holds the GPU when a bench is refused: the process, its container, its directory")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_why_busy)

    p = sub.add_parser("watch", help="a live view of the box and the queue (Ctrl-C to stop)")
    p.add_argument("--interval", type=float, default=5.0, help="seconds between refreshes (default 5)")
    p.add_argument("--once", action="store_true", help="print one frame and exit (for a status bar or a script)")
    p.set_defaults(func=cmd_watch)

    p = sub.add_parser("login", help="keep this machine's queue token in the macOS Keychain instead of a file")
    p.add_argument("--stdin", action="store_true", help="read the token from standard input (for scripts)")
    p.add_argument("--status", action="store_true", help="say whether a Keychain token is stored; never print it")
    p.add_argument("--remove", action="store_true", help="remove the Keychain token")
    p.set_defaults(func=cmd_login)

    p = sub.add_parser("retry", help="resubmit an earlier job (clones flags + non-secret env; supports overrides)")
    p.add_argument("id", type=int, nargs="?", default=None, help="the job to repeat")
    p.add_argument("--mine", action="store_true", help="with --failed: retry my recent failed jobs (latest per label)")
    p.add_argument("--failed", action="store_true", help="with --mine: select failed jobs in the window")
    p.add_argument("--match", help="with --mine --failed: only labels/commands containing this text")
    p.add_argument("--since", type=parse_duration, default=None,
                   help="with --mine --failed: look back this far (default 12h)")
    p.add_argument("-e", "--env", action="append", default=[], metavar="KEY=VALUE",
                   help="add/override env vars (required for secret-named vars the original job had)")
    p.add_argument("--unset-env", action="append", default=[], dest="unset_env", metavar="NAME",
                   help="drop an inherited or secret environment variable from the retry")
    p.add_argument("-l", "--label", help="a new label (default: the same)")
    p.add_argument("--timeout", type=parse_duration, help="override wall-clock timeout")
    p.add_argument("--stall-timeout", type=parse_duration, help="override silence timeout")
    p.add_argument("--priority", type=int, help="override queue priority")
    p.add_argument("--after", type=int, action="append", default=[],
                   help="wait for these job id(s) to succeed before starting")
    p.add_argument("--after-any", type=int, action="append", default=[], dest="after_any",
                   help="wait for these job id(s) to finish (any outcome) before starting")
    p.add_argument("--needs-stack", help="override compose file path")
    p.add_argument("--stack-project", help="compose project name (with --needs-stack)")
    p.add_argument("--stack-wait", type=parse_duration, help="how long to wait for the stack to come up")
    p.add_argument("--stack-env-file", help="compose --env-file (with --needs-stack)")
    p.add_argument("--allow-noisy", action="store_true", default=None,
                   help="allow bench to run even if another process holds GPU memory")
    p.add_argument("--bench-wait", type=parse_duration, help="override --bench-wait duration")
    p.add_argument("--bench-cool-below", type=float, dest="bench_cool_below",
                   help="override pre-bench GPU cooldown threshold in C")
    p.add_argument("--bench-fail-fast", action="store_true", default=None,
                   help="abort bench early if contamination hits mid-run")
    p.add_argument("--no-crash-loop-guard", action="store_true", default=False,
                   help="disable the crash-loop guard on this retry")
    p.add_argument("--override-breaker", action="store_true", dest="override_breaker",
                   help="retry even if the label circuit breaker is tripped")
    p.add_argument("--no-check", action="store_true", help="skip preflight checks")
    p.add_argument("--dry-run", action="store_true", help="run preflight on the retry spec without queuing")
    p.add_argument("--json", action="store_true", help="print the new job record as JSON")
    p.add_argument("--wait", action="store_true", help="stream the new job and exit with its code")
    p.set_defaults(func=cmd_retry)

    p = sub.add_parser("wait-free", help="wait until the GPU is free (exit 0), or 124 after --timeout")
    p.add_argument("--timeout", type=float, default=3600.0, help="seconds (default 3600)")
    p.add_argument("--interval", type=float, default=10.0, help="seconds between checks (default 10)")
    p.add_argument("-q", "--quiet", action="store_true", help="print only 'free' at the end")
    p.set_defaults(func=cmd_wait_free)

    p = sub.add_parser("doctor", help="check the box: GPU, memory, Ollama residency, queue lanes, pins")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_doctor)

    p = sub.add_parser("disk", help="Spark disk usage for dgxq state dirs and largest finished job trees")
    p.add_argument("--host", action="store_true",
                   help="include host inventory (Ollama/HF/docker/watch paths and top $HOME dirs)")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_disk)

    p = sub.add_parser("reclaim", help="plan or apply host disk reclaim (safe Docker/cache, stage TTL, orphans)")
    p.add_argument("--dry-run", action="store_true", default=True,
                   help="show KEEP/DELETE plan without deleting (default)")
    p.add_argument("--apply", action="store_true",
                   help="execute the reclaim plan")
    p.add_argument("--yes", action="store_true",
                   help="required with --apply")
    p.add_argument("--no-orphans", action="store_true",
                   help="skip cold-model orphan sweep")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_reclaim)

    p = sub.add_parser("events", help="recent daemon events: unloads, alerts, adoption, retention")
    p.add_argument("--limit", type=int, default=30)
    p.add_argument("--all", action="store_true",
                   help="include routine job_finished and queue_empty events (hidden by default)")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_events)

    p = sub.add_parser("last", help="what happened to my last finished job: outcome, time, power, bench verdict")
    p.add_argument("-n", "--limit", type=int, default=1, help="how many recent jobs (default 1)")
    p.add_argument("--all", action="store_true", help="any owner, not only me")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_last)

    p = sub.add_parser("stage", help="inside a job: mark the start of a stage (load, decode ...) for the job report")
    p.add_argument("name")
    p.add_argument("--file", help="stage file (default: $DGXQ_STAGE_FILE, set for every job)")
    p.set_defaults(func=cmd_stage)

    p = sub.add_parser("report", help="a finished job as markdown: time, power, energy, stages, validity, cleanup")
    p.add_argument("id", type=int)
    p.add_argument("--json", action="store_true", help="the numbers only, as JSON")
    p.set_defaults(func=cmd_report)

    p = sub.add_parser("compare", help="two jobs side by side: time, power, energy, RAM and per-stage change")
    p.add_argument("a", type=int, metavar="A")
    p.add_argument("b", type=int, metavar="B")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_compare)

    p = sub.add_parser("history", help="every run of one label, with the latest against the median")
    p.add_argument("label")
    p.add_argument("-n", "--limit", type=int, default=10)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_history)

    p = sub.add_parser("digest", help="what happened while you were away: outcomes, failures, benches, alerts")
    p.add_argument("--since", default="12h",
                   help="window: 90m, 8h, 2d, or `last` for since you last ran this with --mark (default 12h)")
    p.add_argument("--mark", action="store_true", help="remember now, so `--since last` starts here next time")
    p.add_argument("--mine", action="store_true", help="only my jobs; alerts about the box are always shown")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_digest)

    p = sub.add_parser("models", help="installed and resident models, and every GPU process by runtime")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_models)

    p = sub.add_parser("fit", help="would this model fit in the memory free now? exit 0 yes, 1 no, 66 not installed")
    p.add_argument("model")
    p.add_argument("--extra-mb", type=float, default=0.0, help="room to add for context (KV cache)")
    p.add_argument("--url", help="one Ollama endpoint (default: the first that has the model)")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_fit)

    p = sub.add_parser("pull", help="download a model into Ollama as a queued no-GPU job, and follow it")
    p.add_argument("model")
    p.add_argument("--url", help="which Ollama endpoint (default: the first)")
    p.add_argument("--owner")
    p.add_argument("--keep", action="store_true",
                   help="retain the model after the pull (default: ephemeral — removed after unless pinned)")
    p.add_argument("--estimated-mb", type=float, default=None, dest="estimated_mb",
                   help="size hint for disk admission when the model is not yet listed")
    p.add_argument("--no-wait", action="store_true", help="queue it and print the job id")
    p.set_defaults(func=cmd_pull)

    p = sub.add_parser("usage", help="GPU-hours and energy by project, owner, label, kind or model")
    p.add_argument("--since", default="7d", help="window: 90m, 8h, 7d, 4w (default 7d)")
    p.add_argument("--by", default="project", choices=("project", "owner", "label", "kind", "model"))
    p.add_argument("--rate", type=float, help="price per kWh, to show a cost")
    p.add_argument("--json", action="store_true")
    p.add_argument("--csv", action="store_true")
    p.set_defaults(func=cmd_usage)

    p = sub.add_parser("progress", help="inside a job: report how far along it is (shown in status, drives the ETA)")
    p.add_argument("percent", nargs="?", type=float, help="0 to 100")
    p.add_argument("-m", "--message", help="what it is doing, up to 120 characters")
    p.add_argument("--done", type=float, help="items finished (with --total, gives the percent)")
    p.add_argument("--total", type=float)
    p.add_argument("--checkpoint", action="append", default=[], metavar="KEY=VALUE",
                   help="merge KEY=VALUE into $DGXQ_CHECKPOINT (checkpoint.json); durable across --resumable requeues")
    p.add_argument("--file", help=argparse.SUPPRESS)
    p.set_defaults(func=cmd_progress)

    p = sub.add_parser("reserve", help="book the GPU for a window: others' gpu and bench jobs wait, yours run")
    p.add_argument("--for", dest="duration", metavar="DURATION", help="how long: 90m, 2h, 1d")
    p.add_argument("--in", dest="start_in", metavar="DELAY", help="start later: 30m, 4h (default now)")
    p.add_argument("--reason", help="why, shown to everyone who asks for the box")
    p.add_argument("--owner", help="whose jobs may run in it (default you; only the admin can book for someone else)")
    p.add_argument("--actor", help="optional caller tag (default: $DGXQ_ACTOR) to scope the reservation to one agent/session")
    p.add_argument("--release", type=int, metavar="ID", help="end a reservation early")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_reserve)

    p = sub.add_parser("stacks", help="compose stacks: list, check, tear down, recreate, build, or unblock cascade")
    p.add_argument("action", nargs="?", choices=("list", "check", "down", "recreate", "build", "unblock"),
                   default="list",
                   help="list (default), check/down/recreate/build/unblock PROJECT")
    p.add_argument("project", nargs="?", help="compose project name for check/down/recreate/build/unblock")
    p.add_argument("--file", help="compose file on the Spark (required for check/recreate/build; optional for down)")
    p.add_argument("--env-file", dest="env_file", help="compose --env-file")
    p.add_argument("--wait", type=float, default=300.0, help="recreate: seconds to wait for healthy (default 300)")
    p.add_argument("--timeout", type=float, default=3600.0,
                   help="build: seconds allowed for compose build/pull (default 3600)")
    p.add_argument("--force", action="store_true", help="tear down even if a running job holds the stack")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_stacks)

    sp = sub.add_parser("session", help="queued multi-step workflow session (keeps stack/containers up between steps)")
    ssub = sp.add_subparsers(dest="session_cmd", required=True)

    p = ssub.add_parser("start", help="queue a session (brings up --needs-stack once, auto-closes on idle/TTL)")
    p.add_argument("-l", "--label", help="short name for the session")
    p.add_argument("--project", help="project name")
    p.add_argument("--owner", help="who owns the session (default: user@host)")
    p.add_argument("--priority", type=int, default=0, help="higher runs first (default 0)")
    p.add_argument("--cwd", help="working directory on the Spark")
    p.add_argument("-e", "--env", action="append", help="KEY=VALUE, repeatable")
    p.add_argument("--model", help="Ollama model the session needs")
    p.add_argument("--ollama-url", help="Ollama URL on the Spark")
    p.add_argument("--checkout", metavar="REPO@REF|REPO#PR", help="clean checkout for the session")
    p.add_argument("--requirements", metavar="FILE", help="requirements file inside --checkout")
    p.add_argument("--needs-stack", metavar="COMPOSE_FILE", help="compose file to bring up for the session")
    p.add_argument("--stack-project", metavar="NAME", help="compose project name for --needs-stack")
    p.add_argument("--stack-wait", type=float, default=300.0, metavar="S", help="seconds to wait for stack health")
    p.add_argument("--collect", action="append", metavar="CONTAINER:PATH",
                   help="copy this file out of a container before teardown; repeatable")
    p.add_argument("--idle", type=parse_duration, metavar="DURATION",
                   help="close automatically after this long without an exec (e.g. 3m, 180s; default 3m)")
    p.add_argument("--ttl", type=parse_duration, metavar="DURATION",
                   help="maximum lifetime of the session (e.g. 20m, 1h; default 20m, or 4h with --hold, at most 12h)")
    p.add_argument("--hold", action="store_true",
                   help="keep the session until you release it with `session end`, in the no-GPU lane so the queue "
                        "keeps moving. It has no idle close, only --ttl. Needs --reason")
    p.add_argument("--reason", metavar="TEXT", help="why the session is held (shown in `dgxq status`); needs --hold")
    p.add_argument("--timed", action="store_true",
                   help="sample power so `dgxq report` shows the energy and the power of every step")
    p.add_argument("--check", action="store_true", help="preflight before queueing")
    p.add_argument("--dry-run", action="store_true", help="run preflight and exit without queueing")
    p.add_argument("--wait", action="store_true", help="wait until the session is open and stack is ready")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_session_start)

    p = ssub.add_parser("exec", help="run one command inside an open session and stream its output")
    p.add_argument("id", type=int, help="session id")
    p.add_argument("--cwd", help="override working directory for this step")
    p.add_argument("-e", "--env", action="append", help="KEY=VALUE, repeatable")
    p.add_argument("--timeout", type=float, help="timeout for this step in seconds (default 600)")
    p.add_argument("--shell", action="store_true", help="run through bash -lc")
    p.add_argument("--no-wait", action="store_true", help="queue the step and print its step id")
    p.add_argument("--json", action="store_true")
    p.add_argument("command", nargs="*")
    p.set_defaults(func=cmd_session_exec)

    p = ssub.add_parser("end", help="close an open session and tear down its stack/containers (saving logs)")
    p.add_argument("id", type=int, help="session id")
    p.add_argument("--no-wait", action="store_true", help="return immediately without waiting for teardown")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_session_end)

    p = ssub.add_parser("list", help="list recent and open sessions")
    p.add_argument("-n", "--limit", type=int, default=20)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_session_list)

    p = ssub.add_parser("show", help="show one session and its steps")
    p.add_argument("id", type=int, help="session id")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_session_show)

    p = sub.add_parser("pin", help="keep a model resident: the janitor will not unload it")
    p.add_argument("model")
    p.add_argument("--url", help="Ollama URL (default: the first configured endpoint)")
    p.set_defaults(func=cmd_pin, unpin=False)

    p = sub.add_parser("unpin", help="let the janitor unload a model again")
    p.add_argument("model")
    p.add_argument("--url")
    p.set_defaults(func=cmd_pin, unpin=True)

    p = sub.add_parser("pins", help="list pinned models")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_pins)

    for action, text in (("pause", "stop starting new jobs; running jobs continue"),
                         ("drain", "stop starting new jobs, finish what runs (use --wait before a deploy)"),
                         ("resume", "start new jobs again")):
        p = sub.add_parser(action, help=text)
        p.add_argument("--reason", help="why (recorded on the control event for agents/operators)")
        p.set_defaults(func=cmd_control, action=action)
        if action == "drain":
            p.add_argument("--wait", action="store_true", help="block until nothing is running")
            p.add_argument("--timeout", type=float, default=3600.0, help="seconds to wait with --wait (default 3600)")

    p = sub.add_parser("heartbeat", help="renew a job's client lease (submit --lease)")
    p.add_argument("id", type=int)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_heartbeat)

    p = sub.add_parser("owner", help="per-owner tokens (admin only): add, list, revoke")
    p.add_argument("action", choices=("add", "list", "revoke"))
    p.add_argument("name", nargs="?")
    p.set_defaults(func=cmd_owner)

    bp = sub.add_parser("block", help="daemon-side submit denylist (admin only for add/rm): add, list, rm")
    bsub = bp.add_subparsers(dest="block_cmd", required=True)
    p = bsub.add_parser("add", help="refuse new matching submits with HTTP 403 (optionally cancel active matches)")
    p.add_argument("pattern", help="case-insensitive substring or glob (*, ?, [])")
    p.add_argument("--field", choices=("label", "project", "argv", "any"), default="any",
                   help="which job field to match (default: any)")
    p.add_argument("--reason", required=True, help="shown to rejected submitters")
    p.add_argument("--ttl", type=parse_duration, metavar="DURATION", help="auto-expire after e.g. 2h, 1d")
    p.add_argument("--cancel", action="store_true", help="also cancel currently queued and running matching jobs")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_block)
    p = bsub.add_parser("list", help="list active submit blocks")
    p.add_argument("--all", action="store_true", help="include expired blocks")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_block)
    p = bsub.add_parser("rm", help="remove a submit block by id or exact pattern")
    p.add_argument("ref", help="block id or pattern")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_block)

    p = sub.add_parser("hold", help="a person has the box: agent starts wait, queued jobs are kept")
    p.add_argument("--for", dest="duration", type=parse_duration, metavar="DURATION",
                   help="how long, e.g. 45m, 3h, 2d (a bare number is minutes)")
    p.add_argument("--reason", help="shown in status to anyone who asks for the box")
    p.add_argument("--release", action="store_true", help="end the hold now")
    p.set_defaults(func=cmd_hold)

    p = sub.add_parser("stop-all", help="cancel every queued and running job")
    p.add_argument("--cleanup", action="store_true",
                   help="wait for running jobs to stop, then unload models and stop stray containers")
    p.add_argument("--timeout", type=float, default=45.0, help="seconds to wait for running jobs (default 45)")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_stop_all)

    p = sub.add_parser("ack-boot", help="clear a crash-loop quarantine after checking the host by hand")
    p.set_defaults(func=cmd_ack_boot)

    p = sub.add_parser("serve", help="run the daemon (used by systemd)")
    p.add_argument("--bind", help="comma separated addresses (default 127.0.0.1)")
    p.add_argument("--port", help="port (default 7878)")
    p.set_defaults(func=cmd_serve)

    # Client-side optional power plug + recovery watchdog (works without a plug for monitor-only).
    pp = sub.add_parser("power", help="control the optional Tapo/Kasa smart plug for the DGX (needs dgxq[watchdog])")
    psub = pp.add_subparsers(dest="power_cmd", required=True)
    for name, help_text in (
        ("status", "show plug on/off, watts, voltage, RSSI"),
        ("on", "turn the plug on"),
        ("off", "turn the plug off"),
        ("cycle", "OFF, wait, ON (requires --yes)"),
    ):
        p = psub.add_parser(name, help=help_text)
        p.add_argument("--json", action="store_true")
        if name == "cycle":
            p.add_argument("--yes", action="store_true", help="confirm hard power cycle")
        p.set_defaults(func=cmd_power)

    wp = sub.add_parser("watchdog", help="DGX recovery monitor (optional plug power-cycle; LaunchAgent on macOS, systemd --user on Linux)")
    wsub = wp.add_subparsers(dest="watchdog_cmd", required=True)

    p = wsub.add_parser("health", help="one-shot ping / dgxq / SSH / plug snapshot")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_watchdog)

    p = wsub.add_parser("status", help="read ~/.config/dgxq/watchdog_status.json")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_watchdog)

    p = wsub.add_parser("run", help="run the monitor loop (foreground)")
    p.add_argument("--once", action="store_true", help="one tick then exit")
    p.set_defaults(func=cmd_watchdog)

    p = wsub.add_parser("chart", help="render watt/thermal SVG or HTML from metrics JSONL")
    p.add_argument("--since", default="6h", help="window such as 6h, 30m, 3600s (default 6h)")
    p.add_argument("--out", help="output path (default under watchdog logs dir)")
    p.add_argument("--format", choices=("html", "svg"), default="html")
    p.set_defaults(func=cmd_watchdog)

    p = wsub.add_parser("install", help="install background watchdog service (LaunchAgent on macOS, systemd --user on Linux)")
    p.set_defaults(func=cmd_watchdog)
    p = wsub.add_parser("uninstall", help="remove background watchdog service")
    p.set_defaults(func=cmd_watchdog)
    p = wsub.add_parser("enable-cycles", help="allow hard power cycles after UEFI Auto Boot is confirmed")
    p.set_defaults(func=cmd_watchdog)
    p = wsub.add_parser("disable-cycles", help="monitor-only (default)")
    p.set_defaults(func=cmd_watchdog)

    p = wsub.add_parser("maintenance", help="enable or clear the maintenance kill-switch")
    msub = p.add_subparsers(dest="maintenance_cmd", required=True)
    msub.add_parser("on", help="create WATCHDOG_MAINTENANCE").set_defaults(func=cmd_watchdog)
    msub.add_parser("off", help="remove WATCHDOG_MAINTENANCE").set_defaults(func=cmd_watchdog)

    p = wsub.add_parser("reload", help="reinstall wheel into service venv and cleanly restart watchdog")
    p.add_argument("--no-reinstall", action="store_true", help="skip pip --force-reinstall before restarting")
    p.add_argument("--repo", help="path to dgxq checkout to install from (auto-detected by default)")
    p.set_defaults(func=cmd_watchdog)

    p = wsub.add_parser("unblock-label", help="clear a crash-suspect retry block for one label")
    p.add_argument("label")
    p.set_defaults(func=cmd_watchdog)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    global ACTIVE_TARGET
    ACTIVE_TARGET = args.target or None
    try:
        return args.func(args) or 0
    except KeyboardInterrupt:
        return 130
