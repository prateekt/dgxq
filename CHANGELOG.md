# Changelog

## Unreleased

Added

- **More time for a job that is queued or running: `dgxq extend [ID] --by 2h | --to 10h [--max-wait D] [--reason T]`.** A limit that was wrong at submit time used to be final: a long ingest was on course to be killed at its 7 h limit with its work lost, and the only fix was to cancel it and start again. The worker now re-reads a running job's limit every second (thermal pauses still do not count), so an extension takes effect at once. A running job's limit can only grow. Inside a job, `dgxq extend --by 1h` uses `$DGXQ_JOB_ID`.
- **`dgxq priority ID N | --by N [--reason T]`** re-ranks a queued job at any time and prints its new queue position. `dgxq status` shows `(effective N)` for a job whose waiting (aging) has raised it above its priority, and the queue API gives `effective_priority`.
- **The queue warns before it kills.** A `timeout_expiring` event (`warn`) is raised once per limit when a running job is within `max(DGXQ_TIMEOUT_WARN_S, a tenth of its limit)` of it (default 15 min, at most half the limit), naming the job, the time left, its progress and the command to extend it. `dgxq status` shows `limit 7h00m, 4h46m left` on a running job and flags one whose progress says it will overrun; the job record gains `timeout_s`, `timeout_remaining_s` and `timeout_at_risk`.
- **Guard rails and a trail.** Only the owner or the admin may change a job; an owner is capped at `DGXQ_MAX_TIMEOUT_S` (default 48 h), `DGXQ_MAX_PRIORITY` (default 10) and `DGXQ_MAX_AMENDMENTS` (default 20) per job, and the admin passes `--force` to go past the first two. Every change is kept on the job (`metrics.amendments`) and logged as a `job_amended` event with who and why. `POST /v1/jobs/ID/amend` is the API; the daemon advertises the `amend` capability, so an older daemon is refused with exit 78.
- **Preflight on by default.** `dgxq submit` and `run` check the job before it queues: the program exists (including the commands inside a shell string, with builtins, keywords, functions and heredocs ignored), a shell script parses (`bash -n`), a Python script parses and its top-level imports can be found (imports inside `try` are skipped), the `--cwd` exists on the Spark, and laptop-only paths such as `/Users/...` are refused. A failed check exits 2 (422 from the daemon) with the problems. Use `--no-check` to skip it. `--check` still works.
- **Benches must name their code.** A `--bench` without `--checkout` needs a git checkout at `--cwd` with no changes and no untracked files. The daemon refuses anything else with 422 `bench refused` before it queues.
- **`dgxq why-busy [--json]`** names the process holding the GPU: its command, the container (and compose project) or directory it runs in, its parent, and its age. It never signals a process. `bench` refusals for a busy box now point at it.
- **`dgxq retry <id>`** resubmits an earlier job with the same command, directory, checkout, stack and limits, and links it through `retry_of` (schema v11). Variables the client forwards from the shell are re-read; any other variable must be passed again with `-e`, because the queue never stores values.
- **`dgxq watch [--interval S] [--once]`** is a live status view for a terminal. The SwiftBar/xbar plugin `agent/swiftbar/dgxq.5s.sh` shows the same state in the macOS menu bar.
- **`dgxq login [--status] [--stdin] [--remove]`** stores the owner token in the macOS Keychain through `/usr/bin/security`, which reads it on stdin so it never appears on a command line. The client reads it before `~/.config/dgxq/token`. The token is never printed.
- **`--preset privacy`** fills the privacy compose file, project and a 900 s stack wait. Flags you pass yourself win.
- **Notify by default** for every bench and for any job with a timeout over 10 minutes. `--no-notify` turns it off.
- **`deploy/push.sh --activate --when-idle`** waits until the queue has no running job (`DGXQ_WHEN_IDLE_TIMEOUT_S`, default 6 h; poll `DGXQ_WHEN_IDLE_POLL_S`, default 30 s) and then deploys. Without `--when-idle` a busy queue still refuses to activate.

- **Held sessions** (`dgxq session start --hold --reason TEXT [--ttl 4h] [--timed]`): non-GPU sessions with no idle close that stay until released, up to 12 h (`DGXQ_SESSION_HOLD_MAX_S`) and two per owner (`DGXQ_SESSION_HOLD_MAX_ACTIVE`). They run in their own scheduler class (`DGXQ_HOLD_CONCURRENCY`, default 3), so the GPU and the light lane stay free and a queued bench is not blocked; no step starts while a bench runs, and a bench refusal names the hold. Every step is a stage, so `dgxq report` shows per-step time and power and a Steps table. `dgxq status` shows `HELD until released (reason, time left)`; a `hold_expiring` event and a note after `session exec` warn before it ends.
- **Teardown awareness.** A submit that starts containers without `--needs-stack`, `--collect` or a session, or a job that is only a long `sleep`, gets a non-blocking `notes` list (printed as `dgxq: note: ...`). A job that had containers removed lists them and points to `dgxq artifacts`. The skill and rule now tell agents to extract results before the containers are dropped.

Changed

- Schema v11: `jobs.retry_of` (migrated automatically).
- Daemon capabilities add `retry`, `why-busy`, `bench-clean`, `held-session` and `notes`. Older daemons are refused with exit 78 by commands that need them.
## 0.5.0

Production hardening release across correctness, security, performance, maintainability, and deployment safety.

Added

- **Queued workflow sessions** (`dgxq session start`, `exec`, `end`, `list`, `show`): multi-step agent workflows can now queue in the GPU lane, bring up `--needs-stack` once, run interactive commands across turns without losing container/DB state, and tear down cleanly via `session end` or automatically on `--idle` (default 3m, capped at 15m) or `--ttl` (default 20m, capped at 60m). Replaces detached `sleep` keep-alive jobs.
- **Automatic container log & artifact capture before teardown** (`dgxq/capture.py`, `--collect CONTAINER:PATH`, `dgxq artifacts <id> --cat PATH [--out FILE]`): before tearing down a stack or removing job-created containers, `dgxq` saves `containers/ps.json`, tail-capped `containers/<service>.log`, and any `--collect` files into `$DGXQ_JOB_DIR` so results and failure logs stay readable after teardown.
- **Packaging & CLI ergonomics**: added stdlib-only `pyproject.toml`, `dgxq --version`, `dgxq show --json`, proper CSV quoting in `dgxq usage --csv`, `dgxq doctor` recommendation rendering, HTTP/1.1 keep-alive connection pooling, and split `dgxq/cli.py` into the `dgxq/cli/` package.

Security

- Enforced admin token on `POST /v1/control`, `POST /v1/boot/ack`, and `POST /v1/pins`; validated `ollama_url` / pin `url` against configured Ollama endpoints; rejected empty admin tokens and tightened token file permissions to `0600`.
- Redacted job and session-step `env` values on all HTTP read endpoints (`env_names` preserved; raw values kept internal to the worker).
- Hardened `read_json()` (reject chunked encoding, negative/invalid `Content-Length`, `NaN`/`Infinity`), clamped list/event query `limit`, bounded HTTP thread pool + socket timeout, added security headers and `Host` validation on `/dashboard`, switched dashboard token storage to `sessionStorage`, and enforced `UMask=0077` in `deploy/dgxq.service`.
- Fixed boundary-aware `DGXQ_CHECKOUT_ALLOW` matching, `ssh://user@host/repo` parsing, symlink escape checks on `--cwd`/`--requirements`/`--needs-stack`/artifacts, webhook URL scheme + no-redirect + bounded queue, and child stripping of `DGXQ_WEBHOOK_URL`/`DGXQ_TOKEN*`.

Performance & Operations

- SQLite schema v10 indexes (`jobs_started`, `jobs_ended`, `jobs_queued`, `jobs_owner_idem`, `events_ts`, `session_steps_job_state`), chunked non-blocking backups, `PRAGMA busy_timeout=5000`, `wal_checkpoint(TRUNCATE)` + `optimize`, atomic `BEGIN IMMEDIATE` quota/rate/idempotency checks, and short-TTL probe cache for `/v1/free`, `/v1/doctor`, `/v1/models`.
- Consolidated `nvidia-smi` telemetry and `/proc/meminfo` reads, streaming rolling-tail caps on `docker logs` and `worker.tail()`, and housekeeping rotation/pruning for `audit.jsonl`, `telemetry/thermal.jsonl`, `pre-deploy-*.db`, and `queue.db.corrupt-*`.
- Hardened `deploy/install.sh` (preserves operator env vars in `~/.config/dgxq/env` while managing `env.managed`), `deploy/activate.sh` (lock, manifest check, queue drain/resume, accepts `dgxq free` exit `24`), and `server.py` (`READY=1` after bind, janitor supervision, graceful HTTP shutdown).

Fixed

- Fixed Linux `boot_id` path (`/proc/sys/kernel/random/boot_id`), `gpu_throttled()` false positives on `GpuIdle`, per-GPU `[N/A]` temperature lines, `runner.py` resetting child `oom_score_adj` to `0`, and `recovery.py` distinguishing transient `OperationalError` from genuine DB corruption.
- Unified GPU process ownership (`runtimes.classify_gpu_users`), synchronized `Worker`/`Janitor` via shared `coord_lock`, fixed `sessions.py` zombie reaping/thermal/log-cap/memory-floor enforcement, and fixed HTTP/1.1 keep-alive body draining and CLI `404` session exit codes (`66` instead of `78`).
- A job's containers were stopped but left behind (for example a vision run's `docker compose stop` left 15 stopped containers and a network). The reaper now removes the containers a job created (`docker rm`, never with volumes), including ones left exited. A container that the job only restarted is still stopped and kept. Containers a concurrent job may own are deferred, recorded in the job's metrics, and removed by the janitor once nothing is running.

- An Ollama runner left holding GPU memory with no model loaded was treated as Ollama's own, so `dgxq free` said the box was free while about 77 GB was held. It is now reported as an orphan: foreign GPU use in `free`, `doctor` and `models`, an `orphan_runner` alert, and a bench refuses to start beside it. It is never killed by dgxq. A runner inside a container is never judged by the host's Ollama, so the privacy stack's Ollama is not reported as an orphan.

- GPU processes in a compose stack that a running gpu or bench job holds were counted as foreign, so `dgxq free` reported `FOREIGN` and a bench refused to start beside its own stack's embed or rerank containers. They are now the queue's own. A stack held only by a light job, or by nobody, is still foreign, and a bench still refuses another project's containers. The stack under test is not a contamination offender in a bench's sample.

## 0.4.0

New in this release. Every feature that the daemon must honor has a capability, so a newer client refuses (exit 78)
rather than queue a job an older daemon would run without it.

- Managed workspaces: `--checkout REPO@REF|REPO#PR`, `--requirements`, per-job git worktrees, cached virtualenvs.
- Stack leases: `--needs-stack FILE`, `--stack-project`, refcounted, torn down only by the daemon that started them.
- Several machines: `~/.config/dgxq/targets.json`, `--target`, `status --all`.
- Models and runtimes: `dgxq models`, `dgxq fit`, `dgxq pull`, holders found for Ollama, vLLM, llama.cpp, LM Studio.
- Usage and energy ledger: `dgxq usage` (GPU-hours, measured energy, net energy above idle).
- Progress and reservations: `dgxq progress`, ETA from reported progress, `dgxq reserve`.
- Preflight and triage: `--check`, `--dry-run`, and `why:` / `try:` lines on a failed job.
- Earlier in the 0.3 line and now deployed together: hold, free/busy, notifications and digest, stage timers and
  reports, provenance.

Fixed

- The stall watchdog measured log idle time against the wall clock. A forward clock step made a busy job look
  stalled and killed it, and a backward step stopped a real stall from being caught. It now uses the monotonic clock.
- A job's run time and queue wait could be negative after a backward clock step. They are clamped at zero.

Tests

- About 660 tests in about 35 seconds. Phases, a flaky-test policy, coverage (90% on every core module) and a
  markdown report are in `tests/run_all.py`; see the README.
