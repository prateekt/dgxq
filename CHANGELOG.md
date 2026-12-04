# Changelog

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
