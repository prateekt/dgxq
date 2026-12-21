# Changelog

## 0.24.0

72-hour production reliability hardening and Linux systemd watchdog service support.

Added

- **Linux `systemd --user` watchdog service** (`dgxq/watchdog/systemd_svc.py`, `dgxq watchdog install|uninstall|reload`, `dgxq[watchdog]` extra): supports running the power watchdog as a Linux user service in addition to macOS LaunchAgent.
- **Idle thermal sensor refresh** (`ThermalGuard.refresh_if_stale`): periodically refreshes GPU and ACPI temperatures while the queue is idle so `/v1/status` and watchdog telemetry do not report null temperatures after restarts or between jobs.

Fixed

- **Bench HW thermal single-sample aborts** (`dgxq/bench.py`): split `HW_THROTTLE_MASK` into immediate `HW_POWER_BRAKE_MASK` (`0x80`) and gated `HW_THERMAL_MASK` (`0x08 | 0x40`). Transient GB10 `0x48`/`0x68` pulses no longer kill multi-hour benches on sample #1; mid-run abort and finish-time invalidation require sustained streaks (`DGXQ_BENCH_HW_THERMAL_SUSTAIN_SAMPLES`, default `5`) or `>= 1.0%` (`DGXQ_BENCH_HW_THERMAL_MAX_PCT`, after `60` samples). Excluded `postflight` cooldown samples from `gpu_throttled` contamination.
- **Bench `unreadable_gpu_apps` tolerance** (`dgxq/bench.py`): tolerate isolated transient `nvidia-smi compute-apps` blips within `DGXQ_BENCH_UNREADABLE_MAX_STREAK=3`, `DGXQ_BENCH_UNREADABLE_MAX_COUNT=5`, and `DGXQ_BENCH_UNREADABLE_MAX_PCT=1.0%` while still reporting `unreadable_samples`.
- **`[No data]` GPU PID attribution** (`dgxq/runtimes.py`, `dgxq/bench.py`): fall back to `/proc/<pid>/comm` (`ollama`, `llama-server`) and the `ollama` UID when `/proc/<pid>/cmdline` is unreadable; ignore vanished `/proc/<pid>` entries cached transiently by NVML on Linux; raise `NODATA_FOREIGN_SAMPLES` default to `5` (`DGXQ_NODATA_FOREIGN_SAMPLES`).
- **Scoped `fingerprint_streak` label breaker** (`dgxq/breaker.py`): ignore `lost` (host reset) jobs, reset streaks after matching `done` jobs, and scope compose-project matches to stack/environment failure families unless `argv` matches so unrelated commands on the same project are not cross-blocked.
- **Expanded failure triage** (`dgxq/triage.py`): add `bench_throttled`, `bench_contamination`, `model_warm_failed`, `box_not_quiet`, and `worktree_pruned` rules so `dgxq digest` surfaces primary bench/worktree causes instead of falling through to `cleanup_residue`.
- **Daemon noise & socket hygiene**: suppress `progress_plateau` once progress reaches 100% (`dgxq/worker.py`); log `expensive_job_forgotten` as `info` when `pulled_at` is set and `warn` only on unpulled forced forgets (`dgxq/disk.py`); handle `(BrokenPipeError, ConnectionResetError)` cleanly in `Handler.route` without attempting `send_json(500, ...)` (`dgxq/server.py`).
- **Watchdog `aiohttp` session cleanup & temp parsing** (`dgxq/watchdog/plug.py`, `dgxq/watchdog/health.py`): disconnect `python-kasa` device objects on failed `update()` / fallback retries to prevent `Unclosed client session` leaks, and preserve `0.0` readings in `_temps_from_status`.

## 0.23.1

Log-driven fixes from post-0.23.0 Spark runs.

Fixed

- **Watchdog stale `retry_blocked` / `last_seen_running`**: track `daemon.started_at` in `HealthSnapshot` / `WatchState` so a transient probe blip (no daemon restart) clears `died_while_running` on recovery instead of permanently blocking a healthy job's label. Clear `last_seen_running` when the box goes idle (`dgxq_ok` and no GPU/bench running), prune suspects whose ID is still running, expire `died_while_running` after `suspect_ttl_s`, clear matching suspects in `unblock_label`, and omit crash-recovery `hints` when no suspects/blocks/unclean state remain.
- **`disk.forget_hint` active-job leak**: filter `mine_hint` to finished jobs (`ended_at is not None` and terminal state) so `dgxq doctor` / `dgxq disk` never suggest forgetting a currently running job.
- **Fast-failed bench auto-pin noise**: skip auto-pinning failed/cancelled `bench` jobs with no observed count and `run_s < DGXQ_BENCH_PIN_MIN_RUN_S` (default `300s`), eliminating false `expensive_job_forgotten` warnings on 3-second crashes.
- **`progress_plateau` formatting & busy-GPU noise**: format `done`/`mvp`/`pct` cleanly (`done=0/1`, `pct=50%`) instead of raw Python tuples (`done=(0.0, 1.0)`), and suppress the plateau warning while logs are advancing and the GPU is actively busy (`util >= 5` and `power_w >= 40`).

## 0.23.0

Mac-side optional power watchdog: monitor the Spark, classify freeze vs off via Tapo watts, hard power-cycle when enabled, crash-suspect retry handoff, and watt/thermal charts. Core queue stays usable with no plug.

Added

- **`dgxq power status|on|off|cycle`**: optional Tapo/Kasa plug control (`pip install 'dgxq[mac]'`). The `[mac]` extra pins a TPAP-capable python-kasa build (needed for Tapo P115). Lazy-import; missing plug or extra does not break the queue client.
- **`dgxq watchdog`**: health, run, chart, install/uninstall LaunchAgent (caffeinate), enable/disable-cycles, maintenance, unblock-label. Default `power_cycle_enabled=false` until UEFI Auto Boot is confirmed.
- **Crash-suspect handoff**: snapshots last GPU/bench job before host_down; writes `retry_blocked` / `retry_safe` / hints to `~/.config/dgxq/watchdog_status.json`. No automatic `retry --mine --failed` or `ack-boot`.
- **Metrics + charts**: JSONL watts/thermals under `~/Library/Logs/dgxq/`; `dgxq watchdog chart` emits stdlib HTML/SVG.
- **Daemon-side submit blocklist** (`dgxq block add|list|rm`, `GET/POST/DELETE /v1/blocks`): admin-managed denylist matching `label`, `project`, `argv`, or `any` (substring or glob, optional `--ttl` and `--cancel`). Rejects matching submits with HTTP 403 and operator reason (`operator_cancelled=1` on cancelled jobs). Capability: `blocks`.
- **Per-caller actor attribution & optional actor-scoped reservations** (`--actor` / `DGXQ_ACTOR`, `X-DGXQ-Actor`): recorded on jobs, cancels (`cancelled_by`, `cancel --reason`), and `audit.jsonl`. `dgxq reserve --actor` isolates a reservation to `(owner, actor)`. Cancelling a running job owned by a different non-empty actor requires `--force` (audited as `cancel_override`). Capability: `actor`.
- **Per-job memory overrides & `light` admission floor**: `DGXQ_LIGHT_MEM_FLOOR_MB` (default `512` when `DGXQ_MEM_FLOOR_MB > 0`) stops `light` helpers from being blocked by the 8 GB admission floor. Adds `--mem-floor-mb`, `--run-mem-floor-mb` (rejected below `DGXQ_RUN_MEM_FLOOR_MIN_MB`, default `1024`, unless admin `--force`), `--stack-mem-floor-mb`, and `--max-mem-mb` (systemd scope `MemoryMax`, rejected above `DGXQ_HARD_JOB_MEMORY_MAX_MB` unless admin `--force`). Capability: `mem-flags`.
- **Resilient `--when-idle` deploys**: `deploy/push.sh` tracks wall-clock elapsed time, retries transient SSH/status errors with capped exponential backoff, stages upfront, drains new starts while waiting by default (`--drain-when-idle` / `--no-drain-when-idle`), and supports `--detach-remote` (running `deploy/activate.sh --when-idle` on the Spark).
- Docs: [docs/mac-watchdog.md](docs/mac-watchdog.md).

Fixed

- **Mac watchdog safety**: require consecutive failure hysteresis (`soft_failure_min_ticks` + `soft_failure_threshold_s`) before soft recovery; try `systemctl --user restart dgxq` once (with grace) before escalating to `sudo -n reboot`; log clearly and stay `degraded` when `sudo -n` lacks permission; fix `can_hard_cycle` pruning cycles to 1h before checking `storm_window_s`; parse `running_all` in `_parse_running`; warn when a reachable ON plug reads `0.0 W` under thermal load.
- **`dgxq cancel --mine --queued` on admin token**: CLI now sends `--owner` (default `user@host`) and optional `--actor` so admin-token cancels do not wipe other owners'/actors' queued backlog unless `--all --queued` is passed.
- **`nvidia-smi` D-state storm guard**: `sysinfo._smi` adds a per-executable single-flight lock and timeout backoff (`DGXQ_SMI_BACKOFF_BASE_S` / `MAX_S`); `gpu_telemetry` no longer fans out 3–4 extra `nvidia-smi` calls when `rc is None`. `doctor` / `guardrails` advise when `earlyoom` omits `llama-server` or `EngineCore`.
- **Duplicate concurrent `light` jobs**: `breaker.check_inflight` rejects concurrent `light` submits with the same `(owner, label)` when normalized `argv` matches or `timeout >= 600s` (prevents duplicate downloads corrupting the same file).
- **Transient foreign-GPU race aborts**: `bench.Recorder` requires `FOREIGN_GPU_CONSECUTIVE_SAMPLES` (default `2`) for unexpected named GPU PIDs and bypasses negative container-project cache entries on re-check.
- **Preflight, stack mismatch, reasons, observability**: validate `{staged}/<name>` against staged files at submit time; add `grep -rn` hint when `rg` is missing; ignore untracked `__pycache__`/`*.pyc` in `bench_gate` (and hint untracking dirty tracked `.pyc`); warn on trailing `--json` after `--`; classify `different --stack-env-file` / `different compose file` as `StackMismatchError` (showing active vs requested paths) without marking the stack broken or cascading; pass `--quiet` to `systemd-run`; filter systemd scope banner and `fitz` deprecation from `_reason_from_tail`; add Ollama HTTP `412` triage rule; demote `processes_stopped` to `info` for cancelled jobs; pass caller `owner` on `/v1/doctor` and `/v1/disk` so `largest_jobs[*].mine` is accurate with the admin token.

## 0.22.0

Lessons from post-0.21 Spark runs: stop aborting owned VLLM kids mid-load, prefer real exceptions in failure reasons, soften GB10 swap-during-load, and surface progress/boot hygiene

Fixed

- **VLLM / EngineCore ownership**: do not permanently cache a miss for container `DGXQ_RUN_ID`; refresh job-owned container ids; treat `VLLM::EngineCore` / `EngineCore` as owned when this job has a live container carrying the matching run id (cgroup miss during load). Mid-run contamination abort no longer kills H2H benches that started their own vLLM.
- **Failure `reason` from log tail**: prefer `KeyboardInterrupt` / `Error` / `Traceback` / `FileNotFoundError` over `resource_tracker` / `UserWarning` noise. `show` surfaces triage when reason is weak.
- **Swap during 122B load**: `swap_growth` still invalidates at finish but is no longer a mid-run abort kind; load-window grace (`DGXQ_BENCH_SWAP_LOAD_GRACE_S`, default 600s) skips swap flags early in `run`.

Added

- **Progress advise**: benches with `--expect-count` but no `$DGXQ_PROGRESS` / `dgxq progress` writer get a submit note. Best-effort scrape of `result.json` / arm dirs into progress when the file is unused.
- **Unclean-boot summary**: reconcile emits `unclean_boot_summary` (recovered / adopted / requeued / lost); digest/doctor hint to pull if pinned.
- **Stage/tar preflight**: refuse empty or corrupt staged tar payloads; shell `tar -xf` checks empty/corrupt archives before GPU claim. Stronger package-local dotted import resolve under job cwd.

## 0.21.0

Stop endemic queue burns: hair-trigger bench INVALID after multi-hour runs, lost artifacts after forget, mmproj crash-loops after long waits, rename-dodged label thrash, setup/cwd deaths

Added

- **SW thermal validity**: default `DGXQ_BENCH_SW_THERMAL_MAX_PCT=5.0`; SW `0x20` no longer hard-flags on a 3-sample streak alone (HW bits still immediate). Mid-run **contamination abort** stops doomed benches.
- **Count-match validity**: when `observed_count == expect_count` and the only issue is a non-zero exit (e.g. late score), the bench stays `valid: true` with `job_exit` recorded.
- **Artifact pin**: auto-pin benches / long runs / count-matched jobs (`DGXQ_BENCH_ARTIFACT_PIN_H` default 7d). `forget` refuses pinned jobs unless `--force --i-pulled`; age/cap eviction skips pins; promote `result.json` into `$DGXQ_JOB_DIR`.
- **`dgxq stacks check`**: host-contract preflight (bind mounts, `*_MMPROJ`/`*_BLOB`/`*_PATH` env, images, cold-start RAM).
- **Stack cold-start mem gate**: `DGXQ_STACK_COLD_START_FLOOR_MB` default 12288 before cold `up` / recreate / post-up.
- **Label fingerprint + normalize**: `-v2`/`-r2`/`-retryN` share a breaker key; fingerprint streak refuses rename-dodges; admission refusals do not burn breaker budget.
- Triage: `stack_mount_missing`, `stack_cold_start_mem`, `appledouble`; crash_loop hint no longer defaults to recreate.

Changed

- **`stacks build` no longer clears** sticky `stack_broken` (images ≠ mmproj fix).
- Config-class stack failures cascade-cancel **same owner only**.
- Relative `--cwd` / `.` refused; client absolutizes; post-checkout/staging preflight before GPU lane.
- Import probe walks full AST and `find_spec` for dotted modules under job cwd.

## 0.20.0

Host disk pressure and bake-off-aware reclaim so weeks of model pulls cannot silently fill the Spark

Added

- **`--bakeoff`**: candidate/try-once jobs reclaim unprotected models they used after finish; pins and non-bakeoff usage keep workhorses.
- **Ephemeral `dgxq pull`**: default removes the model after the pull unless `--keep` or pinned; optional `--estimated-mb` for size admission.
- **`dgxq reclaim --dry-run|--apply --yes`**: safe Docker/cache tier, stage TTL, orphan sweep (same tiers as janitor auto-reclaim).
- **`dgxq disk --host`**: host inventory (Ollama/HF/watch paths, top `$HOME`).
- **Usage ledger**: tracks bakeoff vs shared model use for keep decisions.
- **Auto reclaim**: daily safe tier + stage TTL; warn/refuse triggers; post-bakeoff cleanup; `reclaim_auto` / `disk_pressure` / `reclaim_bakeoff` events.

Changed

- **Disk admit default** `DGXQ_DISK_MIN_FREE_MB=51200` (50G); also refuse at `DGXQ_DISK_REFUSE_USED_PCT=92`.
- **Disk warn** at 100G free or 85% used; **run kill** at 10G free or 97% used (watchdog with grace/hold).
- **Doctor** disk check aligned with admit floors (no hardcoded 1G).

## 0.19.0

Last-72h fleet lessons: keep long runs alive under watchdog pressure; fewer false bench invalids

Fixed

- **Watchdog tick during wait_for**: job threads refresh `worker.last_tick` every poll so systemd keeps getting `WATCHDOG=1` while a healthy job runs (#1596/#1597 lost to WatchdogSec after a stale tick).
- **WatchdogSec=300**: backup headroom in `deploy/dgxq.service`; supervise freshness window 120s.
- **Job user scope**: start runner via `systemd-run --user --scope` (`dgxq-job-ID.scope`) so job RSS is not the dgxq.service ~30G peak; `DGXQ_JOB_SCOPE=0` or missing systemd-run falls back to session Popen.
- **NVML skip init**: `ollama_gpu_problems` ignores `*-ollama-init*` sidecars without `nvidia-smi` (#1579).
- **`[No data]` grace**: three consecutive samples before `foreign_gpu_process` (#1509), whether or not `/proc/pid` exists.

## 0.18.2

Fixed

- **Docker VLLM ownership**: bench foreign-process checks also match `DGXQ_RUN_ID` on the GPU process's Docker container Env. Ad-hoc `docker run -e DGXQ_RUN_ID=…` EngineCore workers no longer false-positive as `foreign_gpu_process` when host `/proc` ancestor walk never reaches the job.

## 0.18.1

Bench honesty before the next VLLM/WC2200 fleet: own GPU worker children; WC2200 expect-count keys

Fixed

- **Own GPU kids**: bench foreign-process checks walk ancestors for the job pgrp / `DGXQ_RUN_ID`, so VLLM `EngineCore` workers that leave the job process group are not marked `foreign_gpu_process` (#1164).
- **expect-count aliases**: `result.json` may use `n_docs` or `n_ok` (WC2200 router/hybrid) in addition to `count` / `observed_count` / `n` / `total` / `items` (#1174).

## 0.18.0

Last-24h fleet lessons: unblock when-idle activate, honest blocker ETA, unload settle, digest honesty

Fixed

- **when-idle = running=0 only**: queued jobs survive activate; smokes behind a long continue no longer block deploy for days. Mid-wait warning past half of `DGXQ_WHEN_IDLE_TIMEOUT_S`.
- **Blocker ETA**: queued GPU/bench ETA uses running job `progress_eta_s` or `timeout - run_s` (never advertise 0 while the exclusive lane is busy).
- **Stack unload settle**: after unload fail on a stack-backed job, wait `DGXQ_STACK_UNLOAD_RETRY_S` (default 20s) and retry once before residue/sticky break.
- **Digest**: long failed benches with power/samples are `ran_invalid`, not `never_ran`.
- **Progress plateau**: warn event when percent/done unchanged for `DGXQ_PROGRESS_PLATEAU_S` (default 30m); does not kill.
- **Activate health**: `status --json` sha check gets JSON via argv (heredoc no longer steals stdin); text fallback no longer SIGPIPEs under `pipefail` when status prints QUEUED lines.

## 0.17.0

Post-run fixes from the MVP fleet + when-idle deploy: progress honesty, dirty-stack handoff, polish

Fixed

- **MVP progress scrape**: `success`/`registered` (and `pending_count`) map to done/total/percent so status and when-idle wait lines are not empty for mirror logs.
- **Dirty stack after cleanup**: unload failure or large RAM residue marks sticky `stack_broken` so the next same-project job is refused instead of dying in seconds on NVML.
- **NVML auto-recreate once** for owned stacks at admit; still refuse + sticky break if GPU stays dark.
- **Cleanup triage**: `metrics.cleanup.problems` surfaces on `show` even when the job reason was an app exit code.
- **Requeue clears `cancel_requested`** so deploy/stop cannot leave a sticky cancel on the next attempt.
- **Stall**: progress scrape refreshes the idle clock for MVP/success counts; util≥5% still needs draw≥40W so idle harness util cannot suppress stall.
- **Doctor stuck-drain**: draining with nothing running alerts even when `control_meta.ts` is missing.
- **ETA**: null while `--after` / `--after-any` deps are still waiting.
- **Stack broken TTL** uses `store.clock()`; keepwarm kv float parse is guarded.
- **Token missing** exits `EX_NOPERM` (77).
- **Session list** is owner-gated; non-admin digest defaults to mine.

Added / improved

- when-idle warns if the longest job timeout exceeds `DGXQ_WHEN_IDLE_TIMEOUT_S`.
- Digest: per-label `repeat_label`, refuse-event rollups, `override_breaker` audit events.

## 0.16.0

Production-ready after three audit passes: security, stuck-lane, deploy/stop, refuse bypass, then efficiency

Fixed (P0)

- **Cross-owner `/logs`**: owner/admin gate on job logs and session step logs (artifacts already gated).
- **Thermal pause + sensor fail**: unreadable sample resumes SIGSTOP'd jobs; `probe()` is read-only (doctor cannot clear hysteresis).
- **When-idle EXIT**: Ctrl-C before activate handoff resumes the queue (no sticky drain).
- **When-idle wait**: wait for empty with control open (queued work can finish), then drain and re-check; wait lines include id/label/elapsed/progress.
- **Stop mid-compose**: daemon-stop aborts compose with a distinct reason; requeues without `stack_broken` cascade.
- **Session handoff**: open sessions survive activate; next daemon resumes the hold loop.
- **Bulk retry**: shares `refuse_submit` (inflight + stack_broken); dead override pop removed.
- **Stall kill**: GPU util≥5% counts as activity (not only silent-warn).
- **`strict_after`**: persisted in `submit_spec` before pop.

Added / improved

- Default GPU/bench stall 40m (`DGXQ_DEFAULT_STALL_TIMEOUT_S=0` disables).
- Stdout nested `{"progress":{...}}` scrape when `$DGXQ_PROGRESS` is unused.
- Stack-disjoint light during a running bench (same project still blocked).
- Admin-only destructive stack routes; compose config fail refuses (not empty missing); NVML refuse re-marks sticky stack; freeness non-free under boot quarantine.

## 0.15.0

Stop repeat-failure queue waste

Last 48h of fleet ops: 465 jobs, 39% cancelled, 20% failed; label breaker never fired while `mvp-wc2200-mirror` failed six times under mixed triage; hard `--after` produced 93 dependency cancels; sticky stacks still admitted then cascade-cancelled.

Added

- **Any-fail label breaker**: refuse after 4 failures of the same owner+label in 2h regardless of triage kind (`DGXQ_LABEL_BREAKER_ANY_N`). Same-family streak remains at 3 (`prep`/`stack`/`ingest` buckets). Event: `label_breaker`.
- **One inflight per label** (`label-inflight`): refuse a second queued/running job with the same owner+label (override or `--idem` replay still allowed).
- **Submit refuse on sticky stack** (`stack_broken`): 422 with unblock/recreate hint instead of enqueue-then-cascade-cancel.
- **`--strict-after`** (`strict-after`): hard `--after` on GPU/bench requires the flag; overnight fleets use `--after-any`.
- **Triage** `ingest_failed` / `env_missing`; submit note when the same label recently failed; digest `repeat_label` attention + hint.

## 0.14.0

MVP queue readiness: drain + sticky cascade + visibility

A `--when-idle` deploy left the queue drained for hours after a healthy activate (`status --brief` still said free). Sticky `stack_broken` cancelled new privacy submits long after the original failure. MVP `result.json` shapes and blank setup reasons still wasted triage time.

Fixed

- **Sticky drain**: `activate.sh` claims resume when control is already `draining` (or `DGXQ_DEPLOY_DRAINED=1` from `push.sh --when-idle`). Healthy activate always `resume`s.
- **`status --brief` / freeness**: draining and paused outrank free (`DRAINING (admit blocked)`); exit 25.
- **Control attribution**: `set_control` events carry `{actor,source,reason,ts}`; human status prints `CONTROL`.
- **Empty-drain watchdog**: doctor fails when draining with nothing running past `DGXQ_DRAIN_STUCK_S` (default 600) and emits `control_stuck_draining`.
- **Sticky stack_cascade**: broken flag stores `{job_id,ts}`, TTL `DGXQ_STACK_BROKEN_TTL_S` (default 3600), cleared on down/build/recreate/acquire; `dgxq stacks unblock PROJECT`; status/doctor list broken projects.
- **expect-count**: coerce digit strings; skip null; `len(items)` for dicts (#963 residual).
- **Empty reasons**: `finish` promotes last `reason_tail` line; submit note when control ≠ open.

## 0.13.0

Stop losing hours on long runs (zero waste from queue design)

Overnight fleets were still burning exclusive-lane time on image builds, hard `--after` chains that waited hours then cancelled, multi-hour benches marked INVALID over a `result.json` key alias, and long GPU work with no checkpoint path after cancel.

Added

- **`--expect-count` aliases**: `count`, `observed_count`, `n`, `total`, or `len(items)` — a done run with `observed_count` is no longer INVALID over a key name (#963).
- **Stack acquire `--no-build` by default** (`stack-no-build`): missing images fail fast with triage `stack_images_missing` and a hint to `dgxq stacks build PROJECT --file COMPOSE` (off the GPU lane). Opt-in `--stack-build` on submit. Preflight refuses before queueing when images are absent.
- **Hard `--after` note** on gpu/bench submit: prefer `--after-any` for overnight fleets; hard `--after` stays a strict success gate (semantics unchanged).
- **Checkpoint contract** (`checkpoint`): `$DGXQ_CHECKPOINT` / `checkpoint.json`, `dgxq progress --checkpoint KEY=VALUE`, triage/show surface when a mid-run death left a checkpoint. Benches may write partial `result.json`; cancel/fail still finalizes metrics with `observed_count` and marks invalid for the terminal state.
- **Stack-aware run memory floor**: under `--needs-stack`, effective floor = `min(configured, max(2048, configured - DGXQ_STACK_MEM_SLACK_MB))` (slack default 1024). Guardrails recommend admission 4096 / run 2048.

## 0.12.0

Stop overnight job/bench waste

Overnight fleets were burning the GPU on doomed work: the same app/stack failure resubmitted in a loop, hard `--after` chains cancelling hundreds of dependents, hair-trigger RAM kills mid-retrieval, and digests that made every failed `--bench` look like a separate validity bug.

Added

- **Label circuit breaker** (`label-breaker`): refuse new submits of the same owner+label when that label failed 3× with the same triage kind in 2h. Clear on a later `done` for the label, or pass `--override-breaker` once. Event: `label_breaker`.
- **Stack cascade**: on `stack_failed`, mark the project broken, cancel every queued job that needs it (`stack_cascade: PROJECT failed on job N`), and skip starting further jobs until a successful acquire or `dgxq stacks recreate`.
- **Memory watchdog grace**: default hold **15s** (was 3); startup grace **120s** (warn-only `memory_pressure`); stack jobs hold **≥30s**. Sessions use the same policy.
- **Unload retries / stack residue settle**: reaper unload retries with backoff; stack jobs settle **30s** (`DGXQ_STACK_RESIDUE_SETTLE_S`) plus a post-teardown sample before `residue_left`.
- **`dgxq retry --mine --failed [--match] [--since]`** (`bulk-retry`): latest failed job per label in the window; drops `--after` chains; respects the breaker unless `--override-breaker`. API: `POST /v1/jobs/retry`.
- **Digest**: `valid X of Y; Z never ran; W ran but invalid`; hints for cascade / breaker / bulk retry; quieter `dependency_blocked` rollup.
- **Triage**: `schema_mapper`, `stack_cascade`; clearer `memory_watchdog` hint.

## 0.11.0

Failures-driven reliability cut

Added

- **Deploy `--when-idle`**: drains first, waits until **running=0 and queued=0** (JSON status when available), re-checks after staging before activate. Closes the 0.10 race where `RUNNING none` with a queued backlog looked idle.
- **`forget` discards staging** for the job (and incomplete setup venvs on workspace setup failures).
- **Staging age eviction** (`DGXQ_STAGING_AGE_H`, default = artifact grace) plus existing size cap; **venv TTL default 7d** (was 30d) and **`DGXQ_VENVS_MAX_MB`** LRU eviction (default 4096).
- **Disk UX**: status/doctor/disk surface staging/venvs pressure; caps include venv TTL / staging age.
- **Triage kinds**: `workspace_resolution_too_deep`, `workspace_venv_timeout`, `memory_watchdog`, `stack_env_missing`; `disk_full` points at `dgxq disk` / `forget`.
- **`dgxq digest`**: `triage_kinds` rollup for morning overnight scans.

## 0.10.0

Disk hygiene with pull-then-forget

Added

- **`dgxq forget ID [ID ...]`** and **`dgxq forget --mine [--older-than DURATION] [--match LABEL]`**: remove bulky `jobs/<id>/` and `logs/<id>.log` for finished jobs you own; keep the slim DB row (state, metrics, power, bench verdict) so `show` / `report` / `history` still work. `--purge-row` deletes history too; `--dry-run` / `--json` list bytes; `--force` if a queued `--after` waiter still depends on the job. API: `POST /v1/jobs/forget`. Capability: `forget`.
- **`dgxq disk [--json]`** and disk fields on `/v1/status`, `/v1/doctor`, and finished-job `show`/`notes`: sizes of state dirs, free disk, retention/grace/caps, largest finished job dirs (yours first), and a forget hint. Capability: `disk`.
- **Finished-job footers** on `run` / `wait` / `session end`: every terminal job warns that Spark data can be deleted; large jobs (`DGXQ_FORGET_HINT_MB`, default 100) emphasize cleanup.

Changed

- Default artifact retention **`DGXQ_LOG_RETENTION_DAYS=2`** (was 14); **`DGXQ_JOBS_MAX_MB=512`** (was 1024); new **`DGXQ_ARTIFACT_GRACE_H=12`** (age eviction skips jobs younger than grace; size-cap eviction still prefers largest past-grace dirs first). Worktree / local-mirror TTL default **2 days**.
- Agent skill and rules: hard rules to **pull or return, then forget your own finished jobs**.

## 0.9.0

Agent Stack Lifecycle and Overnight Batch Ergonomics

Added

- **`dgxq stacks down PROJECT [--force]`** and **`dgxq stacks recreate PROJECT --file COMPOSE`**: first-class teardown/recreate for agents (clears `~/.local/state/dgxq/stacks/` the same way release does). Refuses while a running holder exists unless `--force`.
- **`--stack-recreate`** on submit: tear down the named project before acquire, then `up -d --wait`.
- **Partial-stack refusal (default):** `--needs-stack` jobs refuse a partly-up stack (`any_running and not up`) unless **`--allow-partial-stack`** (keeps the old warn-only path).
- **NVML / CPU-fallback gate:** after stack acquire (and in preflight when the stack is already up), GPU/bench/`--model` jobs fail fast as `setup_failure` when the project's Ollama fails `nvidia-smi -L` or `/api/ps` shows `size_vram=0`.
- **Bulk cancel:** `dgxq cancel ID [ID ...]`, `dgxq cancel --mine --queued [--match LABEL]`, and `POST /v1/jobs/cancel`.
- **Triage rules** `stack_partial`, `nvml_container`, `retry_missing_secret_env`, `staged_path_footgun`; failed jobs expose `triage: [{kind, summary, hint}]` on show/last/wait summaries.
- Capabilities: `stack-lifecycle`, `stack-recreate`, `bulk-cancel`.

## 0.8.0

Reliability and Efficiency (spark-a75c overnight hardening)

Added

- **Debounced software thermal validity.** Isolated `SwThermalSlowdown` (`0x20`) blips no longer invalidate a bench; HW throttle bits (`0x08|0x40|0x80`) still invalidate on the first sample. Throttle counts and masks are recorded per phase.
- **`--bench-cool-below C`.** Optional pre-bench GPU cooldown gate (`DGXQ_BENCH_START_TEMP_C`, timeout `DGXQ_BENCH_COOL_TIMEOUT_S`).
- **`--after-any ID`.** Soft ordering: wait until a prior job reaches any terminal state without cascade-cancelling on failure.
- **Lossless `POST /v1/jobs/<id>/retry` (`retry-v2`).** Clones every submitted flag plus non-secret env vars server-side; secret-named vars still require `-e` or `--unset-env`. Override flags and `--dry-run` on `dgxq retry`.
- **`dgxq logs ID --tail N` / `-n N`**, multi-ID `dgxq wait ID [ID ...]`, and `daemon.stage_max_mb` in `/v1/status`.
- **Disk caps:** `DGXQ_JOBS_MAX_MB` (default 1024) and `DGXQ_STAGING_MAX_MB` (default 256) with retry grace; separate thermal/audit JSONL rotation caps.
- **`DGXQ_STAGED`** alias alongside `DGXQ_STAGED_DIR`; default `DGXQ_STAGE_MAX_MB` raised from 16 to 64.

Fixed

- Foreign-PID false positives: match GPU PIDs by `DGXQ_RUN_ID`, and require two samples for vanished `[No data]` PIDs.
- Custom-port Ollama orphan runners: query the runner's own `OLLAMA_HOST` instead of blaming against default `11434`.
- Daemon worktree umask `0022` so checked-out scripts stay readable by non-root containers.
- Preflight sees through `bash -lc` (cd, script/tar existence, local imports/symbols, static argparse, staged-path footguns) and refuses unmanaged stacks for quiet benches.
- Partial compose stacks surface exited services via `stack_partial` events; `--expect-count` reports `result.json` keys when `count` is missing.
- Cleaner `processes_stopped` messages, NVML recreate hint in `dgxq doctor`, adaptive idle worker backoff, and non-empty `error` on every HTTP 422.

## 0.7.0

Reliability, Anti-Loop Guardrails, Performance, and Security Overhaul

Added

- **Child job umask reset (`DGXQ_JOB_UMASK`, default `0022`).** The daemon keeps `UMask=0077` for queue state and credentials, while `runner.py` and session steps reset child umask to `0022` (set `DGXQ_JOB_UMASK=keep` to preserve). Files written or extracted by jobs are now readable by non-root containers instead of failing with `Permission denied` on `0600` scripts.
- **Container crash-loop watchdog (`--no-crash-loop-guard`, `DGXQ_CRASH_LOOP_RESTARTS`, `DGXQ_CRASH_LOOP_POLL_S`).** Stack bring-up (`stacks.py`) fails fast if any target project container hits 3+ restarts with a non-zero exit (capturing log tail in the failure reason) and checks for cancellation during bring-up/wait. Running jobs (`worker.py`) poll containers created or restarted since the job started: emitting a `container_crash_loop` alert at 3 restarts (surfaced in `dgxq status` and `/dashboard`) and auto-failing the job at 8 restarts (default) with container name and log tail. Opt out per job with `--no-crash-loop-guard` or daemon-wide with `DGXQ_CRASH_LOOP_RESTARTS=0`.
- **Progress-aware stall detection and non-destructive silent-job warnings (`DGXQ_STALL_WARN_S`, default 1200s).** Both `worker.py` and `sessions.py` advance the stall clock on `progress.json` updates as well as log writes, enforce `stall_timeout` inside session steps, and emit a one-shot `job_silent` warning event after 20 minutes with no log, progress, or GPU activity (never killing unless `--stall-timeout` is explicitly set).
- **Immediate crash-loop reaping and scoped container attribution.** `reaper.py` immediately stops/removes crash-looping containers left by a finished or cancelled job even while another lane is active, never misattributes containers belonging to a concurrent job/session (`DGXQ_RUN_ID` or held stack), and allows janitor sweeps when only held sessions occupy non-GPU lanes without touching held stacks.
- **Shallow `--checkout-local` snapshot bundles.** When full repository history exceeds `DGXQ_STAGE_MAX_MB` (16 MB), `--checkout-local` automatically falls back to a shallow single-commit snapshot bundle so large repositories sync cleanly under the staging cap.
- **Endpoints & diagnostics:** Added `GET /v1/whoami`, `mine=1` owner filtering on `/v1/jobs` and `/v1/digest` (fixing `dgxq last` and `dgxq digest --mine` for per-owner tokens), `crash_loop` and `session_ttl` triage rules, and OOM classification for `exit_code in (137, -9)`.

Performance

- **O(1) deferred container tracking and lock-free janitor sweeps.** `Janitor` releases `coord_lock` before slow Docker/Ollama calls (preventing systemd `WatchdogSec` kills), tracks deferred containers in an O(1) `kv` key instead of scanning 500 job rows every 15s while idle, and isolates each housekeeping phase in its own error boundary.
- **Bounded daemon memory and streaming downloads.** Raw artifact downloads (`?raw=1`) stream in 64 KB chunks instead of buffering up to 64 MB in RAM, `PowerSampler` computes streaming summary stats with a bounded sample deque (`DGXQ_POWER_MAX_SAMPLES=7200`), `ergonomics.artifacts()` caps directory traversal (`DGXQ_ARTIFACTS_MAX_FILES=2000`), and `--collect` performs a best-effort pre-copy size check.
- **HTTP/1.1 keep-alive backpressure and `_ProbeCache` singleflight coalescing.** Concurrent `/v1/free`, `/v1/doctor`, and `/v1/models` probes coalesce into one computation; `/heartbeat` POSTs no longer invalidate the probe cache; `DGXQServer` sets `request_queue_size=64`, shortens idle keep-alive timeouts (`5s`), sheds keep-alive under load, and returns `503` instead of wedging the accept thread.
- **SQLite schema v14 and per-path durable locks.** Added composite indexes `(state, owner)`, `(owner, queued_at)`, and `(state, id)`, eliminated N+1 `session_steps` queries in `GET /v1/sessions`, wrapped `store.amend()` in a single transaction, and replaced the global `durable.append_jsonl()` lock with per-path locks.

Fixed

- **Daemon concurrency, sessions, and thermal stability:** Removed `preexec_fn` from `sessions.py` (now launches steps via `runner.py` to eliminate multi-threaded `fork()` deadlocks), passed `kind=` to `thermal.tick()`, extended session `ttl_deadline` on thermal pause, replaced shared `session_wake` with per-session events, resolved relative step `cwd` against `default_cwd`, fixed `request_session_end()` lock-drop race, reconciled orphaned `session_steps` on restart, released `thermal` tracking and closed `BenchRun`/`PowerSampler` in guaranteed `finally` blocks, fixed partial Docker container pause stranding, cleared vanished/cooled thermal sensors cleanly, and computed ineffective-pause drop per sensor.
- **CLI, staging, preflight, and bench:** Fixed unconditional `KeyError: 'mode'` on `--checkout-local`, expanded `{staged}` and `~` and honored `job["env"]["PATH"]`/`PYTHONPATH` in preflight and `worker.admit()`, checked `--stack-env-file` in preflight, skipped comments/heredocs and nested `case ... esac` in shell scanning, enforced `deadline` in `dgxq wait --slice` log drains and bounded non-`-f` `dgxq logs`, fixed `--allow-noisy` waiting 600s, invalidated benches when `Recorder.unreadable > 0`, fixed `ollama.py` discovery locking/invalidation and private IP proxy bypass, and prevented `ETXTBSY` on `github-askpass`.
- **Security & deploy hardening:** Enforced owner match on `retry_of` and `/artifacts` for non-admin tokens, avoided `fsync` on HTTP `429` audit lines, enforced `DGXQ_MAX_PRIORITY`/`DGXQ_MAX_TIMEOUT_S`/NUL-byte bounds on submission, moved held-session cap check into atomic `submit_checked()`, fixed HTTP 500 on `/v1/reserve` release missing `id`, required negative `daemon_oom_score` (`< 0`) in `doctor`/`guardrails`, fixed `install.sh` `pipefail`/`SIGPIPE`, verified live `daemon.sha` and added stale-lock recovery in `activate.sh`, and switched `push.sh` to private `$HOME/.local/state/dgxq` `mktemp` scripts with `sha256sum`/`shasum` portability.

## 0.6.0

Added

- **Files the submit brings: `--script FILE` and `--stage LOCAL[:NAME]`.** The files are sent with the submit, checked by name and size (16 MB in all, `DGXQ_STAGE_MAX_MB`), stored in a private staging directory on the Spark, and recorded by sha256 on the job. `{staged}` in a command becomes that directory when the job starts (`DGXQ_STAGED_DIR` is also set). With no command, `--script` runs a `.py` with `python3` and a `.sh` with `bash`. `dgxq retry` copies the earlier job's files after checking each digest. This replaces scp-to-`/tmp` and base64 workarounds.
- **`--checkout-local [DIR]`** runs a job on this machine's code without pushing it. A git bundle of HEAD is uploaded and checked out in a managed worktree, and uncommitted changes go as a `git diff --binary` patch that is applied on the Spark. The record names the base sha and the patch digest. Untracked files are not uploaded, and the client says how many. A bench with uncommitted changes is refused before queueing unless `--allow-dirty`, which marks the bench invalid (`dirty_checkout`). The bench's uncommitted edit is exercised end to end in the tests.
- Local checkout mirrors are bounded: a `--checkout-local` commit no upload has touched for `DGXQ_LOCAL_MIRROR_TTL_S` (default 7 days) is dropped, and `git gc --prune=now` reclaims its objects. A commit that a queued or running job names is kept. Clones of URL repos are never pruned.
- **`--stack-env-file PATH`** (with `--needs-stack`) passes `--env-file` to every compose call for the stack, so a checkout without a `.env` can still interpolate `${VARS}`.
- **`--bench-fail-fast`**, and a default change for benches: a bench fails at once when the box is not quiet and nothing dgxq runs or holds could free it (an unmanaged stack or process is the cause). With `--bench-wait S` it still waits.
- **`dgxq wait ID --slice S`** waits at most S seconds and exits 75 if the job is still running, so a caller polls instead of holding one long shell call.
- **`dgxq containers [--project P] [--logs SERVICE] [--tail N] [--json]`** is a read-only view of the Spark's containers, and of one service's recent logs. It replaces `ssh` with `docker ps` and `docker logs`.
- **`dgxq artifacts ID --pull LOCAL_DIR`** copies every artifact down, binary-safe, with each path kept inside LOCAL_DIR. Files over 64 MB are refused by the daemon.
- **Compose stacks found through docker.** Container Ollama discovery is now enabled by default (`DGXQ_OLLAMA_DISCOVER_CONTAINERS=0` to opt out), so `dgxq doctor` and `dgxq models` automatically catch `size_vram=0` silent CPU fallback and probe NVML inside GPU containers.
- **Shell preflight that understands quotes, heredocs and subshells**, and refuses an empty command. A refused 4xx is recorded in `audit.jsonl` with its reason, which never includes a secret.
- **Per-address rate limit for failed authentications.** After `DGXQ_AUTH_FAIL_LIMIT` (20) failures in `DGXQ_AUTH_FAIL_WINDOW_S` (60 s) from one address, that address gets `429` with `Retry-After`. Only failures count: a valid token is accepted at any time.
- **`/v1/status` reports `daemon.sha` and the thermal state.** The deploy checks the expected sha before it counts a deploy as healthy.
- **A cap on `work/`** (`DGXQ_WORK_MAX_MB`): when it is over, the worktrees of the longest-finished jobs are removed first. Queued and running jobs are never removed.
- **Richer `/dashboard`:** separate GPU and ACPI temperature chips with mode, `[THERMALLY PAUSED]` indicators on running jobs, time left and at-risk flags, held sessions, the queue, and recent warnings and alerts.
- **Thermal guard redesign:** `DGXQ_THERMAL_MODE` (`gate` default, `pause`, `monitor`, `off`) defaults to non-disruptive start-gating that never `SIGSTOP`s running or `light` (`--no-gpu`) jobs. GPU (`DGXQ_GPU_THERMAL_HIGH_C=85`, `LOW_C=72`) and ACPI/CPU (`DGXQ_CPU_THERMAL_HIGH_C=98`, `LOW_C=82`) sensors are evaluated separately with a sustained debounce window (`DGXQ_THERMAL_SUSTAIN_S=15`) and sensor-attributed events (`gpu` vs `acpi`). Opt-in `pause` mode pauses only `gpu`/`bench` jobs and stacks owned by `dgxq` (`stacks.is_owned_by_dgxq`), and auto-releases jobs with a `thermal_pause_ineffective` alert if pausing does not cool the tripped sensor (`DGXQ_THERMAL_INEFFECTIVE_S=60`, `DGXQ_THERMAL_COOL_DROP_C=3`). `dgxq status` displays a `THERMAL` banner and `[THERMALLY PAUSED]` tags, `dgxq doctor` shows both sensors and mode (with `mode=off` as an explicit advisory), and `/metrics` exports `dgxq_gpu_temperature_celsius` and `dgxq_acpi_temperature_celsius`.
- **CI:** `.github/workflows/test.yml` runs the suite on Python 3.12 and 3.13 and syntax-checks the deploy scripts.

Security

- Child processes of the daemon are raised by `max(0, inherited) + bump` in `oom_score_adj`, so the daemon's `-900` no longer blocks the bump. `dgxq doctor` reads the real daemon score and warns when memory floors or earlyoom are not set.
- Deploy: `activate.sh` runs under `umask 077`, verifies the deployed sha, and on rollback re-verifies the previous daemon before resuming the queue (otherwise it leaves the queue drained and says so). `install.sh` makes the state directories `0700`. `push.sh --force` lists the files it overwrites.

Changed

- Schema v13: `jobs.staged`, `jobs.bench_fail_fast`, and `jobs.require_manifest` (migrated automatically). v12 added the first two.
- `dgxq/__init__.py` version 0.6.0. Daemon capabilities add `staging`, `checkout-local`, `stack-env`, `bench-fail-fast`, `containers` and `artifact-pull`. Older daemons are refused with exit 78 by the flags that need them.
- A bench whose box is not quiet no longer waits the full `DGXQ_BENCH_WAIT_S` when nothing it could wait for is running. Pass `--bench-wait` to keep waiting.
- The client does not retry an amend that is relative (`extend_by`, `bump`). Absolute amends (`timeout`, `priority`, `max_wait`) are repeated safely on a transient failure.

Fixed

- Adopted jobs (after a daemon restart) keep their time limit and paused time instead of getting a fresh limit.
- A missing dataset file is no longer described as a laptop path. A relative path is named as missing under the job directory. A checkout that fails with `Authentication failed` or `Repository not found` says the Spark cannot read that repo and points at `--checkout-local` and `dgxq doctor`.
- `--require-manifest MANIFEST` (with optional `--manifest-root DIR`) refuses the job before it queues when a file the manifest names is not under that directory. Fixture sets are skipped. The residue check is also stored on the job as `metrics.cleanup`.
- Private `https://github.com` checkouts use `~/.config/dgxq/github_token` (mode 600, or `DGXQ_GITHUB_TOKEN_FILE`). Git asks a helper that answers only for `github.com`. The token is never put in argv, the job environment, or an error. A looser file is refused. `dgxq doctor` reports the mode and does not read the token.
- `test_cleanup` is no longer flaky: it is anchored on `run_started_at`.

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
