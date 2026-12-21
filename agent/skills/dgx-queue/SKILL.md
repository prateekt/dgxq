---
name: dgx-queue
description: Required for any work on the DGX Spark (host spark-a75c, GB10 GPU, Ollama, 122B model). Schedules benchmarks, power runs, model load/unload, training, editing, evals, and any GPU or model command through the shared dgxq job queue so agents take turns. Use whenever the user says DGX, Spark, or GPU, or asks to run, benchmark, or measure something there.
---

# DGX work goes through dgxq

`dgxq` is the shared job queue for the DGX Spark. It is the standard, and the only, way Cursor agents use the DGX. One GPU job runs at a time, so agents do not corrupt each other's speed, memory, or power numbers, and the queue cleans up after every job.

Plain-language guides (for humans): `docs/` in the dgxq repo (`README.md`, `concepts.md`, `quickstart.md`, …). This skill stays the command-complete reference.

## Hard rules

1. Every command that uses the GPU, loads a model, or measures performance on the Spark is submitted with `dgxq run` or `dgxq submit`. Never run it directly, and never over a bare `ssh`.
2. Never call `ollama run`, `ollama pull`, `docker run`, `docker compose up`, `nvidia-smi -pl`, or a GPU `python` script on the Spark yourself. Wrap it in `dgxq run`.
3. A number you will report (power, runtime, RAM, tokens per second) comes from a `--bench` job. Nothing else counts as a benchmark.
4. Cancel only your own jobs — never cancel another chat's job without `--force` and a `--reason` (and only when asked). Never wrap, move, or replace `bin/dgxq` or `~/.local/bin/dgxq`; to stop a runaway label/project permanently, ask the operator to use `dgxq block add`. Do not `dgxq stop-all`, `pause`, `drain`, `resume`, `block add`, `block rm`, or `ack-boot` unless the user asked for it. Do not use `dgxq owner` or `dgxq serve` unless you are operating the daemon.
5. Do not restart the Docker daemon. Leave unrelated containers running.
6. If `dgxq` is missing, the daemon is unreachable, or the daemon is older than your flags (exit 78), stop and tell the user. Never fall back to running the work directly, and never switch a `--bench` to `--timed` without the user's say-so.
7. Never print, paste, or commit credentials (see Credentials).
8. Never run verification, destructive, or kill tests on the Spark unless the user says it is time, and never while a benchmark is running.
9. **Job dirs and logs on the Spark are temporary and will be deleted** (age retention, size caps, or `forget`). Before you finish a turn after a job ends, **pull or return** every artifact and result you still need (`dgxq artifacts <id> --pull DIR` / `--cat PATH`, or put `show`/`report` numbers in the user reply). Never plan to “come back later” for files on the Spark. Benches / long runs are **auto-pinned** (~7d); that is not a license to skip pull.
10. **Clean up your own finished jobs — but never wipe a pinned multi-hour bench before pull.** After you have pulled/returned what you need, run `dgxq forget <id>` (or `dgxq forget --mine --older-than 6h`). Pinned jobs refuse forget unless `--force --i-pulled`. Never `forget --mine` over recent benches without checking pins (0.21 lost `#1806` that way).
11. **Bake-offs use `--bakeoff`.** Candidate/try-once model jobs must pass `--bakeoff` so their models are reclaimed after. Workhorse pulls use `dgxq pull --keep` (or pin). On disk pressure, inspect with `dgxq disk --host` / `dgxq reclaim --dry-run`; do not fill the root FS with untagged bake-offs.
12. **Do not cold-recreate a heavy privacy stack under low RAM.** Daemon enforces `DGXQ_STACK_COLD_START_FLOOR_MB` (default 12288). Run `dgxq stacks check PROJECT --file COMPOSE [--env-file ENV]` before fleet submits — missing mmproj/bind mounts fail here, not after a 3h wait. Clear sticky breaks / wait for headroom before recreate.

## Picture first

```mermaid
flowchart LR
  you[You or agent] -->|dgxq run / submit| q[Queue on Spark]
  q -->|one GPU job| gpu[GPU]
  q -->|optional| light[Light lane]
  q -->|alone| bench[Bench lane]
  gpu --> clean[Cleanup then artifacts]
  light --> clean
  bench --> clean
```

```mermaid
flowchart TD
  start[status --brief] --> submit[submit or run]
  submit --> wait[wait id id --slice S]
  wait -->|exit 75| wait
  wait --> show[show / report / artifacts --pull]
  show --> forget[forget id]
  show -->|NVML or partial stack| memCheck{RAM near run floor?}
  memCheck -->|no| recreate[stacks recreate PROJECT --file COMPOSE]
  memCheck -->|yes| waitRam[unblock wait for headroom]
  recreate --> submit
  waitRam --> submit
  show -->|abort backlog| cancel[cancel --mine --queued]
```

## Quick start

```bash
dgxq status --brief                      # one line: free | busy | held, and how many are queued
dgxq run --bench -l my-bench --model qwen3:8b --cwd ~/plato -- python3 editor/spark_bench.py
dgxq run -l my-eval --cwd ~/plato -- python3 eval/run.py
dgxq run --no-gpu -l my-tests --cwd ~/plato -- pytest -q
```

`dgxq run` queues the job, streams its output, and exits with the job's exit code. The command executes on the Spark as user `prateekt`, so `--cwd` and every path in the command are Spark paths.

## Pick the class

| Class | Flag | Use for | Runs |
|---|---|---|---|
| Strict benchmark | `--bench` | any reported power, runtime, RAM, or performance number | alone: nothing else starts while it is queued or running |
| GPU work | none | model loads, inference, training, evals | one at a time on the GPU |
| Non-GPU work | `--no-gpu` | model pulls, downloads, lints, unit tests, file processing | alongside GPU work (small cap); stack-disjoint light may run during a bench (same compose project still blocked) |

`--bench` and `--no-gpu` cannot be combined. If unsure whether the number will be reported, use `--bench`.

A bench job unloads other models, waits for a quiet GPU and CPU, takes baselines, and samples power to JSONL. If it sees a foreign GPU process or a thermal throttle, it may abort mid-run; swap growth still marks `valid: false` at finish but does **not** mid-run-abort during model load (0.22+). Read the verdict before you report. GPU workers the job started — including VLLM `EngineCore` inside `docker run -e DGXQ_RUN_ID=…` — count as owned via ancestor pgrp / container Env / EngineCore name gated by that run id (0.22+). Write `$DGXQ_PROGRESS` (`{"done":N,"total":M}` or `dgxq progress --done N --total M`) on multi-arm / long `--expect-count` benches so agents can answer ETA.

## Command reference

### Run / watch / fix a job

| Command | What it does |
|---|---|
| `dgxq run [flags] -- <cmd>` | queue, stream output, exit with the job's code |
| `dgxq submit [flags] -- <cmd>` | queue and print the id (same flags as `run`; add `--json` for the record) |
| `dgxq wait <id> [id ...] [-q] [--slice S]` | wait for one or more jobs; stream output for a single id, summarize each as it finishes for many. With `--slice S` it waits at most S seconds and exits 75 if any job is still running: run it again to keep waiting |
| `dgxq logs <id> [-f] [--tail N]` | print a job's output; `-n`/`--tail N` shows only the last N lines; `-f` to follow |
| `dgxq show <id> [--json]` | full record as JSON: state, reason, metrics, power, bench verdict, and on failure `triage: [{kind, summary, hint}]` (job `env` values are redacted to `env_names`) |
| `dgxq artifacts <id> [--cat PATH] [--out FILE] [--pull LOCAL_DIR] [--json]` | list files the job left in `$DGXQ_JOB_DIR` (including captured `containers/*.log` and `collected/`), read one with `--cat PATH`, or `--pull LOCAL_DIR` to copy all of them down, binary-safe (xlsx, images). Use `--pull` instead of `scp` for anything that is not text |
| `dgxq session start [flags] [--idle 3m] [--ttl 20m] [--wait]` | queue a multi-step workflow session on the GPU lane (keeps `--needs-stack` and containers alive across turns; auto-closes on idle or TTL). Use this instead of detached `sleep` jobs |
| `dgxq session start --hold --reason TEXT [--ttl 4h] [--timed] [--wait]` | a HELD session: no GPU, no idle close, stays until you run `session end` (or the `--ttl`, default 4 h, at most 12 h). The queue keeps running around it, and every step is timed |
| `dgxq session exec <id> [--cwd DIR] [--timeout S] [--shell] -- <cmd>` | run one command inside your open session and stream its output (a failed step leaves the session open for debugging) |
| `dgxq session end <id> [--no-wait]` | close your session, save container logs/collected files, and tear down its stack immediately |
| `dgxq session list [-n N] [--json]` / `dgxq session show <id> [--json]` | inspect open or recent sessions and their steps |
| `dgxq cancel <id> [id ...] [--reason TEXT] [--actor TAG] [--force]` | cancel one or more queued or running jobs (`--reason` and `--actor` are recorded on the job/audit; `--force` is needed to cancel a running job of another actor) |
| `dgxq cancel --mine --queued [--match LABEL] [--owner OWNER] [--actor TAG] [--reason TEXT]` | cancel your queued backlog (filtered by owner and optional actor even with the admin token; admin can pass `--all --queued` for all owners) |
| `dgxq forget <id> [id ...] [--dry-run] [--purge-row] [--force] [--i-pulled] [--json]` | delete bulky `jobs/<id>/` and `logs/<id>.log` for **finished** jobs you own; keeps the slim DB row. Pinned benches need `--force --i-pulled` after `artifacts --pull`. `--purge-row` also deletes history |
| `dgxq forget --mine [--older-than 6h\|2d] [--match LABEL] [--dry-run] [--purge-row] [--json]` | batch-forget your own finished jobs; **skips pinned** expensive/bench dirs unless `--force --i-pulled` |
| `dgxq stacks check PROJECT --file COMPOSE [--env-file ENV]` | host-contract preflight (bind mounts, MMPROJ/BLOB/PATH env, images, cold-start RAM) before a long wait |
| `dgxq extend [<id>] --by DURATION \| --to DURATION [--max-wait DURATION] [--reason TEXT] [--json]` | ask for more time for a queued or running job. `--by 2h` adds, `--to 10h` sets the total (safe to repeat). Without an id it uses `$DGXQ_JOB_ID`, so a job can ask for its own time. A running job's limit can only grow; the worker reads it within a second |
| `dgxq priority <id> <N> \| --by N [--reason TEXT] [--json]` | change the priority of a job that is still queued. `--by 2` moves it up from where it is. Prints the new queue position |
| `dgxq list [--state S] [--match TEXT] [-n N] [--json]` | recent and current jobs |
| `dgxq search <text> [-n N] [--json]` | find jobs by label, command, or project |
| `dgxq containers [--project NAME] [--logs SERVICE] [--tail N] [--json]` | read-only: the Spark's containers (name, state, health, project), or with `--project` and `--logs SERVICE` the recent logs of one compose service. Use this instead of `ssh` with `docker ps` or `docker logs`. Nothing is changed |
| `dgxq heartbeat <id>` | renew a lease (see Reliability) |

### Box / tools / stacks

| Command | What it does |
|---|---|
| `dgxq status [--json] [--brief]` | the running job, the queue, recent jobs, the daemon version, **CONTROL** (open/draining/paused), and sticky stack breaks. `--brief` is one line and its exit code is the free/busy code — **never treat brief "free" as admits-ok if it says DRAINING/PAUSED** |
| `dgxq free [--json]` | is the GPU free? Exit codes below |
| `dgxq wait-free [--timeout S] [--interval S] [-q]` | block until free (exit 0), or exit 124 on timeout |
| `dgxq doctor [--json]` | GPU health, foreign GPU users, memory, swap, disk (jobs/work/repos sizes + retention/grace), Ollama residency, queue lanes, pins. Exits 1 when the box is not ready |
| `dgxq disk [--host] [--json]` | Spark disk breakdown for dgxq state plus free/used %; `--host` adds Ollama/HF/docker/watch-path inventory |
| `dgxq reclaim [--dry-run\|--apply --yes] [--json]` | Plan or apply host reclaim (Docker cache/anon volumes, stage TTL, cold orphans). Auto-reclaim also runs on a schedule and under disk pressure |
| `dgxq events [--limit N] [--all] [--json]` | recent unloads, alerts (`residue_left`, `unload_failed`, `thermal_pause`, `job_lost`, `lane_stuck`), adoption, retention. `--all` adds the routine `job_finished` and `queue_empty` lines |
| `dgxq last [-n N] [--all] [--json]` | what happened to my last finished job: outcome, run and wait time, power, bench verdict, and for a failure the reason and last output line. Exit 66 when there is none |
| `dgxq digest [--since 90m\|8h\|2d\|last] [--mark] [--mine] [--json]` | what happened while you were away: counts by outcome and owner, failures, benchmark validity, measured energy, alerts and holds. Non-admin tokens default to `--mine`. `--mark` remembers now so `--since last` starts there next time |
| `dgxq stage <name>` | inside a job: mark the start of a stage (`load`, `decode` ...). A no-op outside a dgxq job, so the script runs anywhere |
| `dgxq report <id> [--json]` | a finished job as markdown: time, power, energy, per-stage table, benchmark validity, cleanup, last output |
| `dgxq compare <a> <b> [--json]` | two jobs side by side with deltas (B minus A), per-stage change, and a warning when the comparison is not fair (invalid bench, different model) |
| `dgxq history <label> [-n N] [--json]` | every run of one label with the latest against the median of the earlier runs |
| `dgxq --target NAME <command>` | use that machine's queue instead of the default (or set `DGXQ_TARGET`). The flag goes before the command. Each target is its own daemon, so one box being busy never blocks another. A remote target gets no local directory or environment, so use `--checkout` with a path or URL it can read |
| `dgxq targets [list\|add NAME URL [--token-file PATH \| --token-env VAR] [--note TEXT]\|remove NAME] [--json]` | the registry of machines. It stores where a token is, never the token |
| `dgxq status --all [--json]` | one line per registered target: free, busy, held, or unreachable. Exit 0 if any answered |
| `dgxq models [--json]` | installed and resident models per Ollama endpoint (pinned, keep-warm), every process holding GPU memory by runtime (Ollama, vLLM, llama.cpp, LM Studio) with its model and owning job, and free RAM |
| `dgxq fit MODEL [--extra-mb N] [--url URL] [--json]` | would the model fit in the memory free now? Exit 0 fits or already loaded, 1 does not fit, 66 not installed, 69 no endpoint answered. Use `--extra-mb` for context room. Run it before you queue a big model, it is the rule admission applies |
| `dgxq pull MODEL [--keep] [--estimated-mb N] [--url URL] [--no-wait]` | download a model as a queued no-GPU job. **Ephemeral by default** (removed after unless `--keep` or pinned). Never `ollama pull` on the Spark yourself |
| `dgxq usage [--since 7d] [--by project\|owner\|label\|kind\|model] [--rate PRICE] [--json] [--csv]` | GPU-hours, energy and energy above idle by project, owner and so on. It states how much of the GPU time had power measured (only `--timed` and `--bench` jobs do), so say that coverage when you quote an energy figure |
| `dgxq progress PERCENT [-m TEXT]`, `dgxq progress --done N --total M` | inside a job: report how far along it is. Prefer writing `$DGXQ_PROGRESS` (or this command). Submit warns when `--expect-count` is set but the command does not look like a progress writer. The worker also scrapes nested JSON `{"progress":{...}}` from stdout and best-effort `result.json` / arm dirs when the file is unused. Progress, log output, and GPU util≥5% all count as activity for stall detection |
| `dgxq reserve --for 2h [--in 30m] [--actor TAG] --reason TEXT`, `dgxq reserve`, `dgxq reserve --release ID` | book the GPU for a window: other owners' gpu and bench jobs wait, yours run, light jobs are unaffected, and a running job is never stopped. Pass `--actor` (or set `DGXQ_ACTOR`) to scope the reservation to one agent/session under a shared owner. A job whose history says it cannot finish before a window opens waits for it. `dgxq free` then exits 24. Owners get at most 12 h and 3 windows. Release it when you are done |
| `dgxq stacks [list] [--json]` | compose stacks dgxq brought up for jobs, whether it started them, and which jobs still need them |
| `dgxq stacks down PROJECT [--force] [--file COMPOSE]` | tear down a compose project and clear dgxq stack state. Refuses while a running job holds it unless `--force` |
| `dgxq stacks build PROJECT --file COMPOSE [--timeout S]` | build/pull compose images **off the GPU lane** (operators / light work). Use this when acquire says images are missing — never let a cold build hold gpu/bench |
| `dgxq stacks unblock PROJECT` | clear sticky `stack_cascade` so new jobs for that compose project can start again (after fixing the stack) |
| `dgxq stacks recreate PROJECT --file COMPOSE [--wait S] [--force]` | `down` then `up -d --wait --no-build` for a broken/partial stack (refresh NVIDIA mounts after NVML failure) |
| `dgxq pins` / `pin <model>` / `unpin <model>` | list pinned models (`pin`/`unpin` require the admin token) |
| `dgxq why-busy [--json]` | names who holds the GPU: the process, the container (with its compose project) or directory it runs in, its parent, and how long it has run. Exit 0 none, 21 foreign use, 23 unreadable. Read it when a bench says `box not quiet`. It never signals anything |
| `dgxq watch [--interval 5] [--once]` | a live status view for a terminal (`--once` prints one frame). Exits on Ctrl-C |
| `dgxq login [--status] [--stdin] [--remove]` | store this machine's queue token in the macOS Keychain. The token is never printed. `--stdin` reads it from a pipe. `--status` says whether one is stored |
| `dgxq retry <id> [-e KEY=VALUE]... [--unset-env NAME] [-l LABEL] [--timeout D] [--after ID] [--after-any ID] [--needs-stack FILE] [--bench-cool-below C] [--override-breaker] [--dry-run] [--json] [--wait]` | resubmit an earlier job. Daemons with `retry-v2` clone every submitted flag and non-secret env vars server-side; secret-named vars (`TOKEN`/`SECRET`/`KEY`/...) still need `-e` or `--unset-env`. The new job records `retry_of` |
| `dgxq retry --mine --failed [--match TEXT] [--since 12h] [--override-breaker] [--dry-run] [--json]` | after fixing the root cause: retry the **latest failed job per label** in the window (drops hard `--after` chains). Cap `bulk-retry`. Do **not** bulk-retry while the same triage streak is still broken unless `--override-breaker` |
| `dgxq hold --for DURATION --reason TEXT` / `dgxq hold --release` | person takes the box (admin). Do not use unless the user asked |
| `dgxq pause` / `dgxq resume` / `dgxq drain --wait` / `dgxq stop-all` / `dgxq ack-boot` | operator queue controls. Do not use unless the user asked |
| `dgxq block add PATTERN --reason TEXT [--field label\|project\|argv\|any] [--ttl 2h] [--cancel]` / `dgxq block list` / `dgxq block rm REF` | admin-only daemon-side submit denylist (substring or glob). Refuses matching submits with HTTP 403 and the operator reason. Do not use `add`/`rm` unless asked |
| `dgxq owner add\|list\|revoke` | admin owner tokens. Do not use unless operating the daemon |
| `dgxq serve` | systemd entry point for the daemon. Never run this as an agent workflow step |
| `dgxq power status\|on\|off\|cycle [--yes]` | optional Tapo/Kasa plug for the DGX (`pip install 'dgxq[watchdog]'`); runs on Desktop (`cyborg-one`). Core dgxq works without a plug |
| `dgxq watchdog health\|status\|run\|chart\|install\|uninstall\|reload\|enable-cycles\|disable-cycles\|maintenance\|unblock-label` | Desktop (`cyborg-one`, `systemd --user` `dgxq-watchdog.service`; LaunchAgent on macOS) recovery monitor; hard cycles only after `enable-cycles`. Use `reload` after updating the repo. Check via `ssh cyborg-one '~/.local/bin/dgxq watchdog status'` on exit 69. Never auto `ack-boot` |
| `dgxq --version` | print the client version |

### Flags for `run` and `submit`

| Flag | Meaning |
|---|---|
| `-l, --label NAME` | short name. Always set one |
| `--cwd DIR` | working directory on the Spark |
| `-e, --env KEY=VALUE` | job environment variable, repeatable |
| `--shell` | run the command through `bash -lc` (note: `rg` is not installed on Spark; use `grep -rn`) |
| `--project NAME`, `--owner NAME` | default to the git repo or directory name, and `user@host` |
| `--actor TAG` | optional caller/session tag (default `DGXQ_ACTOR`) recorded on jobs, cancels, and `audit.jsonl`, and used for actor-scoped reservations |
| `--mem-floor-mb MB` | override the admission free-RAM floor (`DGXQ_MEM_FLOOR_MB`; `light` jobs default to `DGXQ_LIGHT_MEM_FLOOR_MB`, 512 MB). Raise to require more free RAM before starting, or lower to start tighter |
| `--run-mem-floor-mb MB` | override the mid-run watchdog free-RAM floor (`DGXQ_RUN_MEM_FLOOR_MB`). Rejected below `DGXQ_RUN_MEM_FLOOR_MIN_MB` (default 1024 MB) unless admin passes `--force` (down to 0) |
| `--stack-mem-floor-mb MB` | override the stack cold-start free-RAM floor (`DGXQ_STACK_COLD_START_FLOOR_MB`, default 12288 MB) for this job |
| `--max-mem-mb MB` | optional per-job systemd scope `MemoryMax` cap in MB (default host unlimited or `DGXQ_DEFAULT_JOB_MEMORY_MAX_MB`; rejected above `DGXQ_HARD_JOB_MEMORY_MAX_MB` unless admin passes `--force`) |
| `--force` | admin only on submit: bypass `DGXQ_RUN_MEM_FLOOR_MIN_MB` / `DGXQ_HARD_JOB_MEMORY_MAX_MB` clamps when tuning memory flags |
| `--priority N` | higher runs first (default 0) |
| `--timeout S` | kill the job after S seconds (a per-lane default applies) |
| `--stall-timeout S` | kill the job when its log/progress/GPU util is silent for S seconds. GPU/bench default 40m (`DGXQ_DEFAULT_STALL_TIMEOUT_S=0` disables) |
| `--model NAME` | Ollama model the job needs. Its loaded state is recorded and restored |
| `--bakeoff` | candidate/try-once job: after finish, reclaim models this job used unless pinned or also used by non-bakeoff jobs. **Required** for bake-offs; omit for production studies |
| `--ollama-url URL` | Ollama endpoint on the Spark for `--model` (default `http://127.0.0.1:11434`) |
| `--keep-warm S` | leave `--model` resident S seconds after the job (needs `--model`) so the next job on it does not reload it |
| `--timed` | sample power on a non-bench job (labelled `shared`) |
| `--bench`, `--no-gpu` | the class, above |
| `--bench` clean tree | a bench must name its code. `--cwd` must be a git checkout with no changes and no untracked files, or use `--checkout`. Otherwise the daemon refuses it before queueing (422 `bench refused`). Commit first |
| `--bench-wait S` | bench only: how long to wait for a quiet box (default 600) |
| `--bench-cool-below C` | bench only: wait until GPU temp is at or below C before baselines (also `DGXQ_BENCH_START_TEMP_C`) |
| `--allow-noisy` | bench only: run on a noisy box. The result is always `valid: false`. Never use it for a number you will report. Starts immediately without waiting for quiet |
| `--require-input PATH[:SHA256]` | refuse the job (any lane) unless the file exists and matches the hash. The hash is recorded in the job's provenance. Repeatable |
| `--require-manifest MANIFEST` | refuse the job unless every relative file the JSON manifest names exists under `--manifest-root` (default: the job directory). A bom-eval manifest uses `sets[].files[].path`; a set with `source=fixture` is skipped. A missing file is a 422 before the job queues |
| `--manifest-root DIR` | with `--require-manifest`: the directory those relative paths are read from |
| `--expect-count N` | bench only: `result.json` in `$DGXQ_JOB_DIR` must report N items (`count`, `observed_count`, `n`, `total`, `n_docs`, `n_ok`, or `len(items)`), or the bench is invalid |
| `--after ID[,ID]` | start only after these jobs finish successfully. It is cancelled if one fails. **Overnight fleets: prefer `--after-any`** unless a hard gate is intentional — one root failure otherwise cancels the whole chain |
| `--after-any ID` | start after these jobs reach any terminal state (done/failed/cancelled); not cascade-cancelled on failure |
| `--override-breaker` | submit/retry even if this owner+label hit the circuit breaker (3 same-triage failures in 2h). Fix the cause first when you can |
| `--idem KEY` | a retried submit returns the same job instead of a duplicate |
| `--lease S`, `--max-wait S` | cancel if nobody heartbeats for S seconds, or if still queued after S seconds |
| `--notify` | send the webhook when this job ends, whatever the outcome (the daemon needs `DGXQ_WEBHOOK_URL`). It is on by default for every bench and for any job with a timeout over 10 minutes. `--no-notify` turns it off |
| `--checkout REPO@REF`, `--requirements FILE` | run in a clean checkout of that commit instead of whatever is in a directory. REPO is a path or URL the Spark can read, REF a sha, branch or tag; `REPO#12` is pull request 12. `--cwd` is then a path inside the checkout. `--requirements` (a file in the checkout) builds a virtualenv once, shared by every job with the same file, first on `PATH`. The resolved sha is recorded. A failed checkout or install fails the job at once with `tag: setup_failure` and the reason. Use it for anything you will report, so the number names its code |
| `--script FILE` | upload a local script into the job's staging directory (no `scp`, no `/tmp` copy on the Spark). With no command after `--`, a `.py` runs with `python3` and a `.sh` with `bash`. Use `{staged}/NAME` in your own command to reach it. `--script -` reads stdin and needs an explicit command. The file's sha256 is recorded on the job, and `dgxq retry` replays the same files |
| `--stage LOCAL[:NAME]` | upload any other local file into the staging directory as NAME (default: its basename), repeatable. Names are plain (no slashes). 64 MB in all by default (`DGXQ_STAGE_MAX_MB` on the daemon). `{staged}` in the command is replaced with that directory when the job starts (`$DGXQ_STAGED` / `$DGXQ_STAGED_DIR`) |
| `--checkout-local [DIR]` | run on this machine's code, which need not be pushed: a git bundle of HEAD is uploaded and checked out on the Spark, and uncommitted changes travel as a patch. The record names the base sha and the patch digest. Untracked files are not uploaded (the client says how many). Use it to test local edits; use `--checkout` for committed code you will report |
| `--allow-dirty` | with `--checkout-local`: run even with uncommitted changes. A bench is then marked invalid (`dirty_checkout`). Without it, a bench with uncommitted changes is refused before it queues |
| `--stack-env-file PATH` | with `--needs-stack`: the env file docker compose reads for the stack's `${VARS}` (what a checkout's `.env` would give). With `--checkout` the path is inside the checkout |
| `--bench-fail-fast` | bench only: fail at once if the box is not quiet, rather than waiting for it. Without `--bench-wait`, a bench already fails at once when nothing dgxq runs or holds could free the box (an unmanaged stack or process is the cause); say `--bench-wait S` to wait for it instead |
| `--needs-stack COMPOSE_FILE`, `--stack-project NAME`, `--stack-wait S` | the job needs this compose stack up. dgxq runs `docker compose up -d --wait --no-build` first (waiting up to S seconds, default 300) — image builds never claim the GPU lane. If images are missing, preflight refuses with a hint to `dgxq stacks build PROJECT --file COMPOSE` (light/off-GPU). Opt-in `--stack-build` only when you must build during up. Then runs your job, saves container logs (`containers/*.log`) into `$DGXQ_JOB_DIR`, and takes the stack down afterward only if dgxq started it and no other queued or running job needs it. A fully-up stack that was already running is used and never stopped. A **partly-up** stack is **refused** by default (`setup_failure`) so overnight jobs do not inherit a half-up `rerank`/`ollama`. With `--checkout` the file is a path inside it. A bench is not made noisy by its own stack. Do not run `docker compose up` yourself for a job |
| `--stack-build` | with `--needs-stack`: allow `compose up` to build images during acquire (still capped by `--stack-wait`). Prefer `dgxq stacks build` off the GPU lane instead |
| `--stack-recreate` | with `--needs-stack`: tear the project down first, then bring it up fresh (clears partial stacks and refreshes NVIDIA runtime mounts). Prefer this over hand-rolled `compose down` light jobs |
| `--allow-partial-stack` | with `--needs-stack`: keep the old warn-only reuse of a partly-up stack. Do not use for overnight benches |
| `--preset privacy` | fills `--needs-stack docker-compose.privacy.yaml`, `--stack-project plato-privacy`, `--stack-wait 900`. Recovery path for NVML/partial: `dgxq stacks recreate plato-privacy --file docker-compose.privacy.yaml` or submit with `--stack-recreate` |
| `--collect CONTAINER:PATH` | copy this file out of a container or compose service into `$DGXQ_JOB_DIR/collected/` before teardown (repeatable). Read it afterwards with `dgxq artifacts <id> --cat PATH` |
| `--resumable`, `--max-attempts N` | requeue at the front if lost to a daemon restart or host reset (default 3 attempts) |
| `--no-check` | skip the preflight. By default a submit checks that the program exists, a shell script parses, a Python script parses and its top-level imports can be found, the `--cwd` exists on the Spark, and a laptop-only path (`/Users/...`) is not used. A job that fails the check is never queued: exit 2, or a 422 with the problems. `--check` is still accepted and is the default. Use `--no-check` only when you know the check is wrong |
| `--no-crash-loop-guard` | disable the container crash-loop watchdog for this job. By default, if a container created or restarted during a job hits 3 restarts dgxq raises a `container_crash_loop` alert, and at 8 restarts (`DGXQ_CRASH_LOOP_RESTARTS`) it auto-fails the job and tears down the crash-looping container |
| `--no-notify` | do not send the webhook even when the default would (benches, long jobs) |
| `--json` | print the job record as JSON |
| `--wait` | on `submit`, stream and exit like `run` |

Provenance is recorded for you on every job (`metrics.provenance` in `dgxq show`, and a section in `dgxq report`): git sha, branch and dirty flag with a hash of uncommitted changes, GPU driver, CUDA, kernel and Ollama versions, the model's digest, input hashes, and the images of running containers. Environment variable names are kept, never values. Run benchmarks from a clean commit: a dirty run's sha does not identify its code, and `dgxq compare` says so. It also warns when two jobs differ in code, model digest, driver or data.

Stage timers: call `dgxq stage load`, `dgxq stage decode` ... at the points you want timed. When the job ends, `dgxq report <id>` shows each stage's time and share, and, for `--timed` and `--bench` jobs, its average and max power, energy, and peak RAM taken from the box. Without the client, append `{"stage": "load", "ts": <epoch seconds>}` as a line to `$DGXQ_STAGE_FILE`. Use stages on every benchmark: "decode took 80% of the run at 150 W" is the finding, not the total.

Inside a job these are set: `DGXQ_PROGRESS`, `DGXQ_WORKTREE` and `DGXQ_CHECKOUT_SHA` (with `--checkout`), `DGXQ_JOB_ID`, `DGXQ_RUN_ID`, `DGXQ_LABEL`, `DGXQ_PROJECT`, `DGXQ_JOB_DIR` (write results and artifacts here), `DGXQ_STAGE_FILE`, `DGXQ_ATTEMPT`, `DGXQ_STAGED_DIR` (with `--script` or `--stage`).

## Before you start

1. `dgxq status --brief`. If it says `held`, a person has the box. Do not submit around it. Tell the user, or `dgxq wait-free`.
2. For a benchmark, run `dgxq doctor`. Do not start if it reports a foreign GPU user or an unhealthy box without telling the user.
3. Do not start verification on the Spark while a benchmark is running. Use `dgxq free` and wait.
4. Add `--check` to a submit so a job whose directory, command, inputs, model, compose file or repository is not there is refused now, with the list of problems, instead of failing after the queue wait. `--dry-run` runs the same check, prints it, and queues nothing. A path from your laptop is the usual cause: use `--checkout` so the code is on the Spark.

An Ollama process that holds GPU memory while Ollama has no model loaded is an orphan. It counts as foreign GPU use (exit 21, `FOREIGN GPU use: orphaned ...`), `dgxq models` marks it `ORPHAN`, the janitor raises an `orphan_runner` alert once, and a bench will not start beside it. dgxq never stops it. Tell the user, and they stop it (`sudo kill PID`). The rule waits `DGXQ_ORPHAN_GRACE_S` (default 300 s) so a model that is loading is not blamed, and it is silent while any model is resident.

A GPU process in a compose stack that a running gpu or bench job holds (for example `embed` or `rerank`) is that job's own, not foreign. A stack held only by a light job is foreign (exit 21).

Free/busy exit codes (`free`, `wait-free`, `status --brief`): 0 free, 20 busy (a queue job is running), 21 foreign GPU use (something outside the queue holds the GPU), 22 held, 23 unknown (`nvidia-smi` unreadable), 24 reserved (an active reservation holds the GPU), 124 `wait-free` timed out.

## Read the result

- Exit code of `run`, `wait`: 0 done. A failed job returns the job's own exit code (or 1). 124 timed out, 125 lost (host reset, or a `--bench` run that a daemon restart interrupted; other jobs survive a daemon restart), 130 cancelled.
- Client codes: 2 usage, 66 no such job, 69 daemon unreachable, 70 daemon error, 75 rate limited or over quota, 77 token missing or not allowed, 78 daemon older than this client.
- A failed job prints `why:` and `try:` lines when the log makes the cause plain (a missing package, a missing file, out of memory, a port in use, a full disk, a service that is down, a partial stack, NVML/CPU fallback, a setup that died within seconds). It is in `show --json` / `last --json` as `triage: [{kind, summary, hint}]`, and in `dgxq digest`. Fix that cause. Do not just resubmit.
- `dgxq show <id>`: read `state`, `reason`, and `metrics`. For a bench, read `valid` and the reasons before reporting. Power fields: `avg_power_w`, `max_power_w`, `avg_busy_power_w`. Finished jobs include a disk warning / `notes` that data can be deleted—pull then `forget`.
- Every finished `run` / `wait` / `session end` prints a footer: pull or return what you need (`artifacts --pull`), then `dgxq forget <id>`.
- Report, with every local benchmark: tokens per second, busy watts, and tokens per second per watt. Keep queue wait separate from run time. For a 122B model, record stack up unloaded, model resident idle, and the decode.
- For a benchmark, pass `--require-input` for every dataset and `--expect-count` for the size of the full set. Never report a subset as the result.
- After you have the numbers and files you need, `dgxq forget <id>` so overnight fleets do not fill the shared disk.

## Reliability for long or unattended work

- `--idem <key>` on a submit that may be retried, so a network blip never queues it twice. Use a stable key such as the label plus the git sha.
- `--lease 120` on a detached `submit`: the job is cancelled if nobody runs `dgxq heartbeat <id>` for 120 seconds. `run` heartbeats for you while attached.
- `--max-wait 3600` so a job does not sit in the queue forever and then start long after you stopped caring.
- A time limit is not final. When a job turns out to be longer than you estimated, ask for more before it is killed, because a job stopped at its limit loses its work: `dgxq extend <id> --by 2h --reason "318 files, not 200"`. `dgxq status` shows `limit 7h00m, 4h46m left` on a running job and flags it when its progress says it will not finish in time (report progress with `dgxq progress`). The queue also raises a `timeout_expiring` event (see `dgxq events`) before a job hits its limit. Ask for what you need, not the maximum: an owner may set at most `DGXQ_MAX_TIMEOUT_S` (default 48 h), and past that the admin has to do it.
- A queued job that has become urgent, or one that can wait, is re-ranked with `dgxq priority <id> 3` or `--by -2`. Priority also rises by itself as a job waits (`status` shows `effective N`). Owners may set at most `DGXQ_MAX_PRIORITY` (default 10), and every change is recorded on the job with who asked and why. Do not use it to jump ahead of other people's work without a reason.
- `--resumable` only if the job checkpoints itself. Inside a job dgxq sets `$DGXQ_JOB_DIR`, `$DGXQ_ATTEMPT`, and `$DGXQ_CHECKPOINT` (`$DGXQ_JOB_DIR/checkpoint.json`). Write progress with `dgxq progress --checkpoint KEY=VALUE` (or merge JSON into that file). On requeue the same job dir keeps the checkpoint — the app must read it. Benches stay non-resumable for validity.
- Hard `--after <id>` is a **strict success gate** only (cancels waiters if a dependency fails). Do **not** use it to chain overnight fleets — that is how jobs wait hours then die cancelled. Prefer `--after-any` for soft order.
- The client retries transient network errors itself (`DGXQ_RETRIES` to tune it).

## Cleanup is the queue's job, but do not rely on luck

When a job ends, however it ends, dgxq stops every process the job started (even daemonised ones that left the process group), unloads the models the job loaded, stops and removes containers it created (and stops containers it only restarted), then verifies RAM, GPU processes, and models. Anything left raises a `residue_left` alert in `dgxq events`. A `gpu` job starts only after idle models are unloaded, so it gets the GPU memory to itself.

So:
- A job cannot leave a server running on purpose. Do not start a daemon or submit a detached `sleep` job to keep containers alive.
- For multi-step interactive workflows against a stack, use `dgxq session start --needs-stack ... --idle 3m --ttl 20m --wait`, run steps with `dgxq session exec <id> -- <cmd>`, and finish with `dgxq session end <id>`. If the work is not GPU work and needs to stay up for hours, use a held session (below).
- For post-job results and failure logs after teardown, read `dgxq artifacts <id>` and `dgxq artifacts <id> --cat containers/<service>.log` (or pass `--collect SERVICE:/path/in/container`).
- To keep a model warm for the next job, use `--keep-warm S` on the job, or `dgxq pin <model>` for a long session. Unpin your own pins when done.
- Restore the model to unloaded if the run found it unloaded. Stop privacy containers only when your run started them.

## Containers do not outlive the job

dgxq removes every container a job starts when the job ends. That is a design limit, not a bug. Plan the job around it:

1. **Extract inside the job.** Everything you need (results, metrics, logs, a database dump, a screenshot) must be copied to `$DGXQ_JOB_DIR` or a bind-mounted directory before the job exits. Read it afterwards with `dgxq artifacts <id>` and `dgxq artifacts <id> --cat PATH`.
2. **Declare what to copy.** `--collect CONTAINER:PATH` copies a file out of a container before it is removed. dgxq also saves `containers/<service>.log` and `containers/ps.json` on its own.
3. **One purpose per job, or use a session.** Bring up, test, extract and stop in one job. If the next step depends on what you see, use a session so the stack stays up between turns, and run `docker cp` (or any extraction) as a `session exec` step before `session end`.
4. **Never keep containers alive with a `sleep` job.** It blocks the lane, is lost on cancel or deploy, and dgxq tells you so when you submit it. Use a held session.
5. **Do not run tests that recreate a stack you need.** A force-recreate of a live stack ends your own evidence.
6. **Release when you are done.** `dgxq session end <id>` frees the slot, saves the logs, and prints the way to the report.

A submit that starts containers with no `--needs-stack`, `--collect` or session prints `dgxq: note: ...` on stderr (and `notes` in `--json`). It is advice, not a refusal. When a job removed containers, `dgxq run` and `dgxq session end` list them and point to `dgxq artifacts <id>`.

### Held sessions

A held session is for non-GPU work that has to stay up until you release it, such as a stack you drive over many turns.

```bash
dgxq session start --hold --reason "airflow dag live test" --cwd /home/prateekt/plato --ttl 4h --timed --wait
dgxq session exec <id> -- <command>          # each step is timed and, with --timed, has power
dgxq session exec <id> --shell 'docker cp web:/app/out.json "$DGXQ_JOB_DIR/"'   # extract before you end
dgxq session end <id>                        # release it; then read dgxq report <id>
```

- It uses its own slots (`DGXQ_HOLD_CONCURRENCY`, default 3), not a light slot, and the GPU stays free for other jobs. A queued bench does not wait for it, and no step starts while a bench runs.
- `--reason` is required and shows in `dgxq status` as `HELD until released (reason, time left)`, so everyone knows who has it and why.
- Limits: `--ttl` default 4 h, at most 12 h (`DGXQ_SESSION_HOLD_MAX_S`); two held sessions per owner (`DGXQ_SESSION_HOLD_MAX_ACTIVE`). A `hold_expiring` event and a note after `session exec` warn before it ends. There is no extend: extract, end, and start a new one.
- `dgxq report <id>` shows a Steps table with each step's time and exit code, and the stage table shows time and power per step. Results and metrics are part of the job: read them there.
- Activate handoff keeps held/open sessions across a deploy (0.16+). Still extract anything you need before you ask for a deploy if you are unsure of the daemon version. A when-idle deploy waits only for **running=0** (0.18+); queued jobs survive activate.
- A held session does not run a GPU job. For GPU work use a normal session or a job.

## Etiquette

- Always set `-l`. Use `--priority` sparingly. Interactive work for the user can be higher than background evals.
- A person can `dgxq hold --for 2h --reason "demo"`. While held, nothing new starts and your submits are kept. You do not release someone else's hold. If the user asks you to take the box, use `dgxq hold --for <duration> --reason <why>` and `dgxq hold --release` when finished.
- Be gentle with `pin`. A pinned model uses RAM that other jobs need.
- GB10 has no system power rail and refuses `nvidia-smi -pl`. dgxq never changes a power cap, and neither should you. Record the refusal if it appears.
- Cancel only your jobs; **forget** only your finished jobs. Prefer freeing disk with `dgxq forget` when your analysis is done—do not leave TB of overnight artifacts for the janitor.

## Troubleshooting

| Symptom | Likely cause and what to do |
|---|---|
| exit 78, "does not support --bench" (or similar) | the deployed daemon is older than the client and would ignore the flag. Nothing was queued. Tell the user the queue needs its rollout. Ask before substituting `--timed`, which is not an isolated benchmark, and if the user agrees label the result shared and not a valid benchmark |
| exit 69 | daemon unreachable. Check Tailscale, then Desktop watchdog status (`ssh cyborg-one '~/.local/bin/dgxq watchdog status'`, or `~/.config/dgxq/watchdog_status.json` on `cyborg-one`; if `recovering`/`cycling`, wait). Else `ssh dgx-spark systemctl --user status dgxq`. Tell the user. Do not run GPU work directly. After recovery, do not `retry --mine --failed` wholesale while `retry_blocked` is set; see `ssh cyborg-one '~/.local/bin/dgxq watchdog status'` |
| exit 77 | token missing or not allowed. See Credentials. Do not print it |
| exit 75 | rate limited or over quota. Wait and retry, or cancel your own queued jobs |
| `job_lost` / daemon Watchdog timeout | 0.19+: job threads refresh `last_tick` during `wait_for`, `WatchdogSec=300`, and jobs prefer a transient user systemd scope so RSS is not the dgxq.service cgroup. If it still happens, check `journalctl --user -u dgxq` for OOM/watchdog and tell the user |
| job stays `queued` | `dgxq status` / `--brief`: held, **DRAINING/PAUSED (admit blocked)**, a bench ahead, thermal guard, sticky `BROKEN stack …`, or a crash-loop quarantine (needs the user: `ack-boot`). If doctor says stuck draining, a person must `dgxq resume` |
| instant `stack_cascade` cancel / 422 stack broken | sticky break from an older stack failure — fix host contract (`stacks check`), then `unblock` / recreate; `stacks build` alone does **not** clear broken |
| 409 label breaker / label inflight | same label **or rename** (`-v2`/`-r2`) / same fingerprint failed too often — fix cause; `--override-breaker` once; renaming does not dodge |
| hard `--after` refused on GPU/bench | pass `--strict-after` only for a real success gate; overnight fleets use `--after-any` |
| bench `valid: false` | read the reasons in `dgxq show`. SW thermal alone needs ≥5% (0.21); HW throttle / foreign / swap still invalidate. Mid-run contamination aborts. Do not report invalid |
| `host contract` / `stack_mount_missing` / missing mmproj | env/volume file missing — set `VISION_LLAMA_MMPROJ_BLOB=sha256-…` (blob must exist in `plato-privacy_ollama-models`); leave `VISION_LLAMA_MMPROJ` empty or point at a mounted path. Host GGUF lives at `~/bom-eval/models/mmproj-*.gguf` — copy into the volume blob if missing. Do not recreate under low RAM |
| forget refused: pinned | pull artifacts first, then `forget --force --i-pulled`; bulk `--mine` skips pins |
| `residue_left` alert | `dgxq events`. Report it to the user with the job id |
| job `lost` (125) | host reset, or a `--bench` run interrupted by a daemon restart (other jobs are adopted and carry on). Resubmit, or use `--resumable` for long jobs |
| job fails in seconds | setup failure: check `dgxq logs <id>` for cwd, venv, or binary problems |
| `bench refused: box not quiet` | `dgxq why-busy` names the holder. Wait (`--bench-wait S`), or use `dgxq reserve` if you own the window. Do not `--allow-noisy` a number you will report |
| `bench refused` for a checkout | commit or stash the changes, or pass `--checkout`. A bench cannot run from a dirty directory |
| `a bench needs a clean tree` with `--checkout-local` | commit the changes first. `--allow-dirty` runs it, but the result is invalid |
| `Authentication failed` or `Repository not found` on a checkout | the Spark has no credential for that repo. Use `--checkout-local`, or put a mode-600 read-only token in `~/.config/dgxq/github_token` on the Spark. `dgxq doctor` checks the mode and never reads the token |
| a dataset file is missing under the job directory | the path is relative, so it is not a laptop path. Pass `--require-manifest` (and `--manifest-root` when the files are not in the job directory) so the next run is refused before it queues |
| `box not quiet`, with no queued or running job and no hold to free it | an unmanaged stack or process holds the box. Find it with `dgxq why-busy`; wait for it with `--bench-wait S` if it will end |
| `exit 75` from `dgxq wait --slice` | the job is still running. Not a failure: run the same wait again |
| `THERMAL` hold or `[THERMALLY PAUSED]` in `dgxq status` | run `dgxq doctor` to see separate `gpu=` (high 85 C) vs `acpi=` (high 98 C) readings and `mode`. Default `DGXQ_THERMAL_MODE=gate` holds new GPU/bench starts only and never pauses running or `--no-gpu` jobs; opt-in `pause` auto-releases if pausing fails to cool the tripped sensor |
| `dgxq doctor` flags container Ollama `vram` (`size_vram=0`) or NVML failure | an Ollama container lost GPU access and is running models on CPU. Jobs with `--needs-stack` fail fast as `setup_failure` with triage `nvml_container`. Recreate: `dgxq stacks recreate PROJECT --file COMPOSE` (or submit with `--stack-recreate`) **only when RAM has headroom** (hard rule 12). Do not invent a light `compose down` job |
| doctor memory failing / available near run floor | do not cold-recreate a large privacy MVP stack; `stacks unblock` if sticky, wait for free RAM, then recreate. Cold recreate under pressure has caused unclean boots |
| `setup_failure` / triage `stack_partial` | a partly-up compose stack was refused. Recreate it, or pass `--stack-recreate` on the next submit. `--allow-partial-stack` is the escape hatch only |
| `artifact path not found` / empty `artifacts` | the job dir was already forgotten or reclaimed by age/size caps; nothing to recover on the Spark. Pull earlier next time; `show`/`report` may still have slim metrics |

## Overnight / MVP fleet recipe

Most overnight “invalid benches” are **failed jobs** (app/schema/`/tmp`/certs) or cascade cancels — not power sampling lying.

**Do not thrash.** The label breaker refuses after **3 same-family** failures **or 4 any-kind** failures in 2h. A second concurrent submit of the same label is refused (one `refuse_submit` path; bulk retry honors inflight + stack_broken). Renaming `foo-v2`…`v5` is not a fix. Sticky `stack_broken` **refuses submit** (422) until `stacks unblock` / recreate — including after unload-fail / huge RAM residue on a stack-backed job (0.17). `--override-breaker` is audited; do not make it a habit. Hard `--after` on GPU/bench needs `--strict-after`; overnight fleets use **`--after-any` only**. Destructive `stacks down/recreate/build/unblock` need the admin token. Job/session logs and session list are owner-gated.

```bash
dgxq status --brief && dgxq doctor --json   # must NOT say DRAINING/PAUSED; doctor control must be open
# Pre-build images OFF the GPU lane; smoke env BEFORE the exclusive bench:
dgxq stacks build plato-privacy --file docker-compose.privacy.yaml
# soft order only: --after-any so one failure does not cancel the fleet; add --max-wait on long queues
id1=$(dgxq submit --bench -l night-a --preset privacy --cwd ~/plato --after-any ... --max-wait 7200 -- python3 ...)
id2=$(dgxq submit --bench -l night-b --preset privacy --cwd ~/plato --after-any $id1 --max-wait 7200 -- python3 ...)
# Inside long BOM loops: dgxq progress / --checkpoint so silent hours are visible
dgxq wait $id1 $id2 --slice 600          # poll in slices; exit 75 means still running
dgxq digest --since 12h --mine           # never-ran vs ran-invalid; repeat_label; hints
# Fix the root cause (schema, paths, certs, stack, ingest ~$ lockfiles) BEFORE retrying.
dgxq stacks unblock plato-privacy        # if sticky stack_broken still blocks new submits
# only if doctor memory is healthy / RAM has headroom (hard rule 12):
dgxq stacks recreate plato-privacy --file docker-compose.privacy.yaml   # if stack_failed / stack_cascade
dgxq retry --mine --failed --match night --dry-run   # see what would queue
dgxq retry --mine --failed --match night             # latest failed per label; needs override-breaker if tripped
dgxq artifacts $id1 --pull ./night-a     # pull or return what you need NOW
dgxq forget --mine --older-than 6h --match night
dgxq disk
dgxq cancel --mine --queued --match night  # abort the rest of your backlog
# deploy when nothing is running (queued may remain; drains then activates; must leave control open):
# deploy/push.sh --activate --when-idle
```

## Where dgxq is

- Mac: `~/.local/bin/dgxq`, configured for `http://spark-a75c.tailac2de5.ts.net:7878` over the tailnet.
- Desktop (`ssh cyborg-one`): `~/.local/bin/dgxq` and `systemctl --user status dgxq-watchdog` (Tapo plug + recovery watchdog host; logs in `~/.local/state/dgxq/`, status in `~/.config/dgxq/watchdog_status.json`).
- Spark (`ssh dgx-spark`): `~/.local/bin/dgxq`, using the loopback address. Use the full path, because `PATH` may not include it over ssh.
- Source: `~/Desktop/cursor_proj/dgxq` on the Mac, `~/dgxq` on the Spark. Service: `systemctl --user status dgxq` on the Spark. Human docs: that repo's `README.md` and `docs/`. This skill is the agent command reference.
- The first line of `dgxq status` shows the daemon version. Features need daemon 0.2 or newer, and the client checks this for you (exit 78).

## Credentials

- DGX credentials file: `/Users/tandonp/Desktop/cursor_proj/dgx_creds`
- API keys file: `/Users/tandonp/Desktop/cursor_proj/api_keys.rtf`
- The queue client token is `~/.config/dgxq/token` (or `DGXQ_TOKEN`), with the daemon address in `~/.config/dgxq/url` (or `DGXQ_URL`). On a Mac, `dgxq login` keeps the token in the Keychain, which the client reads before the file.
- Read these only when a command needs them. Never print them, paste them into chat, or copy them into code, rules, plans, or commits. Do not echo a file's contents to check its format.
