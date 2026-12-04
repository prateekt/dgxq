# dgxq

Shared job queue for the DGX Spark. One exclusive GPU slot, priorities, timeouts, per-job logs and power metrics, and an HTTP API reachable over the tailnet. Standard library only (Python 3.9+).

## Use

```bash
dgxq run -l bench --timed -- python editor/spark_bench.py ...   # queue, stream output, exit with the job's exit code
dgxq submit -l bench -- ./job.sh                                # print the job id
dgxq wait 12            # stream output until the job ends
dgxq status             # running job, queue, recent jobs
dgxq show 12            # full record as JSON, including power metrics
dgxq cancel 12
```

Options: `--priority N` (higher first), `--timeout SECONDS`, `--timed` (nvidia-smi power: `avg_power_w`, `max_power_w`, `avg_busy_power_w`), `--model NAME` (records whether the Ollama model was loaded at start and unloads it afterwards if the job found it unloaded), `--cwd DIR`, `-e KEY=VALUE`, `--shell`.

Queue wait and run time are reported separately on every job.

### Lanes

- `gpu` (default): one job at a time on the GPU.
- `--no-gpu`: CPU or network work (model pulls, lints, downloads). Runs in the `light` lane, up to `DGXQ_LIGHT_CONCURRENCY` (default 2) at once, and may overlap a GPU job.
- `--bench`: a strict benchmark. Nothing else runs while it is queued or running. Before the run it unloads other models, waits for a quiet GPU and a quiet CPU, then takes baselines (unloaded, then warm plus resident). Power, runtime, RAM and performance are sampled to JSONL. A run that sees a foreign GPU process, a thermal throttle or swap growth is marked invalid in `metrics.bench` rather than killed. Options: `--allow-noisy`, `--bench-wait SECONDS`, `--expect-count N`, `--require-input PATH[:SHA256]` (repeatable).

`dgxq status` shows every running lane.

### Operator commands

```bash
dgxq doctor            # GPU health, foreign GPU users, memory, swap, disk, Ollama residency, pins; exit 1 if not ready
dgxq events            # recent unloads, alerts, adoption and retention (--all adds job_finished and queue_empty)
dgxq last              # my last finished job: outcome, run and wait time, power, bench verdict (-n N, --all)
dgxq digest --since 8h # what happened while you were away (--since last with --mark, --mine, --json)
dgxq pin MODEL         # keep MODEL resident: the janitor will not unload it (--url for another endpoint)
dgxq unpin MODEL
dgxq pins
```

`doctor`, `events`, `pins`, `status`, `last` and `digest` take `--json`. `show` always prints JSON.

### Provenance

Every job records what it was produced from in `metrics.provenance` before it starts: the git state of its `--cwd` (sha, branch, a dirty flag, and a hash of the uncommitted diff, so two dirty runs on one commit can still be told apart), host facts (GPU, driver, CUDA, kernel, Ollama version, Python, dgxq version), the digest of the `--model` as Ollama reports it (a model re-pulled under the same name gets a new digest), the sha256 of every `--require-input`, and the images of the containers running at the time. Environment variable names are recorded and values never are. `--require-input` is enforced on every lane: a missing file or a hash mismatch refuses the job. `dgxq report` prints the section, and `dgxq compare` warns when code, model digest, driver, or input data differ between two jobs, or when either ran with uncommitted changes.

### Managed workspaces

`--checkout REPO@REF` (or `REPO#N` for pull request N) runs the job in a clean checkout of exactly that commit, so nobody has to `git pull` on the shared box and hope. dgxq keeps one bare mirror per repository (`repos/`), fetches it when a job asks, resolves the ref to a full sha, and adds a detached `git worktree` for the job (`work/<job id>/`). `--cwd` is a relative path inside it. The job gets `DGXQ_WORKTREE` and `DGXQ_CHECKOUT_SHA`, and `metrics.workspace` and the report name the repository, ref, sha and setup time. With `--requirements FILE` a virtualenv is built from that file once, keyed on the file's contents and the Python version, kept in `venvs/`, and put first on `PATH`; later jobs with the same file reuse it, and a failed build leaves nothing behind.

A repository that cannot be cloned, a ref or pull request that does not exist, a missing directory or requirements file, or a failed install fails the job immediately with `tag: setup_failure` and the reason; setup happens before the job is measured, and its time is `phases.setup_s`. Worktrees are removed after `DGXQ_WORKTREE_TTL_S` (default 7 days) by the janitor, never while the job is running, and venvs unused for `DGXQ_VENV_TTL_S` (default 30 days). `DGXQ_CHECKOUT_ALLOW` (comma-separated prefixes) limits which repositories may be checked out; repositories and refs that look like git options, transport helpers (`ext::`), or paths outside the checkout are always refused. A URL with a user part and no ref, such as `https://user@host/repo`, must end `@HEAD`. Setting up while a cancel arrives cancels the job before it starts.

### Progress and reservations

A job reports how far along it is with `dgxq progress 42 -m decoding` (or `--done 210 --total 500`, or by writing JSON to `$DGXQ_PROGRESS`). The worker copies the file into the job's record at most once a second; garbage in it loses the progress line, never the run. `dgxq status` shows `[42%, decoding, about 3m left]`, and the ETA for queued jobs uses a running job's own estimate instead of history. The estimate is a straight line from the reported percent, shown only for 1 to 99 percent and only while the report is under 10 minutes old.

`dgxq reserve --for 2h --reason "decoder tuning"` (add `--in 30m` for a later start) books the GPU for an owner. During the window other owners' `gpu` and `bench` jobs stay queued, not cancelled, and the owner's own jobs run as usual; light jobs (downloads, tests) are not held back, and a job already running is never stopped. A job whose label's history says it will not finish before an upcoming window opens waits for it (a job with no history cannot be judged and starts). Windows never overlap. Owners can book up to 12 hours (`DGXQ_RESERVE_MAX_S`) and 3 windows (`DGXQ_RESERVE_MAX_ACTIVE`); an owner token can only reserve for itself; the admin can book up to 7 days for anyone. `dgxq free` reports a reserved box as `reserved`, exit 24, and mentions the next window while the box is still free. A hold (`dgxq hold`) outranks a reservation.

### Usage and energy

`dgxq usage --since 7d --by project` is the ledger of finished jobs: per group, jobs and failures, GPU-hours (gpu and bench lanes; light jobs are counted apart), average queue wait, energy in kWh, and net energy above idle. Energy exists only for jobs that were sampled (`--timed`, `--bench`), so each row shows what share of its GPU-hours that covers, and a job with no power data adds time but never a guessed energy. The idle figure is the median unloaded baseline of the valid benchmarks in the last 30 days (`DGXQ_IDLE_W` overrides it); with none, net energy is reported as not measured rather than zero. Net energy per job is `(average W - idle W) x hours`, floored at zero. `--rate` adds a cost, `--csv` and `--json` export.

### Models and runtimes

`dgxq models` shows what is installed and resident on each Ollama endpoint, whether it is pinned or kept warm, and every process holding GPU memory classified by runtime from its command line: Ollama, vLLM (`--model` or `vllm serve MODEL`), llama.cpp (`llama-server -m`), LM Studio, or other, each with the dgxq job that owns it when its environment carries that job's `DGXQ_RUN_ID`. Cleanup was never Ollama-only: when a job ends, everything carrying its run id is stopped whatever the runtime, including a daemonized server it started. What is new is naming the rest. A GPU process that appeared during the job and belongs to no job is reported in the residue as `vllm (pid 42, 61000 MB, model meta/llama)` rather than as `python3`, and it is still never killed, because it may be a person's.

`dgxq fit MODEL` applies the rule admission uses: a resident model needs no room, otherwise its size must be below available RAM, plus `--extra-mb` for context. `dgxq pull MODEL` queues the download as a `light` job, so it runs beside a GPU job but never beside a bench. It talks to Ollama's HTTP API (no `ollama` binary needed on the job's PATH), logs progress every 5 percent and at least once a minute (a slow layer must not trip the stall watchdog), has a 6 hour limit, and succeeds only when Ollama reports success and lists the model. The endpoint must be one the daemon is configured with, so a pull request cannot aim the daemon at an arbitrary URL.

### Several machines

Each machine that runs a GPU has its own dgxq daemon and queue (the same code, one service per host). A client chooses between them with `dgxq --target NAME ...` or `DGXQ_TARGET`; the registry is `~/.config/dgxq/targets.json` (`dgxq targets add hiren http://hiren:7878 --token-file ~/.config/dgxq/hiren.token`). It records where a token is, a file or an environment variable name, and never the token. `dgxq status --all` asks every target for its one-line state, and a machine that is down is a line in the answer, not an error (the exit code is 69 only when none answered). A named target wins over `DGXQ_URL` and `DGXQ_TOKEN`. A target that is not on this machine receives no local `--cwd` and no local `PATH` or virtualenv: give it `--checkout REPO@REF` with a repository it can read, which also puts every job on a recorded commit. Rolling out a daemon to another host reuses `deploy/push.sh` with `DGXQ_SPARK_HOST` set to that host's ssh alias. The daemon itself targets Linux with systemd, `/proc` and `nvidia-smi`; a Windows host would need a port of the process, power and service handling, which this does not include, so a Windows machine today can be a client of these queues, not a member.

### Stack leases

`--needs-stack COMPOSE_FILE --stack-project NAME` makes the stack part of the job: before the job is measured, dgxq runs `docker compose -p NAME -f FILE up -d --wait` (so it is healthy, within `--stack-wait`, default 300 s), and the job's snapshot is taken after, so the stack's containers are part of the baseline and the reaper never mistakes them for the job's. The owner of a stack is the stack, not a job. Job A starts it, job B joins, A ends and leaves it for B, and the last one out takes it down, but only if dgxq started it and no queued or running job still needs it. A stack already running when the first job asked (a person's own) is used and never stopped; a partly running one counts as someone's too. If a running job holds the stack from a different compose file, a job asking for another file is refused rather than given the wrong code. A stack that fails to come up is removed again and the job fails with `tag: setup_failure` and docker's own message. A bench that asks for a stack is not made noisy by it; any other stack still is. Ownership lives in `stacks/<project>.json` under a lock, so two jobs starting together bring it up once. The janitor takes down a stack dgxq started that nothing needs (a cancelled queue entry, a daemon that died), except while a bench runs. `dgxq stacks` lists them.

### Stage timers, reports and comparisons

A job marks where it is with `dgxq stage load`, `dgxq stage decode`, and so on (or appends `{"stage": ..., "ts": ...}` lines to `$DGXQ_STAGE_FILE`, which every job has). Each stage runs from its mark to the next one, and the last to the job's end. When the job finishes, `metrics.stages` has one row per stage: time and share of the run, and, for `--timed` and `--bench` jobs, average and max power, energy, and the most RAM taken from the box (how far available memory fell below what it was when the job started). A stage with no sample in its window reports no power rather than a guess.

```bash
dgxq report 44          # markdown: time, power, energy, stage table, bench validity, cleanup, last output
dgxq compare 44 51      # B minus A for time, power, energy and RAM, per-stage change, and fairness warnings
dgxq history nightly    # every run of a label, the latest against the median of the earlier runs
```

`compare` warns when a number is not a fair comparison: a job that did not finish, an invalid benchmark, a shared-box measurement, or two different models. A change under 5% is not called better or worse.

### Notifications

Every job end records a `job_finished` event (`done` and `cancelled` info, `failed` and `lost` warn), and the last job to leave records `queue_empty`. Two time-based events come from the scheduler: `hold_expiring` (a hold has `DGXQ_HOLD_WARN_S` seconds left, default 600) and `lane_stuck` (a job has waited `DGXQ_STUCK_S` seconds, default 300, with nothing running and no hold, pause or `--after` dependency in the way). Each fires once per cause.

Set `DGXQ_WEBHOOK_URL` on the daemon to deliver them. The webhook gets every alert event, the end of any job submitted with `--notify`, and any kind listed in `DGXQ_WEBHOOK_KINDS` (comma separated, `*` for all). `DGXQ_WEBHOOK_FORMAT=json` (default) posts `{"text": "<one line>", "event": {...}}`, which Slack and Mattermost incoming webhooks accept. `text` posts the one line with `Title` and `Priority` headers, which ntfy accepts. Delivery runs on a background thread and is never retried.

`dgxq digest` is the pull side: outcomes by owner, failures with their last output line, how many benchmarks were valid and why the others were not, measured energy, and the alerts that need a look. `--since last --mark` gives "since I last looked".

### Controls and self-protection

```bash
dgxq pause              # stop starting new jobs; running jobs continue
dgxq drain --wait       # stop starting new jobs and block until the box is empty (use before a deploy)
dgxq resume             # start new jobs again
dgxq ack-boot           # clear a crash-loop quarantine after checking the host by hand
```

- The supervisor restarts the worker thread if it dies and hands it the running jobs, so a crash in the scheduler does not orphan a GPU job.
- `/healthz` reports `worker_alive`, `last_tick_age_s` and the queue control state, and returns 503 when the worker is not ticking. The systemd unit uses `Type=notify` and `WatchdogSec=120`, so systemd restarts a daemon that stops reporting.
- The database is backed up once a day to `backups/` (newest `DGXQ_BACKUP_KEEP`, default 7). If `queue.db` fails its integrity check at start, it is moved aside and the newest backup is restored, with an event recording what happened.

### Agents and owners

- `--idem KEY`: a retried submit with the same key (same owner, within 24 hours) returns the job it already made. Use it for any submit that might be retried.
- `--lease SECONDS`: the client lease. `dgxq run --lease 300` heartbeats while attached, so if the agent dies the job is cancelled, queued or running. A detached `submit --lease` must call `dgxq heartbeat ID` or it is dropped.
- `--max-wait SECONDS`: cancel the job if it is still queued after this long.
- Quota and rate: `DGXQ_MAX_QUEUED_PER_OWNER` (default 50) and `DGXQ_MAX_SUBMITS_PER_MIN` (default 60). Over the limit, the API answers 429 with `Retry-After`.
- Owner tokens: `dgxq owner add NAME` prints a token once. Hand it to that owner as `DGXQ_TOKEN`. It can submit (always as NAME), heartbeat and cancel only its own jobs. `dgxq owner list` and `dgxq owner revoke NAME` manage them. Only the admin token manages owners.
- Every change (any non-GET request) is appended to `audit.jsonl` with who, what, and the outcome.

### Changing a job after it is submitted

A time limit that was wrong at submit time is not final. The owner of a job (or the admin) can change it while the job is queued or running:

- `dgxq extend [ID] --by 2h` adds to the limit, `--to 10h` sets the total (safe to repeat), and `--max-wait 6h` changes how long a queued job may wait. Without an ID it uses `$DGXQ_JOB_ID`, so a job can ask for its own time. A running job's limit can only grow (stopping it is a cancel), and the worker re-reads the limit every second, so the extension takes effect at once. Time spent thermally paused is still not counted against it.
- `dgxq priority ID N` or `--by N` re-ranks a job that is still queued, and prints its new queue position. The queue is ordered on every tick, so the change applies to the very next start. `dgxq status` shows `(effective N)` when waiting has raised a job above the priority it was given (aging, `DGXQ_AGING_S`).
- `dgxq status` shows the limit on a running job (`limit 7h00m, 4h46m left`) and, when the job reports `dgxq progress`, warns when it will not finish in time. `--json` has `timeout_s`, `timeout_remaining_s` and `timeout_at_risk`.
- Before a job hits its limit the worker raises one `timeout_expiring` event (`warn`, with the job, the time left and its progress, and the command to extend). It fires `max(DGXQ_TIMEOUT_WARN_S, a tenth of the limit)` early (default 15 minutes, never more than half the limit) and again for a new limit after an extension. Send it to the webhook with `DGXQ_WEBHOOK_KINDS=timeout_expiring`.
- Limits: an owner may set a limit up to `DGXQ_MAX_TIMEOUT_S` (default 48 h), a priority up to `DGXQ_MAX_PRIORITY` (default 10; lowering is always allowed), and change one job `DGXQ_MAX_AMENDMENTS` times (default 20). The admin token can pass `--force` to go beyond the first two. A session has a ttl, not a timeout, and is not extended this way.
- Every change is stored on the job (`metrics.amendments`: who, when, from, to, why, newest 20) and logged as a `job_amended` event, and `dgxq retry` copies the extended limit.
- API: `POST /v1/jobs/ID/amend` with `timeout` or `extend_by` (seconds), `priority` or `bump`, `max_wait`, `reason`, and `force`. The daemon advertises the `amend` capability, so an older daemon is refused by the client (exit 78) rather than ignoring the request.

### Agent ergonomics

- `--after ID[,ID]` (repeatable): start only after those jobs finish. If one ends failed or cancelled, the dependent job is cancelled with the reason. A missing id blocks the job too.
- `--json` on `submit`, `cancel`, `heartbeat`, `list`, `search`, and `artifacts` prints stable JSON for agents to parse.
- `dgxq list [--state S] [--match TEXT] [-n N]` and `dgxq search TEXT`: find jobs by state, label, command, or project.
- ETA: `dgxq status` shows `eta ~` for each queued job, from the median run time of the same label in history (or the same lane when there is no history).
- Artifacts: a job writes results into `$DGXQ_JOB_DIR`. `dgxq artifacts ID` lists the files and sizes. Retention removes them with the job directory.
- Retries: reads, heartbeats, cancels, and submits that carry `--idem` are retried with backoff when the daemon is briefly unreachable (`DGXQ_RETRIES`, default 3).
- Exit codes: 0 done, 1 failed, 124 timed out, 125 lost, 130 cancelled. Client conditions: 2 usage, 66 no such job, 69 daemon unreachable, 70 daemon error, 75 rate limited or quota reached, 77 token missing or refused.
- Free or busy: `dgxq free` prints one line and exits 0 when the GPU is free, 20 when a queue GPU or bench job runs, 21 when a foreign GPU process is on it, 22 when a person holds the box, and 23 when `nvidia-smi` is unreadable (never treated as free). `dgxq wait-free [--timeout S]` blocks until free (exit 0) or exits 124 on timeout. `dgxq status --brief` prints the same line and exits with the same code. Light (no-GPU) jobs do not make the box busy. A GPU process inside a compose stack that a running gpu or bench job holds (for example the privacy stack's `embed` and `rerank`) is that job's own and is not foreign; a stack held only by a light job is foreign. `--json` gives the full report.
- Memory fit: a submit with `--model` is refused by the worker when the model cannot fit in available memory. A model already resident needs no room.
- Monitoring: `GET /metrics` (Prometheus text, needs the token) and `GET /dashboard` (HTML; enter the token in the page). Set `DGXQ_WEBHOOK_URL` to receive every alert-severity event as a JSON POST. Delivery runs on a background thread and failures are logged, not retried.

### Cleanup and retention

- The janitor unloads an Ollama model that a job left resident, after `DGXQ_JANITOR_GRACE_S`, and only when no job is running. Pinned and keep-warm models are never unloaded.
- A job's reaper also stops and removes containers it created, and defers anything another running job may own (the janitor removes those once the box is idle).
- Retention runs from the janitor every `DGXQ_HOUSEKEEPING_S` (default 3600). Logs and job directories of finished jobs older than `DGXQ_LOG_RETENTION_DAYS` (default 14) are removed. Finished job rows and events older than `DGXQ_DB_RETENTION_DAYS` (default 90) are removed. Queued and running jobs are never removed.

### Nothing outlives a job

When a job ends, by any path (done, failed, timeout, cancel, lost, daemon restart), the reaper stops everything it started, and verifies the result:

- **Processes.** Each run gets a unique `DGXQ_RUN_ID` in its environment. Children inherit it, and it survives `setsid`, `nohup`, and reparenting, so a daemonised server or a backgrounded loader is found and stopped (TERM, then KILL after `DGXQ_REAP_GRACE_S`, default 5). The job's process group is stopped too. No other job's or person's process can carry the id.
- **Models.** Models the job loaded are unloaded and verified. Pinned models, keep-warm windows, models a running job declared, and models that were resident before the job are left alone.
- **Containers.** Containers the job created are stopped and removed, including ones it left exited (`docker rm`, never with volumes). Before teardown (for both `--needs-stack` stacks and ad-hoc containers), `dgxq` automatically saves `containers/ps.json`, tail-capped `containers/<service>.log`, and any `--collect CONTAINER:PATH` files into `$DGXQ_JOB_DIR`, readable afterwards via `dgxq artifacts <id> --cat PATH`. A container that was already there and only restarted by the job (for example `docker compose up` reusing it) is stopped, never removed. The Ollama container is never touched. A container that began after another running job started is deferred: it is recorded in the job's metrics (`deferred_containers`), and the janitor removes it once nothing is running. A stack a queued job still needs is kept.
- **Workflow sessions.** For multi-step interactive workflows that need containers to stay up across agent turns, use `dgxq session start --needs-stack ... --idle 3m --ttl 20m --wait`, run steps with `dgxq session exec <id> -- <cmd>`, and close with `dgxq session end <id>`. Sessions queue in the same GPU lane as jobs and benches, enforce strict idle and TTL caps so a crashed agent never leaks the box, and save container logs before tearing down.
- **Held sessions.** For non-GPU work that must stay up until the agent releases it, use `dgxq session start --hold --reason TEXT [--ttl 4h] [--timed]`. A held session has no idle close, uses its own slots (the queue and the GPU keep running, a bench does not wait for it), is shown as `HELD until released` in `dgxq status`, and is capped at 12 h and two per owner. Every step is timed and `dgxq report <id>` lists steps, time and power. Containers still do not outlive the session, so extract results with `session exec` before `session end`.
- **Containers do not outlive a job.** dgxq removes the containers a job starts when it ends. A submit that starts containers without `--needs-stack`, `--collect` or a session prints a note, and a job that had containers removed lists them with the way to their saved logs (`dgxq artifacts <id>`).
- **Clean slate.** A `gpu` job starts with the GPU to itself: every idle model that is not its own declared model, pinned, kept warm, or declared by a running job is unloaded first, and the result is in `metrics.clean_slate`. Set `DGXQ_CLEAN_SLATE=0` to turn it off. A `bench` does its own stricter unload in preflight. A `light` job claims no GPU, so it clears nothing.
- **Verification.** After the reap, with nothing else running, the queue compares the box with its start. RAM that did not come back by more than `DGXQ_RESIDUAL_RAM_MB` (default 4096, after up to `DGXQ_RESIDUE_SETTLE_S` seconds for the kernel to give it back), a GPU process that no job owns, or a model that would not unload raises a `residue_left` alert event (and the webhook, if set). The details are in `metrics.reaper.residue`. A GPU process nobody can tie to a job is reported, never killed.

A job cannot leave a server running on purpose. To keep a model warm, use `--keep-warm SECONDS` (with `--model`) or `dgxq pin`.

### Host safety

- Thermal guard: above `DGXQ_THERMAL_HIGH_C` (default 90) every running job's process group is stopped (SIGSTOP). It resumes below `DGXQ_THERMAL_LOW_C` (default 75). Paused time does not count against the timeout or the stall watchdog, and it is recorded in `metrics.thermal`. A bench that paused is marked invalid. Every reading is appended with fsync to `telemetry/thermal.jsonl`. A missing sensor never pauses anything, and it is reported as an event.
- Unclean boot: if the boot id changed and the previous daemon did not stop cleanly, the host was reset. Two such resets in 24 hours quarantine the GPU and bench lanes (light work still runs) until an operator checks the host and runs `dgxq ack-boot`.
- Resumable jobs: `--resumable --max-attempts N` (default 3 when resumable) requeues a job at the front if a daemon restart or host reset loses it. The job reads `$DGXQ_ATTEMPT` and must checkpoint itself. Bench jobs are never resumed.
- Stack refusal: a bench refuses to run while another compose stack or a standalone container is running, unless it is named in `DGXQ_BENCH_ALLOW_PROJECTS` (comma separated). Ollama containers are the model host and do not count.
- Memory refusal names everything resident on every Ollama endpoint, so it is clear what to unload.
- `dgxq doctor` shows the boot and thermal state and the host guardrail recommendations (advice only; dgxq never applies them).

### Fairness

Queue order is: jobs marked `front` first; then priority, which rises by one level for every `DGXQ_AGING_S` seconds a job waits; then owner round-robin, where the owner with fewer starts in the last 24 hours goes first; then submission order.

### Orphaned Ollama runners

An Ollama runner holding GPU memory with no model loaded is reported, not hidden. `dgxq free` and `status --brief` say `FOREIGN GPU use: orphaned ... (pid N)` (exit 21), `dgxq doctor` lists it under `gpu_users`, `dgxq models` marks it `ORPHAN`, the janitor raises one `orphan_runner` alert per process, and a bench refuses to start beside it. The rule is narrow on purpose: it is silent while any model is resident (a runner cannot be tied to a model), while Ollama cannot be asked, for a process a job owns, for a runner inside a container (the host's Ollama cannot see that container's models), and for a runner younger than `DGXQ_ORPHAN_GRACE_S` (default 300). dgxq never signals an orphan. Stopping it needs a person with the rights to stop a root process.

### Catching mistakes early

`--check` on a submit runs a read-only preflight at the daemon: the working directory exists, the command resolves on `PATH` (or in the job's `VIRTUAL_ENV`), `--require-input` files exist and match their hashes, the `--model` is installed on a reachable Ollama endpoint, the `--needs-stack` compose file exists, and a local `--checkout` repository and ref exist. Any problem refuses the job with HTTP 422 and the full list, so nothing is queued. Remote repositories are never contacted, and a check that cannot be answered (an Ollama that is down) is not reported as a problem. `--dry-run` does the same check, prints it, queues nothing, and exits 2 when there are problems. A job queued with `--check` is checked again when it reaches the front of the queue.

When a job fails, `dgxq/triage.py` reads the failure reason and the tail of the log and names the cause with a fix: `why:` and `try:` lines after `dgxq run`, `triage` in the job record, and a `why` on each failure in the digest. It matches known causes only (missing package, missing file or command, out of memory, port in use, full disk, service down, GPU driver, syntax error, exit 137, and the queue's own refusals) and says nothing otherwise.

## Deploying

The Mac repo is the source of truth. From a clean checkout:

```bash
deploy/push.sh --dry-run     # what would ship, nothing changes
deploy/push.sh               # stage HEAD at ~/dgxq.next on the Spark; the running daemon is not touched
deploy/push.sh --activate    # stage, then swap in, restart, verify, and roll back if it does not come up
```

`--activate` runs `deploy/activate.sh` on the Spark. In order, it refuses while any job is running (a restart ends a job on a 0.1.x daemon), backs up `queue.db` with SQLite's backup API and checks the copy, swaps the staged tree in and keeps the old one at `~/dgxq.prev`, runs `deploy/install.sh` (new unit, restart), and waits for `dgxq status` to report the new version and for `dgxq free` to answer. If that fails it restores `~/dgxq.prev`, reinstalls it, and exits 1; the failed tree stays at `~/dgxq.failed`. Rollback needs no database restore, because the previous code reads and writes the upgraded database. The pre-deploy backup is in `~/.local/state/dgxq/backups/`.

The idle check parses `dgxq status`, which every version has, so the first rollout from 0.1.0 works. The new unit uses `KillMode=process`, so after the first upgrade a daemon restart no longer ends a running job.

## Setup

On the Spark: `deploy/install.sh` (systemd user service, no sudo; needs `Linger=yes`). The daemon listens on 127.0.0.1 and the tailnet address, port 7878, and keeps state in `~/.local/state/dgxq`.

Clients need a URL and token:

- `~/.config/dgxq/url` (default `http://127.0.0.1:7878` on the Spark)
- `~/.config/dgxq/token` (mode 600) or `DGXQ_TOKEN`

The token never goes in a repo, a rule, or chat.

## Notes

- Jobs run as the daemon's user in their own process group. Cancel and timeout stop the whole group. However a job ends, everything it started is stopped, including daemonised processes and containers (see "Nothing outlives a job").
- If the daemon restarts, whether it stops cleanly (`systemctl restart`, a deploy) or is killed, a running job keeps going and the new daemon adopts it. A `--bench` job is the exception: its quiet-box precondition does not survive a restart, so it ends as `lost` and `valid: false`. If the host resets, the job is recorded as `lost`, or requeued when it was submitted with `--resumable`.
- dgxq never changes a power cap. For timed jobs it records what `nvidia-smi` reports for the power limit.
- Anyone running Docker or Ollama directly bypasses the queue. The API executes commands, so keep it on loopback and the tailnet only.

## Agent skill and rule

Cursor agents learn the queue from two files, both versioned here and installed by `agent/install.sh`:

- `agent/skills/dgx-queue/SKILL.md`: the full guide (rules, classes, every command and flag, exit codes, benchmark reporting, reliability, cleanup, troubleshooting). Installed to `~/.cursor/skills/dgx-queue/`.
- `agent/rules/dgx-queue.mdc`: an always-applied rule that makes every agent read the skill before its first DGX action, with a short cheat sheet and the hard prohibitions. Installed to `<project>/.cursor/rules/`.
- `agent/rules/local-power-benchmarks.mdc`: the power and benchmark reporting rule, which defers to the two above.
- `agent/user-rules.md`: text to paste once into Cursor Settings > Rules > User Rules, for projects without the rule file. Cursor keeps user rules in Settings, so a script cannot set them.

```bash
agent/install.sh ~/Desktop/Akube/plato       # skill for this user, rule into the project
agent/install.sh --check ~/Desktop/Akube/plato   # exit 1 if an installed copy is stale
```

Installed files are copies. Run the script again after the docs change. `tests/test_docs.py` fails if the docs mention a command or flag the CLI does not have.

The client checks that the daemon supports what a job asks for. An older daemon ignores flags it does not know, which would turn `--bench` into an unisolated, unmeasured run, so the client refuses with exit 78 and queues nothing. `/v1/status` lists the daemon's `capabilities`.

## Tests

`python3 tests/run_all.py` runs the whole suite in parallel in well under a minute (`-k text` to filter, `-j N` for N workers, `-v` for the slowest tests). The pre-commit hook runs it. Tests run in balanced chunks across the cores, longest first, using the timings of the previous run (`tests/.timings.json`, not committed), so one slow test cannot set the finish time. `python3 -m unittest discover -s tests` still runs everything serially.

The suite covers the unit, integration, bench, lane, resilience, cleanup, housekeeping, upgrade (a real v1 database) and deploy tests against a sandbox (fake `/proc`, `/sys`, `nvidia-smi`, `docker`, and an in-process Ollama). Nothing touches a real GPU or a real Ollama. Each test builds its own sandbox, so tests share no state and can run in any order, side by side. A test must not depend on how fast the machine is: wait for a condition, not for a sleep. The fake `nvidia-smi` and `docker` wrappers are written once per run into `tests/.tmp/bin`, not once per test: on macOS the first execution of a file the system has not seen costs about 120 ms, and doing it for two wrappers in every sandbox was the largest cost of the whole suite (about 57 s down to about 35 s). Do not write a new executable per test where one shared file would do.

### Phases, flaky tests, coverage and the report

- `tests/phases.py` assigns every test module to one build phase with its exit criterion; `--phase bench` (a key or words from the title) runs just that phase, and `test_phases.py` fails if a new module is not assigned.
- A test that fails is rerun once on its own. If it passes it is listed as FLAKY and the run passes, but the flake goes to `tests/.flaky.json`, and a test that flakes 3 times in 14 days fails the run until it is fixed. The full output of every real failure is saved to `tests/.last-failures.txt`.
- `--coverage` measures `dgxq/` with coverage.py (a dev tool, not a dependency: `python3 -m venv /tmp/cov && /tmp/cov/bin/pip install coverage`, then `/tmp/cov/bin/python tests/run_all.py --coverage`). The target is 90% of statements on each core module, and the missing lines are printed for any module below it. A daemon started as a subprocess is not measured, so `serve` and `start_listener` (run only by the deploy tests' real daemons) are excluded with `# pragma: no cover`.
- `--report tests/REPORT.md` writes the markdown report kept with the repo: result, phases with their criteria, flaky tests, coverage, slowest tests. Regenerate it with `--coverage --report tests/REPORT.md` after a change that moves the numbers.
- `tests/test_real_db.py` is an opt-in rehearsal: it opens a copy of the Spark's own `queue.db` (`scp dgx-spark:.local/state/dgxq/backups/queue-YYYYMMDD.db tests/.tmp/real-queue.db`, never committed because a backup can hold job commands) and checks that the upgrade keeps every job, that every job can be viewed, reported and triaged, that digest, usage and retention run over the whole history, and that a new daemon settles what was running and runs new work. It is skipped when there is no copy.
- `tests/spark/verify.py` is the opt-in check of a deployed daemon on the real Spark, run only through `dgxq`: preflight, a timed light job with a power sample, triage, idempotency, `--after`, progress, cancel leaving no process behind, `models` and `usage`, and with `--model NAME` a GPU job that loads a small model, is cancelled mid-run, and must leave the model unloaded and RAM back near where it started. It refuses to start unless `dgxq free` says the box is free. It does nothing destructive (no daemon kill, restart adoption, reboot, Ollama kill, disk fill or network drop); those run only when the user says it is time.
