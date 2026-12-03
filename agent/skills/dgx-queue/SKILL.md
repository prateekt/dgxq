---
name: dgx-queue
description: Required for any work on the DGX Spark (host spark-a75c, GB10 GPU, Ollama, 122B model). Schedules benchmarks, power runs, model load/unload, training, editing, evals, and any GPU or model command through the shared dgxq job queue so agents take turns. Use whenever the user says DGX, Spark, or GPU, or asks to run, benchmark, or measure something there.
---

# DGX work goes through dgxq

Every command that uses the DGX Spark GPU or loads a model must be submitted to the shared queue `dgxq`. Never run it directly or over a bare `ssh`. This applies to every project. One job holds the GPU at a time, so concurrent agents do not corrupt each other's memory, speed, or power numbers.

## Pick the right class

Every job is one of three classes. Choose the class before you submit.

- **Strict benchmark: `--bench`.** Use it for any power, runtime, RAM, or performance measurement that a number will be reported from (`editor/spark_bench.py`, `infrastructure/privacy/measure_tokens_per_joule.py`, any PR or accuracy-timing table). A bench job runs alone. Nothing else starts while it is queued or running. Before the run it unloads other models, waits for a quiet GPU and CPU, takes baselines, and samples power to JSONL. A run that sees a foreign GPU process, a thermal throttle, or swap growth is marked `valid: false` in its metrics. It is not killed, so read the verdict before you report the number.
- **GPU work (default).** Model loads, inference, training, evals. One at a time on the GPU.
- **Non-GPU work: `--no-gpu`.** Model pulls, downloads, lints, unit tests, file processing that does not touch the GPU. These run alongside GPU work, up to a small cap, and never alongside a bench.

`--bench` and `--no-gpu` cannot be combined. A bench job is never `--no-gpu`.

## Run work

```bash
dgxq run --bench -l <label> [--priority N] [--timeout SECONDS] [--model <ollama-model>] [--expect-count N] [--require-input PATH[:SHA256]] --cwd <dir-on-spark> -- <command>
dgxq run         -l <label> [--timed] [--priority N] [--timeout SECONDS] [--model <ollama-model>] --cwd <dir-on-spark> -- <command>
dgxq run --no-gpu -l <label> --cwd <dir-on-spark> -- <command>
```

- `dgxq run` queues the job, streams its output, and exits with the job's exit code. Use `dgxq submit` (prints the id) then `dgxq wait <id>` to detach.
- The command always executes on the Spark, as user `prateekt`. Paths in `--cwd` and the command are Spark paths.
- For a benchmark, pass `--require-input` for every dataset the result depends on, and `--expect-count` for the number of items the full set must have. A partial or wrong dataset then marks the bench invalid. Do not benchmark on a subset and call it the result.
- `--allow-noisy` runs a bench even when the box is not quiet, but the result is always `valid: false`. Do not use it for a number you intend to report.
- `--bench-wait SECONDS` sets how long a bench waits for a quiet box (default 10 minutes).
- Read power with `dgxq show <id>`: `avg_power_w`, `max_power_w`, `avg_busy_power_w`, and the bench verdict. Report tokens per second, busy watts, and tokens per second per watt, and keep queue wait separate from run time.
- Use `--model <name>` when a job needs an Ollama model. The job records whether it was loaded at start and unloads it afterwards if it found it unloaded.
- Nothing outlives a job. When it ends, however it ends, dgxq stops every process it started (even daemonised ones), unloads the models it loaded, and stops containers it started or restarted. Do not launch a server from a job and expect it to stay up. To keep a model warm, use `--keep-warm` or `dgxq pin`. A `gpu` job also starts after idle models are unloaded, so it gets the GPU memory to itself. If something is left anyway, a `residue_left` alert appears in `dgxq events`.
- Check the queue with `dgxq status`. Cancel with `dgxq cancel <id>`.

## Check the box before you start

- `dgxq doctor` reports GPU health, foreign GPU users, memory, swap, disk, Ollama residency, and pins. It exits 1 when the box is not ready.
- `dgxq events` shows recent unloads, alerts, and retention actions.
- `dgxq pin <model>` keeps a model resident for a long session. `dgxq unpin <model>` releases it. Pins are visible in `dgxq pins`. Remove your own pin when you finish.

## Where dgxq is

- Mac: `~/.local/bin/dgxq` (configured for `http://spark-a75c.tailac2de5.ts.net:7878` over the tailnet).
- Spark (`ssh dgx-spark`): `~/.local/bin/dgxq`, using the loopback address. Use the full path, because `PATH` may not include it over ssh.
- Source: `~/Desktop/cursor_proj/dgxq` on the Mac, `~/dgxq` on the Spark. Service: `systemctl --user status dgxq` on the Spark.
- If `dgxq` is missing or the daemon is unreachable, stop and tell the user. Do not run GPU work directly.

## Credentials

- DGX credentials file: `/Users/tandonp/Desktop/cursor_proj/dgx_creds`
- API keys file: `/Users/tandonp/Desktop/cursor_proj/api_keys.rtf`
- The queue client token is `~/.config/dgxq/token`.
- Read these only when a command needs them. Never print them, paste them into chat, or copy them into code, rules, plans, or commits. Do not echo a file's contents to check its format.

## Rules that still apply

- Do not restart the Docker daemon. Leave unrelated containers running.
- Stop privacy containers only when this run started them.
- GB10 has no system power rail and refuses `nvidia-smi -pl`. dgxq never changes a power cap, and neither should you. Record the refusal if it appears.
- Restore the model to unloaded if the run found it unloaded.
- The queue only covers cooperating agents. Do not bypass it with direct `docker`, `ollama`, or `python` GPU commands.
