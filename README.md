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

## Setup

On the Spark: `deploy/install.sh` (systemd user service, no sudo; needs `Linger=yes`). The daemon listens on 127.0.0.1 and the tailnet address, port 7878, and keeps state in `~/.local/state/dgxq`.

Clients need a URL and token:

- `~/.config/dgxq/url` (default `http://127.0.0.1:7878` on the Spark)
- `~/.config/dgxq/token` (mode 600) or `DGXQ_TOKEN`

The token never goes in a repo, a rule, or chat.

## Notes

- Jobs run as the daemon's user in their own process group. Cancel and timeout stop the whole group. Containers a job started are not stopped.
- If the daemon stops or restarts, a running job dies with it and is recorded as `lost`.
- dgxq never changes a power cap. For timed jobs it records what `nvidia-smi` reports for the power limit.
- Anyone running Docker or Ollama directly bypasses the queue. The API executes commands, so keep it on loopback and the tailnet only.

## Tests

`python3 -m unittest discover -s tests`
