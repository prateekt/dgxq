# dgxq

**A shared job queue for a shared GPU.**  
Agents and people take turns on the DGX Spark. One GPU job at a time. Honest benchmarks. Automatic cleanup.

![How dgxq fits together: your laptop talks to the queue, the queue runs work on the Spark](docs/images/hero-overview.png)

## Why this exists

The Spark has one GPU many people want to use. If everyone runs `ollama` or `docker` by hand, jobs crash into each other and power numbers become meaningless.

`dgxq` is the traffic light:

- you **submit** work
- the queue **runs** it when it is your turn
- when it ends, the queue **cleans up** (processes, models, containers)

You never need to SSH in and fight over the machine.

## 60-second start

```bash
dgxq status --brief                         # is the box free?
dgxq run -l hello --cwd ~/plato -- echo hi  # queue, stream, exit with the job's code
dgxq show <id>                              # full record (JSON)
```

That is the whole loop: check → run → read the result.

## Pick a lane

![Three lanes: GPU (one at a time), Light (may overlap), Bench (alone)](docs/images/lanes.png)

```mermaid
flowchart LR
  submit[You submit a job] --> lane{Which lane?}
  lane -->|default| gpu[GPU: one at a time]
  lane -->|--no-gpu| light[Light: up to 2, may overlap GPU]
  lane -->|--bench| bench[Bench: alone on a quiet box]
```

| Lane | Flag | Use for |
|------|------|---------|
| GPU | *(none)* | model loads, training, evals |
| Light | `--no-gpu` | pulls, lints, downloads, unit tests |
| Bench | `--bench` | any number you will **report** (power, speed, RAM) |

If you are unsure whether you will quote the number later, use `--bench`.

## Learn the system

| Guide | What you will learn |
|-------|---------------------|
| [docs/README.md](docs/README.md) | How to read these guides |
| [docs/concepts.md](docs/concepts.md) | Queue, jobs, owners, lanes |
| [docs/quickstart.md](docs/quickstart.md) | First real job end to end |
| [docs/lifecycle.md](docs/lifecycle.md) | Submit → run → cleanup → artifacts |
| [docs/stacks.md](docs/stacks.md) | Docker Compose stacks (bring up / recreate) |
| [docs/benchmarks.md](docs/benchmarks.md) | Valid vs invalid power numbers |
| [docs/operators.md](docs/operators.md) | Doctor, hold, deploy, credentials |
| [docs/mac-watchdog.md](docs/mac-watchdog.md) | Optional Mac plug + recovery monitor |
| [docs/architecture.md](docs/architecture.md) | Client, daemon, worker, machines |

Cursor agents: read [agent/skills/dgx-queue/SKILL.md](agent/skills/dgx-queue/SKILL.md) before any Spark work (full command and flag list).

## Tiny recipes

```bash
# Light work (does not block the GPU lane the same way)
dgxq run --no-gpu -l lint --cwd ~/plato -- pytest -q

# Honest benchmark (runs alone; check valid: true before you quote it)
dgxq run --bench -l my-bench --model qwen3:8b --cwd ~/plato -- python3 editor/spark_bench.py

# Privacy stack preset (waits for healthy compose; recreates if you pass --stack-recreate)
dgxq run --bench -l priv --preset privacy --cwd ~/plato -- python3 eval/run.py
```

## Install and talk to the queue

On the Spark: `deploy/install.sh` (systemd user service). State lives in `~/.local/state/dgxq`.

Clients need:

- `~/.config/dgxq/url` (or `DGXQ_URL`)
- `~/.config/dgxq/token` mode 600 (or `DGXQ_TOKEN` / `dgxq login`)

Never put the token in a repo, a rule, or chat.

Deploy from a clean Mac checkout:

```bash
deploy/push.sh --dry-run
deploy/push.sh --activate --when-idle
```

## Agents and rules

```bash
agent/install.sh ~/path/to/project          # skill + project rule
agent/install.sh --check ~/path/to/project  # exit 1 if installed copies are stale
```

- Skill → `~/.cursor/skills/dgx-queue/`
- Rule → `<project>/.cursor/rules/dgx-queue.mdc`

The client refuses flags an older daemon would ignore (exit **78**). See `/v1/status` → `capabilities`.

## Tests

```bash
python3 tests/run_all.py --no-retry
```

Sandbox only (fake GPU, docker, Ollama). See [CONTRIBUTING.md](CONTRIBUTING.md).

## Release notes

See [CHANGELOG.md](CHANGELOG.md).
