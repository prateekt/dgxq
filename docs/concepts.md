# Concepts

**So what:** dgxq is a take-a-number system for one shared GPU.

## The queue

Imagine a coffee shop with one espresso machine.

- People line up (**queued**)
- One drink is made at a time (**running**)
- When it is done, the counter is wiped (**cleanup**)

That espresso machine is the Spark GPU. The line is `dgxq`.

```mermaid
flowchart LR
  you[You] -->|submit| q[Queue]
  q -->|your turn| gpu[GPU on the Spark]
  gpu -->|done| clean[Cleanup]
  clean --> artifacts[Artifacts you can read]
```

## A job

A **job** is one command the queue will run for you.

You give it:

- a short name (`-l` / `--label`) — always set one
- a working directory on the Spark (`--cwd`)
- the command after `--`

Example:

```bash
dgxq run -l hello --cwd ~/plato -- echo hi
```

`run` waits and streams output. `submit` prints the job id and returns; you can `dgxq wait <id>` later.

## Lanes

![GPU, Light, and Bench lanes](images/lanes.png)

Not every job needs the GPU the same way.

| Lane | Flag | Rule of thumb |
|------|------|----------------|
| **GPU** | default | Uses the GPU. Only one GPU job runs at a time. |
| **Light** | `--no-gpu` | CPU/network work. A few can run beside a GPU job. Never beside a bench. |
| **Bench** | `--bench` | Strict measurement. Nothing else starts while it waits or runs. |

```mermaid
flowchart TB
  subgraph gpuLane [GPU lane]
    g1[Job A]
  end
  subgraph lightLane [Light lane]
    l1[Pull]
    l2[Lint]
  end
  subgraph benchLane [Bench lane]
    b1[Alone on a quiet box]
  end
```

## Owners

Every job has an **owner** (usually `you@your-laptop`).

- You can cancel and extend **your** jobs
- The admin token can manage everyone
- Fairness: the queue ages waiting jobs and round-robins owners so one person cannot starve others forever

## Words you will see

| Word | Meaning |
|------|---------|
| **Daemon** | The always-on service on the Spark that owns the queue |
| **Client** | The `dgxq` command on your Mac (or on the Spark) |
| **Artifact** | A file the job left in `$DGXQ_JOB_DIR` (results, logs) |
| **Triage** | A short “why it failed / what to try” hint on failed jobs |
| **Valid bench** | A benchmark the queue believes was not contaminated |

Next: [quickstart.md](quickstart.md).
