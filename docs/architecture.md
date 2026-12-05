# Architecture

**So what:** your laptop is a client. The Spark runs a daemon. The daemon owns the queue and the cleanup.

![Laptop → dgxq queue → Spark](images/hero-overview.png)

```mermaid
flowchart LR
  subgraph clients [Clients]
    mac[Mac CLI]
    agent[Cursor agent]
    sparkCli[Spark CLI]
  end
  subgraph sparkHost [DGX Spark]
    daemon[dgxq daemon]
    worker[Worker]
    gpu[GPU / Ollama / Docker]
    state[(queue.db + logs)]
  end
  mac -->|HTTPS over tailnet| daemon
  agent --> mac
  sparkCli -->|loopback| daemon
  daemon --> worker
  worker --> gpu
  daemon --> state
```

## Pieces

| Piece | Role |
|-------|------|
| **Client** (`dgxq`) | Submits jobs, streams logs, prints results |
| **Daemon** | HTTP API, auth, queue state, systemd service |
| **Worker** | Picks the next job, runs it, reaps leftovers |
| **State dir** | `~/.local/state/dgxq` — database, logs, stacks, artifacts |

## Several machines

Each GPU host has its **own** daemon and queue.

```bash
dgxq targets add hiren http://hiren:7878 --token-file ~/.config/dgxq/hiren.token
dgxq --target hiren status --brief
dgxq status --all
```

A remote target does not see your local Mac directory. Use `--checkout` or `--checkout-local`.

## What the API will not do for you

- Change NVIDIA power caps
- Kill orphan GPU processes that no job owns (it reports them; a person stops them)
- Keep containers alive after a normal job ends (use a **session** for that)

## Source of truth

- Code and docs: this Mac repo (`~/Desktop/cursor_proj/dgxq`)
- Live service: Spark `~/dgxq` via `deploy/push.sh`
- Agent skill: `agent/skills/dgx-queue/SKILL.md` (installed under `~/.cursor/skills/`)

Back to the [docs index](README.md) or the [repo README](../README.md).
