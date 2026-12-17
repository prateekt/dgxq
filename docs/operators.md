# Operators

**So what:** how to check the box, pause the queue, deploy safely, and handle credentials without leaking them.

## Health

```bash
dgxq doctor          # exit 1 if the box is not ready
dgxq why-busy        # who holds the GPU?
dgxq models          # what is loaded, what is orphaned
dgxq events          # alerts and notable events
dgxq digest --since 8h --mine
```

## Hold and reserve

```bash
# Person takes the box (stops new starts; running jobs continue)
dgxq hold --for 2h --reason "demo"
dgxq hold --release

# Soft booking: others' GPU/bench jobs wait; yours run
dgxq reserve --for 2h --reason "decoder tuning"
dgxq reserve --release <id>
```

Do not `pause`, `drain`, `stop-all`, or `ack-boot` unless a person asked you to.

## Deploy

From a **clean** Mac checkout of this repo:

```bash
deploy/push.sh --dry-run
deploy/push.sh --activate --when-idle
```

`--when-idle` drains the queue first (so nothing new can claim), waits until **running=0 and queued=0**, stages, re-checks, then swaps the tree, restarts the daemon, verifies the new version, and rolls back on failure. A brief “RUNNING none” with jobs still queued is **not** idle.

## Mac power watchdog (optional)

See [mac-watchdog.md](mac-watchdog.md). Core dgxq works without a plug. With `pip install 'dgxq[mac]'` and a Tapo P115 on the DGX brick:

```bash
dgxq power status
dgxq watchdog health
dgxq watchdog run --once
# After UEFI Auto Boot is confirmed:
dgxq watchdog enable-cycles
dgxq watchdog install
```

Agents: on exit 69, check `~/.config/dgxq/watchdog_status.json` before inventing workarounds. Do not auto `ack-boot`.

## Credentials (never print these)

| What | Where |
|------|--------|
| Queue token | `~/.config/dgxq/token` or Keychain via `dgxq login` |
| Queue URL | `~/.config/dgxq/url` |
| Per-machine targets | `dgxq targets` (stores token **path**, not the token) |

Rules:

- Never paste tokens into chat, commits, or docs
- Never `cat` a credentials file “just to check the format”
- Prefer `dgxq login --status` to see if a token exists

## Overnight hygiene

```bash
dgxq digest --since 12h --mine              # triage kind rollup + failures
dgxq cancel --mine --queued --match night   # drop your backlog
dgxq artifacts ID --pull ./out              # pull what you still need
dgxq forget --mine --older-than 6h          # free Spark disk (slim metrics stay)
dgxq disk                                   # jobs vs staging vs venvs pressure
dgxq stacks down plato-privacy              # if you started a stack and are done
dgxq stacks recreate plato-privacy --file docker-compose.privacy.yaml
```

Next: [architecture.md](architecture.md).
