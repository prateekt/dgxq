# dgxq docs

These guides explain the shared GPU queue in plain language.

Start here if you are new. Use the [agent skill](../agent/skills/dgx-queue/SKILL.md) when you need every flag and exit code.

## Read in this order

1. [concepts.md](concepts.md) — what a queue, a job, and a lane are
2. [quickstart.md](quickstart.md) — run your first job
3. [lifecycle.md](lifecycle.md) — what happens from submit to cleanup
4. [benchmarks.md](benchmarks.md) — when a number is honest enough to report
5. [stacks.md](stacks.md) — Docker Compose stacks the queue manages for you
6. [operators.md](operators.md) — health checks, holds, deploy, credentials
7. [mac-watchdog.md](mac-watchdog.md) — optional Mac power plug + recovery monitor
8. [architecture.md](architecture.md) — how the pieces talk

## Picture index

| Figure | Used in |
|--------|---------|
| ![hero](images/hero-overview.png) | [README](../README.md), [architecture](architecture.md) |
| ![lanes](images/lanes.png) | [concepts](concepts.md) |
| ![lifecycle](images/job-lifecycle.png) | [lifecycle](lifecycle.md) |
| ![stacks](images/stack-lease.png) | [stacks](stacks.md) |
| ![bench](images/bench-validity.png) | [benchmarks](benchmarks.md) |

## Writing rules (for contributors)

- Short sentences. Define a term the first time you use it.
- Show a working command before edge cases.
- Prefer a diagram when a paragraph would need “meanwhile” more than once.
- Do not invent CLI flags; `tests/test_docs.py` checks the agent skill against the real parser.
