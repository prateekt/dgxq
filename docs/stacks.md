# Compose stacks

**So what:** if your job needs Docker Compose services (for example Ollama in a privacy stack), let dgxq bring them up and tear them down. Do not `docker compose up` by hand on the Spark.

![Stack leases: jobs share a stack; last one out tears it down; partial stacks are refused](images/stack-lease.png)

## Ask for a stack

```bash
dgxq run -l work --cwd ~/plato \
  --needs-stack docker-compose.privacy.yaml \
  --stack-project plato-privacy \
  --stack-wait 900 \
  -- echo ready
```

Or use the preset:

```bash
dgxq run -l work --preset privacy --cwd ~/plato -- echo ready
```

`--preset privacy` fills the compose file, project name, and a long wait.

```mermaid
flowchart TD
  ask[Job asks for a stack] --> healthy{Already fully up?}
  healthy -->|yes| reuse[Reuse it]
  healthy -->|partial| refuse[Refuse by default]
  healthy -->|down| up[compose up -d --wait]
  refuse --> fix[stacks recreate or --stack-recreate]
  fix --> up
  reuse --> run[Run the job]
  up --> run
  run --> last{Anyone else still needs it?}
  last -->|yes| keep[Keep stack]
  last -->|no, and dgxq started it| down[compose down]
```

## Partial stacks (important)

A stack that is only **partly** running (some services up, some dead) is **refused** by default.

Why: overnight jobs used to inherit a half-broken stack and waste hours.

Recovery:

```bash
dgxq stacks recreate plato-privacy --file docker-compose.privacy.yaml
# or on the next submit:
dgxq run --preset privacy --stack-recreate --cwd ~/plato -- ...
```

Escape hatch (old warn-only behavior): `--allow-partial-stack`. Do not use that for overnight benches.

## NVML / CPU fallback

If the stack’s Ollama cannot see the GPU (`nvidia-smi` fails inside the container, or models show `size_vram=0`), GPU/bench jobs **fail fast** with a recreate hint instead of silently running on CPU.

```bash
dgxq doctor   # often flags this
dgxq stacks recreate plato-privacy --file docker-compose.privacy.yaml
```

## Operator commands

```bash
dgxq stacks                              # who holds what
dgxq stacks down plato-privacy           # tear down (refuses if a running job holds it)
dgxq stacks down plato-privacy --force   # tear down anyway
dgxq stacks recreate plato-privacy --file docker-compose.privacy.yaml
```

## Collect files before teardown

```bash
dgxq run --preset privacy --collect api:/app/out.json --cwd ~/plato -- ...
dgxq artifacts <id> --cat collected/...
```

Next: [benchmarks.md](benchmarks.md).
