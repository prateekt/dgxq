# Benchmarks

**So what:** a number you will publish must come from a `--bench` job that the queue marks `valid: true`.

![Quiet box → sample → valid or invalid](images/bench-validity.png)

## What `--bench` does

A bench job:

1. Waits until the box is quiet (or fails fast)
2. Unloads other models
3. Takes baselines
4. Runs **alone** (nothing else starts while it is queued or running)
5. Samples power and related metrics to JSONL
6. Marks the run **invalid** if something contaminated it (it usually still finishes — read the verdict)

```mermaid
flowchart LR
  quiet[Quiet box?] -->|yes| sample[Sample power and run]
  quiet -->|no| waitOrFail[Wait or fail]
  sample --> verdict{Contaminated?}
  verdict -->|no| valid[valid true]
  verdict -->|yes| invalid[valid false + reasons]
```

## How to run one

```bash
dgxq run --bench -l my-bench \
  --model qwen3:8b \
  --cwd ~/plato \
  --require-input data/full.json \
  --expect-count 413 \
  -- python3 editor/spark_bench.py
```

Tips:

- Name the code: clean `--cwd` git tree, or `--checkout REPO@REF`
- Pass `--require-input` for every dataset file
- Pass `--expect-count` for the full set size so a subset cannot look like a full result

## Read before you report

```bash
dgxq show <id>
# look at metrics.bench.valid and invalid_reasons
dgxq report <id>
```

Report with the number:

- tokens per second (or your metric)
- busy watts
- tokens per second per watt
- queue wait **separate** from run time

Never report a run with `valid: false`.

## Common invalid reasons

| Reason | Plain English |
|--------|----------------|
| foreign GPU process | Something outside this job used the GPU |
| thermal throttle | The chip slowed itself down |
| swap growth | The machine was under memory pressure |
| dirty checkout | Code was not a clean commit |

`--allow-noisy` forces an invalid run on purpose. Never use it for a number you will quote.

## Soft vs hard ordering

```bash
dgxq submit --bench -l a ... -- ...
dgxq submit --bench -l b --after-any <a> ... -- ...
dgxq wait <a> <b> --slice 600
```

`--after-any` means “start after A finishes somehow.” It does not cancel B if A fails.

Next: [operators.md](operators.md).
