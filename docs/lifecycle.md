# Job lifecycle

**So what:** every job goes queued → running → cleaned up. Nothing the job started is supposed to outlive it.

![Queued, Running, Cleanup, Artifacts](images/job-lifecycle.png)

```mermaid
flowchart LR
  queued[Queued] --> running[Running]
  running --> cleanup[Cleanup]
  cleanup --> artifacts[Artifacts]
  running -->|cancel or fail| cleanup
```

## Queued

Your job waits its turn. `dgxq status` shows who is ahead and a rough ETA.

Useful knobs:

- `--after ID` — start only after that job succeeds
- `--after-any ID` — start after that job finishes any way
- `--max-wait S` — give up if still queued too long
- `--priority N` — higher runs sooner (be kind)

## Running

The worker:

1. Checks the job can still run (preflight)
2. Brings up a compose stack if you asked (`--needs-stack`)
3. Starts your command
4. Samples power if you used `--timed` or `--bench`

Inside the job you get helpful env vars, including:

- `$DGXQ_JOB_DIR` — write results here
- `$DGXQ_JOB_ID` — the job number
- `$DGXQ_STAGED` / `$DGXQ_STAGED_DIR` — files you uploaded with `--script` / `--stage`

Do **not** point at `$DGXQ_JOB_DIR/staged`. That path does not exist.

## Cleanup

When the job ends (success, fail, cancel, timeout), the queue:

- stops processes it started (even daemonized ones)
- unloads models the job loaded (unless pinned / keep-warm)
- stops/removes containers the job created
- saves container logs into artifacts when it can

```mermaid
flowchart TB
  endJob[Job ends] --> stopProc[Stop processes]
  endJob --> unload[Unload models]
  endJob --> rmCtr[Remove containers]
  stopProc --> verify[Verify residue]
  unload --> verify
  rmCtr --> verify
  verify -->|leftover| alert[residue_left alert]
```

## Artifacts

```bash
dgxq artifacts 42
dgxq artifacts 42 --cat containers/api.log
dgxq artifacts 42 --pull ./out   # copy everything down
```

Job dirs and logs on the Spark are **temporary**. Retention (default **2 days**), a short grace window (default **12 hours** before age eviction), size caps, and `dgxq forget` will delete them. Pull or return what you need **before** that window closes.

```bash
dgxq forget 42                 # remove jobs/42 and logs/42.log; keep slim metrics for show/report
dgxq forget --mine --older-than 6h
dgxq disk                      # see what is using space
```

```mermaid
flowchart LR
  done[Job finished] --> warn[Warn: data can be deleted]
  warn --> pull[artifacts --pull / show / report]
  pull --> forget[dgxq forget]
  forget --> slim[DB row kept]
  pull -->|missed the window| auto[Housekeeping]
  auto --> gone[job dir gone]
```

## Multi-step work

Containers do not stay up after a normal job. For several turns against the same stack:

```bash
dgxq session start --needs-stack FILE --stack-project NAME --wait
dgxq session exec <id> -- <cmd>
dgxq session end <id>
```

For long non-GPU holds: `session start --hold --reason TEXT`.

Next: [stacks.md](stacks.md) or [benchmarks.md](benchmarks.md).
