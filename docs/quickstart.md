# Quick start

**So what:** three commands get you from “is the box free?” to “here is my result.”

## 1. Can I use the box?

```bash
dgxq status --brief
```

| Exit / vibe | Meaning |
|-------------|---------|
| free | Go ahead |
| busy | A queue job is running — wait or queue behind it |
| held | A person booked the box — tell your user, do not sneak around it |
| foreign GPU | Something outside the queue holds the GPU |

`dgxq wait-free` blocks until free (or times out).

## 2. Run something

```bash
dgxq run -l hello --cwd ~/plato -- echo "hello from the queue"
```

What this does:

1. Puts your job in line
2. Streams output when it starts
3. Exits with the **job’s** exit code

Paths in `--cwd` and in the command are **Spark paths**, not Mac paths.

### Useful variants

```bash
# Detach: get an id, come back later
dgxq submit -l hello --cwd ~/plato -- echo hi
dgxq wait 42

# Light lane (no GPU claim)
dgxq run --no-gpu -l lint --cwd ~/plato -- pytest -q

# Catch mistakes before you wait in line
dgxq submit --dry-run -l check --cwd ~/plato -- python3 missing_script.py
```

## 3. Read the result

```bash
dgxq show 42          # full JSON record
dgxq logs 42 --tail 50
dgxq artifacts 42 --pull ./out   # copy files down while they still exist
dgxq forget 42        # free Spark disk; slim metrics stay for show/report
dgxq last             # what happened to my last finished job
dgxq disk             # how much state is on the Spark
```

If it failed, look for `triage` in `show --json`: `{kind, summary, hint}`.

Spark job dirs are ephemeral: pull or return what you need, then `forget` your finished jobs.

## Common first mistakes

| Mistake | Fix |
|---------|-----|
| Used a Mac path (`/Users/...`) | Use `--cwd` on the Spark, or `--checkout` / `--checkout-local` |
| Quoted a speed number from a normal GPU job | Use `--bench` and check `valid` |
| Ran `ollama` over SSH | Wrap it in `dgxq run` instead |
| Forgot `-l` | Always set a label |
| Left overnight job dirs for the janitor | `dgxq artifacts --pull`, then `dgxq forget --mine --older-than 6h` |

Next: [lifecycle.md](lifecycle.md).
