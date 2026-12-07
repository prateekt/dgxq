# Note: sticky queue drain (2026-12-07)

## What operators saw

- `dgxq doctor` → `FAIL control queue draining`
- GPU free / cool; nothing running
- New jobs (incl. benches) stayed `queued` for hours
- Cleared with explicit `dgxq resume` at 12:17 PST → control `open`

## Timeline (Spark / event clock)

| Time | Event |
|---|---|
| 08:38:21 | `control`: **queue control set to draining** (`data: null` — no actor/reason) |
| ~08:38+ | Morning MVP stack jobs still active in journal around this window |
| 11:28 | `#1034` `bom347-qty-84-64k` stall warning (20m silent) |
| 11:41 | `#1034` finished (~3h16m); queue empty |
| 12:12–12:14 | New jobs `#1035`–`#1038` cancelled while still queued (drain prevented start) |
| 12:17:32 | `control`: **queue control set to open** (manual `dgxq resume`) |

Drain correctly lets a **running** job finish (`#1034`), but blocks **admits**. After `#1034` ended, the box sat empty and drained until resume.

## Likely cause (best current theory)

Not a foreign GPU holder (`why-busy` clean). Most consistent with **deploy drain without a matching resume**:

- `deploy/push.sh --activate --when-idle` calls `dgxq drain` first, then waits for `running=0` and `queued=0`.
- `deploy/activate.sh` drains again around swap; on success it resumes; on failed rollback verify it **intentionally leaves the queue drained** and prints: run `dgxq resume`.
- Control events store **`data: null`** — no owner, reason, deploy id, or “left drained on purpose” flag in the event stream, so agents only see `FAIL control queue draining`.

We did **not** recover a journal line that names the draining client; attribution is inferred from deploy scripts + sticky control state after a long-running job under drain.

## Agent impact

- Agents correctly refuse to `resume` unless a person asks (skill / operators.md).
- Symptom looks like “queue is free but nothing starts”; easy to burn calendar time waiting.
- `status --brief` said `free | N queued` while doctor said draining — easy to miss if you only look at brief.

## Recommendations for Q software (for product work)

1. **Attribute every control change** — event `data` should include `{actor, source, reason, pid, deploy_sha?}` for drain/pause/hold/resume (CLI user, `push.sh`, `activate.sh`, API token identity).
2. **Surface drain in `status --brief`** — e.g. `draining | 0 running | 2 queued (admit blocked)` instead of looking `free`.
3. **TTL / watchdog for drain** — if `running=0` and drained longer than N minutes with no active deploy lock, emit `control_stuck_draining` and optionally auto-resume or require ack; never silent multi-hour empty drain.
4. **Deploy left-drained must be loud and durable** — write a state file (`~/.local/share/dgxq/LEFT_DRAINED`) with timestamp + reason; `doctor` FAIL should quote it; `status` should print the activate.sh one-liner.
5. **`--when-idle` progress** — periodic event while waiting (running job id, ETA); if wait exceeds threshold, notify and keep reason visible.
6. **CLI UX** — `dgxq why-queued` (or extend `why-busy`) answering: held / paused / draining / bench ahead / thermal / cascade breaker.
7. **Hard `--after` + drain interaction** — document (and maybe warn at submit): jobs queued under drain that depend on `--after` success can cancel fleets when the parent finally fails after a long wait; prefer `--after-any` for overnight unless a hard gate is intentional.
8. **`stack_cascade` clear path** — after #1016 failed (missing `cloud_parity_prompts.env` on a bom64k compose cwd), later privacy benches (#1047, #1049) were cascade-cancelled even with `--override-breaker` (that flag only clears the owner+label circuit breaker). Clearing required `dgxq stacks recreate plato-privacy --file …`. Make cascade state visible in `status`/`doctor`, and document that recreate (or a successful stack up) is the clear — not `--override-breaker`.

## Ops note for this incident

- Resume was the correct fix once a person authorized it (`dgxq resume` at 12:17 PST). Control is `open` again.
- Follow-up: confirm whether a `--when-idle` / activate ran ~08:38 and whether activate left the “LEFT DRAINED” message unread on the deploy host.
