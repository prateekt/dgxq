#!/usr/bin/env bash
# Deploy the committed dgxq tree to the Spark. The Mac repo is the source of truth.
#
#   deploy/push.sh --dry-run    show what would be deployed, change nothing
#   deploy/push.sh              stage HEAD at ~/dgxq.next on the Spark. The running daemon is not touched.
#   deploy/push.sh --activate   stage, then swap it in, restart the service, verify, and roll back on failure
#   deploy/push.sh --activate --when-idle
#                               as --activate, but wait until nothing is *running* (queued jobs are DB rows and
#                               survive activate). Control stays open while waiting so the runner can finish. Then
#                               drain, re-check running=0, stage, and activate.
#   deploy/push.sh --force      skip the idle and drift checks (the daemon restart still never runs under a job)
#
# It refuses a dirty tree, a queue with a running or queued job (unless --when-idle / --force), and Spark files that
# were edited by hand since the last deploy. --when-idle only waits on running jobs (queued may remain).
# The idle check uses `dgxq status --json` when available (queued + running), with a text fallback for old clients.
#
# Environment: DGXQ_SPARK_HOST (default dgx-spark), DGXQ_REMOTE_DIR (default dgxq), DGXQ_HEALTH_WAIT_S (default 45),
# DGXQ_HEALTH_POLL_S (default 1), DGXQ_WHEN_IDLE_TIMEOUT_S (default 21600: give up waiting after six hours),
# DGXQ_WHEN_IDLE_POLL_S (default 30), DGXQ_WHEN_IDLE_MAX_ERRORS (default 10),
# DGXQ_WHEN_IDLE_BACKOFF_BASE_S (default 5), DGXQ_WHEN_IDLE_BACKOFF_MAX_S (default 60).
set -euo pipefail

HOST="${DGXQ_SPARK_HOST:-dgx-spark}"
REMOTE_DIR="${DGXQ_REMOTE_DIR:-dgxq}"
HEALTH_WAIT_S="${DGXQ_HEALTH_WAIT_S:-45}"
HEALTH_POLL_S="${DGXQ_HEALTH_POLL_S:-1}"
WHEN_IDLE_TIMEOUT_S="${DGXQ_WHEN_IDLE_TIMEOUT_S:-21600}"
WHEN_IDLE_POLL_S="${DGXQ_WHEN_IDLE_POLL_S:-30}"
WHEN_IDLE_MAX_ERRORS="${DGXQ_WHEN_IDLE_MAX_ERRORS:-10}"
WHEN_IDLE_BACKOFF_BASE_S="${DGXQ_WHEN_IDLE_BACKOFF_BASE_S:-5}"
WHEN_IDLE_BACKOFF_MAX_S="${DGXQ_WHEN_IDLE_BACKOFF_MAX_S:-60}"
DRY=0
FORCE=0
ACTIVATE=0
WHEN_IDLE=0
DRAIN_WHEN_IDLE=1
DETACH_REMOTE=0
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY=1 ;;
    --force) FORCE=1 ;;
    --activate) ACTIVATE=1 ;;
    --when-idle) WHEN_IDLE=1 ;;
    --drain-when-idle) DRAIN_WHEN_IDLE=1 ;;
    --no-drain-when-idle) DRAIN_WHEN_IDLE=0 ;;
    --detach-remote) DETACH_REMOTE=1 ;;
    *) echo "unknown option: $arg" >&2; exit 2 ;;
  esac
done
if [ "$WHEN_IDLE" = 1 ] && [ "$ACTIVATE" = 0 ]; then
  echo "--when-idle waits before the swap, so it needs --activate" >&2
  exit 2
fi
if [ "$DETACH_REMOTE" = 1 ] && [ "$WHEN_IDLE" = 0 ]; then
  echo "--detach-remote runs the wait on $HOST, so it needs --activate --when-idle" >&2
  exit 2
fi

case "$REMOTE_DIR" in
  ""|/*|*..*|*[!A-Za-z0-9._/-]*)
    echo "refusing: unsafe DGXQ_REMOTE_DIR: $REMOTE_DIR" >&2
    exit 2
    ;;
esac

sha256_local() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$@"
  else
    shasum -a 256 "$@"
  fi
}

# Remote check helper: prefer sha256sum (Linux), fall back to shasum -a 256 (macOS).
REMOTE_SHA_CHECK='(command -v sha256sum >/dev/null 2>&1 && sha256sum -c "$@" || shasum -a 256 -c "$@")'

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo"

if [ -n "$(git status --porcelain)" ]; then
  echo "refusing: working tree is dirty. Commit or stash first." >&2
  exit 1
fi

sha="$(git rev-parse --short HEAD)"
echo "deploying $sha to $HOST:$REMOTE_DIR"

if [ "$DRY" = 1 ]; then
  git ls-files | sed 's/^/  would copy: /'
  [ "$ACTIVATE" = 1 ] && echo "  would then run deploy/activate.sh on $HOST (backup, swap, restart, verify, roll back on failure)"
  [ "$WHEN_IDLE" = 1 ] && echo "  would first wait until running=0 (queued may remain), then drain (up to ${WHEN_IDLE_TIMEOUT_S}s, polling every ${WHEN_IDLE_POLL_S}s)"
  exit 0
fi

# Queue occupancy from the Spark. Prefers status --json (running_all + queued); falls back to text greps for
# older clients that lack --json. Prints "running queued" on stdout. Exits 2 if status cannot be read.
queue_counts() {
  local out json running queued
  if ! out="$(ssh "$HOST" '~/.local/bin/dgxq status' 2>&1)"; then
    echo "refusing: could not read the queue on $HOST: $(printf '%s' "$out" | head -1). Use --force if the daemon is down." >&2
    return 2
  fi
  json="$(ssh "$HOST" '~/.local/bin/dgxq status --json' 2>/dev/null || true)"
  if [ -n "$json" ] && printf '%s' "$json" | python3 -c 'import json,sys; json.load(sys.stdin)' >/dev/null 2>&1; then
    running="$(printf '%s' "$json" | python3 -c 'import json,sys; d=json.load(sys.stdin); r=d.get("running_all") or ([d["running"]] if d.get("running") else []); print(len(r))')"
    queued="$(printf '%s' "$json" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(len(d.get("queued") or []))')"
  else
    running="$(printf '%s\n' "$out" | grep -cE '^RUNNING +#[0-9]' || true)"
    queued="$(printf '%s\n' "$out" | grep -cE '^QUEUED +#' || true)"
  fi
  printf '%s %s\n' "${running:-0}" "${queued:-0}"
}

drain_remote() {
  ssh "$HOST" '~/.local/bin/dgxq drain' >/dev/null 2>&1 || true
}

resume_remote() {
  ssh "$HOST" '~/.local/bin/dgxq resume' >/dev/null 2>&1 || true
}

# Print id/label/elapsed/progress from status --json when available (P2 when-idle wait detail).
idle_wait_detail() {
  local json
  json="$(ssh "$HOST" '~/.local/bin/dgxq status --json' 2>/dev/null || true)"
  [ -n "$json" ] || return 0
  printf '%s' "$json" | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    raise SystemExit(0)
rows = []
for j in (d.get("running_all") or ([d["running"]] if d.get("running") else [])):
    if not j:
        continue
    prog = j.get("progress")
    if isinstance(prog, dict) and prog.get("percent") is not None:
        pct_s = " progress=%s%%" % prog.get("percent")
    elif prog is not None:
        pct_s = " progress=%s" % prog
    else:
        pct_s = ""
    elapsed = j.get("elapsed") or j.get("run_s") or j.get("running_for_s")
    el_s = (" elapsed=%s" % elapsed) if elapsed is not None else ""
    rows.append("  RUN #%s %r%s%s" % (j.get("id"), j.get("label"), el_s, pct_s))
for j in (d.get("queued") or []):
    rows.append("  Q   #%s %r" % (j.get("id"), j.get("label")))
if rows:
    print("\n".join(rows))
' 2>/dev/null || true
}

queue_counts_retry() {
  # Retry transient SSH/status failures with capped exponential backoff while respecting wait_start_ts.
  local errs=0 counts now_ts elapsed backoff shift_n
  while true; do
    if counts="$(queue_counts)"; then
      printf '%s\n' "$counts"
      return 0
    fi
    errs=$((errs + 1))
    now_ts="$(date +%s)"
    elapsed=$((now_ts - ${wait_start_ts:-$now_ts}))
    if [ "$errs" -ge "$WHEN_IDLE_MAX_ERRORS" ]; then
      echo "refusing: could not read queue on $HOST after ${errs} consecutive errors (${elapsed}s elapsed)." >&2
      return 2
    fi
    if [ "$elapsed" -ge "$WHEN_IDLE_TIMEOUT_S" ]; then
      echo "refusing: timed out waiting for $HOST during transient status errors (${elapsed}s elapsed)." >&2
      return 2
    fi
    shift_n=$((errs - 1))
    [ "$shift_n" -gt 6 ] && shift_n=6
    backoff=$((WHEN_IDLE_BACKOFF_BASE_S << shift_n))
    [ "$backoff" -gt "$WHEN_IDLE_BACKOFF_MAX_S" ] && backoff="$WHEN_IDLE_BACKOFF_MAX_S"
    echo "[$(date '+%H:%M:%S')] transient status error on $HOST (${errs}/${WHEN_IDLE_MAX_ERRORS}); retrying in ${backoff}s (${elapsed}s elapsed)" >&2
    sleep "$backoff"
  done
}

wait_until_idle() {
  # Uses wall-clock epoch time via $wait_start_ts so SSH latency never skews elapsed reporting.
  local half_warned=0 half_s now_ts
  half_s=$((WHEN_IDLE_TIMEOUT_S / 2))
  while true; do
    counts="$(queue_counts_retry)" || { [ "$drained_for_idle" = 1 ] && resume_remote; drained_for_idle=0; exit 1; }
    running="${counts%% *}"
    queued="${counts##* }"
    now_ts="$(date +%s)"
    waited=$((now_ts - wait_start_ts))
    if [ "${running:-0}" -eq 0 ]; then
      return 0
    fi
    if [ "$waited" -ge "$WHEN_IDLE_TIMEOUT_S" ]; then
      echo "refusing: the queue on $HOST still has a running job after ${WHEN_IDLE_TIMEOUT_S}s (${waited}s elapsed, running=${running:-0} queued=${queued:-0}). Nothing was changed." >&2
      [ "$drained_for_idle" = 1 ] && resume_remote
      drained_for_idle=0
      exit 1
    fi
    if [ "$half_warned" = 0 ] && [ "$waited" -ge "$half_s" ] && [ "$half_s" -gt 0 ]; then
      half_warned=1
      echo "[$(date '+%H:%M:%S')] WARNING: when-idle wait past half of ${WHEN_IDLE_TIMEOUT_S}s (${waited}s so far); still running=${running:-0} queued=${queued:-0}" >&2
      idle_wait_detail >&2
    fi
    echo "[$(date '+%H:%M:%S')] waiting for running=0 on $HOST: running=${running:-0} queued=${queued:-0} (${waited}s so far)"
    idle_wait_detail
    sleep "$WHEN_IDLE_POLL_S"
  done
}

manifest=""
drained_for_idle=0
cleanup_stage() {
  [ -n "$manifest" ] && rm -f "$manifest"
  # If we drained for --when-idle but activate never claimed resume (Ctrl-C during wait/stage, or stage-only),
  # open the queue again. Once activate is invoked we clear drained_for_idle so this trap does not race it.
  if [ "$drained_for_idle" = 1 ]; then
    resume_remote
    drained_for_idle=0
  fi
}
trap cleanup_stage EXIT INT TERM HUP

check_drift() {
  # The Spark copy must match the manifest written by the last deploy. Without --force a difference
  # refuses; with --force it is still reported, so a forced deploy never hides hand edits.
  if ssh "$HOST" "test -f \"\$HOME/$REMOTE_DIR/MANIFEST.sha256\""; then
    if ! ssh "$HOST" "cd \"\$HOME/$REMOTE_DIR\" && (command -v sha256sum >/dev/null 2>&1 && sha256sum -c --quiet MANIFEST.sha256 || shasum -a 256 -c --quiet MANIFEST.sha256)" >/dev/null 2>&1; then
      drift="$(ssh "$HOST" "cd \"\$HOME/$REMOTE_DIR\" && (command -v sha256sum >/dev/null 2>&1 && sha256sum -c MANIFEST.sha256 || shasum -a 256 -c MANIFEST.sha256) 2>&1 | grep -v ': OK$' | head -5" || true)"
      if [ "$FORCE" = 0 ]; then
        echo "refusing: files on the Spark differ from the last deploy (hand edits?). Inspect them, or pass --force:" >&2
        printf '%s\n' "$drift" | sed 's/^/  /' >&2
        exit 1
      fi
      echo "warning: --force is deploying over files on the Spark that differ from the last deploy:" >&2
      printf '%s\n' "$drift" | sed 's/^/  /' >&2
    fi
  fi
}

stage_tree() {
  # Stage exactly the committed tree beside the live one.
  manifest="$(mktemp)"
  if command -v sha256sum >/dev/null 2>&1; then
    git ls-files -z | xargs -0 sha256sum > "$manifest"
  else
    git ls-files -z | xargs -0 shasum -a 256 > "$manifest"
  fi
  ssh "$HOST" "rm -rf \"\$HOME/$REMOTE_DIR.next\" && mkdir -p \"\$HOME/$REMOTE_DIR.next\""
  git archive --format=tar HEAD | ssh "$HOST" "cd \"\$HOME/$REMOTE_DIR.next\" && tar -xf -"
  scp -q "$manifest" "$HOST:$REMOTE_DIR.next/MANIFEST.sha256"
  ssh "$HOST" "printf '%s\n' \"$sha\" > \"\$HOME/$REMOTE_DIR.next/VERSION\""
}

# 1. Refuse while work is active, unless forced; with --when-idle, check drift and stage upfront, then wait for
#    running=0 (draining new starts by default so queued work cannot starve the deploy).
staged=0
if [ "$FORCE" = 0 ]; then
  if [ "$WHEN_IDLE" = 1 ]; then
    check_drift
    stage_tree
    staged=1
    if [ "$DETACH_REMOTE" = 1 ]; then
      remote_script="$(ssh "$HOST" 'umask 077 && mkdir -p "$HOME/.local/state/dgxq" && chmod 700 "$HOME/.local/state/dgxq" && mktemp "$HOME/.local/state/dgxq/activate.XXXXXX.sh"')"
      if [ -z "$remote_script" ]; then
        echo "refusing: failed to allocate temporary activate script on $HOST" >&2
        exit 1
      fi
      scp -q "$repo/deploy/activate.sh" "$HOST:$remote_script"
      deploy_log="\$HOME/.local/state/dgxq/deploy-${sha}-$(date +%Y%m%d-%H%M%S).log"
      unit="dgxq-deploy-${sha}-$(date +%s)"
      ssh "$HOST" "if command -v systemd-run >/dev/null 2>&1 && systemctl --user is-system-running >/dev/null 2>&1; then
        systemd-run --user --collect --unit=\"$unit\" \
          --setenv=REMOTE_DIR=\"$REMOTE_DIR\" --setenv=SHA=\"$sha\" \
          --setenv=HEALTH_WAIT_S=\"$HEALTH_WAIT_S\" --setenv=HEALTH_POLL_S=\"$HEALTH_POLL_S\" \
          --setenv=WHEN_IDLE_DRAIN=\"$DRAIN_WHEN_IDLE\" --setenv=WHEN_IDLE_TIMEOUT_S=\"$WHEN_IDLE_TIMEOUT_S\" \
          --setenv=WHEN_IDLE_POLL_S=\"$WHEN_IDLE_POLL_S\" --setenv=WHEN_IDLE_MAX_ERRORS=\"$WHEN_IDLE_MAX_ERRORS\" \
          --setenv=WHEN_IDLE_BACKOFF_MAX_S=\"$WHEN_IDLE_BACKOFF_MAX_S\" --setenv=DGXQ_ACTIVATE_SELF_DELETE=1 \
          bash \"$remote_script\" --when-idle
        echo \"detached remote deploy unit: $unit\"
      else
        nohup env REMOTE_DIR=\"$REMOTE_DIR\" SHA=\"$sha\" \
          HEALTH_WAIT_S=\"$HEALTH_WAIT_S\" HEALTH_POLL_S=\"$HEALTH_POLL_S\" \
          WHEN_IDLE_DRAIN=\"$DRAIN_WHEN_IDLE\" WHEN_IDLE_TIMEOUT_S=\"$WHEN_IDLE_TIMEOUT_S\" \
          WHEN_IDLE_POLL_S=\"$WHEN_IDLE_POLL_S\" WHEN_IDLE_MAX_ERRORS=\"$WHEN_IDLE_MAX_ERRORS\" \
          WHEN_IDLE_BACKOFF_MAX_S=\"$WHEN_IDLE_BACKOFF_MAX_S\" DGXQ_ACTIVATE_SELF_DELETE=1 \
          bash \"$remote_script\" --when-idle > \"$deploy_log\" 2>&1 < /dev/null &
        echo \"detached remote deploy pid=\$! log=$deploy_log\"
      fi"
      exit 0
    fi
    echo "[$(date '+%H:%M:%S')] waiting until running=0 on $HOST (queued jobs may remain; they survive activate)"
    # Warn when a *running* job's timeout may outlast this wait.
    printf '%s' "$(ssh "$HOST" '~/.local/bin/dgxq status --json' 2>/dev/null || true)" | python3 -c '
import json, sys, os
try:
    d = json.load(sys.stdin)
except Exception:
    raise SystemExit(0)
limit = float(os.environ.get("DGXQ_WHEN_IDLE_TIMEOUT_S", "21600") or 21600)
longest = 0.0
labels = []
for j in (d.get("running_all") or ([d["running"]] if d.get("running") else [])):
    if not j:
        continue
    t = j.get("timeout")
    if t is None:
        continue
    try:
        t = float(t)
    except (TypeError, ValueError):
        continue
    if t > longest:
        longest = t
    labels.append("#%s %r timeout=%gs" % (j.get("id"), j.get("label"), t))
if longest > limit:
    import time as _t
    print("[%s] note: longest *running* timeout is %.0fs (%.1fh) but DGXQ_WHEN_IDLE_TIMEOUT_S=%.0fs (%.1fh); "
          "raise the env if this runner must finish before deploy gives up"
          % (_t.strftime("%H:%M:%S"), longest, longest/3600, limit, limit/3600),
          file=sys.stderr)
    for line in labels[:8]:
        print("  " + line, file=sys.stderr)
' 2>/dev/null || true
    wait_start_ts="$(date +%s)"
    waited=0
    if [ "$DRAIN_WHEN_IDLE" = 1 ]; then
      # Drain only prevents *new* queued jobs from starting; any active runner continues until done.
      drain_remote
      drained_for_idle=1
      echo "[$(date '+%H:%M:%S')] drained queue; waiting for running=0"
      wait_until_idle
    else
      wait_until_idle
      while true; do
        echo "[$(date '+%H:%M:%S')] drained queue; re-checking running=0"
        drain_remote
        drained_for_idle=1
        counts="$(queue_counts_retry)" || { resume_remote; drained_for_idle=0; exit 1; }
        running="${counts%% *}"
        queued="${counts##* }"
        if [ "${running:-0}" -eq 0 ]; then
          break
        fi
        echo "[$(date '+%H:%M:%S')] post-drain race on $HOST: running=${running:-0} queued=${queued:-0}; resuming so the runner can finish"
        resume_remote
        drained_for_idle=0
        wait_until_idle
      done
    fi
    echo "[$(date '+%H:%M:%S')] no running jobs on $HOST (running=0 queued=${queued:-0}); deploying"
  else
    counts="$(queue_counts)" || exit 1
    running="${counts%% *}"
    queued="${counts##* }"
    if [ "${running:-0}" -ne 0 ] || [ "${queued:-0}" -ne 0 ]; then
      echo "refusing: queue not idle on $HOST (running=${running:-0} queued=${queued:-0}). Wait, or use --activate --when-idle; a restart would end a runner." >&2
      exit 1
    fi
  fi
fi

# 2-3. Drift check and stage (when not already done upfront for --when-idle).
if [ "$staged" = 0 ]; then
  check_drift
  stage_tree
fi

# Re-check after staging when staging happened after the idle check.
if [ "$FORCE" = 0 ] && [ "$WHEN_IDLE" = 0 ]; then
  counts="$(queue_counts)" || exit 1
  running="${counts%% *}"
  queued="${counts##* }"
  if [ "${running:-0}" -ne 0 ] || [ "${queued:-0}" -ne 0 ]; then
    echo "refusing: work present during the deploy staging window (running=${running:-0} queued=${queued:-0}). Retry --activate --when-idle." >&2
    exit 1
  fi
fi

if [ "$ACTIVATE" = 0 ]; then
  echo "staged $sha at $HOST:$REMOTE_DIR.next. The running daemon was not touched."
  echo "to go live: deploy/push.sh --activate"
  exit 0
fi

# 4. Activate: the script ships with this commit and runs on the Spark (it must not depend on the tree it replaces).
# Activate claims resume when control is already draining (when-idle). Pass DGXQ_DEPLOY_DRAINED so activate owns
# resume even if status briefly looks open between polls. Clear our flag only after activate is invoked so the
# EXIT trap does not double-resume during the swap; if activate fails before claiming, we resume below.
deploy_drained_flag=0
if [ "$drained_for_idle" = 1 ]; then
  deploy_drained_flag=1
fi
remote_script="$(ssh "$HOST" 'umask 077 && mkdir -p "$HOME/.local/state/dgxq" && chmod 700 "$HOME/.local/state/dgxq" && mktemp "$HOME/.local/state/dgxq/activate.XXXXXX.sh"')"
if [ -z "$remote_script" ]; then
  echo "refusing: failed to allocate temporary activate script on $HOST" >&2
  [ "$drained_for_idle" = 1 ] && resume_remote
  exit 1
fi
scp -q "$repo/deploy/activate.sh" "$HOST:$remote_script"
# Activate owns resume from here: clear so EXIT/Ctrl-C during the swap does not double-resume, and so a
# failed activate below can still open the queue without the trap also racing.
drained_for_idle=0
set +e
ssh "$HOST" "REMOTE_DIR=\"$REMOTE_DIR\" SHA=\"$sha\" HEALTH_WAIT_S=\"$HEALTH_WAIT_S\" HEALTH_POLL_S=\"$HEALTH_POLL_S\" DGXQ_DEPLOY_DRAINED=\"$deploy_drained_flag\" bash \"$remote_script\""
rc=$?
set -e
ssh "$HOST" "rm -f \"$remote_script\"" || true
# Activate owns resume on success. If it failed without resuming, open the queue again for when-idle deploys.
if [ "$deploy_drained_flag" = 1 ] && [ "$rc" -ne 0 ]; then
  # Best-effort: activate may have LEFT DRAINED on purpose after a bad rollback; still try resume when
  # the daemon answers and control is draining with no running work (sticky-drain incident 2026-12-07).
  resume_remote || true
fi
exit "$rc"
