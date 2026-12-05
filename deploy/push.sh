#!/usr/bin/env bash
# Deploy the committed dgxq tree to the Spark. The Mac repo is the source of truth.
#
#   deploy/push.sh --dry-run    show what would be deployed, change nothing
#   deploy/push.sh              stage HEAD at ~/dgxq.next on the Spark. The running daemon is not touched.
#   deploy/push.sh --activate   stage, then swap it in, restart the service, verify, and roll back on failure
#   deploy/push.sh --activate --when-idle
#                               as --activate, but wait for the queue to empty first instead of refusing. The swap
#                               itself drains the queue, so no job can start while it runs.
#   deploy/push.sh --force      skip the idle and drift checks (the daemon restart still never runs under a job)
#
# It refuses a dirty tree, a queue with a running job, and Spark files that were edited by hand since the last deploy.
# The idle check uses `dgxq status`, which every dgxq version has, so it works for the first rollout from 0.1.0.
#
# Environment: DGXQ_SPARK_HOST (default dgx-spark), DGXQ_REMOTE_DIR (default dgxq), DGXQ_HEALTH_WAIT_S (default 45),
# DGXQ_HEALTH_POLL_S (default 1), DGXQ_WHEN_IDLE_TIMEOUT_S (default 21600: give up waiting after six hours),
# DGXQ_WHEN_IDLE_POLL_S (default 30).
set -euo pipefail

HOST="${DGXQ_SPARK_HOST:-dgx-spark}"
REMOTE_DIR="${DGXQ_REMOTE_DIR:-dgxq}"
HEALTH_WAIT_S="${DGXQ_HEALTH_WAIT_S:-45}"
HEALTH_POLL_S="${DGXQ_HEALTH_POLL_S:-1}"
WHEN_IDLE_TIMEOUT_S="${DGXQ_WHEN_IDLE_TIMEOUT_S:-21600}"
WHEN_IDLE_POLL_S="${DGXQ_WHEN_IDLE_POLL_S:-30}"
DRY=0
FORCE=0
ACTIVATE=0
WHEN_IDLE=0
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY=1 ;;
    --force) FORCE=1 ;;
    --activate) ACTIVATE=1 ;;
    --when-idle) WHEN_IDLE=1 ;;
    *) echo "unknown option: $arg" >&2; exit 2 ;;
  esac
done
if [ "$WHEN_IDLE" = 1 ] && [ "$ACTIVATE" = 0 ]; then
  echo "--when-idle waits before the swap, so it needs --activate" >&2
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
  [ "$WHEN_IDLE" = 1 ] && echo "  would first wait for the queue to empty (up to ${WHEN_IDLE_TIMEOUT_S}s, polling every ${WHEN_IDLE_POLL_S}s)"
  exit 0
fi

# Running jobs on the queue, from `dgxq status`. A running job prints `RUNNING  #<id> ...`; an idle box prints
# `RUNNING  none (...)`, which is not a job. Exits non-zero (with a message) if the queue cannot be read.
running_jobs() {
  local out
  if ! out="$(ssh "$HOST" '~/.local/bin/dgxq status' 2>&1)"; then
    echo "refusing: could not read the queue on $HOST: $(printf '%s' "$out" | head -1). Use --force if the daemon is down." >&2
    return 2
  fi
  printf '%s\n' "$out" | grep -cE '^RUNNING +#[0-9]' || true
}

# 1. Refuse while a job is running, unless forced; with --when-idle, wait for the queue to empty instead.
if [ "$FORCE" = 0 ]; then
  if [ "$WHEN_IDLE" = 1 ]; then
    waited=0
    while true; do
      running="$(running_jobs)" || exit 1
      [ "${running:-0}" -eq 0 ] && break
      if [ "$waited" -ge "$WHEN_IDLE_TIMEOUT_S" ]; then
        echo "refusing: the queue on $HOST is still busy after ${WHEN_IDLE_TIMEOUT_S}s. Nothing was changed." >&2
        exit 1
      fi
      echo "[$(date '+%H:%M:%S')] waiting for $running running job(s) on $HOST to finish before deploying (${waited}s so far)"
      sleep "$WHEN_IDLE_POLL_S"
      waited=$((waited + WHEN_IDLE_POLL_S))
    done
    echo "[$(date '+%H:%M:%S')] queue on $HOST is empty; deploying"
  else
    running="$(running_jobs)" || exit 1
    if [ "${running:-0}" -ne 0 ]; then
      echo "refusing: $running job(s) running on the DGX queue. Wait for it to finish (or use --activate --when-idle); a restart would end it." >&2
      exit 1
    fi
  fi
fi

# 2. Drift check: the Spark copy must match the manifest written by the last deploy. Without --force a difference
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

# 3. Stage exactly the committed tree beside the live one.
manifest="$(mktemp)"
trap 'rm -f "$manifest"' EXIT
if command -v sha256sum >/dev/null 2>&1; then
  git ls-files -z | xargs -0 sha256sum > "$manifest"
else
  git ls-files -z | xargs -0 shasum -a 256 > "$manifest"
fi
ssh "$HOST" "rm -rf \"\$HOME/$REMOTE_DIR.next\" && mkdir -p \"\$HOME/$REMOTE_DIR.next\""
git archive --format=tar HEAD | ssh "$HOST" "cd \"\$HOME/$REMOTE_DIR.next\" && tar -xf -"
scp -q "$manifest" "$HOST:$REMOTE_DIR.next/MANIFEST.sha256"
ssh "$HOST" "printf '%s\n' \"$sha\" > \"\$HOME/$REMOTE_DIR.next/VERSION\""

if [ "$ACTIVATE" = 0 ]; then
  echo "staged $sha at $HOST:$REMOTE_DIR.next. The running daemon was not touched."
  echo "to go live: deploy/push.sh --activate"
  exit 0
fi

# 4. Activate: the script ships with this commit and runs on the Spark (it must not depend on the tree it replaces).
remote_script="$(ssh "$HOST" 'umask 077 && mkdir -p "$HOME/.local/state/dgxq" && chmod 700 "$HOME/.local/state/dgxq" && mktemp "$HOME/.local/state/dgxq/activate.XXXXXX.sh"')"
if [ -z "$remote_script" ]; then
  echo "refusing: failed to allocate temporary activate script on $HOST" >&2
  exit 1
fi
scp -q "$repo/deploy/activate.sh" "$HOST:$remote_script"
set +e
ssh "$HOST" "REMOTE_DIR=\"$REMOTE_DIR\" SHA=\"$sha\" HEALTH_WAIT_S=\"$HEALTH_WAIT_S\" HEALTH_POLL_S=\"$HEALTH_POLL_S\" bash \"$remote_script\""
rc=$?
set -e
ssh "$HOST" "rm -f \"$remote_script\"" || true
exit "$rc"
