#!/usr/bin/env bash
# Deploy the committed dgxq tree to the Spark. The Mac repo is the source of truth.
#
#   deploy/push.sh --dry-run    show what would be deployed, change nothing
#   deploy/push.sh              stage HEAD at ~/dgxq.next on the Spark. The running daemon is not touched.
#   deploy/push.sh --activate   stage, then swap it in, restart the service, verify, and roll back on failure
#   deploy/push.sh --force      skip the idle and drift checks (the daemon restart still never runs under a job)
#
# It refuses a dirty tree, a queue with a running job, and Spark files that were edited by hand since the last deploy.
# The idle check uses `dgxq status`, which every dgxq version has, so it works for the first rollout from 0.1.0.
#
# Environment: DGXQ_SPARK_HOST (default dgx-spark), DGXQ_REMOTE_DIR (default dgxq), DGXQ_HEALTH_WAIT_S (default 45), DGXQ_HEALTH_POLL_S (default 1).
set -euo pipefail

HOST="${DGXQ_SPARK_HOST:-dgx-spark}"
REMOTE_DIR="${DGXQ_REMOTE_DIR:-dgxq}"
HEALTH_WAIT_S="${DGXQ_HEALTH_WAIT_S:-45}"
HEALTH_POLL_S="${DGXQ_HEALTH_POLL_S:-1}"
DRY=0
FORCE=0
ACTIVATE=0
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY=1 ;;
    --force) FORCE=1 ;;
    --activate) ACTIVATE=1 ;;
    *) echo "unknown option: $arg" >&2; exit 2 ;;
  esac
done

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
  exit 0
fi

# 1. Refuse while a job is running, unless forced. Parsed from `dgxq status`, which old and new clients both have.
#    A running job prints `RUNNING  #<id> ...`; an idle box prints `RUNNING  none (...)`, which is not a job.
if [ "$FORCE" = 0 ]; then
  if ! status_out="$(ssh "$HOST" '~/.local/bin/dgxq status' 2>&1)"; then
    echo "refusing: could not read the queue on $HOST: $(printf '%s' "$status_out" | head -1). Use --force if the daemon is down." >&2
    exit 1
  fi
  running="$(printf '%s\n' "$status_out" | grep -cE '^RUNNING +#[0-9]' || true)"
  if [ "${running:-0}" -ne 0 ]; then
    echo "refusing: $running job(s) running on the DGX queue. Wait for it to finish; a restart would end it." >&2
    exit 1
  fi
fi

# 2. Drift check: the Spark copy must match the manifest written by the last deploy.
if [ "$FORCE" = 0 ]; then
  if ssh "$HOST" "test -f $REMOTE_DIR/MANIFEST.sha256"; then
    if ! ssh "$HOST" "cd $REMOTE_DIR && shasum -a 256 -c --quiet MANIFEST.sha256" >/dev/null 2>&1; then
      echo "refusing: files on the Spark differ from the last deploy (hand edits?). Inspect them, or pass --force." >&2
      exit 1
    fi
  fi
fi

# 3. Stage exactly the committed tree beside the live one.
manifest="$(mktemp)"
trap 'rm -f "$manifest"' EXIT
git ls-files -z | xargs -0 shasum -a 256 > "$manifest"
ssh "$HOST" "rm -rf $REMOTE_DIR.next && mkdir -p $REMOTE_DIR.next"
git archive --format=tar HEAD | ssh "$HOST" "cd $REMOTE_DIR.next && tar -xf -"
scp -q "$manifest" "$HOST:$REMOTE_DIR.next/MANIFEST.sha256"
ssh "$HOST" "echo $sha > $REMOTE_DIR.next/VERSION"

if [ "$ACTIVATE" = 0 ]; then
  echo "staged $sha at $HOST:$REMOTE_DIR.next. The running daemon was not touched."
  echo "to go live: deploy/push.sh --activate"
  exit 0
fi

# 4. Activate: the script ships with this commit and runs on the Spark (it must not depend on the tree it replaces).
remote_script="/tmp/dgxq-activate-$sha.sh"
scp -q "$repo/deploy/activate.sh" "$HOST:$remote_script"
set +e
ssh "$HOST" "REMOTE_DIR=$REMOTE_DIR SHA=$sha HEALTH_WAIT_S=$HEALTH_WAIT_S HEALTH_POLL_S=$HEALTH_POLL_S bash $remote_script"
rc=$?
set -e
ssh "$HOST" "rm -f $remote_script" || true
exit "$rc"
