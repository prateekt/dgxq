#!/usr/bin/env bash
# Deploy the committed dgxq tree to the Spark. Mac repo is the source of truth.
#
#   deploy/push.sh              deploy HEAD (refuses a dirty tree, a busy queue, or remote drift)
#   deploy/push.sh --dry-run    show what would be deployed, change nothing
#   deploy/push.sh --force      deploy even if the Spark copy was edited by hand
#
# Environment: DGXQ_SPARK_HOST (default dgx-spark), DGXQ_REMOTE_DIR (default dgxq).
set -euo pipefail

HOST="${DGXQ_SPARK_HOST:-dgx-spark}"
REMOTE_DIR="${DGXQ_REMOTE_DIR:-dgxq}"
DRY=0
FORCE=0
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY=1 ;;
    --force) FORCE=1 ;;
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
  exit 0
fi

# 1. Refuse while the queue is busy, unless forced. Deploys happen when idle or after drain.
if [ "$FORCE" = 0 ]; then
  if ! ssh "$HOST" '~/.local/bin/dgxq free' >/dev/null 2>&1; then
    echo "refusing: the DGX queue is busy. Wait for 'dgxq free' or run 'dgxq drain' first." >&2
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

# 3. Build a manifest from the committed tree and ship exactly that tree.
manifest="$(mktemp)"
trap 'rm -f "$manifest"' EXIT
git ls-files -z | xargs -0 shasum -a 256 > "$manifest"
ssh "$HOST" "mkdir -p $REMOTE_DIR"
git archive --format=tar HEAD | ssh "$HOST" "cd $REMOTE_DIR && tar -xf -"
scp -q "$manifest" "$HOST:$REMOTE_DIR/MANIFEST.sha256"
ssh "$HOST" "echo $sha > $REMOTE_DIR/VERSION"

echo "deployed $sha. Restart the service when the queue is drained: ssh $HOST 'systemctl --user restart dgxq'"
