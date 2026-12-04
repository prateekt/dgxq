#!/usr/bin/env bash
# Runs ON the Spark (deploy/push.sh --activate copies it over and runs it). Swaps the staged tree in, restarts the
# service, checks that the new daemon answers as the new version, and rolls back to the previous tree if it does not.
#
# Environment: REMOTE_DIR (default dgxq, relative to $HOME), SHA (for the backup name), HEALTH_WAIT_S (default 45), HEALTH_POLL_S (default 1).
#
# Layout in $HOME:  dgxq (live) | dgxq.next (staged by push.sh) | dgxq.prev (the tree this replaced) | dgxq.failed
#
# Safety order: refuse if a job is running, back up and verify queue.db, swap, install, verify, else roll back.
# A rollback needs no database restore: the previous code reads and writes the upgraded database (tests/test_upgrade.py).
set -uo pipefail

REMOTE_DIR="${REMOTE_DIR:-dgxq}"
HEALTH_WAIT_S="${HEALTH_WAIT_S:-45}"
HEALTH_POLL_S="${HEALTH_POLL_S:-1}"
cd "$HOME" || exit 1
cur="$HOME/$REMOTE_DIR"
next="$cur.next"
prev="$cur.prev"
failed="$cur.failed"
dgxq_bin="$HOME/.local/bin/dgxq"
state="${DGXQ_STATE_DIR:-$HOME/.local/state/dgxq}"

say() { echo "[activate] $*"; }
refuse() { echo "[activate] refusing: $*" >&2; exit 1; }

running_jobs() { "$dgxq_bin" status 2>/dev/null </dev/null | grep -cE '^RUNNING +#[0-9]' || true; }

[ -d "$next" ] || refuse "nothing is staged at $next"

# 1. Never restart under a running job.
if "$dgxq_bin" status >/dev/null 2>&1 </dev/null; then
  n="$(running_jobs)"
  [ "${n:-0}" -eq 0 ] || refuse "$n job(s) running. Deploy when the queue is idle."
else
  say "the current daemon is not answering; continuing, since nothing it ran can still be tracked"
fi

# 2. Back up the database and prove the backup is readable.
db="$state/queue.db"
backup=""
if [ -f "$db" ]; then
  mkdir -p "$state/backups"
  backup="$state/backups/pre-deploy-${SHA:-unknown}-$(date +%Y%m%d-%H%M%S).db"
  python3 - "$db" "$backup" <<'PY' || refuse "the database backup failed, so nothing was changed"
import sqlite3, sys
src = sqlite3.connect(sys.argv[1])
dst = sqlite3.connect(sys.argv[2])
src.backup(dst)
ok = dst.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
dst.close()
src.close()
sys.exit(0 if ok else 1)
PY
  say "database backed up to $backup"
fi

# 3. Swap the trees. The live tree is kept as .prev until the next deploy.
had_prev=0
if [ -d "$cur" ]; then
  rm -rf "$prev"
  mv "$cur" "$prev" || refuse "could not move $cur aside"
  had_prev=1
fi
mv "$next" "$cur" || { [ "$had_prev" = 1 ] && mv "$prev" "$cur"; refuse "could not move the staged tree into place"; }
say "tree swapped: $(cat "$cur/VERSION" 2>/dev/null || echo unknown) is live, the old one is at $prev"

# 4. Install the unit and restart the service from the new tree.
install_ok=1
( cd "$cur" && bash deploy/install.sh ) </dev/null || install_ok=0

# 5. The new daemon must answer, as the new version, on the new endpoints.
want="$(sed -n 's/^__version__ = "\(.*\)"/\1/p' "$cur/dgxq/__init__.py" | head -1)"
healthy() {
  local first rc
  first="$("$dgxq_bin" status 2>/dev/null </dev/null | head -1)" || return 1
  case "$first" in "dgxq $want "*) ;; *) return 1 ;; esac
  "$dgxq_bin" free >/dev/null 2>&1 </dev/null
  rc=$?
  case "$rc" in 0|20|21|22|23) return 0 ;; *) return 1 ;; esac
}
ok=0
if [ "$install_ok" = 1 ]; then
  tries="$(awk -v w="$HEALTH_WAIT_S" -v p="$HEALTH_POLL_S" 'BEGIN { n = int(w / p); if (n < 1) n = 1; print n }')"
  for _ in $(seq 1 "$tries"); do
    if healthy; then ok=1; break; fi
    sleep "$HEALTH_POLL_S"
  done
fi

if [ "$ok" = 1 ]; then
  rm -rf "$failed"
  say "new daemon is healthy: $("$dgxq_bin" status 2>/dev/null </dev/null | head -1)"
  [ -n "$backup" ] && say "pre-deploy backup: $backup"
  say "to roll back: bash $prev/deploy/install.sh   (the previous tree is kept at $prev)"
  exit 0
fi

# 6. Roll back.
echo "[activate] the new daemon did not come up as dgxq $want within ${HEALTH_WAIT_S}s. ROLLING BACK." >&2
if [ "$had_prev" != 1 ]; then
  echo "[activate] there is no previous tree to restore. Inspect: systemctl --user status dgxq; journalctl --user -u dgxq" >&2
  exit 1
fi
rm -rf "$failed"
mv "$cur" "$failed"
mv "$prev" "$cur"
( cd "$cur" && bash deploy/install.sh ) </dev/null || echo "[activate] the previous install.sh failed too. Inspect by hand." >&2
sleep "$HEALTH_POLL_S"
say "previous daemon: $("$dgxq_bin" status 2>/dev/null </dev/null | head -1)"
say "the failed tree is kept at $failed. Backup, if you want it: ${backup:-none}"
exit 1
