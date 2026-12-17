#!/usr/bin/env bash
# Runs ON the Spark (deploy/push.sh --activate copies it over and runs it). Swaps the staged tree in, restarts the
# service, checks that the new daemon answers as the new version, and rolls back to the previous tree if it does not.
#
# Environment: REMOTE_DIR (default dgxq, relative to $HOME), SHA (for the backup name), HEALTH_WAIT_S (default 45), HEALTH_POLL_S (default 1).
#
# Layout in $HOME:  dgxq (live) | dgxq.next (staged by push.sh) | dgxq.prev (the tree this replaced) | dgxq.failed
#
# Safety order: lock, verify manifest, drain if open, refuse if a job is running, back up and verify queue.db,
# swap, install, verify, resume if we drained, else roll back.
# A rollback needs no database restore: the previous code reads and writes the upgraded database (tests/test_upgrade.py).
set -uo pipefail
# Files this script creates (the lock, backups, the staged trees) are readable by this user only.
umask 077

REMOTE_DIR="${REMOTE_DIR:-dgxq}"
HEALTH_WAIT_S="${HEALTH_WAIT_S:-45}"
HEALTH_POLL_S="${HEALTH_POLL_S:-1}"
WHEN_IDLE=0
WHEN_IDLE_DRAIN="${WHEN_IDLE_DRAIN:-1}"
WHEN_IDLE_TIMEOUT_S="${WHEN_IDLE_TIMEOUT_S:-21600}"
WHEN_IDLE_POLL_S="${WHEN_IDLE_POLL_S:-30}"
WHEN_IDLE_MAX_ERRORS="${WHEN_IDLE_MAX_ERRORS:-10}"
WHEN_IDLE_BACKOFF_MAX_S="${WHEN_IDLE_BACKOFF_MAX_S:-60}"
SELF_SCRIPT="${BASH_SOURCE[0]:-$0}"
for arg in "$@"; do
  case "$arg" in
    --when-idle) WHEN_IDLE=1 ;;
    --no-drain) WHEN_IDLE_DRAIN=0 ;;
    *) echo "[activate] unknown option: $arg" >&2; exit 2 ;;
  esac
done
cd "$HOME" || exit 1
cur="$HOME/$REMOTE_DIR"
next="$cur.next"
prev="$cur.prev"
failed="$cur.failed"
dgxq_bin="$HOME/.local/bin/dgxq"
state="${DGXQ_STATE_DIR:-$HOME/.local/state/dgxq}"

say() { echo "[activate] $*"; }
refuse() { echo "[activate] refusing: $*" >&2; exit 1; }

# Prevent concurrent activations (portable mkdir lock with stale-lock recovery).
mkdir -p "$state"
lockdir="$state/deploy.lock.d"
acquire_lock() {
  if mkdir "$lockdir" 2>/dev/null; then
    printf '%s\n' "$$" > "$lockdir/pid" 2>/dev/null || true
    return 0
  fi
  # Recover from a killed/crashed prior activate.sh (dead PID, or empty lockdir older than 60s).
  local old_pid=""
  if [ -f "$lockdir/pid" ]; then
    old_pid="$(cat "$lockdir/pid" 2>/dev/null || true)"
  fi
  if [ -n "$old_pid" ] && [ "$old_pid" != "$$" ]; then
    if ! kill -0 "$old_pid" 2>/dev/null; then
      say "recovering stale deploy lock from dead pid $old_pid"
      rm -rf "$lockdir" 2>/dev/null || true
      if mkdir "$lockdir" 2>/dev/null; then
        printf '%s\n' "$$" > "$lockdir/pid" 2>/dev/null || true
        return 0
      fi
    fi
  elif [ -z "$old_pid" ] && [ -d "$lockdir" ]; then
    local stale=0
    stale="$(python3 - "$lockdir" <<'PY' 2>/dev/null || echo 0
import os, sys, time
try:
    age = time.time() - os.path.getmtime(sys.argv[1])
    print(1 if age > 60 else 0)
except OSError:
    print(0)
PY
)"
    if [ "$stale" = "1" ]; then
      say "recovering stale pid-less deploy lock ($lockdir)"
      rm -rf "$lockdir" 2>/dev/null || true
      if mkdir "$lockdir" 2>/dev/null; then
        printf '%s\n' "$$" > "$lockdir/pid" 2>/dev/null || true
        return 0
      fi
    fi
  fi
  return 1
}
if ! acquire_lock; then
  refuse "another deploy is already in progress ($lockdir)"
fi
drained_by_us=0
lock_cleaned=0
cleanup_lock() {
  [ "$lock_cleaned" = 1 ] && return 0
  lock_cleaned=1
  if [ "$drained_by_us" = 1 ]; then
    "$dgxq_bin" resume >/dev/null 2>&1 </dev/null || true
    drained_by_us=0
  fi
  rm -f "$lockdir/pid" 2>/dev/null || true
  rmdir "$lockdir" 2>/dev/null || true
  if [ "${DGXQ_ACTIVATE_SELF_DELETE:-0}" = "1" ] && [ -f "$SELF_SCRIPT" ]; then
    rm -f "$SELF_SCRIPT" 2>/dev/null || true
  fi
}
trap cleanup_lock EXIT INT TERM HUP

running_jobs() {
  local json
  json="$("$dgxq_bin" status --json 2>/dev/null </dev/null || true)"
  if [ -n "$json" ] && printf '%s' "$json" | python3 -c 'import json,sys; json.load(sys.stdin)' >/dev/null 2>&1; then
    printf '%s' "$json" | python3 -c 'import json,sys; d=json.load(sys.stdin); r=d.get("running_all") or ([d["running"]] if d.get("running") else []); print(len(r))'
    return 0
  fi
  "$dgxq_bin" status 2>/dev/null </dev/null | grep -cE '^RUNNING +#[0-9]' || true
}

[ -d "$next" ] || refuse "nothing is staged at $next"

# 0. Verify staged tree integrity before touching anything.
if [ -f "$next/MANIFEST.sha256" ]; then
  if command -v sha256sum >/dev/null 2>&1; then
    ( cd "$next" && sha256sum -c --quiet MANIFEST.sha256 ) || refuse "staged tree failed MANIFEST.sha256 verification"
  elif command -v shasum >/dev/null 2>&1; then
    ( cd "$next" && shasum -a 256 -c --quiet MANIFEST.sha256 ) || refuse "staged tree failed MANIFEST.sha256 verification"
  fi
fi

# 1. Drain (closing the TOCTOU window where a job starts mid-swap) and never restart under a running job.
# With --when-idle, poll locally on the Spark using wall-clock time until running=0 (draining new claims
# when WHEN_IDLE_DRAIN=1) with retry on transient status errors.
# Ownership of resume: if control is already draining (e.g. push.sh --when-idle drained first), we still claim
# drained_by_us so a healthy activate always resumes. Leaving drained is only for failed rollback verify.
if "$dgxq_bin" status >/dev/null 2>&1 </dev/null; then
  prev_control="$("$dgxq_bin" status --json 2>/dev/null </dev/null | python3 -c 'import json,sys; print((json.load(sys.stdin) or {}).get("control",""))' 2>/dev/null || true)"
  if [ "$prev_control" = "open" ] || [ "$prev_control" = "draining" ] || [ "${DGXQ_DEPLOY_DRAINED:-0}" = "1" ]; then
    if [ "$prev_control" = "open" ]; then
      if [ "$WHEN_IDLE" = 0 ] || [ "$WHEN_IDLE_DRAIN" = 1 ]; then
        if "$dgxq_bin" drain >/dev/null 2>&1 </dev/null; then
          drained_by_us=1
          say "drained queue for swap"
        fi
      fi
    else
      # Already draining (when-idle) or deploy told us it drained: own the resume on success.
      drained_by_us=1
      say "queue already draining; will resume after a healthy swap"
    fi
  fi
  if [ "$WHEN_IDLE" = 1 ]; then
    wait_start="$(date +%s)"
    err_count=0
    while true; do
      now_ts="$(date +%s)"
      elapsed=$((now_ts - wait_start))
      if ! "$dgxq_bin" status >/dev/null 2>&1 </dev/null; then
        err_count=$((err_count + 1))
        if [ "$err_count" -ge "$WHEN_IDLE_MAX_ERRORS" ]; then
          refuse "dgxq status failed ${err_count} consecutive times while waiting for idle"
        fi
        backoff=$((5 << (err_count - 1)))
        [ "$backoff" -gt "$WHEN_IDLE_BACKOFF_MAX_S" ] && backoff="$WHEN_IDLE_BACKOFF_MAX_S"
        say "transient status error (${err_count}/${WHEN_IDLE_MAX_ERRORS}); retrying in ${backoff}s (${elapsed}s elapsed)"
        sleep "$backoff"
        continue
      fi
      err_count=0
      n="$(running_jobs)"
      if [ "${n:-0}" -eq 0 ]; then
        if [ "$drained_by_us" = 0 ]; then
          if "$dgxq_bin" drain >/dev/null 2>&1 </dev/null; then
            drained_by_us=1
            say "drained queue for swap"
          fi
          n="$(running_jobs)"
          if [ "${n:-0}" -ne 0 ]; then
            say "post-drain race (${n} running); continuing wait"
            continue
          fi
        fi
        break
      fi
      if [ "$elapsed" -ge "$WHEN_IDLE_TIMEOUT_S" ]; then
        refuse "$n job(s) still running after ${WHEN_IDLE_TIMEOUT_S}s (${elapsed}s elapsed). Queue resumed; nothing changed."
      fi
      say "waiting for running=0 (${n} running, ${elapsed}s elapsed)"
      sleep "$WHEN_IDLE_POLL_S"
    done
  else
    n="$(running_jobs)"
    [ "${n:-0}" -eq 0 ] || refuse "$n job(s) running (queued work may have claimed during the deploy window). Retry when the queue is idle."
  fi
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

# 5. The new daemon must answer as the new version, running the tree that was staged (its VERSION is the commit).
version_of() { sed -n 's/^__version__ = "\(.*\)"/\1/p' "$1/dgxq/__init__.py" | head -1; }
want="$(version_of "$cur")"
tries="$(awk -v w="$HEALTH_WAIT_S" -v p="$HEALTH_POLL_S" 'BEGIN { n = int(w / p); if (n < 1) n = 1; print n }')"

# healthy_as VERSION EXPECTED_SHA: when the daemon supports `status --json`, verify live daemon.version and
# daemon.sha directly from the running process (not merely on-disk VERSION). Fall back to text status only when
# status --json returns plain text (older clients or stub binaries).
healthy_as() {
  local version="$1" expect_sha="$2" status_out first live_res rc
  status_out="$("$dgxq_bin" status --json 2>/dev/null </dev/null)" || return 1
  # JSON is argv[3]: a <<'PY' heredoc owns stdin, so piping/here-string status cannot also feed the script.
  live_res="$(python3 - "$version" "$expect_sha" "$status_out" 2>/dev/null <<'PY' || echo fallback
import json, sys
want_v, want_sha, raw = sys.argv[1], sys.argv[2], (sys.argv[3] if len(sys.argv) > 3 else "").strip()
if not raw.startswith("{"):
    print("fallback"); sys.exit(0)
try:
    data = json.loads(raw)
except Exception:
    print("fallback"); sys.exit(0)
if not isinstance(data, dict):
    print("fallback"); sys.exit(0)
daemon = data.get("daemon") or {}
if daemon.get("version") != want_v:
    print("fail"); sys.exit(0)
if want_sha:
    live_sha = str(daemon.get("sha") or "")
    if not live_sha or not (live_sha == want_sha or live_sha.startswith(want_sha) or want_sha.startswith(live_sha)):
        print("fail"); sys.exit(0)
print("ok")
PY
)"
  if [ "$live_res" = "fail" ]; then
    return 1
  elif [ "$live_res" != "ok" ]; then
    # Avoid `status | head -1` under pipefail: extra status lines (e.g. QUEUED) SIGPIPE the
    # writer and make the pipeline non-zero even when the first line is correct (0.18).
    first="$("$dgxq_bin" status 2>/dev/null </dev/null)" || return 1
    first="${first%%$'\n'*}"
    case "$first" in "dgxq $version "*) ;; *) return 1 ;; esac
    if [ -n "$expect_sha" ] && [ "$(cat "$cur/VERSION" 2>/dev/null || true)" != "$expect_sha" ]; then
      return 1
    fi
  fi
  "$dgxq_bin" free >/dev/null 2>&1 </dev/null
  rc=$?
  # 25 = draining/paused (admit blocked). Activate often runs while still draining and resumes after
  # health is confirmed — treat 25 as a live daemon, not a failed start (0.14 sticky-drain fix).
  case "$rc" in 0|20|21|22|23|24|25) return 0 ;; *) return 1 ;; esac
}
expect_sha=""
if [ -n "${SHA:-}" ] && [ "$SHA" != "unknown" ]; then expect_sha="$SHA"; fi

ok=0
if [ "$install_ok" = 1 ]; then
  for _ in $(seq 1 "$tries"); do
    if healthy_as "$want" "$expect_sha"; then ok=1; break; fi
    sleep "$HEALTH_POLL_S"
  done
fi

if [ "$ok" = 1 ]; then
  if [ "$drained_by_us" = 1 ]; then
    "$dgxq_bin" resume >/dev/null 2>&1 </dev/null || true
    drained_by_us=0
  fi
  rm -rf "$failed"
  say "new daemon is healthy and runs $(cat "$cur/VERSION" 2>/dev/null || echo unknown): $("$dgxq_bin" status 2>/dev/null </dev/null | head -1)"
  [ -n "$backup" ] && say "pre-deploy backup: $backup"
  say "to roll back: bash $prev/deploy/install.sh   (the previous tree is kept at $prev)"
  exit 0
fi

# 6. Roll back. The queue is resumed only after the previous daemon has been verified as healthy. If it cannot be
# verified, the queue stays drained: a job must not start on a daemon nobody has checked.
echo "[activate] the new daemon did not come up as dgxq $want within ${HEALTH_WAIT_S}s. ROLLING BACK." >&2
if [ "$had_prev" != 1 ]; then
  drained_by_us=0
  echo "[activate] there is no previous tree to restore. The queue is LEFT DRAINED. Inspect: systemctl --user status dgxq; journalctl --user -u dgxq" >&2
  exit 1
fi
rm -rf "$failed"
mv "$cur" "$failed"
mv "$prev" "$cur"
( cd "$cur" && bash deploy/install.sh ) </dev/null || echo "[activate] the previous install.sh reported an error. Checking it anyway." >&2
prev_version="$(version_of "$cur")"
restored=0
for _ in $(seq 1 "$tries"); do
  if healthy_as "$prev_version" ""; then restored=1; break; fi
  sleep "$HEALTH_POLL_S"
done
if [ "$restored" = 1 ]; then
  say "previous daemon verified healthy: $("$dgxq_bin" status 2>/dev/null </dev/null | head -1)"
else
  drained_by_us=0
  echo "[activate] the previous daemon did NOT verify either. The queue is LEFT DRAINED on purpose: inspect, then run: $dgxq_bin resume" >&2
fi
say "the failed tree is kept at $failed. Backup, if you want it: ${backup:-none}"
exit 1
