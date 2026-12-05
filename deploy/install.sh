#!/usr/bin/env bash
# Install dgxq as a systemd user service on the Spark. Needs no sudo.
# Linger must be on so the service starts at boot: loginctl show-user "$USER" -p Linger
set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
umask 077
mkdir -p "$HOME/.config/dgxq" "$HOME/.local/bin" "$HOME/.config/systemd/user" "$HOME/.local/state/dgxq"
# Credentials and the queue database live here: the directories are the user's alone, even when they already existed.
chmod 700 "$HOME/.config/dgxq" "$HOME/.local/state/dgxq"

if [ ! -f "$HOME/.config/dgxq/token" ]; then
  python3 -c 'import secrets; print(secrets.token_hex(32))' > "$HOME/.config/dgxq/token"
fi
chmod 600 "$HOME/.config/dgxq/token"

ts_ip="$(tailscale ip -4 2>/dev/null | head -1 || true)"
bind="127.0.0.1${ts_ip:+,$ts_ip}"
# Generated bind/port live in env.managed; operator custom settings in ~/.config/dgxq/env are never overwritten.
if [ -f "$HOME/.config/dgxq/env" ] && [ ! -f "$HOME/.config/dgxq/env.managed" ]; then
  # One-time migration from pre-0.5.0 installs where install.sh wrote DGXQ_BIND/DGXQ_PORT directly into env.
  tmp_env="$(mktemp "$HOME/.config/dgxq/env.XXXXXX")"
  grep -vE '^(DGXQ_BIND|DGXQ_PORT)=' "$HOME/.config/dgxq/env" > "$tmp_env" || true
  chmod 600 "$tmp_env"
  mv "$tmp_env" "$HOME/.config/dgxq/env"
fi
printf 'DGXQ_BIND=%s\nDGXQ_PORT=7878\n' "$bind" > "$HOME/.config/dgxq/env.managed"
chmod 600 "$HOME/.config/dgxq/env.managed"
[ -f "$HOME/.config/dgxq/env" ] && chmod 600 "$HOME/.config/dgxq/env"

if command -v loginctl >/dev/null 2>&1; then
  linger="$(loginctl show-user "$USER" -p Linger --value 2>/dev/null || true)"
  if [ -n "$linger" ] && [ "$linger" != "yes" ]; then
    echo "warning: loginctl Linger=$linger for $USER; enable with: sudo loginctl enable-linger $USER" >&2
  fi
fi

chmod +x "$repo/bin/dgxq"
ln -sf "$repo/bin/dgxq" "$HOME/.local/bin/dgxq"
sed "s|__REPO__|$repo|g" "$repo/deploy/dgxq.service" > "$HOME/.config/systemd/user/dgxq.service"

systemctl --user daemon-reload
systemctl --user enable dgxq.service
systemctl --user restart dgxq.service
sleep 1
status_out="$(systemctl --user --no-pager --lines=8 status dgxq.service 2>&1 || true)"
printf '%s\n' "$status_out" | head -n 12 || true
echo "bind: $bind"
