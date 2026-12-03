#!/usr/bin/env bash
# Install dgxq as a systemd user service on the Spark. Needs no sudo.
# Linger must be on so the service starts at boot: loginctl show-user "$USER" -p Linger
set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
umask 077
mkdir -p "$HOME/.config/dgxq" "$HOME/.local/bin" "$HOME/.config/systemd/user" "$HOME/.local/state/dgxq"

if [ ! -f "$HOME/.config/dgxq/token" ]; then
  python3 -c 'import secrets; print(secrets.token_hex(32))' > "$HOME/.config/dgxq/token"
fi
chmod 600 "$HOME/.config/dgxq/token"

ts_ip="$(tailscale ip -4 2>/dev/null | head -1 || true)"
bind="127.0.0.1${ts_ip:+,$ts_ip}"
printf 'DGXQ_BIND=%s\nDGXQ_PORT=7878\n' "$bind" > "$HOME/.config/dgxq/env"

chmod +x "$repo/bin/dgxq"
ln -sf "$repo/bin/dgxq" "$HOME/.local/bin/dgxq"
sed "s|__REPO__|$repo|g" "$repo/deploy/dgxq.service" > "$HOME/.config/systemd/user/dgxq.service"

systemctl --user daemon-reload
systemctl --user enable dgxq.service
systemctl --user restart dgxq.service
sleep 1
systemctl --user --no-pager status dgxq.service | head -12
echo "bind: $bind"
