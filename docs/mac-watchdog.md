# Power watchdog (Desktop Linux / macOS)

A companion host on the same LAN as the Tapo/Kasa plug (currently Desktop `cyborg-one` via `systemd --user`, or a Mac via `launchd`) watches the DGX Spark and, if you have a Tapo/Kasa plug on the DGX power brick, hard power-cycles it when the host is dead.

**Core `dgxq` does not need a plug.** Queue submit/wait/doctor work the same. The plug only adds power-cycle and watt diagnostics.

## Setup

```bash
cd ~/dgxq                         # or ~/Desktop/cursor_proj/dgxq on macOS
python3 -m venv .venv && source .venv/bin/activate
pip install '.[watchdog]'        # installs dgxq + TPAP-capable python-kasa (alias: '.[mac]')
```

Credentials (never commit):

```bash
# Option A: env
export KASA_USERNAME='you@email.com'
export KASA_PASSWORD='…'

# Option B: file mode 600
mkdir -p ~/.config/dgxq
cat > ~/.config/dgxq/kasa_credentials <<'EOF'
KASA_USERNAME=you@email.com
KASA_PASSWORD=…
EOF
chmod 600 ~/.config/dgxq/kasa_credentials
```

`dgxq power` will also try to import `KASA_*` from `~/Desktop/cursor_proj/api_keys.rtf` once if present.

Confirm the plug:

```bash
dgxq power status
dgxq watchdog health
```

## UEFI Auto Boot (required before unattended cycles)

In DGX Spark firmware:

Advanced → Power On Behavior → After Power Loss Behavior → **Auto Boot**

Cycles stay **disabled** until you opt in:

```bash
dgxq watchdog enable-cycles
```

Until then the watchdog only monitors and writes `~/.config/dgxq/watchdog_status.json`.

## Run

```bash
dgxq watchdog run --once     # one tick
dgxq watchdog run            # foreground loop
dgxq watchdog install        # systemd --user on Linux (enable linger!), LaunchAgent on macOS
dgxq watchdog uninstall
dgxq watchdog reload         # reinstall wheel + restart service
```

On Linux (`cyborg-one`), enable linger once so the user service starts on boot without a login session:

```bash
loginctl enable-linger "$USER"
systemctl --user status dgxq-watchdog
```

Maintenance kill-switch (no cycles):

```bash
dgxq watchdog maintenance on
dgxq watchdog maintenance off
```

## Charts

Every tick appends metrics to `~/.local/state/dgxq/watchdog_metrics.jsonl` on Linux (`~/Library/Logs/dgxq/watchdog_metrics.jsonl` on macOS).

```bash
dgxq watchdog chart --since 6h
open "$(dgxq watchdog chart --since 1h)"
```

## Crash-suspect retries

When the host dies, the last GPU/bench job snapshot becomes `retry_blocked` in `watchdog_status.json`. Agents must **not** run `dgxq retry --mine --failed` wholesale while blocked labels are set.

```bash
dgxq watchdog status
dgxq watchdog unblock-label some-label
```

## Agent note (exit 69)

If `dgxq` returns exit 69 (daemon unreachable), read `~/.config/dgxq/watchdog_status.json`. If `state` is `recovering` or `cycling`, wait and retry. If `maintenance` / storm, tell the human. Do not fall back to bare SSH GPU work.
