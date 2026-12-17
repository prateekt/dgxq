"""Install / uninstall macOS LaunchAgent for the watchdog."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

LABEL = "com.prateek.dgxq.watchdog"
PLIST_NAME = f"{LABEL}.plist"


def agents_dir() -> Path:
    return Path.home() / "Library" / "LaunchAgents"


def plist_path() -> Path:
    return agents_dir() / PLIST_NAME


def repo_plist_template() -> Path:
    return Path(__file__).resolve().parents[2] / "deploy" / "launchd" / PLIST_NAME


def python_executable() -> str:
    return sys.executable


def render_plist(log_dir: Path) -> str:
    py = python_executable()
    # Invoke CLI without relying on PATH or python -m packaging.
    code = "from dgxq.cli import main; raise SystemExit(main(['watchdog', 'run']))"
    log_out = str(log_dir / "watchdog.launchd.out.log")
    log_err = str(log_dir / "watchdog.launchd.err.log")
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>{LABEL}</string>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>ProcessType</key>
  <string>Background</string>
  <key>WorkingDirectory</key>
  <string>{Path.home()}</string>
  <key>ProgramArguments</key>
  <array>
    <string>/usr/bin/caffeinate</string>
    <string>-i</string>
    <string>{py}</string>
    <string>-c</string>
    <string>{code}</string>
  </array>
  <key>StandardOutPath</key>
  <string>{log_out}</string>
  <key>StandardErrorPath</key>
  <string>{log_err}</string>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key>
    <string>/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin:{Path(py).parent}</string>
  </dict>
</dict>
</plist>
"""


def install() -> Path:
    from .config import logs_dir
    agents_dir().mkdir(parents=True, exist_ok=True)
    path = plist_path()
    path.write_text(render_plist(logs_dir()), encoding="utf-8")
    subprocess.run(["launchctl", "unload", str(path)], capture_output=True)
    r = subprocess.run(["launchctl", "load", str(path)], capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(r.stderr or r.stdout or "launchctl load failed")
    return path


def uninstall() -> None:
    path = plist_path()
    if path.exists():
        subprocess.run(["launchctl", "unload", str(path)], capture_output=True)
        path.unlink(missing_ok=True)
