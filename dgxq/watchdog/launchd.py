"""Install / uninstall macOS LaunchAgent for the watchdog."""

from __future__ import annotations

import os
import plistlib
import subprocess
import sys
import time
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


def _plist_python(path: Path) -> Path | None:
    try:
        data = plistlib.loads(path.read_bytes())
        for arg in data.get("ProgramArguments") or []:
            if "python" in Path(arg).name and Path(arg).exists():
                return Path(arg)
    except Exception:
        pass
    return None


def reload(*, reinstall: bool = True, repo: Path | None = None) -> tuple[bool, str]:
    """Reinstall non-editable wheel into the LaunchAgent venv (if present) and bootout/bootstrap.

    A non-editable wheel is used because macOS TCC blocks launchd from reading editable .pth
    targets under ~/Desktop. Full bootout/bootstrap + pkill avoids stale python children surviving
    caffeinate termination.
    """
    path = plist_path()
    if not path.exists():
        raise RuntimeError(f"LaunchAgent plist not found: {path} (run `dgxq watchdog install` first)")
    py = _plist_python(path) or Path(python_executable())
    if reinstall:
        repo_dir = repo
        if repo_dir is None:
            for cand in (
                py.parent.parent.parent if py.parent.parent.name == ".venv" else None,
                Path(__file__).resolve().parents[2],
            ):
                if cand is not None and (cand / "pyproject.toml").is_file() and (cand / "dgxq" / "__init__.py").is_file():
                    repo_dir = cand
                    break
        pip = py.parent / "pip"
        if repo_dir is not None and pip.is_file():
            r = subprocess.run(
                [str(pip), "install", "--no-deps", "--force-reinstall", str(repo_dir)],
                capture_output=True, text=True,
            )
            if r.returncode != 0:
                raise RuntimeError(r.stderr.strip() or r.stdout.strip() or "pip reinstall failed")
    domain = f"gui/{os.getuid()}"
    subprocess.run(["launchctl", "bootout", domain, str(path)], capture_output=True)
    time.sleep(1.0)
    subprocess.run(["pkill", "-f", r"main\(\['watchdog', 'run'\]\)"], capture_output=True)
    time.sleep(1.0)
    r = subprocess.run(["launchctl", "bootstrap", domain, str(path)], capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(r.stderr.strip() or r.stdout.strip() or "launchctl bootstrap failed")
    return True, f"reloaded {LABEL} ({py})"
