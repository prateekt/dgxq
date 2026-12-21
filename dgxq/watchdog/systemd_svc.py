"""Install / uninstall Linux systemd --user service for the watchdog."""

from __future__ import annotations

import shlex
import subprocess
import sys
from pathlib import Path

UNIT_NAME = "dgxq-watchdog.service"


def unit_dir() -> Path:
    return Path.home() / ".config" / "systemd" / "user"


def unit_path() -> Path:
    return unit_dir() / UNIT_NAME


def python_executable() -> str:
    return sys.executable


def render_unit(py: str | None = None) -> str:
    py_path = Path(py or python_executable())
    code = "import sys; sys.path = [p for p in sys.path if p not in ('', '.')]; from dgxq.cli import main; raise SystemExit(main(['watchdog', 'run']))"
    path_env = f"{py_path.parent}:/usr/local/bin:/usr/bin:/bin"
    exec_start = f"{shlex.quote(str(py_path))} -c {shlex.quote(code)}"
    return f"""[Unit]
Description=dgxq DGX Spark recovery watchdog
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory={Path.home()}
Environment=PYTHONSAFEPATH=1
Environment=PATH={path_env}
ExecStart={exec_start}
Restart=always
RestartSec=5

[Install]
WantedBy=default.target
"""


def _systemctl(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["systemctl", "--user", *args],
        capture_output=True,
        text=True,
    )


def install() -> Path:
    unit_dir().mkdir(parents=True, exist_ok=True)
    path = unit_path()
    path.write_text(render_unit(), encoding="utf-8")
    r = _systemctl("daemon-reload")
    if r.returncode != 0:
        raise RuntimeError(r.stderr.strip() or r.stdout.strip() or "systemctl --user daemon-reload failed")
    r = _systemctl("enable", "--now", UNIT_NAME)
    if r.returncode != 0:
        raise RuntimeError(r.stderr.strip() or r.stdout.strip() or f"systemctl --user enable --now {UNIT_NAME} failed")
    return path


def uninstall() -> None:
    path = unit_path()
    _systemctl("disable", "--now", UNIT_NAME)
    if path.exists():
        path.unlink(missing_ok=True)
    _systemctl("daemon-reload")


def _unit_python(path: Path) -> Path | None:
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.startswith("ExecStart="):
                tokens = shlex.split(line.split("=", 1)[1].strip())
                if tokens:
                    cand = Path(tokens[0])
                    if cand.exists():
                        return cand
    except Exception:
        pass
    return None


def reload(*, reinstall: bool = True, repo: Path | None = None) -> tuple[bool, str]:
    """Optionally reinstall the package into the service venv and restart the systemd user unit."""
    path = unit_path()
    if not path.exists():
        raise RuntimeError(f"systemd user unit not found: {path} (run `dgxq watchdog install` first)")
    py = _unit_python(path) or Path(python_executable())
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
                capture_output=True,
                text=True,
            )
            if r.returncode != 0:
                raise RuntimeError(r.stderr.strip() or r.stdout.strip() or "pip reinstall failed")
    r = _systemctl("daemon-reload")
    if r.returncode != 0:
        raise RuntimeError(r.stderr.strip() or r.stdout.strip() or "systemctl --user daemon-reload failed")
    r = _systemctl("restart", UNIT_NAME)
    if r.returncode != 0:
        raise RuntimeError(r.stderr.strip() or r.stdout.strip() or f"systemctl --user restart {UNIT_NAME} failed")
    return True, f"reloaded {UNIT_NAME} ({py})"
