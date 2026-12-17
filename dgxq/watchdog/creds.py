"""Tapo / Kasa credentials. Never print password values."""

from __future__ import annotations

import os
import re
from pathlib import Path

from ..cli.client import config_dir


def credentials_path() -> Path:
    return config_dir() / "kasa_credentials"


def load_kasa_credentials() -> tuple[str, str] | None:
    user = os.environ.get("KASA_USERNAME") or os.environ.get("TAPO_USERNAME")
    password = os.environ.get("KASA_PASSWORD") or os.environ.get("TAPO_PASSWORD")
    if user and password:
        return user, password
    path = credentials_path()
    if not path.exists():
        return None
    text = path.read_text(encoding="utf-8")
    parsed: dict[str, str] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" in line:
            k, _, v = line.partition("=")
        elif ":" in line:
            k, _, v = line.partition(":")
        else:
            continue
        parsed[k.strip().upper()] = v.strip().strip("'\"")
    user = parsed.get("KASA_USERNAME") or parsed.get("USERNAME") or parsed.get("EMAIL")
    password = parsed.get("KASA_PASSWORD") or parsed.get("PASSWORD")
    if user and password:
        return user, password
    return None


def save_kasa_credentials(username: str, password: str) -> Path:
    path = credentials_path()
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    path.write_text(f"KASA_USERNAME={username}\nKASA_PASSWORD={password}\n", encoding="utf-8")
    path.chmod(0o600)
    return path


def import_from_api_keys_rtf(rtf_path: Path | None = None) -> Path | None:
    """One-time import from Desktop api_keys.rtf. Returns credentials path or None."""
    path = rtf_path or Path.home() / "Desktop" / "cursor_proj" / "api_keys.rtf"
    if not path.exists():
        return None
    raw = path.read_text(errors="replace")
    text = re.sub(r"\\[a-z]+\d*\s?", " ", raw)
    text = re.sub(r"[{}]", "\n", text).replace("\\", "")
    user = password = None
    for line in text.splitlines():
        m = re.match(r"\s*KASA_USERNAME\s*:\s*(\S+)", line)
        if m:
            user = m.group(1).strip()
        m = re.match(r"\s*KASA_PASSWORD\s*:\s*(\S+)", line)
        if m:
            password = m.group(1).strip().rstrip("\\")
    if not user or not password:
        return None
    return save_kasa_credentials(user, password)
