"""Tapo / Kasa plug control. Lazy-imports python-kasa."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

from .config import WatchdogConfig
from .creds import load_kasa_credentials


class PlugError(RuntimeError):
    pass


@dataclass
class PlugStatus:
    host: str
    alias: str | None
    model: str | None
    is_on: bool | None
    watts: float | None
    voltage: float | None
    amps: float | None
    rssi: float | None
    overheated: bool | None
    overloaded: bool | None
    auto_off_enabled: bool | None
    on_since: str | None
    reachable: bool
    error: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "host": self.host,
            "alias": self.alias,
            "model": self.model,
            "is_on": self.is_on,
            "watts": self.watts,
            "voltage": self.voltage,
            "amps": self.amps,
            "rssi": self.rssi,
            "overheated": self.overheated,
            "overloaded": self.overloaded,
            "auto_off_enabled": self.auto_off_enabled,
            "on_since": self.on_since,
            "reachable": self.reachable,
            "error": self.error,
        }


def _require_kasa():
    try:
        import kasa  # noqa: F401
        from kasa import Credentials, Discover
        return Credentials, Discover
    except ImportError as exc:
        raise PlugError(
            "python-kasa is not installed. Run: pip install 'dgxq[watchdog]' "
            "(or pip install python-kasa). Core dgxq works without it."
        ) from exc


def _feat(dev, name: str, default=None):
    try:
        feat = dev.features.get(name)
        if feat is None:
            return default
        return feat.value
    except Exception:
        return default


async def _disconnect(dev) -> None:
    if dev is None:
        return
    try:
        if hasattr(dev, "disconnect"):
            await dev.disconnect()
            return
        proto = getattr(dev, "protocol", None)
        if proto is not None and hasattr(proto, "close"):
            await proto.close()
    except Exception:
        pass


async def _connect(host: str, username: str, password: str, timeout: float = 15.0):
    Credentials, Discover = _require_kasa()
    creds = Credentials(username, password)
    # Prefer discover (learns TPAP/KLAP from the device). Fall back to explicit SMART.TAPOPLUG + TPAP.
    dev = None
    try:
        dev = await Discover.discover_single(
            host,
            credentials=creds,
            timeout=timeout,
            discovery_timeout=timeout,
        )
        await dev.update()
        return dev
    except Exception:
        await _disconnect(dev)
        dev = None
    try:
        from kasa import Device
        from kasa.deviceconfig import (
            DeviceConfig,
            DeviceConnectionParameters,
            DeviceEncryptionType,
            DeviceFamily,
        )
        enc = getattr(DeviceEncryptionType, "Tpap", None) or getattr(DeviceEncryptionType, "TPAP", None)
        if enc is None:
            raise PlugError(
                "This python-kasa build has no TPAP support (needed for Tapo P115). "
                "Install: pip install 'dgxq[mac]' (pins the TPAP-capable python-kasa build)."
            )
        cfg = DeviceConfig(
            host=host,
            credentials=creds,
            timeout=timeout,
            connection_type=DeviceConnectionParameters(
                DeviceFamily.SmartTapoPlug,
                enc,
                login_version=2,
            ),
        )
        # HTTP TPAP settings commonly advertised by P115.
        try:
            cfg.connection_type.tpap_settings = {"tls": 0, "dac": 0, "noc": 0, "pake": [2], "port": 80}
        except Exception:
            pass
        dev = await Device.connect(config=cfg)
        await dev.update()
        return dev
    except PlugError:
        await _disconnect(dev)
        raise
    except Exception as exc:
        await _disconnect(dev)
        raise PlugError(f"connect failed: {type(exc).__name__}: {exc}") from exc


async def _with_device(host: str, username: str, password: str, fn):
    dev = await _connect(host, username, password)
    try:
        return await fn(dev)
    finally:
        await _disconnect(dev)

async def discover_by_alias(alias: str, timeout: float = 8.0) -> str | None:
    """Broadcast discover; return IP of first device matching alias (case-insensitive)."""
    try:
        Credentials, Discover = _require_kasa()
    except PlugError:
        return None
    creds = load_kasa_credentials()
    kwargs: dict[str, Any] = {"timeout": timeout, "discovery_timeout": timeout}
    if creds:
        kwargs["credentials"] = Credentials(creds[0], creds[1])
    try:
        devices = await Discover.discover(**kwargs)
    except Exception:
        return None
    want = alias.strip().lower()
    matched: str | None = None
    try:
        for ip, dev in devices.items():
            try:
                name = (getattr(dev, "alias", None) or "").strip().lower()
                if not name:
                    # Tapo TPAP/KLAP devices often omit alias from broadcast packets until update().
                    await dev.update()
                    name = (getattr(dev, "alias", None) or "").strip().lower()
                if name == want:
                    matched = str(ip)
                    break
            except Exception:
                continue
    finally:
        for dev in devices.values():
            await _disconnect(dev)
    return matched


async def resolve_host(cfg: WatchdogConfig) -> str:
    want = (cfg.plug_alias or "").strip().lower()
    if cfg.plug_host:
        creds = load_kasa_credentials()
        if creds:
            try:
                async def _check(dev):
                    return (getattr(dev, "alias", None) or "").strip().lower()
                alias = await _with_device(cfg.plug_host, creds[0], creds[1], _check)
                if not want or alias == want:
                    return cfg.plug_host
            except Exception:
                pass
    found = await discover_by_alias(cfg.plug_alias)
    return found or cfg.plug_host


def _status_from_dev(host: str, dev) -> PlugStatus:
    on_since = _feat(dev, "on_since")
    return PlugStatus(
        host=host,
        alias=getattr(dev, "alias", None),
        model=getattr(dev, "model", None),
        is_on=bool(dev.is_on),
        watts=_num(_feat(dev, "current_consumption")),
        voltage=_num(_feat(dev, "voltage")),
        amps=_num(_feat(dev, "current")),
        rssi=_num(_feat(dev, "rssi")),
        overheated=_feat(dev, "overheated"),
        overloaded=_feat(dev, "overloaded"),
        auto_off_enabled=_feat(dev, "auto_off_enabled"),
        on_since=str(on_since) if on_since is not None else None,
        reachable=True,
    )


def _unreachable(host: str, error: str) -> PlugStatus:
    return PlugStatus(
        host=host, alias=None, model=None, is_on=None, watts=None, voltage=None,
        amps=None, rssi=None, overheated=None, overloaded=None, auto_off_enabled=None,
        on_since=None, reachable=False, error=error,
    )


async def get_status(host: str) -> PlugStatus:
    creds = load_kasa_credentials()
    if not creds:
        return _unreachable(
            host,
            "missing KASA credentials (env KASA_USERNAME/KASA_PASSWORD or ~/.config/dgxq/kasa_credentials)",
        )
    try:
        async def _read(dev):
            return _status_from_dev(host, dev)
        return await _with_device(host, creds[0], creds[1], _read)
    except PlugError as exc:
        return _unreachable(host, str(exc))
    except Exception as exc:
        return _unreachable(host, f"{type(exc).__name__}: {exc}")


def _num(v) -> float | None:
    if v is None:
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


async def turn_on(host: str) -> PlugStatus:
    creds = load_kasa_credentials()
    if not creds:
        raise PlugError("missing KASA credentials")

    async def _on(dev):
        await dev.turn_on()
        await dev.update()
        return _status_from_dev(host, dev)

    return await _with_device(host, creds[0], creds[1], _on)


async def turn_off(host: str) -> PlugStatus:
    creds = load_kasa_credentials()
    if not creds:
        raise PlugError("missing KASA credentials")

    async def _off(dev):
        await dev.turn_off()
        await dev.update()
        return _status_from_dev(host, dev)

    return await _with_device(host, creds[0], creds[1], _off)


async def power_cycle(host: str, off_seconds: float = 15.0) -> PlugStatus:
    await turn_off(host)
    await asyncio.sleep(off_seconds)
    return await turn_on(host)


def run(coro):
    return asyncio.run(coro)
