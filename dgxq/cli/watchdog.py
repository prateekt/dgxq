"""dgxq power and dgxq watchdog CLI commands."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from .client import EX_USAGE, die


def _cfg():
    from ..watchdog.config import WatchdogConfig
    return WatchdogConfig.load()


def cmd_power(args) -> int:
    from ..watchdog import plug as plug_mod
    from ..watchdog.creds import import_from_api_keys_rtf, load_kasa_credentials

    if load_kasa_credentials() is None:
        imported = import_from_api_keys_rtf()
        if imported:
            print(f"dgxq: imported KASA credentials into {imported}", file=sys.stderr)

    cfg = _cfg()
    try:
        host = plug_mod.run(plug_mod.resolve_host(cfg))
    except plug_mod.PlugError as exc:
        die(str(exc), EX_USAGE)

    action = args.power_cmd
    if action == "status":
        st = plug_mod.run(plug_mod.get_status(host))
        if args.json:
            print(json.dumps(st.as_dict(), indent=2))
        else:
            if not st.reachable:
                print(f"plug unreachable at {host}: {st.error}")
                return 1
            print(f"== {st.alias or '?'} — {st.model or 'plug'} ==")
            print(f"Host: {host}")
            print(f"On: {st.is_on}  watts={st.watts}  V={st.voltage}  A={st.amps}")
            print(f"RSSI: {st.rssi}  overheated={st.overheated}  overloaded={st.overloaded}")
            print(f"auto_off_enabled={st.auto_off_enabled}  on_since={st.on_since}")
            if st.auto_off_enabled:
                print("WARNING: auto_off_enabled is True — disable for unattended DGX")
        return 0 if st.reachable else 1

    if action in ("on", "off", "cycle"):
        if action == "cycle" and not getattr(args, "yes", False):
            die("refusing cycle without --yes (cuts AC to whatever is plugged in)", EX_USAGE)
        try:
            if action == "on":
                st = plug_mod.run(plug_mod.turn_on(host))
            elif action == "off":
                st = plug_mod.run(plug_mod.turn_off(host))
            else:
                st = plug_mod.run(plug_mod.power_cycle(host, cfg.cycle_off_s))
        except plug_mod.PlugError as exc:
            die(str(exc), EX_USAGE)
        except Exception as exc:
            die(f"{type(exc).__name__}: {exc}", 1)
        print(json.dumps(st.as_dict(), indent=2) if args.json else f"{action} -> on={st.is_on} watts={st.watts}")
        return 0

    die(f"unknown power command {action}", EX_USAGE)
    return 2


def cmd_watchdog(args) -> int:
    sub = args.watchdog_cmd
    cfg = _cfg()

    if sub == "health":
        from ..watchdog.health import probe
        from ..watchdog import plug as plug_mod
        from ..watchdog.creds import import_from_api_keys_rtf, load_kasa_credentials

        if load_kasa_credentials() is None:
            import_from_api_keys_rtf()
        h = probe(cfg)
        plug = None
        plug_host = cfg.plug_host
        try:
            plug_host = plug_mod.run(plug_mod.resolve_host(cfg))
            plug = plug_mod.run(plug_mod.get_status(plug_host))
        except Exception as exc:
            plug_err = str(exc)
        else:
            plug_err = None
        out = {
            "health": h.as_dict(),
            "plug_host": plug_host,
            "plug": None if plug is None else plug.as_dict(),
            "plug_error": plug_err,
            "power_cycle_enabled": cfg.power_cycle_enabled,
            "maintenance": cfg.maintenance_active(),
        }
        if args.json:
            print(json.dumps(out, indent=2))
        else:
            print(f"ping={h.ping_ok} dgxq={h.dgxq_ok} ssh={h.ssh_ok} host_down={h.host_down}")
            if h.dgxq_error:
                print(f"dgxq_error: {h.dgxq_error}")
            print(f"temps gpu={h.gpu_temp_c} acpi={h.acpi_temp_c}")
            print(f"power_cycle_enabled={cfg.power_cycle_enabled} maintenance={cfg.maintenance_active()}")
            if plug and plug.reachable:
                print(f"plug {plug_host} on={plug.is_on} W={plug.watts} V={plug.voltage} rssi={plug.rssi}")
                if plug.auto_off_enabled:
                    print("WARNING: plug auto_off_enabled=True")
            else:
                print(f"plug: unavailable ({plug_err or (plug.error if plug else 'n/a')})")
        return 0

    if sub == "status":
        from ..watchdog.status_file import read_status
        data = read_status()
        print(json.dumps(data, indent=2) if args.json else json.dumps(data, indent=2))
        return 0

    if sub == "run":
        from ..watchdog.loop import run_loop
        return run_loop(once=bool(getattr(args, "once", False)), cfg=cfg)

    if sub == "chart":
        from ..watchdog.chart import write_chart
        since = getattr(args, "since_s", None)
        if since is None:
            # parse --since like 6h / 30m
            since = _parse_since(getattr(args, "since", "6h"))
        out = Path(args.out) if getattr(args, "out", None) else None
        path = write_chart(since_s=since, out=out, fmt=getattr(args, "format", "html") or "html")
        print(path)
        return 0

    if sub == "install":
        print("Before enabling unattended power cycles:")
        print("  1. DGX UEFI: After Power Loss → Auto Boot")
        print("  2. Same LAN as the Tapo plug + Tailscale to the Spark")
        print("  3. dgxq watchdog enable-cycles  (cycles default OFF)")
        print("  4. Credentials in ~/.config/dgxq/kasa_credentials or KASA_* env")
        if sys.platform == "darwin":
            from ..watchdog import launchd as svc_mod
            path = svc_mod.install()
            print(f"installed LaunchAgent {path}")
            print("Mac stays awake via caffeinate -i wrapper.")
        else:
            from ..watchdog import systemd_svc as svc_mod
            path = svc_mod.install()
            print(f"installed systemd user service {path}")
            print("Ensure user linger is enabled for unattended reboots: loginctl enable-linger $USER")
        return 0

    if sub == "uninstall":
        if sys.platform == "darwin":
            from ..watchdog import launchd as svc_mod
            svc_mod.uninstall()
            print("uninstalled LaunchAgent")
        else:
            from ..watchdog import systemd_svc as svc_mod
            svc_mod.uninstall()
            print("uninstalled systemd user service")
        return 0

    if sub == "enable-cycles":
        cfg.power_cycle_enabled = True
        cfg.save()
        print("power_cycle_enabled=true written to", cfg.path())
        print("Confirm UEFI Auto Boot before leaving this unattended.")
        return 0

    if sub == "disable-cycles":
        cfg.power_cycle_enabled = False
        cfg.save()
        print("power_cycle_enabled=false")
        return 0

    if sub == "maintenance":
        mode = args.maintenance_cmd
        path = cfg.maintenance_path()
        if mode == "on":
            path.write_text("maintenance\n", encoding="utf-8")
            print(f"wrote {path}")
        elif mode == "off":
            path.unlink(missing_ok=True)
            print("cleared maintenance")
        else:
            die("maintenance needs on|off", EX_USAGE)
        return 0

    if sub == "reload":
        if sys.platform == "darwin":
            from ..watchdog.launchd import reload as reload_agent
        else:
            from ..watchdog.systemd_svc import reload as reload_agent
        repo = Path(args.repo).expanduser() if getattr(args, "repo", None) else None
        try:
            _, msg = reload_agent(reinstall=not getattr(args, "no_reinstall", False), repo=repo)
        except RuntimeError as exc:
            die(str(exc), 1)
        print(msg)
        return 0

    if sub == "unblock-label":
        from ..watchdog.status_file import read_status, write_status
        label = args.label
        st = read_status()
        blocked = [x for x in (st.get("retry_blocked") or []) if x != label]
        st["retry_blocked"] = blocked
        if st.get("died_while_running"):
            st["died_while_running"] = [j for j in st["died_while_running"] if j.get("label") != label]
        cfg.blocked_labels = [x for x in cfg.blocked_labels if x != label]
        cfg.save()
        write_status(st)
        print(f"unblocked label {label!r}")
        return 0

    die(f"unknown watchdog command {sub}", EX_USAGE)
    return 2


def _parse_since(text: str) -> float:
    text = (text or "6h").strip().lower()
    if text.endswith("h"):
        return float(text[:-1]) * 3600
    if text.endswith("m"):
        return float(text[:-1]) * 60
    if text.endswith("s"):
        return float(text[:-1])
    return float(text)
