"""`dgxq login`: keep this machine's queue token in the macOS Keychain, so no file holds it and no agent needs its path."""

from __future__ import annotations

import getpass
import sys

from .. import keychain
from .client import EX_USAGE, _active_target, die


def cmd_login(args) -> int:
    account = _active_target() or "default"
    where = f"target {account}" if account != "default" else "the default queue"
    if not keychain.available():
        die("this machine has no macOS Keychain. Keep the token in ~/.config/dgxq/token (mode 0600), or set DGXQ_TOKEN",
            EX_USAGE)
    if args.status:
        print(f"{where}: token in the Keychain: {'yes' if keychain.has(account) else 'no'} (never printed)")
        return 0
    if args.remove:
        removed = keychain.remove(account)
        print(f"{where}: Keychain token removed" if removed else f"{where}: no Keychain token to remove")
        return 0
    if args.stdin:
        secret = sys.stdin.read().strip()
    else:
        secret = getpass.getpass(f"queue token for {where} (input hidden): ").strip()
    try:
        keychain.put(account, secret)
    except (ValueError, RuntimeError) as exc:
        die(str(exc), EX_USAGE)
    print(f"{where}: token stored in the Keychain (service {keychain.service()}, account {account}); not printed")
    return 0
