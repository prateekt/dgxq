"""Unclean-boot detection and crash-loop quarantine.

The boot id changes on every boot. At start the daemon compares it with the one it recorded last time. If the boot id
changed and the previous daemon did not record a clean stop, the host was reset under it (power loss, kernel panic,
hard reboot). Two such resets within 24 hours put the box in quarantine: GPU and bench jobs are refused until an
operator runs `dgxq ack-boot`. Light jobs keep running.
"""

from __future__ import annotations

import json
import time

from . import sysinfo

WINDOW_S = 24 * 3600.0
RESETS_TO_QUARANTINE = 2


class BootGuard:
    def __init__(self, store, boot_id=sysinfo.boot_id, clock=time.time, limit=RESETS_TO_QUARANTINE):
        self.store = store
        self.boot_id = boot_id
        self.clock = clock
        self.limit = limit

    def start(self) -> dict:
        now = self.clock()
        current = self.boot_id()
        previous = self.store.kv_get("boot_id")
        clean = self.store.kv_get("clean_stop")
        report = {"boot_id": current, "previous_boot_id": previous, "host_reset": False, "unclean": False}
        if current is not None and previous is not None and current != previous:
            report["host_reset"] = True
            if not clean:
                report["unclean"] = True
                resets = [t for t in self._resets() if now - t < WINDOW_S] + [now]
                self.store.kv_set("unclean_resets", json.dumps(resets))
                self.store.add_event("alert", "unclean_boot",
                                     f"host was reset without a clean dgxq stop ({len(resets)} in 24 h)",
                                     {"resets_24h": len(resets)})
                if len(resets) >= self.limit:
                    self.store.kv_set("boot_quarantine", json.dumps({"since": now, "resets_24h": len(resets)}))
                    self.store.add_event("alert", "boot_quarantine",
                                         "crash loop: GPU and bench jobs refused until `dgxq ack-boot`")
        if current is not None:
            self.store.kv_set("boot_id", current)
        self.store.kv_del("clean_stop")
        report["quarantine"] = self.quarantine()
        return report

    def mark_clean_stop(self) -> None:
        self.store.kv_set("clean_stop", str(self.clock()))

    def quarantine(self) -> dict | None:
        raw = self.store.kv_get("boot_quarantine")
        if not raw:
            return None
        try:
            return json.loads(raw)
        except ValueError:
            return {"since": None, "resets_24h": None}

    def ack(self) -> bool:
        active = self.quarantine() is not None
        self.store.kv_del("boot_quarantine")
        self.store.kv_del("unclean_resets")
        if active:
            self.store.add_event("info", "boot_quarantine_cleared", "operator acknowledged unclean boots")
        return active

    def _resets(self) -> list[float]:
        raw = self.store.kv_get("unclean_resets")
        try:
            return [float(t) for t in json.loads(raw or "[]")]
        except (ValueError, TypeError):
            return []
