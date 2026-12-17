"""Watchdog FSM: rate limits, classification, crash suspects (no real plug)."""

from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dgxq.watchdog.config import WatchdogConfig
from dgxq.watchdog.fsm import (
    WatchState,
    build_retry_plan,
    can_hard_cycle,
    classify,
    mark_host_down,
    record_healthy_running,
    register_cycle,
)
from dgxq.watchdog.health import HealthSnapshot, RunningJob
from dgxq.watchdog.plug import PlugStatus


def _cfg(**kw) -> WatchdogConfig:
    base = dict(
        power_cycle_enabled=True,
        failure_threshold_s=60.0,
        max_cycles_per_hour=2,
        storm_cycles=3,
        storm_window_s=3600.0,
        boot_grace_s=10.0,
        w_freeze=15.0,
        w_idle=5.0,
        rssi_min_dbm=-80.0,
    )
    base.update(kw)
    return WatchdogConfig(**base)


def _plug(**kw) -> PlugStatus:
    defaults = dict(
        host="192.168.1.114",
        alias="DGX",
        model="P115",
        is_on=True,
        watts=50.0,
        voltage=120.0,
        amps=0.4,
        rssi=-50.0,
        overheated=False,
        overloaded=False,
        auto_off_enabled=False,
        on_since=None,
        reachable=True,
    )
    defaults.update(kw)
    return PlugStatus(**defaults)


def _health(**kw) -> HealthSnapshot:
    defaults = dict(
        ts=time.time(),
        ping_ok=True,
        dgxq_ok=True,
        ssh_ok=True,
        host_down=False,
        running=[],
    )
    defaults.update(kw)
    return HealthSnapshot(**defaults)


class ClassifyTest(unittest.TestCase):
    def test_ok_when_host_up(self):
        d = classify(_health(), _plug(), _cfg())
        self.assertEqual(d.action, "ok")

    def test_no_cycle_when_plug_unreachable(self):
        h = _health(ping_ok=False, dgxq_ok=False, ssh_ok=False, host_down=True)
        p = _plug(reachable=False, watts=None, is_on=None)
        d = classify(h, p, _cfg())
        self.assertEqual(d.action, "alert_only")

    def test_freeze_cycles(self):
        h = _health(ping_ok=False, dgxq_ok=False, ssh_ok=False, host_down=True)
        d = classify(h, _plug(watts=40.0), _cfg())
        self.assertEqual(d.action, "cycle")

    def test_off_turns_on(self):
        h = _health(ping_ok=False, dgxq_ok=False, ssh_ok=False, host_down=True)
        d = classify(h, _plug(is_on=False, watts=0.0), _cfg())
        self.assertEqual(d.action, "turn_on")

    def test_weak_rssi_no_cycle(self):
        h = _health(ping_ok=False, dgxq_ok=False, ssh_ok=False, host_down=True)
        d = classify(h, _plug(rssi=-90.0, watts=40.0), _cfg())
        self.assertEqual(d.action, "alert_only")


class RateLimitTest(unittest.TestCase):
    def test_disabled_until_enable_cycles(self):
        state = WatchState()
        mark_host_down(state, now=100.0)
        state.down_since = 0.0
        ok, why = can_hard_cycle(state, _cfg(power_cycle_enabled=False), now=200.0)
        self.assertFalse(ok)
        self.assertIn("power_cycle_enabled", why)

    def test_needs_persistent_failure(self):
        state = WatchState()
        mark_host_down(state, now=100.0)
        ok, why = can_hard_cycle(state, _cfg(failure_threshold_s=300), now=150.0)
        self.assertFalse(ok)
        self.assertIn("persistent", why)

    def test_rate_limit(self):
        state = WatchState()
        mark_host_down(state, now=0.0)
        state.down_since = 0.0
        cfg = _cfg(failure_threshold_s=1.0, max_cycles_per_hour=2)
        register_cycle(state, "a", cfg, now=10.0)
        register_cycle(state, "b", cfg, now=20.0)
        ok, why = can_hard_cycle(state, cfg, now=30.0)
        self.assertFalse(ok)
        self.assertIn("rate limit", why)

    def test_storm_sets_enough_cycles(self):
        state = WatchState()
        cfg = _cfg(storm_cycles=3, storm_window_s=1000)
        self.assertFalse(register_cycle(state, "1", cfg, now=1.0))
        self.assertFalse(register_cycle(state, "2", cfg, now=2.0))
        self.assertTrue(register_cycle(state, "3", cfg, now=3.0))


class SuspectTest(unittest.TestCase):
    def test_blocks_label_from_died_while_running(self):
        state = WatchState()
        state.died_while_running = [
            {"id": 1, "label": "wc2200-k0", "kind": "bench", "model": "qwen3.5:122b"}
        ]
        cfg = _cfg()
        register_cycle(state, "crash", cfg, now=time.time())
        plan = build_retry_plan(state, None, cfg)
        self.assertIn("wc2200-k0", plan["retry_blocked"])

    def test_records_last_seen_running(self):
        state = WatchState()
        h = _health(
            running=[RunningJob(id=9, label="heavy", kind="bench", model="x", owner="me")]
        )
        record_healthy_running(state, h)
        self.assertEqual(state.last_seen_running[0]["label"], "heavy")


class ChartTest(unittest.TestCase):
    def test_render_from_fixture_rows(self):
        from dgxq.watchdog.chart import render_html, render_svg

        now = time.time()
        rows = [
            {"ts": now - 60, "plug_watts": 10.0, "gpu_temp_c": 40.0},
            {"ts": now - 30, "plug_watts": 80.0, "gpu_temp_c": 70.0},
            {"ts": now, "plug_watts": 90.0, "gpu_temp_c": 85.0},
        ]
        svg = render_svg(rows)
        self.assertIn("<svg", svg)
        self.assertIn("polyline", svg)
        html = render_html(rows)
        self.assertIn("<!DOCTYPE html>", html)


class ParserTest(unittest.TestCase):
    def test_power_and_watchdog_commands_exist(self):
        from dgxq import cli

        p = cli.build_parser()
        subs = next(a for a in p._actions if getattr(a, "choices", None))
        self.assertIn("power", subs.choices)
        self.assertIn("watchdog", subs.choices)


if __name__ == "__main__":
    unittest.main()
