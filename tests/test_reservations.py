"""Time-boxed reservations (phase 10 #11)."""

import time
import unittest

from dgxq import cli, freeness, reservations
from support.base import QueueBase, wait_for
from test_agent_safety import HttpQueue


class BookingTest(QueueBase):
    def test_book_list_and_release(self):
        booking = reservations.create(self.store, "alice", 3600, "benchmark run", by="alice")
        self.assertEqual((booking["id"], booking["owner"]), (1, "alice"))
        self.assertEqual([r["id"] for r in reservations.listing(self.store)], [1])
        self.assertEqual(reservations.active(self.store)["owner"], "alice")
        self.assertTrue(reservations.release(self.store, 1, by="alice"))
        self.assertEqual(reservations.listing(self.store), [])
        self.assertFalse(reservations.release(self.store, 1, by="alice"), "already gone")

    def test_a_window_in_the_future_is_not_active_yet(self):
        reservations.create(self.store, "alice", 3600, "tonight", start_in=7200, by="alice")
        self.assertIsNone(reservations.active(self.store))
        self.assertEqual(reservations.upcoming(self.store)["owner"], "alice")

    def test_a_window_that_has_ended_drops_out(self):
        reservations.create(self.store, "alice", 120, "short", by="alice")
        real = self.store.clock
        self.store.clock = lambda: real() + 121
        self.assertEqual(reservations.listing(self.store), [])
        self.assertIsNone(reservations.active(self.store))

    def test_what_a_reservation_must_say_and_how_long_it_can_be(self):
        bad = [dict(owner="", seconds=3600, reason="x"), dict(owner="a", seconds=3600, reason=""),
               dict(owner="a", seconds=30, reason="x"), dict(owner="a", seconds=13 * 3600, reason="x"),
               dict(owner="a", seconds=3600, reason="x", start_in=-5),
               dict(owner="a", seconds=3600, reason="x", start_in=40 * 86400)]
        for kw in bad:
            with self.assertRaises(ValueError, msg=kw):
                reservations.create(self.store, **kw)
        reservations.create(self.store, "root", 3 * 86400, "long study", admin=True)  # the admin can book longer

    def test_windows_never_overlap_whoever_holds_them(self):
        reservations.create(self.store, "alice", 3600, "first", start_in=3600, by="alice")
        for start_in, seconds in ((0, 7200), (3000, 3600), (4000, 600), (3600, 3600)):
            with self.assertRaises(ValueError, msg=(start_in, seconds)) as caught:
                reservations.create(self.store, "bob", seconds, "clash", start_in=start_in, by="bob")
            self.assertIn("overlaps reservation 1", str(caught.exception))
        reservations.create(self.store, "bob", 3600, "right after", start_in=7200, by="bob")  # touching is fine
        reservations.create(self.store, "bob", 1790, "just before", start_in=1800, by="bob")  # ends 10 s before it

    def test_an_owner_has_a_cap_and_the_admin_does_not(self):
        for n in range(3):
            reservations.create(self.store, "alice", 600, f"w{n}", start_in=n * 1000, by="alice")
        with self.assertRaises(ValueError) as caught:
            reservations.create(self.store, "alice", 600, "w4", start_in=5000, by="alice")
        self.assertIn("already has 3", str(caught.exception))
        reservations.create(self.store, "alice", 600, "w4", start_in=5000, by="root", admin=True)

    def test_only_the_owner_or_the_admin_can_release(self):
        reservations.create(self.store, "alice", 3600, "mine", by="alice")
        with self.assertRaises(PermissionError):
            reservations.release(self.store, 1, by="bob")
        self.assertTrue(reservations.release(self.store, 1, by="bob", admin=True))

    def test_booking_and_releasing_are_events(self):
        reservations.create(self.store, "alice", 3600, "mine", by="alice")
        reservations.release(self.store, 1, by="alice")
        self.assertEqual([e["kind"] for e in self.store.events() if e["kind"] == "reservation"], ["reservation"] * 2)

    def test_duration_text(self):
        self.assertEqual(reservations.parse_duration("90m"), 5400)
        self.assertEqual(reservations.parse_duration("2h"), 7200)
        self.assertEqual(reservations.parse_duration("45"), 45)
        with self.assertRaises(ValueError):
            reservations.parse_duration("soon")


class SchedulingTest(QueueBase):
    def test_others_gpu_and_bench_jobs_wait_for_the_window_and_the_owners_run(self):
        reservations.create(self.store, "alice", 3600, "tuning", by="alice")
        self.start()
        bob = self.submit(["true"], owner="bob", kind="gpu")
        bench = self.submit(["true"], owner="bob", kind="bench")
        light = self.submit(["true"], owner="bob", kind="light")
        alice = self.submit(["true"], owner="alice", kind="gpu")
        self.assertEqual(self.done(alice)["state"], "done")
        self.assertEqual(self.done(light)["state"], "done", "light work is not reserved")
        time.sleep(0.5)
        self.assertEqual(self.store.get(bob)["state"], "queued")
        self.assertEqual(self.store.get(bench)["state"], "queued")
        reservations.release(self.store, 1, admin=True)
        self.worker.wake.set()
        self.assertEqual(self.done(bob)["state"], "done")
        self.assertEqual(self.done(bench, timeout=40)["state"], "done")

    def test_a_job_already_running_is_not_stopped_when_a_window_opens(self):
        self.start()
        running = self.submit(["sleep", "1.5"], owner="bob", kind="gpu")
        wait_for(lambda: self.store.get(running)["state"] == "running")
        reservations.create(self.store, "alice", 3600, "now", by="alice")
        self.assertEqual(self.done(running)["state"], "done")

    def test_a_job_that_history_says_will_not_finish_before_the_window_waits(self):
        for _ in range(3):  # history: "slow" takes about 500 s
            job = self.store.submit(argv=["true"], label="slow", owner="bob", kind="gpu")
            now = self.store.clock()
            self.store.update(job, state="done", started_at=now - 600, ended_at=now - 100, queued_at=now - 700)
        for _ in range(3):  # and "quick" takes about 10 s
            job = self.store.submit(argv=["true"], label="quick", owner="bob", kind="gpu")
            now = self.store.clock()
            self.store.update(job, state="done", started_at=now - 30, ended_at=now - 20, queued_at=now - 40)
        reservations.create(self.store, "alice", 3600, "soon", start_in=100, by="alice")
        self.start()
        slow = self.submit(["true"], label="slow", owner="bob", kind="gpu")
        quick = self.submit(["true"], label="quick", owner="bob", kind="gpu")
        self.assertEqual(self.done(quick)["state"], "done", "10 s fits easily before the window")
        time.sleep(0.5)
        self.assertEqual(self.store.get(slow)["state"], "queued", "500 s does not fit before the window")

    def test_the_owner_is_never_held_back_by_their_own_upcoming_window(self):
        for _ in range(3):
            job = self.store.submit(argv=["true"], label="slow", owner="alice", kind="gpu")
            now = self.store.clock()
            self.store.update(job, state="done", started_at=now - 600, ended_at=now - 100, queued_at=now - 700)
        reservations.create(self.store, "alice", 3600, "soon", start_in=100, by="alice")
        self.start()
        self.assertEqual(self.done(self.submit(["true"], label="slow", owner="alice", kind="gpu"))["state"], "done")

    def test_blocks_gives_the_reason(self):
        reservations.create(self.store, "alice", 3600, "tuning", by="alice")
        self.assertIn("reserved for alice", reservations.blocks(self.store, {"owner": "bob", "kind": "gpu"}))
        self.assertIsNone(reservations.blocks(self.store, {"owner": "alice", "kind": "gpu"}))
        self.assertIsNone(reservations.blocks(self.store, {"owner": "bob", "kind": "light"}))


class FreenessTest(QueueBase):
    def test_a_reserved_box_is_not_free_for_anyone_else(self):
        self.assertEqual(freeness.report(self.store)["state"], "free")
        reservations.create(self.store, "alice", 3600, "tuning the decoder", by="alice")
        rep = freeness.report(self.store)
        self.assertEqual((rep["state"], rep["exit_code"]), ("reserved", 24))
        self.assertIn("RESERVED for alice until", rep["brief"])
        self.assertIn("tuning the decoder", rep["brief"])

    def test_a_hold_outranks_a_reservation(self):
        reservations.create(self.store, "alice", 3600, "x", by="alice")
        self.store.set_hold("maintenance", 600)
        self.assertEqual(freeness.report(self.store)["state"], "held")

    def test_an_upcoming_window_is_mentioned_while_the_box_is_still_free(self):
        reservations.create(self.store, "alice", 3600, "tonight", start_in=7200, by="alice")
        rep = freeness.report(self.store)
        self.assertEqual(rep["state"], "free")
        self.assertIn("next reserved for alice from", rep["brief"])


class ReserveHttpTest(HttpQueue):
    def owner_token(self, name):
        return self.call("POST", "/v1/owners", {"name": name})[1]["token"]

    def test_an_owner_can_only_reserve_for_themselves(self):
        token = self.owner_token("alice")
        status, booking, _ = self.call("POST", "/v1/reserve",
                                       {"owner": "bob", "seconds": 600, "reason": "x"}, token=token)
        self.assertEqual((status, booking["owner"]), (201, "alice"), "the token decides, not the body")

    def test_the_admin_can_reserve_for_anyone(self):
        status, booking, _ = self.call("POST", "/v1/reserve", {"owner": "bob", "seconds": 600, "reason": "x"})
        self.assertEqual((status, booking["owner"]), (201, "bob"))

    def test_owner_limits_apply_over_http(self):
        token = self.owner_token("alice")
        status, payload, _ = self.call("POST", "/v1/reserve", {"seconds": 13 * 3600, "reason": "x"}, token=token)
        self.assertEqual(status, 400)
        self.assertIn("12 hours", payload["error"])

    def test_release_is_checked_and_listing_is_public(self):
        alice, bob = self.owner_token("alice"), self.owner_token("bob")
        booking = self.call("POST", "/v1/reserve", {"seconds": 600, "reason": "x"}, token=alice)[1]
        status, payload, _ = self.call("POST", "/v1/reserve", {"action": "release", "id": booking["id"]}, token=bob)
        self.assertEqual(status, 403)
        status, listing, _ = self.call("GET", "/v1/reservations", token=bob)
        self.assertEqual([r["id"] for r in listing["reservations"]], [booking["id"]])
        status, payload, _ = self.call("POST", "/v1/reserve", {"action": "release", "id": booking["id"]}, token=alice)
        self.assertEqual((status, payload["released"]), (200, True))

    def test_the_cli(self):
        code, out, _ = self.run_cli("reserve", "--for", "1h", "--reason", "decoder tuning")
        self.assertEqual(code, 0, out)
        self.assertIn("reservation #1", out)
        code, out, _ = self.run_cli("reserve")
        self.assertIn("decoder tuning", out)
        self.assertIn("NOW", out)
        code, out, _ = self.run_cli("status")
        self.assertRegex(out, r"RESERVED\s+for .* decoder tuning")
        code, out, _ = self.run_cli("free")
        self.assertEqual(code, 24)
        self.assertEqual(self.run_cli("reserve", "--release", "1")[0], 0)
        self.assertEqual(self.run_cli("reserve", "--release", "1")[0], cli.EX_NOINPUT)
        self.assertEqual(self.run_cli("reserve", "--for", "1h")[0], cli.EX_USAGE, "a reason is required")
        self.assertEqual(self.run_cli("reserve", "--for", "soon", "--reason", "x")[0], cli.EX_USAGE)
        code, out, _ = self.run_cli("reserve", "--for", "1h", "--in", "30m", "--reason", "later")
        self.assertEqual(code, 0)
        code, out, _ = self.run_cli("reserve")
        self.assertIn("later", out)


if __name__ == "__main__":
    unittest.main()
