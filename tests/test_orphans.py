"""Orphaned Ollama runners: a runner that holds GPU memory with no model loaded is reported as foreign GPU use, never
hidden as "Ollama's own", and never killed. The rule is narrow, so a runner that is doing work is never blamed."""

import os
import unittest
from pathlib import Path

from dgxq import freeness, orphans, reaper
from support.base import QueueBase, wait_for
from support.fake_ollama import FakeOllama
from test_ergonomics import HttpQueue

RUNNER = "/usr/lib/ollama/llama-server"
HZ = os.sysconf("SC_CLK_TCK")


class ProcessAgeTest(QueueBase):
    def set_uptime_and_start(self, pid, uptime_s, started_s_ago):
        (self.box.proc / "uptime").write_text(f"{uptime_s} 0.0\n")
        directory = self.box.proc / str(pid)
        directory.mkdir(parents=True, exist_ok=True)
        ticks = int((uptime_s - started_s_ago) * HZ)
        (directory / "stat").write_text(f"{pid} (llama-server) " + " ".join(["S"] + ["0"] * 18 + [str(ticks)]) + "\n")

    def test_age_comes_from_proc_start_time_and_uptime(self):
        self.set_uptime_and_start(77, 10_000, 3_000)
        self.assertAlmostEqual(orphans.process_age_s(77), 3_000, places=1)

    def test_an_unreadable_process_has_no_age_rather_than_a_guess(self):
        self.assertIsNone(orphans.process_age_s(99999))


class OrphanRuleTest(QueueBase):
    def setUp(self):
        super().setUp()
        self.fake = FakeOllama({"small:1b": 2 ** 30}).start()
        self.addCleanup(self.fake.stop)
        self.box.set_env({"DGXQ_OLLAMA_URLS": self.fake.url, "DGXQ_ORPHAN_GRACE_S": "300"})
        self.set_uptime_and_start(77, 10_000, 3_000)  # up 50 minutes

    def set_uptime_and_start(self, pid, uptime_s, started_s_ago):
        ProcessAgeTest.set_uptime_and_start(self, pid, uptime_s, started_s_ago)

    def apps(self, *apps):
        return [(pid, name, mem) for pid, name, mem in apps]

    def test_a_runner_with_nothing_loaded_for_longer_than_the_grace_is_an_orphan(self):
        found = orphans.find(self.apps((77, RUNNER, 77725.0)))
        self.assertEqual([o["pid"] for o in found], [77])
        self.assertIn("50 min with no model loaded", found[0]["why"])

    def test_a_young_runner_is_not_blamed_while_ollama_may_be_loading_it(self):
        self.set_uptime_and_start(78, 10_000, 60)
        self.assertEqual(orphans.find(self.apps((78, RUNNER, 1.0))), [])

    def test_any_model_resident_means_no_runner_is_called_an_orphan(self):
        self.fake.resident["small:1b"] = 1
        self.assertEqual(orphans.find(self.apps((77, RUNNER, 77725.0))), [])

    def test_an_unanswering_ollama_is_unknown_not_empty(self):
        self.fake.down = True
        self.assertEqual(orphans.find(self.apps((77, RUNNER, 77725.0))), [])

    def test_no_ollama_endpoint_configured_means_nothing_is_judged(self):
        self.box.set_env({"DGXQ_OLLAMA_URLS": ""})
        self.assertEqual(orphans.find(self.apps((77, RUNNER, 1.0))), [])

    def test_a_runner_inside_a_container_is_never_judged_by_the_host_ollama(self):
        # The privacy stack's Ollama: the host endpoint is empty, but the container's models are in use.
        self.set_cgroup(79, "0::/system.slice/docker-" + "ab12cd34ef56" * 5 + ".scope\n")
        self.set_uptime_and_start(79, 10_000, 3_000)
        self.assertEqual(orphans.find(self.apps((79, RUNNER, 80000.0))), [])
        self.assertTrue(orphans.in_container(79))

    def test_the_host_ollama_service_is_still_judged(self):
        self.set_cgroup(77, "0::/system.slice/ollama.service\n")
        self.assertFalse(orphans.in_container(77))
        self.assertEqual([o["pid"] for o in orphans.find(self.apps((77, RUNNER, 77725.0)))], [77])

    def set_cgroup(self, pid, text):
        directory = self.box.proc / str(pid)
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "cgroup").write_text(text)

    def test_a_process_owned_by_a_job_is_never_an_orphan(self):
        self.assertEqual(orphans.find(self.apps((77, RUNNER, 1.0)), exclude=lambda pid: pid == 77), [])

    def test_something_that_is_not_ollama_is_not_an_orphan_here(self):
        self.assertEqual(orphans.find(self.apps((77, "python3", 1.0))), [])

    def test_the_grace_is_configurable_and_a_bad_value_falls_back(self):
        self.box.set_env({"DGXQ_ORPHAN_GRACE_S": "99999"})
        self.assertEqual(orphans.find(self.apps((77, RUNNER, 1.0))), [])
        self.box.set_env({"DGXQ_ORPHAN_GRACE_S": "soon"})
        self.assertEqual(orphans.grace_s(), orphans.DEFAULT_GRACE_S)


class OrphanStateTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.fake = FakeOllama({"small:1b": 2 ** 30}).start()
        self.addCleanup(self.fake.stop)
        self.box.set_env({"DGXQ_OLLAMA_URLS": self.fake.url, "DGXQ_ORPHAN_GRACE_S": "300"})
        ProcessAgeTest.set_uptime_and_start(self, 77, 10_000, 3_000)

    def set_apps(self, apps):
        self.box.smi_state["apps"] = apps
        self.box.save_smi()

    def test_an_orphan_makes_the_gpu_foreign_not_free(self):
        self.set_apps([[77, RUNNER, 77725]])
        code, out, _ = self.run_cli("free")
        self.assertEqual(code, freeness.EXIT_FOREIGN)
        self.assertIn(f"FOREIGN GPU use: orphaned {RUNNER} (pid 77)", out)

    def test_a_loaded_model_keeps_the_box_free_as_before(self):
        self.set_apps([[77, RUNNER, 77725]])
        self.fake.resident["small:1b"] = 1
        self.assertEqual(self.run_cli("free")[0], freeness.EXIT_FREE)

    def test_the_janitor_alerts_once_and_never_stops_it(self):
        self.set_apps([[77, RUNNER, 77725]])
        janitor = reaper.Janitor(self.store, interval=60)
        janitor.watch_orphans()
        janitor.watch_orphans()
        alerts = [e for e in self.store.events(limit=50) if e["kind"] == "orphan_runner"]
        self.assertEqual(len(alerts), 1)
        self.assertIn("stop it by hand", alerts[0]["message"])
        self.assertTrue(Path(self.box.proc / "77").is_dir(), "nothing was signalled")

    def test_doctor_names_the_orphan(self):
        self.set_apps([[77, RUNNER, 77725]])
        code, out, _ = self.run_cli("doctor")
        self.assertIn("orphaned", out)

    def test_models_marks_it_as_an_orphan_not_as_ollamas_own(self):
        self.set_apps([[77, RUNNER, 77725]])
        code, out, _ = self.run_cli("models")
        self.assertIn("ORPHAN", out)
        self.assertIn("not stopped", out)


if __name__ == "__main__":
    unittest.main()
