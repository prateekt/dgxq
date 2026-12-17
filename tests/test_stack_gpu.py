"""GPU processes inside a compose stack. A stack that a running gpu or bench job holds is the queue's own: its
containers are not foreign for `dgxq free` and not offenders for a bench. A stack held only by a light job, or by
nobody, is foreign. The stack under test is allowed in a bench's own quiet check and sample."""

import tempfile
import unittest
from pathlib import Path

from dgxq import bench as benchmod
from dgxq import freeness, stacks
from test_ergonomics import HttpQueue

PYTHON = "python3"
HEX = "ab12cd34ef56" * 5  # a 60 character container id, the shape docker writes in cgroup paths


class StackGpuTest(HttpQueue):
    def setUp(self):
        super().setUp()
        stacks._project_of.clear()
        self.addCleanup(stacks._project_of.clear)
        container = self.box.add_container("embed", image="akube/embed", project="akube")
        container["id"] = HEX
        self.box.save_docker()
        self.set_gpu_process(3000, HEX)
        self.set_apps([[3000, PYTHON, 2000]])

    def set_gpu_process(self, pid, container_id):
        directory = self.box.proc / str(pid)
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "cgroup").write_text(f"0::/system.slice/docker-{container_id}.scope\n")

    def set_apps(self, apps):
        self.box.smi_state["apps"] = apps
        self.box.save_smi()

    def stack_job(self, kind, project="akube"):
        job = self.store.submit(argv=["sleep", "30"], label="stack", kind=kind, owner="alice",
                                stack={"file": "compose.yaml", "project": project, "wait": 30})
        self.store.claim(job)
        self.store.set_pid(job, 1000, "1")
        return job

    def test_container_of_a_gpu_job_stack_is_own_and_the_box_is_busy(self):
        self.stack_job("gpu")
        rep = freeness.report(self.store)
        self.assertEqual(rep["foreign"], [])
        self.assertEqual(rep["state"], "busy")
        from dgxq import doctor
        doc = doctor.report(self.store, self.box.home)
        gpu_check = next(c for c in doc["checks"] if c["name"] == "gpu_users")
        self.assertTrue(gpu_check["ok"], gpu_check)
        self.assertEqual(gpu_check["detail"], "none")

    def test_a_bench_holding_the_stack_owns_it_too(self):
        self.stack_job("bench")
        self.assertEqual(freeness.report(self.store)["foreign"], [])

    def test_a_stack_held_only_by_a_light_job_is_foreign(self):
        self.stack_job("light")
        rep = freeness.report(self.store)
        self.assertEqual(rep["state"], "foreign")
        self.assertEqual([f["pid"] for f in rep["foreign"]], [3000])

    def test_a_container_no_job_holds_is_foreign(self):
        rep = freeness.report(self.store)
        self.assertEqual(rep["state"], "foreign")
        self.assertEqual(rep["foreign"][0]["name"], PYTHON)

    def test_a_host_process_is_still_foreign_beside_an_owned_stack(self):
        self.stack_job("gpu")
        self.set_apps([[3000, PYTHON, 2000], [4000, "trainer", 500]])
        (self.box.proc / "4000").mkdir(parents=True, exist_ok=True)
        (self.box.proc / "4000" / "cgroup").write_text("0::/user.slice/session-1.scope\n")
        rep = freeness.report(self.store)
        self.assertEqual([f["pid"] for f in rep["foreign"]], [4000])

    def test_a_different_project_is_not_the_stack_a_job_holds(self):
        self.stack_job("gpu", project="other")
        self.assertEqual([f["pid"] for f in freeness.report(self.store)["foreign"]], [3000])

    def test_the_stack_under_test_is_not_an_offender_for_a_bench(self):
        offenders = benchmod.quiet_check(allow_projects=["akube"])
        self.assertFalse([o for o in offenders if "GPU" in o or "other stack" in o], offenders)

    def test_without_the_stack_under_test_a_bench_refuses_beside_it(self):
        offenders = benchmod.quiet_check(allow_projects=[])
        self.assertTrue(any("foreign GPU process python3 (pid 3000)" in o for o in offenders), offenders)
        self.assertTrue(any("compose project akube" in o for o in offenders), offenders)

    def test_the_bench_sampler_does_not_count_the_stack_under_test_as_foreign(self):
        with tempfile.TemporaryDirectory() as tmp:
            recorder = benchmod.Recorder(Path(tmp) / "samples.jsonl", interval=60)
            recorder.own_projects = {"akube"}
            self.assertEqual(recorder.sample()["foreign_apps"], [])
            recorder.own_projects = set()
            # 2-sample grace avoids transient ownership races on first sight.
            self.assertEqual(recorder.sample()["foreign_apps"], [])
            self.assertEqual([a["pid"] for a in recorder.sample()["foreign_apps"]], [3000])
            recorder._file.close()

    def test_allowed_projects_include_the_environment_and_the_extra_stack(self):
        self.box.set_env({"DGXQ_BENCH_ALLOW_PROJECTS": "a, b"})
        self.assertEqual(benchmod.allowed_projects(["c", None, ""]), {"a", "b", "c"})

    def test_a_pid_with_no_readable_cgroup_has_no_container(self):
        self.assertIsNone(stacks.container_of(99999))
        self.assertEqual(stacks.projects_of_pids([99999]), {})

    def test_a_container_docker_cannot_name_is_not_cached_and_not_owned(self):
        self.set_gpu_process(5000, "f" * 64)
        self.assertEqual(stacks.projects_of_pids([5000]), {})
        self.assertNotIn("f" * 64, stacks._project_of)

    def test_a_container_outside_any_compose_project_is_never_owned(self):
        container = self.box.add_container("loose", image="x/y", project=None)
        container["id"] = "1" * 64
        self.box.save_docker()
        self.set_gpu_process(6000, "1" * 64)
        self.assertEqual(stacks.projects_of_pids([6000]), {})
        self.assertEqual(stacks.pids_in_projects([6000], set()), set())


if __name__ == "__main__":
    unittest.main()
