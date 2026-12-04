"""Automatic container log & artifact capture before teardown, plus reading artifacts over HTTP."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

from dgxq import capture
from test_ergonomics import HttpQueue

PY = sys.executable


class CaptureUnitTest(unittest.TestCase):
    def test_validate_collect_accepts_container_and_service_paths_and_rejects_bad_ones(self):
        self.assertEqual(capture.validate_collect(None), [])
        self.assertEqual(capture.validate_collect(["akubeauth:/tmp/out.json", "my-c:/var/log/a.txt"]),
                         ["akubeauth:/tmp/out.json", "my-c:/var/log/a.txt"])
        for bad in ("not-a-list", ["no-colon"], [":/tmp/a"], ["-bad:/tmp/a"], ["c:relative/path"],
                    ["c:/tmp/\x00bad"], [f"c:/{i}" for i in range(40)]):
            with self.assertRaises(ValueError, msg=bad):
                capture.validate_collect(bad)

    def test_read_artifact_reads_files_truncates_large_ones_and_blocks_traversal(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "containers").mkdir()
            (root / "containers" / "api.log").write_text("hello world\n" * 10, encoding="utf-8")
            data, trunc = capture.read_artifact(root, "containers/api.log", max_bytes=1024)
            self.assertFalse(trunc)
            self.assertIn(b"hello world", data)

            small, trunc = capture.read_artifact(root, "containers/api.log", max_bytes=10)
            self.assertTrue(trunc)
            self.assertEqual(len(small), 10)

            for bad in ("", "../outside", "/etc/passwd", "containers/../../etc/passwd", "a\x00b"):
                with self.assertRaises(ValueError, msg=bad):
                    capture.read_artifact(root, bad)
            with self.assertRaises(FileNotFoundError):
                capture.read_artifact(root, "containers/missing.log")


class CaptureIntegrationTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.dir = Path(self.box.home) / "proj"
        self.dir.mkdir()
        (self.dir / "compose.yaml").write_text("services: {api: {}}\n")

    def test_stack_logs_and_collected_files_are_saved_before_teardown_even_on_failure(self):
        c = self.box.add_container("p-api-1", image="app:1", running=False, project="p")
        c["service"] = "api"
        c["logs"] = "booting api\nERROR: boom on row 4\n"
        c["files"] = {"/tmp/result.json": '{"ok": false, "row": 4}\n'}
        self.box.save_docker()

        self.start()
        job_id = self.submit(
            ["false"], cwd=str(self.dir), label="fail-stack",
            stack={"file": "compose.yaml", "project": "p", "wait": 30},
            collect=["api:/tmp/result.json", "api:/tmp/missing.txt", "ghost:/tmp/x"],
        )
        job = self.done(job_id, timeout=60)
        self.assertEqual(job["state"], "failed")
        cap = job["metrics"]["reaper"]["captured"]
        self.assertIn("api", cap["captured"])
        self.assertEqual(cap["collected"][0]["artifact"], "collected/api/result.json")
        self.assertEqual(len(cap["collect_errors"]), 2)

        # The container was torn down, yet its logs and result file are readable via `dgxq artifacts --cat`.
        code, out, _ = self.run_cli("artifacts", str(job_id))
        self.assertEqual(code, 0)
        self.assertIn("containers/ps.json", out)
        self.assertIn("containers/api.log", out)
        self.assertIn("collected/api/result.json", out)

        code, log_out, _ = self.run_cli("artifacts", str(job_id), "--cat", "containers/api.log")
        self.assertEqual(code, 0)
        self.assertIn("ERROR: boom on row 4", log_out)

        dest = Path(self.box.home) / "downloaded.json"
        code, _, _ = self.run_cli("artifacts", str(job_id), "--cat", "collected/api/result.json", "--out", str(dest))
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(dest.read_text())["row"], 4)

        # Traversal and missing paths are refused by the API.
        self.assertEqual(self.raw("GET", f"/v1/jobs/{job_id}/artifacts?path=../secret")[0], 400)
        self.assertEqual(self.raw("GET", f"/v1/jobs/{job_id}/artifacts?path=containers/nope.log")[0], 404)

    def test_ad_hoc_container_logs_are_captured_before_reaper_removes_it(self):
        writer = (
            "import json,os\n"
            "from datetime import datetime,timezone\n"
            "p=os.environ['FAKE_DOCKER_STATE']\n"
            "s=json.load(open(p))\n"
            "s['containers'].append({'id':'id-adhoc-1','name':'adhoc-worker','image':'worker:1',"
            "'created':datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ'),'running':True,"
            "'health':'none','ip':'','labels':{},'logs':'step 1 ok\\nfinal score=0.95\\n',"
            "'files':{'/out/metrics.txt':'score=0.95\\n'}})\n"
            "json.dump(s,open(p,'w'))\n"
        )
        self.start()
        job_id = self.submit([PY, "-c", writer], label="adhoc", collect=["adhoc-worker:/out/metrics.txt"])
        job = self.done(job_id, timeout=60)
        self.assertEqual(job["state"], "done")
        self.assertEqual(job["metrics"]["reaper"]["removed"], ["adhoc-worker"])

        code, log_out, _ = self.run_cli("artifacts", str(job_id), "--cat", "containers/adhoc-worker.log")
        self.assertEqual(code, 0)
        self.assertIn("final score=0.95", log_out)

        code, file_out, _ = self.run_cli("artifacts", str(job_id), "--cat", "collected/adhoc-worker/metrics.txt")
        self.assertEqual(code, 0)
        self.assertIn("score=0.95", file_out)


if __name__ == "__main__":
    unittest.main()
