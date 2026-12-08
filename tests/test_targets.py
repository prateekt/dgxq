"""Named targets (phase 10 #8): one client, several machines, each with its own queue."""

import json
import os
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dgxq import cli, targets
from dgxq.server import Context, Handler
from dgxq.store import Store
from dgxq.worker import Worker
from test_agent_safety import ADMIN, HttpQueue


class RegistryTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = self.tmp.name

    def test_add_list_replace_and_remove(self):
        self.assertEqual(targets.load(self.dir), {})
        targets.add(self.dir, "hiren", "http://hiren:7878/", token_env="HIREN_TOKEN", note="the 4090 box")
        targets.add(self.dir, "dgx", "http://spark-a75c:7878", token_file="~/tok")
        listed = targets.load(self.dir)
        self.assertEqual(listed["hiren"]["url"], "http://hiren:7878", "a trailing slash is dropped")
        self.assertEqual(listed["hiren"]["note"], "the 4090 box")
        self.assertEqual(listed["dgx"]["token_file"], str(Path("~/tok").expanduser()))
        targets.add(self.dir, "hiren", "http://hiren2:7878", token_env="HIREN_TOKEN")
        self.assertEqual(targets.load(self.dir)["hiren"]["url"], "http://hiren2:7878")
        self.assertTrue(targets.remove(self.dir, "hiren"))
        self.assertFalse(targets.remove(self.dir, "hiren"))
        self.assertEqual(list(targets.load(self.dir)), ["dgx"])

    def test_bad_names_urls_and_token_sources_are_refused(self):
        for args in (("", "http://h:1"), ("a b", "http://h:1"), ("../x", "http://h:1"), ("x" * 41, "http://h:1"),
                     ("ok", "ftp://h"), ("ok", "h:7878"), ("ok", "http://"), ("ok", "")):
            with self.assertRaises(targets.TargetError, msg=args):
                targets.check(*args)
        with self.assertRaises(targets.TargetError):
            targets.check("ok", "http://h:1", token_file="/f", token_env="X")
        with self.assertRaises(targets.TargetError):
            targets.check("ok", "http://h:1", token_env="not a var")

    def test_the_registry_holds_where_a_token_is_never_the_token(self):
        secret = Path(self.dir) / "tokfile"
        secret.write_text("s3cret-token-value\n")
        targets.add(self.dir, "t", "http://h:1", token_file=str(secret))
        self.assertNotIn("s3cret-token-value", targets.path(self.dir).read_text())
        self.assertEqual(targets.token_for(targets.resolve(self.dir, "t")), "s3cret-token-value")

    def test_token_lookup_errors_say_where_it_looked(self):
        with self.assertRaises(targets.TargetError) as caught:
            targets.token_for({"url": "http://h:1", "token_env": "DGXQ_NO_SUCH_VAR_XYZ"})
        self.assertIn("DGXQ_NO_SUCH_VAR_XYZ", str(caught.exception))
        with self.assertRaises(targets.TargetError) as caught:
            targets.token_for({"url": "http://h:1", "token_file": "/nonexistent/tok"})
        self.assertIn("/nonexistent/tok", str(caught.exception))
        with self.assertRaises(targets.TargetError):
            targets.token_for({"url": "http://h:1"})

    def test_an_unknown_target_lists_the_known_ones(self):
        targets.add(self.dir, "dgx", "http://h:1", token_env="T")
        with self.assertRaises(targets.TargetError) as caught:
            targets.resolve(self.dir, "nope")
        self.assertIn("dgx", str(caught.exception))

    def test_a_corrupt_registry_is_reported_not_crashed_on(self):
        targets.path(self.dir).write_text("{not json")
        with self.assertRaises(targets.TargetError):
            targets.load(self.dir)


class TargetCliTest(HttpQueue):
    def setUp(self):
        super().setUp()
        self.cfg = tempfile.mkdtemp()
        self.addCleanup(__import__("shutil").rmtree, self.cfg, True)
        self.box.set_env({"DGXQ_CONFIG_DIR": self.cfg})
        os.environ.pop("DGXQ_TARGET", None)
        self.addCleanup(setattr, cli, "ACTIVE_TARGET", None)

    def second_daemon(self, token="token-for-b"):
        """Another dgxq daemon with its own store, standing in for another machine."""
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = Store(Path(tmp.name) / "queue.db")
        self.addCleanup(store.close)
        worker = Worker(store, Path(tmp.name) / "logs", poll_s=0.05)  # not started: jobs stay queued
        ctx = Context(store, worker, token, ["127.0.0.1"], home=tmp.name)
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.ctx = ctx
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        self.addCleanup(server.server_close)
        return store, f"http://127.0.0.1:{server.server_address[1]}"

    def test_the_target_flag_sends_the_job_to_that_machine_and_no_other(self):
        other_store, other_url = self.second_daemon()
        self.assertEqual(self.run_cli("targets", "add", "b", other_url, "--token-env", "B_TOKEN")[0], 0)
        os.environ["B_TOKEN"] = "token-for-b"
        self.addCleanup(os.environ.pop, "B_TOKEN")
        code, out, err = self.run_cli("--target", "b", "submit", "-l", "to-b", "--", "true")
        self.assertEqual(code, 0, err)
        self.assertEqual([j["label"] for j in other_store.queued()], ["to-b"])
        self.assertEqual(self.store.queued(), [], "the default daemon never saw it")
        code, out, err = self.run_cli("submit", "-l", "to-default", "--", "true")
        self.assertEqual(code, 0, err)
        self.assertEqual([j["label"] for j in self.store.queued()], ["to-default"])
        self.assertEqual(len(other_store.queued()), 1)

    def test_a_target_beats_the_url_in_the_environment_and_dgxq_target_selects_one(self):
        other_store, other_url = self.second_daemon()
        targets.add(self.cfg, "b", other_url, token_env="B_TOKEN")
        os.environ["B_TOKEN"] = "token-for-b"
        self.addCleanup(os.environ.pop, "B_TOKEN")
        os.environ["DGXQ_TARGET"] = "b"
        self.addCleanup(os.environ.pop, "DGXQ_TARGET")
        code, _, err = self.run_cli("submit", "-l", "via-env", "--", "true")
        self.assertEqual(code, 0, err)
        self.assertEqual([j["label"] for j in other_store.queued()], ["via-env"])

    def test_a_wrong_or_missing_token_is_a_permission_error_not_a_crash(self):
        _, other_url = self.second_daemon()
        targets.add(self.cfg, "b", other_url, token_env="B_TOKEN_UNSET")
        code, _, err = self.run_cli("--target", "b", "status")
        self.assertEqual(code, cli.EX_NOPERM)
        self.assertIn("B_TOKEN_UNSET", err)
        os.environ["B_TOKEN_UNSET"] = "wrong"
        self.addCleanup(os.environ.pop, "B_TOKEN_UNSET")
        code, _, err = self.run_cli("--target", "b", "status")
        self.assertEqual(code, cli.EX_NOPERM)

    def test_an_unknown_target_is_a_usage_error_naming_the_known_ones(self):
        targets.add(self.cfg, "dgx", "http://h:1", token_env="T")
        code, _, err = self.run_cli("--target", "nope", "status")
        self.assertEqual(code, cli.EX_USAGE)
        self.assertIn("dgx", err)

    def test_a_remote_target_gets_no_local_directory_or_environment(self):
        targets.add(self.cfg, "far", "http://gpu-box.example:7878", token_env="FAR_TOKEN")
        os.environ["FAR_TOKEN"] = "x"
        self.addCleanup(os.environ.pop, "FAR_TOKEN")
        sent = []

        def fake_api(method, path, body=None):
            if method == "POST":
                sent.append(body)
                return {"id": 1, "state": "queued", "argv": ["true"], "label": "x", "kind": "gpu", "priority": 0,
                        "owner": "me", "project": None}
            return {"daemon": {"capabilities": ["label-inflight"]}, "queued": [], "running_all": [], "running": None}
        with mock.patch.object(cli, "api", side_effect=fake_api):
            code, out, err = self.run_cli("--target", "far", "submit", "-l", "x", "--", "true")
        self.assertEqual(code, 0, err)
        self.assertEqual(len(sent), 1)
        self.assertIsNone(sent[0]["cwd"], "this machine's directory means nothing there")
        self.assertEqual(sent[0]["env"], {}, "nor does this machine's PATH")

    def test_status_all_shows_every_machine_and_a_dead_one_is_a_result_not_an_error(self):
        _, other_url = self.second_daemon()
        targets.add(self.cfg, "up", other_url, token_env="B_TOKEN")
        targets.add(self.cfg, "down", "http://127.0.0.1:9", token_env="B_TOKEN")  # nothing listens on port 9
        os.environ["B_TOKEN"] = "token-for-b"
        self.addCleanup(os.environ.pop, "B_TOKEN")
        code, out, err = self.run_cli("status", "--all")
        self.assertEqual(code, 0, "one machine answering is enough for exit 0")
        lines = {line.split()[0]: line for line in out.splitlines()}
        self.assertIn("FREE", lines["up"].upper())
        self.assertIn("cannot reach", lines["down"])
        code, out, _ = self.run_cli("status", "--all", "--json")
        rows = {r["target"]: r for r in json.loads(out)}
        self.assertTrue(rows["up"]["reachable"])
        self.assertFalse(rows["down"]["reachable"])
        self.assertEqual(rows["down"]["exit_code"], cli.EX_UNAVAILABLE)

    def test_status_all_with_every_machine_down_exits_unavailable(self):
        targets.add(self.cfg, "a", "http://127.0.0.1:9", token_env="B_TOKEN")
        os.environ["B_TOKEN"] = "t"
        self.addCleanup(os.environ.pop, "B_TOKEN")
        code, out, _ = self.run_cli("status", "--all")
        self.assertEqual(code, cli.EX_UNAVAILABLE)

    def test_the_targets_command_lists_adds_and_removes(self):
        code, out, _ = self.run_cli("targets")
        self.assertIn("no targets registered", out)
        self.run_cli("targets", "add", "hiren", "http://hiren:7878", "--token-file", "/t", "--note", "rtx")
        code, out, _ = self.run_cli("targets")
        self.assertIn("hiren", out)
        self.assertIn("http://hiren:7878", out)
        self.assertIn("# rtx", out)
        code, out, _ = self.run_cli("targets", "--json")
        self.assertEqual(json.loads(out)["hiren"]["token_file"], "/t")
        self.assertEqual(self.run_cli("targets", "remove", "hiren")[0], 0)
        self.assertEqual(self.run_cli("targets", "remove", "hiren")[0], cli.EX_NOINPUT)
        self.assertEqual(self.run_cli("targets", "add", "bad name", "http://h:1")[0], cli.EX_USAGE)
        self.assertEqual(self.run_cli("targets", "add", "x")[0], 2)


if __name__ == "__main__":
    unittest.main()
