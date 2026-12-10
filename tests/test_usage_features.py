"""Regression tests for the features drawn from the usage logs (0.6.0): preflight by default, the clean-tree bench gate,
the deploy wait for an idle queue, the Keychain token, `watch`, `retry`, presets, `why-busy`, and default notify."""

import argparse
import contextlib
import io
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from unittest import mock

from dgxq import keychain, preflight, presets, whybusy
from dgxq import cli
from dgxq.cli import submit as submit_cli
from test_ergonomics import HttpQueue

ROOT = Path(__file__).resolve().parents[1]
GIT_ENV = {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t",
           "GIT_COMMITTER_EMAIL": "t@t", "PATH": os.environ.get("PATH", "/usr/bin:/bin")}


def _git_repo(path: Path, dirty: bool = False) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q", str(path)], check=True, env=GIT_ENV)
    (path / "f.txt").write_text("x\n")
    subprocess.run(["git", "-C", str(path), "add", "f.txt"], check=True, env=GIT_ENV)
    subprocess.run(["git", "-C", str(path), "commit", "-q", "-m", "init"], check=True, env=GIT_ENV)
    if dirty:
        (path / "f.txt").write_text("changed\n")
    return path


class PreflightByDefaultTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-pf-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def job(self, argv, **kw):
        body = {"argv": argv, "cwd": str(self.tmp), "env": {}}
        body.update(kw)
        return preflight.check(body)

    def test_a_shell_string_with_a_missing_program_is_refused(self):
        problems = self.job(["bash", "-lc", "zzq_no_such_tool --flag | head"])
        self.assertTrue(any("zzq_no_such_tool" in p for p in problems), problems)

    def test_shell_builtins_keywords_functions_and_heredocs_are_not_commands(self):
        script = textwrap.dedent("""\
            helper(){ echo hi; }
            cd /tmp && export A=1 && helper
            if true; then echo ok; fi
            cat <<EOF
            zzq_inside_heredoc_is_text
            EOF
            """)
        self.assertEqual(self.job(["bash", "-lc", script]), [])

    def test_a_shell_syntax_error_is_refused(self):
        problems = self.job(["bash", "-lc", "if then"])
        self.assertTrue(problems and "syntax error" in problems[0], problems)

    def test_a_python_script_missing_a_top_level_import_is_refused(self):
        (self.tmp / "job.py").write_text("import zzq_missing_pkg_for_test\nprint(1)\n")
        problems = self.job([sys.executable, "job.py"])
        self.assertTrue(any("zzq_missing_pkg_for_test" in p for p in problems), problems)

    def test_an_optional_import_inside_try_does_not_refuse_the_job(self):
        (self.tmp / "job.py").write_text("try:\n    import zzq_optional_pkg\nexcept ImportError:\n    pass\n")
        self.assertEqual(self.job([sys.executable, "job.py"]), [])

    def test_a_local_module_next_to_the_script_is_found(self):
        (self.tmp / "helpers.py").write_text("X = 1\n")
        (self.tmp / "job.py").write_text("import helpers\n")
        self.assertEqual(self.job([sys.executable, "job.py"]), [])

    def test_a_python_syntax_error_is_refused_with_its_line(self):
        (self.tmp / "bad.py").write_text("def f(:\n")
        problems = self.job([sys.executable, "bad.py"])
        self.assertIn("syntax error at line 1", problems[0])

    def test_a_missing_script_is_refused(self):
        self.assertIn("does not exist", self.job(["bash", "nope.sh"])[0])

    def test_a_laptop_path_as_cwd_says_so(self):
        problems = preflight.check({"argv": ["true"], "cwd": "/Users/nobody-here/project", "env": {}})
        self.assertIn("laptop", problems[0])

    def test_the_client_sends_check_unless_told_not_to(self):
        parser = cli.build_parser()
        sent = {}

        def fake_api(method, path, body=None, **_):
            sent.update(body or {})
            return {"id": 1, "state": "queued"} if method == "POST" else {"queued": [], "running_all": []}

        with mock.patch.object(submit_cli, "api", side_effect=fake_api), \
                mock.patch.object(submit_cli, "describe", lambda job: f"#{job['id']}"), \
                mock.patch.object(submit_cli, "require_capabilities", lambda *_: None), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            submit_cli.cmd_submit(parser.parse_args(["submit", "--cwd", str(self.tmp), "--", "true"]))
            self.assertTrue(sent["check"])
            submit_cli.cmd_submit(parser.parse_args(["submit", "--no-check", "--cwd", str(self.tmp), "--", "true"]))
            self.assertFalse(sent["check"])


class BenchCleanTreeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-bench-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_a_clean_repository_is_allowed(self):
        repo = _git_repo(self.tmp / "clean")
        self.assertIsNone(preflight.bench_gate({"kind": "bench", "cwd": str(repo)}))

    def test_a_dirty_repository_is_refused(self):
        repo = _git_repo(self.tmp / "dirty", dirty=True)
        reason = preflight.bench_gate({"kind": "bench", "cwd": str(repo)})
        self.assertIn("clean tree", reason)
        self.assertIn("f.txt", reason)

    def test_an_untracked_file_counts_as_a_change(self):
        repo = _git_repo(self.tmp / "untracked")
        (repo / "new.py").write_text("print(1)\n")
        self.assertIn("untracked", preflight.bench_gate({"kind": "bench", "cwd": str(repo)}))

    def test_a_directory_that_is_not_a_repository_is_refused(self):
        plain = self.tmp / "plain"
        plain.mkdir()
        self.assertIn("git repository", preflight.bench_gate({"kind": "bench", "cwd": str(plain)}))

    def test_no_cwd_and_no_checkout_is_refused(self):
        self.assertIn("needs a git checkout", preflight.bench_gate({"kind": "bench", "cwd": None}))

    def test_a_managed_checkout_and_non_bench_jobs_are_never_gated(self):
        self.assertIsNone(preflight.bench_gate({"kind": "bench", "checkout": {"repo": "r", "ref": "HEAD"}}))
        self.assertIsNone(preflight.bench_gate({"kind": "gpu", "cwd": None}))


class HttpBenchAndRetryTest(HttpQueue):
    def test_a_dirty_bench_is_refused_by_the_daemon_and_nothing_is_queued(self):
        repo = _git_repo(Path(self.box.home) / "dirty-bench", dirty=True)
        code, _, err = self.run_cli("submit", "--bench", "--cwd", str(repo), "-l", "dirty", "--", "true")
        self.assertNotEqual(code, 0)
        self.assertIn("bench refused", err)
        code, out, _ = self.run_cli("list", "--json")
        self.assertNotIn("dirty", out)

    def test_retry_copies_the_command_and_links_the_new_job(self):
        code, out, err = self.run_cli("submit", "--json", "-l", "orig", "-e", "SECRET_TOKEN_X=1", "--", "true")
        self.assertEqual(code, 0, err)
        first = json.loads(out)["id"]
        code, _, err = self.run_cli("retry", str(first))
        self.assertNotEqual(code, 0)
        self.assertIn("SECRET_TOKEN_X", err)  # values are never kept, so the name must be given again
        code, out, err = self.run_cli("retry", str(first), "-e", "SECRET_TOKEN_X=2", "--json")
        self.assertEqual(code, 0, err)
        second = json.loads(out)["id"]
        self.assertNotEqual(first, second)
        code, out, _ = self.run_cli("show", str(second))
        record = json.loads(out)
        self.assertEqual(record["retry_of"], first)
        self.assertEqual(record["label"], "orig")

    def test_watch_once_prints_one_frame(self):
        code, out, _ = self.run_cli("watch", "--once")
        self.assertEqual(code, 0)
        self.assertIn("dgxq watch", out)
        self.assertIn("RUNNING", out)

    def test_why_busy_answers_on_a_box_without_a_gpu(self):
        code, out, _ = self.run_cli("why-busy")
        self.assertIn(code, (0, 21, 23))
        self.assertTrue(out.strip())


class KeychainTokenTest(unittest.TestCase):
    """The Keychain is faked with a small script that keeps items in a JSON file, so nothing touches the real one."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-kc-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.store = self.tmp / "items.json"
        fake = self.tmp / "security"
        fake.write_text(textwrap.dedent(f"""\
            #!{sys.executable}
            import json, os, shlex, sys
            store = {str(self.store)!r}
            db = json.load(open(store)) if os.path.exists(store) else {{}}
            args = sys.argv[1:]
            def opt(flag, parts):
                return parts[parts.index(flag) + 1] if flag in parts else None
            if args[:1] == ["-i"]:
                parts = shlex.split(sys.stdin.read().strip())
                key = f"{{opt('-s', parts)}}/{{opt('-a', parts)}}"
                db[key] = opt("-w", parts)
                json.dump(db, open(store, "w"))
                sys.exit(0)
            key = f"{{opt('-s', args)}}/{{opt('-a', args)}}"
            if args[0] == "find-generic-password":
                if key not in db:
                    sys.exit(44)
                if "-w" in args:
                    print(db[key])
                sys.exit(0)
            if args[0] == "delete-generic-password":
                existed = db.pop(key, None) is not None
                json.dump(db, open(store, "w"))
                sys.exit(0 if existed else 44)
            sys.exit(2)
            """))
        fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
        self.env = mock.patch.dict(os.environ, {"DGXQ_SECURITY": str(fake),
                                                "DGXQ_CONFIG_DIR": str(self.tmp / "cfg")})
        self.env.start()
        self.addCleanup(self.env.stop)
        for key in ("DGXQ_TOKEN", "DGXQ_TOKEN_FILE", "DGXQ_TARGET"):
            os.environ.pop(key, None)
        keychain._cache.clear()

    def test_put_get_has_and_remove_round_trip(self):
        self.assertFalse(keychain.has("default"))
        keychain.put("default", 'abc"def\\ghi')
        keychain._cache.clear()  # a new process reads the Keychain, not the cache
        self.assertEqual(keychain.get("default"), 'abc"def\\ghi')
        self.assertTrue(keychain.has("default"))
        self.assertTrue(keychain.remove("default"))
        keychain._cache.clear()
        self.assertIsNone(keychain.get("default"))

    def test_a_token_with_spaces_is_refused(self):
        with self.assertRaises(ValueError):
            keychain.put("default", "not a token")

    def test_the_client_uses_the_keychain_before_the_default_file(self):
        Path(os.environ["DGXQ_CONFIG_DIR"]).mkdir(parents=True)
        (Path(os.environ["DGXQ_CONFIG_DIR"]) / "token").write_text("from-file\n")
        keychain.put("default", "from-keychain")
        self.assertEqual(cli.token(), "from-keychain")
        keychain.remove("default")
        keychain._cache.clear()
        self.assertEqual(cli.token(), "from-file")

    def test_an_explicit_token_file_beats_the_keychain(self):
        keychain.put("default", "from-keychain")
        path = self.tmp / "explicit"
        path.write_text("explicit\n")
        os.environ["DGXQ_TOKEN_FILE"] = str(path)
        self.assertEqual(cli.token(), "explicit")

    def test_login_status_never_prints_the_token(self):
        keychain.put("default", "secret-value-123")
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = cli.main(["login", "--status"])
        self.assertEqual(code, 0)
        self.assertIn("yes", out.getvalue())
        self.assertNotIn("secret-value-123", out.getvalue())

    def test_login_stdin_stores_the_token_and_prints_nothing_secret(self):
        out, err = io.StringIO(), io.StringIO()
        with mock.patch("sys.stdin", io.StringIO("tok-from-stdin\n")), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            self.assertEqual(cli.main(["login", "--stdin"]), 0)
        self.assertNotIn("tok-from-stdin", out.getvalue() + err.getvalue())
        keychain._cache.clear()
        self.assertEqual(keychain.get("default"), "tok-from-stdin")

    def test_a_machine_without_a_keychain_says_so(self):
        os.environ.pop("DGXQ_SECURITY", None)  # a stand-in counts as available; a bare Linux box has no Keychain
        with mock.patch.object(sys, "platform", "linux"):
            self.assertFalse(keychain.available())


class PresetAndNotifyTest(unittest.TestCase):
    def test_the_privacy_preset_fills_only_unset_stack_options(self):
        args = argparse.Namespace(preset="privacy", needs_stack=None, stack_project=None, stack_wait=None)
        filled = presets.apply(args)
        self.assertEqual(args.needs_stack, "docker-compose.privacy.yaml")
        self.assertEqual(args.stack_project, "plato-privacy")
        self.assertEqual(args.stack_wait, 900.0)
        self.assertEqual(sorted(filled), ["needs-stack", "stack-project", "stack-wait"])

    def test_an_explicit_flag_wins_over_the_preset(self):
        args = argparse.Namespace(preset="privacy", needs_stack="mine.yaml",
                                  stack_project="mine-proj", stack_wait=60.0)
        presets.apply(args)
        self.assertEqual(args.needs_stack, "mine.yaml")
        self.assertEqual(args.stack_project, "mine-proj")
        self.assertEqual(args.stack_wait, 60.0)

    def test_mismatched_needs_stack_without_project_is_refused(self):
        args = argparse.Namespace(preset="privacy", needs_stack="mine.yaml",
                                  stack_project=None, stack_wait=60.0)
        with self.assertRaises(ValueError) as ctx:
            presets.apply(args)
        self.assertIn("stack-project", str(ctx.exception))

    def test_an_unknown_preset_is_an_error(self):
        with self.assertRaises(ValueError):
            presets.apply(argparse.Namespace(preset="nope", needs_stack=None, stack_project=None, stack_wait=None))

    def test_notify_is_on_for_benches_and_long_jobs_only(self):
        parser = cli.build_parser()
        ns = parser.parse_args
        self.assertTrue(submit_cli._wants_notify(ns(["submit", "--bench", "--", "true"]), "bench"))
        self.assertTrue(submit_cli._wants_notify(ns(["submit", "--timeout", "601", "--", "true"]), "gpu"))
        self.assertFalse(submit_cli._wants_notify(ns(["submit", "--timeout", "60", "--", "true"]), "gpu"))
        self.assertTrue(submit_cli._wants_notify(ns(["submit", "--notify", "--", "true"]), "gpu"))
        self.assertFalse(submit_cli._wants_notify(ns(["submit", "--bench", "--no-notify", "--", "true"]), "bench"))


class WhyBusyTest(unittest.TestCase):
    @unittest.skipUnless(os.path.isdir("/proc/self"), "reads /proc, which only the Linux Spark has")
    def test_explain_names_this_process(self):
        info = whybusy.explain(os.getpid())
        self.assertEqual(info["pid"], os.getpid())
        self.assertTrue(info["cmdline"])
        self.assertIn(f"pid {os.getpid()}", whybusy.sentence({**info, "runtime": "python"}))

    def test_a_container_is_named_from_its_cgroup(self):
        cid = "a" * 64
        cgroup = f"0::/system.slice/docker-{cid}.scope\n"
        row = {"name": "plato-privacy-embed-1", "image": "embed:latest", "project": "plato-privacy",
               "service": "embed", "running": True}
        with mock.patch.object(whybusy, "_read", return_value=cgroup.encode()), \
                mock.patch.object(whybusy.docker, "inspect", return_value=[row]):
            info = whybusy.explain(os.getpid())
        self.assertEqual(info["container"]["project"], "plato-privacy")
        self.assertIn("compose project plato-privacy", whybusy.sentence({**info, "runtime": "vllm"}))

    def test_the_bench_refusal_points_at_why_busy(self):
        import inspect as pyinspect
        from dgxq import bench
        self.assertIn("why-busy", pyinspect.getsource(bench))


class DeployWhenIdleTest(unittest.TestCase):
    """deploy/push.sh --activate --when-idle waits for the queue to empty, then deploys. A fake ssh stands in for the
    Spark: its status reports a running job for the first calls, then an idle box."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dgxq-push-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)
        repo = self.tmp / "repo"
        (repo / "deploy").mkdir(parents=True)
        for name in ("push.sh", "activate.sh"):
            shutil.copy(ROOT / "deploy" / name, repo / "deploy" / name)
        subprocess.run(["git", "init", "-q", str(repo)], check=True, env=GIT_ENV)
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True, env=GIT_ENV)
        subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "t"], check=True, env=GIT_ENV)
        self.repo = repo
        bindir = self.tmp / "bin"
        bindir.mkdir()
        log = self.tmp / "ssh.log"
        count = self.tmp / "count"
        for name in ("ssh", "scp"):
            fake = bindir / name
            fake.write_text(textwrap.dedent(f"""\
                #!/bin/sh
                echo "{name} $*" >> "{log}"
                case "$*" in
                  *"dgxq drain"*|*"dgxq resume"*) exit 0 ;;
                  *"dgxq status"*)
                    # One counter tick per status call (text or --json). queue_counts issues both.
                    n=$(cat "{count}" 2>/dev/null || echo 0); n=$((n+1)); echo $n > "{count}"
                    busy=0; [ "$n" -le "${{FAKE_BUSY_CALLS:-0}}" ] && busy=1
                    case "$*" in
                      *"--json"*)
                        if [ "$busy" = 1 ]; then
                          echo '{{"running":{{"id":7}},"running_all":[{{"id":7}}],"queued":[],"control":"open"}}'
                        else
                          echo '{{"running":null,"running_all":[],"queued":[],"control":"open"}}'
                        fi ;;
                      *)
                        if [ "$busy" = 1 ]; then echo "RUNNING  #7 'x' (me)"; else echo "RUNNING  none (box is empty)"; fi ;;
                    esac
                    exit 0 ;;
                  *"test -f"*) exit 1 ;;
                  *"mktemp"*) echo "/home/user/.local/state/dgxq/activate.fake.sh"; exit 0 ;;
                esac
                cat > /dev/null
                exit 0
                """))
            fake.chmod(0o755)
        self.log, self.count, self.bindir = log, count, bindir

    def run_push(self, *args, busy_calls=0):
        env = dict(os.environ, PATH=f"{self.bindir}:{os.environ['PATH']}", FAKE_BUSY_CALLS=str(busy_calls),
                   DGXQ_WHEN_IDLE_POLL_S="1", DGXQ_WHEN_IDLE_TIMEOUT_S="3", DGXQ_HEALTH_WAIT_S="1")
        return subprocess.run(["bash", str(self.repo / "deploy" / "push.sh"), *args], capture_output=True, text=True,
                              env=env, timeout=120)

    def test_when_idle_needs_activate(self):
        proc = self.run_push("--when-idle")
        self.assertEqual(proc.returncode, 2)
        self.assertIn("--activate", proc.stderr)

    def test_a_busy_queue_is_refused_without_when_idle(self):
        # queue_counts issues text + --json status (2 ticks); both must report busy.
        proc = self.run_push("--activate", busy_calls=2)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("--when-idle", proc.stderr)

    def test_when_idle_waits_for_the_running_job_then_deploys(self):
        # Status ticks: timeout-note --json, then queue_counts (text+json) while busy, then idle.
        proc = self.run_push("--activate", "--when-idle", busy_calls=4)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("running=1", proc.stdout)
        self.assertIn("running=0", proc.stdout)
        self.assertIn("drained queue", proc.stdout)
        status_calls = [line for line in self.log.read_text().splitlines() if "dgxq status" in line]
        self.assertGreaterEqual(len(status_calls), 2)
        self.assertTrue(any(".local/state/dgxq/activate." in line and "bash " in line
                            for line in self.log.read_text().splitlines()))

    def test_when_idle_gives_up_after_the_timeout_and_changes_nothing(self):
        proc = self.run_push("--activate", "--when-idle", busy_calls=10_000)
        self.assertEqual(proc.returncode, 1)
        self.assertTrue("still busy" in proc.stderr or "still has a running job" in proc.stderr, proc.stderr)
        self.assertFalse(any(".local/state/dgxq/activate." in line
                             for line in self.log.read_text().splitlines()))


if __name__ == "__main__":
    unittest.main()
