"""Regression tests for the 0.5.0 production hardening release (Phases 1-5)."""

from __future__ import annotations

import http.client
import json
import os
import shutil
import sqlite3
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from unittest import mock

from dgxq import (
    __version__,
    auth,
    cli,
    common,
    docker,
    ergonomics,
    freeness,
    guardrails,
    housekeeping,
    notify,
    ollama,
    recovery,
    reservations,
    runtimes,
    server,
    stacks,
    sysinfo,
    thermal,
    webhook,
    worker,
    workspace,
)
from dgxq.store import SCHEMA_VERSION, Store
from support.base import QueueBase
from test_deploy import CLIENT, DeployBase, write
from test_ergonomics import HttpQueue


class Phase1CorrectnessTest(QueueBase):
    def test_boot_id_reads_linux_kernel_random_path(self):
        bid = sysinfo.boot_id()
        self.assertTrue(bid and bid.startswith("boot-"))
        expected = (Path(self.box.proc) / "sys/kernel/random/boot_id").read_text().strip()
        self.assertEqual(bid, expected)

    def test_gpu_throttled_ignores_gpu_idle_and_sw_power_cap_and_catches_real_throttle(self):
        self.box.smi_state["throttle"] = "0x0000000000000001"  # GpuIdle
        self.box.save_smi()
        self.assertIs(sysinfo.gpu_throttled(), False)
        self.box.smi_state["throttle"] = "0x0000000000000004"  # SwPowerCap (normal TDP boost / GB10 idle pulse)
        self.box.save_smi()
        self.assertIs(sysinfo.gpu_throttled(), False)
        self.box.smi_state["throttle"] = "0x0000000000000008"  # HwSlowdown
        self.box.save_smi()
        self.assertIs(sysinfo.gpu_throttled(), True)
        self.box.smi_state["throttle"] = "0x0000000000000020"  # SwThermalSlowdown
        self.box.save_smi()
        self.assertIs(sysinfo.gpu_throttled(), True)
        self.box.smi_state["throttle"] = "0x0000000000000040"  # HwThermalSlowdown
        self.box.save_smi()
        self.assertIs(sysinfo.gpu_throttled(), True)
        self.box.smi_state["throttle"] = "0x0000000000000080"  # HwPowerBrake
        self.box.save_smi()
        self.assertIs(sysinfo.gpu_throttled(), True)

    def test_common_proc_start_matches_worker_proc_start(self):
        from dgxq import common, worker
        self.assertEqual(common.proc_start(os.getpid()), worker.proc_start(os.getpid()))

    def test_gpu_temp_skips_na_lines(self):
        with mock.patch.object(sysinfo, "_smi", return_value=(0, "[N/A]\n57\n")):
            self.assertEqual(sysinfo.gpu_temp_c(), 57.0)

    def test_recovery_reraises_transient_operational_error(self):
        with mock.patch("dgxq.recovery.Store", side_effect=sqlite3.OperationalError("database is locked")):
            with self.assertRaises(sqlite3.OperationalError):
                recovery.open_store(self.box.home)

    def test_recovery_skips_corrupt_newest_backup_and_restores_older_valid_one(self):
        home = Path(self.box.home) / "rec"
        home.mkdir()
        s = Store(home / "queue.db")
        s.submit(argv=["true"], label="good")
        backups = home / "backups"
        backups.mkdir()
        good_bak = backups / "queue-20260101.db"
        s.backup(good_bak)
        s.close()
        bad_bak = backups / "queue-20260102.db"
        bad_bak.write_bytes(b"not a sqlite db at all")
        (home / "queue.db").write_bytes(b"corrupted live db")
        reopened, info = recovery.open_store(home)
        try:
            self.assertTrue(info["recovered"])
            self.assertEqual(info["restored_from"], str(good_bak))
            self.assertEqual(len(reopened.queued()), 1)
        finally:
            reopened.close()

    def test_thermal_guard_tracks_concurrent_jobs_independently(self):
        g = thermal.ThermalGuard(self.store, Path(self.box.home) / "thermal.jsonl", high=80.0, low=70.0, interval=60.0,
                                 mode="pause", sustain_s=0.0)
        p1, p2 = 900001, 900002
        with mock.patch.object(sysinfo, "gpu_temp_c", return_value=85.0), \
             mock.patch("dgxq.thermal._signal_group") as sig:
            g.tick(1, p1)
            g.tick(2, p2)
            self.assertEqual(sig.call_count, 2)
        g.note_adopted_stopped(3, 900003)
        self.assertIn(3, g.paused)
        self.assertGreaterEqual(g.pop_total(1), 0.0)

    def test_ollama_unload_falls_back_to_embed_endpoint(self):
        calls = []

        def fake_call(url, path, payload=None, timeout=10.0):
            calls.append((path, payload))
            if path == "/api/generate":
                return None
            if path == "/api/embed":
                return {"embeddings": []}
            if path == "/api/ps":
                return {"models": []}
            return {}

        with mock.patch.object(ollama, "_call", side_effect=fake_call):
            ok = ollama.unload("http://127.0.0.1:11434", "nomic-embed-text")
        self.assertTrue(ok)
        self.assertIn("/api/embed", [p for p, _ in calls])

    def test_worker_tail_seeks_large_log_files(self):
        p = Path(self.box.home) / "big.log"
        p.write_bytes(b"A" * 100_000 + b"\nlast-line\n")
        out = worker.tail(p, max_bytes=200)
        self.assertIn("last-line", out)
        self.assertLessEqual(len(out), 220)

    def test_store_finish_terminal_guard_and_cancel_reason(self):
        jid = self.store.submit(argv=["true"], label="t")
        self.store.finish(jid, "done", exit_code=0)
        self.store.finish(jid, "failed", exit_code=1, reason="late")
        self.assertEqual(self.store.get(jid)["state"], "done")
        jid2 = self.store.submit(argv=["sleep", "10"], label="t2")
        self.store.update(jid2, state="running", pid=12345, pid_start="1", reason="lease expired")
        self.assertEqual(self.store.cancel_reason(jid2), "lease expired")

    def test_stacks_rejects_symlink_escape_in_compose_file(self):
        base = Path(self.box.home) / "checkout"
        outside = Path(self.box.home) / "outside.yaml"
        base.mkdir()
        outside.write_text("services: {}\n")
        (base / "evil.yaml").symlink_to(outside)
        with self.assertRaises(stacks.StackError):
            stacks.acquire(self.box.home, self.store, 1, {"file": "evil.yaml", "project": "p"}, base=base)


class Phase2SecurityTest(HttpQueue):
    def _owner_token(self, name="alice") -> str:
        return auth.create(self.box.home, name)

    def _raw(self, method: str, path: str, body=None, token=None, headers=None):
        hdrs = {"Authorization": f"Bearer {token or self.ctx.token}", "Content-Type": "application/json"}
        if headers:
            hdrs.update(headers)
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method, headers=hdrs)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, json.load(resp), dict(resp.headers)
        except urllib.error.HTTPError as exc:
            try:
                payload = json.load(exc)
            except Exception:
                payload = {}
            hdr = dict(exc.headers)
            exc.close()
            return exc.code, payload, hdr

    def test_admin_only_routes_forbid_owner_tokens(self):
        tok = self._owner_token("alice")
        for path, body in (
            ("/v1/control", {"action": "pause"}),
            ("/v1/boot/ack", {}),
            ("/v1/pins", {"model": "m", "action": "pin"}),
        ):
            code, _, _ = self._raw("POST", path, body, token=tok)
            self.assertEqual(code, 403, f"owner should get 403 on {path}")

    def test_ssrf_ollama_url_rejected_on_jobs_and_pins(self):
        code, payload, _ = self._raw("POST", "/v1/jobs", {
            "argv": ["true"], "label": "x", "ollama_url": "http://169.254.169.254/latest/meta-data",
        })
        self.assertEqual(code, 400)
        self.assertIn("ollama_url", payload["error"])
        code2, payload2, _ = self._raw("POST", "/v1/pins", {
            "model": "m", "url": "http://169.254.169.254",
        })
        self.assertEqual(code2, 400)
        self.assertIn("configured Ollama", payload2["error"])

    def test_env_values_redacted_over_http_reads(self):
        code, created, _ = self._raw("POST", "/v1/jobs", {
            "argv": ["true"], "label": "sec", "env": {"API_SECRET": "super-secret-value"},
        })
        self.assertEqual(code, 201)
        self.assertEqual(created["env"], {"API_SECRET": "<redacted>"})
        self.assertEqual(created["env_names"], ["API_SECRET"])
        _, fetched, _ = self._raw("GET", f"/v1/jobs/{created['id']}")
        self.assertEqual(fetched["env"], {"API_SECRET": "<redacted>"})
        # Internal store retains raw env for worker execution.
        self.assertEqual(self.store.get(created["id"])["env"]["API_SECRET"], "super-secret-value")

    def test_rejects_nan_chunked_and_bad_limits(self):
        parsed = urllib.parse.urlparse(self.base)
        conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=5)
        conn.request("POST", "/v1/jobs", body=b'{"argv":["true"],"timeout":NaN}',
                     headers={"Authorization": f"Bearer {self.ctx.token}", "Content-Type": "application/json"})
        resp = conn.getresponse()
        resp.read()
        self.assertEqual(resp.status, 400)
        conn.close()

        conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=5)
        conn.request("POST", "/v1/jobs", body=b'2\r\n{}\r\n0\r\n\r\n',
                     headers={"Authorization": f"Bearer {self.ctx.token}", "Transfer-Encoding": "chunked"})
        resp = conn.getresponse()
        resp.read()
        self.assertEqual(resp.status, 400)
        conn.close()

        code, _, _ = self._raw("GET", "/v1/events?limit=0")
        self.assertEqual(code, 400)

    def test_empty_admin_token_refused(self):
        tok_file = Path(self.box.home) / "empty-token"
        tok_file.write_text("   \n")
        self.box.set_env({"DGXQ_TOKEN_FILE": str(tok_file)})
        with self.assertRaises(RuntimeError):
            server.load_or_create_token()

    def test_dashboard_security_headers_host_check_and_session_storage(self):
        req = urllib.request.Request(self.base + "/dashboard")
        with urllib.request.urlopen(req, timeout=5) as resp:
            html = resp.read().decode()
            self.assertEqual(resp.headers.get("X-Frame-Options"), "DENY")
            self.assertEqual(resp.headers.get("X-Content-Type-Options"), "nosniff")
            self.assertIn("Content-Security-Policy", resp.headers)
        self.assertIn("sessionStorage", html)
        self.assertNotIn("localStorage", html)

        parsed = urllib.parse.urlparse(self.base)
        conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=5)
        conn.request("GET", "/dashboard", headers={"Host": "evil.example.com"})
        resp = conn.getresponse()
        resp.read()
        self.assertEqual(resp.status, 400)
        conn.close()

    def test_workspace_allowlist_boundary_and_ssh_url(self):
        self.box.set_env({"DGXQ_CHECKOUT_ALLOW": "https://github.com/org"})
        workspace.validate({"repo": "https://github.com/org/repo.git", "ref": "main", "pr": None})
        with self.assertRaises(ValueError):
            workspace.validate({"repo": "https://github.com/org-evil/repo.git", "ref": "main", "pr": None})
        self.box.set_env({"DGXQ_CHECKOUT_ALLOW": ""})
        spec = workspace.parse_spec("ssh://git@github.com/org/repo.git@main")
        self.assertEqual(spec, {"repo": "ssh://git@github.com/org/repo.git", "ref": "main", "pr": None})

    def test_webhook_rejects_non_http_scheme_and_artifacts_skip_escaping_symlink(self):
        self.box.set_env({"DGXQ_WEBHOOK_URL": "file:///etc/passwd"})
        self.assertIsNone(webhook.notifier())

        jdir = Path(self.box.home) / "jdir"
        jdir.mkdir()
        outside = Path(self.box.home) / "secret.txt"
        outside.write_text("secret")
        (jdir / "escape.txt").symlink_to(outside)
        (jdir / "ok.txt").write_text("ok")
        listed = [a["path"] for a in ergonomics.artifacts(jdir)]
        self.assertEqual(listed, ["ok.txt"])


class Phase3And4PerfAndCliTest(HttpQueue):
    def test_schema_v10_indexes_and_housekeeping_rotation(self):
        self.assertEqual(SCHEMA_VERSION, 15)
        names = {r[0] for r in self.store._db.execute(
            "SELECT name FROM sqlite_master WHERE type='index'").fetchall()}
        for idx in ("jobs_started", "jobs_ended", "jobs_queued", "jobs_owner_idem",
                    "events_ts", "session_steps_job_state"):
            self.assertIn(idx, names)

        home = Path(self.box.home)
        backups = home / "backups"
        backups.mkdir(exist_ok=True)
        for i in range(7):
            p = backups / f"pre-deploy-sha{i}-2026010{i}.db"
            p.write_text("x")
            os.utime(p, (1000 + i, 1000 + i))
        old_corrupt = home / "queue.db.corrupt-20200101"
        old_corrupt.write_text("bad")
        os.utime(old_corrupt, (100, 100))
        audit = home / "audit.jsonl"
        audit.write_bytes(b"{}\n" * 100)
        self.box.set_env({"DGXQ_JSONL_MAX_MB": "0.0001", "DGXQ_PREDEPLOY_BACKUP_KEEP": "3"})
        rep = housekeeping.run(self.store, home, now=time.time())
        self.assertEqual(rep["backups_removed"], 4)
        self.assertEqual(rep["corrupt_removed"], 1)
        self.assertIn("audit.jsonl", rep["rotated"])
        self.assertTrue((home / "audit.jsonl.1").exists())

    def test_stuck_job_ignores_active_reservation_and_probe_cache_invalidates(self):
        now = time.time()
        self.store.clock = lambda: now
        reservations.create(self.store, "bob", 3600, "demo", by="bob")
        self.store.submit(argv=["true"], label="q", owner="alice")
        self.assertIsNone(notify.stuck_job(self.store, now + 999))

        self.box.set_env({"DGXQ_PROBE_CACHE_S": "5.0"})
        with mock.patch("dgxq.freeness.report", wraps=freeness.report) as spy:
            self.run_cli("free")
            self.run_cli("free")
            self.assertEqual(spy.call_count, 1)
            # Mutation clears probe cache immediately.
            self.run_cli("hold", "--for", "10m", "--reason", "check")
            self.run_cli("free")
            self.assertEqual(spy.call_count, 2)

    def test_unknown_session_exits_66_not_78(self):
        code, _, _ = self.run_cli("session", "show", "999999")
        self.assertEqual(code, cli.EX_NOINPUT)

    def test_light_job_gpu_process_is_classified_as_foreign(self):
        jid = self.store.submit(argv=["sleep", "60"], label="light", kind="light")
        self.store.update(jid, state="running", pid=55555, pid_start="1")
        self.box.smi_state["apps"] = [[55555, "python3", 1024]]
        self.box.save_smi()
        rep = freeness.report(self.store)
        self.assertEqual(rep["state"], "foreign")
        self.assertEqual([f["pid"] for f in rep["foreign"]], [55555])

    def test_cli_version_show_json_csv_quoting_and_doctor_recs(self):
        code, out, _ = self.run_cli("--version")
        self.assertEqual(code, 0)
        self.assertIn(__version__, out)

        jid = self.store.submit(argv=["true"], label="csvtest", project="proj,with,commas")
        self.store.update(jid, state="running", started_at=time.time() - 5, pid=111, pid_start="1")
        self.store.finish(jid, "done", exit_code=0)
        code, out, _ = self.run_cli("show", "--json", str(jid))
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out)["id"], jid)

        code, out, _ = self.run_cli("usage", "--csv")
        self.assertEqual(code, 0)
        self.assertIn('"proj,with,commas"', out)

        code, out, _ = self.run_cli("reserve", "--for", "10m", "--reason", "test", "--json")
        self.assertEqual(code, 0)
        booking = json.loads(out)
        self.assertEqual(booking["reason"], "test")
        code, out, _ = self.run_cli("status", "--brief", "--json")
        self.assertEqual(code, 24)
        self.assertEqual(json.loads(out)["state"], "reserved")

        code, out, _ = self.run_cli("doctor")
        self.assertIn("recommendations:", out)
        self.assertTrue(any(r["id"] == "daemon-oom-priority" for r in guardrails.recommendations()))


class Phase5DeployHardeningTest(DeployBase):
    def test_activate_accepts_reserved_exit_24_as_healthy(self):
        self.live_old_tree()
        repo = self.source_repo("0.5.0")
        # Override fake client `free` to exit 24 (reserved), including the draining→25 branch.
        client_24 = CLIENT.replace(
            '[ -e "$repo/OLD_CLIENT" ] && { echo "dgxq: error: invalid choice: \'free\'" >&2; exit 2; }\n'
            '    # 0.14: draining/paused returns 25; activate must still treat the daemon as healthy.\n'
            '    if [ -f "$HOME/control.txt" ] && grep -Eq \'^(draining|paused)$\' "$HOME/control.txt"; then exit 25; fi\n'
            '    exit 0 ;;',
            '[ -e "$repo/OLD_CLIENT" ] && { echo "dgxq: error: invalid choice: \'free\'" >&2; exit 2; }\n'
            '    exit 24 ;;',
        )
        write(repo / "bin/dgxq", client_24, 0o755)
        subprocess.run(["git", "add", "-A"], cwd=repo, check=True)
        subprocess.run(["git", "-c", "commit.gpgsign=false", "commit", "-q", "-m", "exit 24"], cwd=repo, check=True)
        out = self.push(repo, "--activate")
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        self.assertIn("0.5.0", self.status_line())

    def test_install_sh_preserves_operator_env_vars(self):
        cfg = self.home / ".config/dgxq"
        cfg.mkdir(parents=True, exist_ok=True)
        (cfg / "env").write_text("DGXQ_BIND=127.0.0.1\nDGXQ_PORT=7878\nDGXQ_WEBHOOK_URL=https://hooks.example/test\n")
        root = Path(__file__).resolve().parent.parent
        res = subprocess.run(["bash", str(root / "deploy/install.sh")], env=self.env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("DGXQ_WEBHOOK_URL=https://hooks.example/test", (cfg / "env").read_text())
        self.assertIn("DGXQ_BIND=", (cfg / "env.managed").read_text())


class CoverageDeepDiveTest(QueueBase):
    def test_store_session_step_and_end_and_prune_branches(self):
        # add_session_step_if_open error branches
        _, err, st = self.store.add_session_step_if_open(999, ["true"], owner="a", admin=False)
        self.assertEqual(st, 404)
        plain = self.store.submit(argv=["true"], label="plain", owner="a")
        _, err, st = self.store.add_session_step_if_open(plain, ["true"], owner="a", admin=False)
        self.assertEqual(st, 400)
        sess = self.store.submit(argv=[], label="s", owner="alice", session={"idle_s": 60, "ttl_s": 300})
        _, err, st = self.store.add_session_step_if_open(sess, ["true"], owner="bob", admin=False)
        self.assertEqual(st, 403)
        _, err, st = self.store.add_session_step_if_open(sess, ["true"], owner="alice", admin=False)
        self.assertEqual(st, 409)  # queued
        self.store.update(sess, state="running")
        _, err, st = self.store.add_session_step_if_open(sess, ["true"], owner="alice", admin=False)
        self.assertEqual(st, 409)  # not ready yet
        self.store.update(sess, metrics={"session": {"ready": True}})
        step, err, st = self.store.add_session_step_if_open(sess, ["echo", "ok"], owner="alice", admin=False)
        self.assertEqual(st, 201)
        self.assertEqual(self.store.session_step_counts([sess])[sess], 1)
        self.assertEqual(self.store.session_step_counts([]), {})
        # request_session_end branches
        self.assertEqual(self.store.request_session_end(999), "missing")
        with self.assertRaises(ValueError):
            self.store.request_session_end(plain)
        with self.assertRaises(PermissionError):
            self.store.request_session_end(sess, owner="bob")
        self.assertEqual(self.store.request_session_end(sess, owner="alice"), "closing")
        _, err, st = self.store.add_session_step_if_open(sess, ["true"], owner="alice", admin=False)
        self.assertEqual(st, 409)  # end requested
        # queued session cancelled via request_session_end
        q_sess = self.store.submit(argv=[], label="qs", owner="alice", session={"idle_s": 60, "ttl_s": 300})
        self.assertEqual(self.store.request_session_end(q_sess, owner="alice"), "cancelled")
        self.assertEqual(self.store.request_session_end(q_sess, owner="alice"), "cancelled")
        # prune cleans session_end:<id> and expired keepwarm|*
        self.store.kv_set(f"session_end:{q_sess}", "1")
        self.store.kv_set("session_end:bad", "1")
        self.store.kv_set("keepwarm|http://127.0.0.1:11434|m", str(time.time() - 100))
        self.store.kv_set("keepwarm|http://127.0.0.1:11434|bad", "notanumber")
        pruned = self.store.prune(time.time() + 10)
        self.assertGreaterEqual(pruned["kv"], 2)
        self.assertIsNone(self.store.kv_get(f"session_end:{q_sess}"))

    def test_docker_logs_truncation_inspect_partial_and_compose_rows(self):
        # compose_rows handles JSON array, NDJSON, bad JSON, empty, and error rc
        with mock.patch.object(docker, "_run", return_value=(0, '[{"Name":"a","State":"running"}]')):
            self.assertEqual(len(docker.compose_rows("proj", "/tmp/c.yaml", include_all=True)), 1)
        with mock.patch.object(docker, "_run", return_value=(0, '[bad json')):
            self.assertEqual(docker.compose_rows("proj", "/tmp/c.yaml"), [])
        with mock.patch.object(docker, "_run", return_value=(0, '{"Name":"b"}\n{bad}\n')):
            self.assertEqual(len(docker.compose_rows("proj", "/tmp/c.yaml")), 1)
        with mock.patch.object(docker, "_run", return_value=(0, "")):
            self.assertEqual(docker.compose_rows("proj", "/tmp/c.yaml"), [])
        with mock.patch.object(docker, "_run", return_value=(1, "")):
            self.assertIsNone(docker.compose_rows("proj", "/tmp/c.yaml"))
        with mock.patch.object(docker, "_run", return_value=(0, "ok")):
            self.assertEqual(docker.compose("proj", "/tmp/c.yaml", "ps"), (0, "ok"))
        self.assertTrue(docker.remove([]))
        self.assertTrue(docker.stop([]))
        # inspect handles empty list, partial output, non-dict entries, and failure
        self.assertEqual(docker.inspect([]), [])
        with mock.patch.object(docker, "_run", return_value=(1, '[{"Id":"abc","Created":"9999-99-99T00:00:00Z","NetworkSettings":{"Networks":{"net":{"IPAddress":"172.18.0.5"}}}}, "not-a-dict"]')):
            inspected = docker.inspect(["abc", "missing"])
            self.assertEqual(len(inspected), 1)
            self.assertEqual(inspected[0]["ip"], "172.18.0.5")
            self.assertIsNone(inspected[0]["created"])
        with mock.patch.object(docker, "_run", return_value=(1, "not json")):
            self.assertEqual(docker.inspect(["abc"]), [])
        with mock.patch.object(docker, "_run", return_value=(0, '{"not":"list"}')):
            self.assertEqual(docker.inspect(["abc"]), [])
        # project_containers uses label filter & handles rc != 0 and empty output
        with mock.patch.object(docker, "_run", side_effect=[
            (0, "abc123\n"),
            (0, '[{"Id":"abc123","Config":{"Labels":{"com.docker.compose.project":"plato"}}}]'),
        ]):
            rows = docker.project_containers("plato")
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["id"], "abc123")
        with mock.patch.object(docker, "_run", return_value=(0, "")):
            self.assertEqual(docker.project_containers("plato"), [])
        with mock.patch.object(docker, "_run", return_value=(1, "")):
            self.assertEqual(docker.project_containers("plato"), [])
        # copy_from failure path
        with mock.patch.object(docker, "_run_full", return_value=(1, "", "no such path")):
            ok, err = docker.copy_from("cid", "/nope", Path(self.box.home) / "out")
            self.assertFalse(ok)
            self.assertIn("no such path", err)
        # logs rolling-tail cap & non-UTF-8 tolerance & non-zero exit & timeout & missing binary
        fake_script = Path(self.box.home) / "fake_docker_logs.sh"
        fake_script.write_text("#!/usr/bin/env bash\npython3 -c 'import sys; sys.stdout.buffer.write(b\"\\xff\"*5000 + b\"TAIL_END\\n\")'\n")
        fake_script.chmod(0o755)
        self.box.set_env({"DGXQ_DOCKER": str(fake_script)})
        out = docker.logs("cid", tail=10, max_bytes=1024, timeout=5.0)
        self.assertIn("truncated to tail", out)
        self.assertIn("TAIL_END", out)
        fail_script = Path(self.box.home) / "fail_docker.sh"
        fail_script.write_text("#!/usr/bin/env bash\nexit 1\n")
        fail_script.chmod(0o755)
        self.box.set_env({"DGXQ_DOCKER": str(fail_script)})
        self.assertEqual(docker.logs("cid", tail=10, max_bytes=1024, timeout=5.0), "")
        slow_script = Path(self.box.home) / "slow_docker.sh"
        slow_script.write_text("#!/usr/bin/env bash\nfor i in $(seq 1 50); do echo line$i; sleep 0.05; done\n")
        slow_script.chmod(0o755)
        self.box.set_env({"DGXQ_DOCKER": str(slow_script)})
        self.assertEqual(docker.logs("cid", tail=10, max_bytes=1024, timeout=0.12), "")
        self.box.set_env({"DGXQ_DOCKER": "/nonexistent/docker-bin"})
        self.assertEqual(docker.logs("cid"), "")

    def test_capture_dedup_caps_and_non_raising(self):
        from dgxq import capture
        # validate_collect edge cases
        for bad in ("not-a-list", ["no_colon"], [":/abs"], ["api:relative/path"], ["api:/bad\x00path"]):
            with self.assertRaises(ValueError):
                capture.validate_collect(bad)
        self.assertEqual(capture.validate_collect(["api:/tmp/a.txt"]), ["api:/tmp/a.txt"])
        jdir = Path(self.box.home) / "cap"
        rows = [
            {"id": "111111111111aaaaaaaa", "name": "proj-api-1", "service": "api", "project": "proj", "running": True},
            {"id": "222222222222bbbbbbbb", "name": "proj-api-2", "service": "api", "project": "proj", "running": True},
        ]
        self.assertEqual(capture.capture_containers(None, rows), {})
        with mock.patch.object(docker, "logs", return_value="hello log\n"):
            info = capture.capture_containers(jdir, rows)
            self.assertEqual(len(info["captured"]), 2)
            # Re-capturing same 12-char id must dedup ps.json and avoid overwriting existing log
            info2 = capture.capture_containers(jdir, [{"id": "111111111111", "name": "proj-api-1", "service": "api"}])
            ps = json.loads((jdir / "containers/ps.json").read_text())
            self.assertEqual(len(ps), 2)
            self.assertEqual(len(info2["captured"]), 1)
        # Corrupt ps.json recovers gracefully
        (jdir / "containers/ps.json").write_text("{corrupt")
        with mock.patch.object(docker, "logs", return_value="ok"):
            self.assertEqual(len(capture.capture_containers(jdir, rows[:1])["captured"]), 1)
        # MIN_ID_PREFIX requires >= 6 chars
        self.assertIsNone(capture._match_container("1111", rows))
        self.assertEqual(capture._match_container("111111", rows)["name"], "proj-api-1")
        # _tree_size & _remove_path on directory
        sub = jdir / "tmp_tree"
        (sub / "nested").mkdir(parents=True)
        (sub / "nested" / "f.bin").write_bytes(b"12345")
        self.assertEqual(capture._tree_size(sub), 5)
        capture._remove_path(sub)
        self.assertFalse(sub.exists())
        # Collect duplicate leaf naming & copy_from exception
        self.box.set_env({"DGXQ_COLLECT_MAX_BYTES": "1048576"})

        def small_copy(cid, src, dest, timeout=60.0):
            if src.endswith("boom"):
                raise RuntimeError("boom")
            Path(dest).write_bytes(b"ok")
            return True, ""

        with mock.patch.object(docker, "logs", return_value=""), \
             mock.patch.object(docker, "copy_from", side_effect=small_copy):
            res = capture.capture_containers(jdir, rows[:1], collect=["api:/tmp/a.txt", "api:/var/a.txt", "api:/tmp/boom"])
            self.assertEqual(len(res["collected"]), 2)
            self.assertTrue(any("boom" in e["error"] for e in res["collect_errors"]))
        # Collect cap enforcement
        self.box.set_env({"DGXQ_COLLECT_MAX_BYTES": "10"})

        def big_copy(cid, src, dest, timeout=60.0):
            Path(dest).write_bytes(b"X" * 100)
            return True, ""

        with mock.patch.object(docker, "logs", return_value=""), \
             mock.patch.object(docker, "copy_from", side_effect=big_copy):
            res = capture.capture_containers(jdir, rows[:1], collect=["api:/tmp/big.bin"])
            self.assertTrue(any("exceeds cap" in e["error"] for e in res["collect_errors"]))
        # Collect time budget exceeded
        self.box.set_env({"DGXQ_COLLECT_MAX_BYTES": "1048576"})
        t_iter = iter([1000.0, 2000.0])
        with mock.patch.object(docker, "logs", return_value=""), \
             mock.patch("dgxq.capture.time.monotonic", side_effect=lambda: next(t_iter, 2000.0)):
            res = capture.capture_containers(jdir, rows[:1], collect=["api:/tmp/a.txt"])
            self.assertTrue(any("budget" in e["error"] for e in res["collect_errors"]))
        # Unwritable job_dir never raises
        blocker = Path(self.box.home) / "not_a_dir"
        blocker.write_text("file")
        err_res = capture.capture_containers(blocker, rows[:1])
        self.assertIn("capture_error", err_res)

    def test_sessions_guardrails_and_validation(self):
        from dgxq import sessions
        # Reject non-finite & DGXQ_* env overwrites
        for bad in ({"idle_s": float("nan")}, {"ttl_s": float("inf")}):
            with self.assertRaises(ValueError):
                sessions.validate_session(bad)
        for bad in ({"argv": ["true"], "timeout": float("inf")},
                    {"argv": ["true"], "env": {"DGXQ_JOB_ID": "999"}},
                    {"argv": ["true"], "env": {"1BAD": "x"}}):
            with self.assertRaises(ValueError):
                sessions.validate_step(bad)
        # _kill_group escalates to SIGKILL when SIGTERM is ignored
        proc = subprocess.Popen(
            ["python3", "-c", "import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)"],
            start_new_session=True, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        time.sleep(0.1)
        self.assertTrue(sessions._kill_group(proc, grace_s=0.15))
        # Log cap & memory floor inside running session steps
        self.box.set_env({"DGXQ_SESSION_MIN_IDLE_S": "0.5", "DGXQ_SESSION_MIN_TTL_S": "1.0",
                          "DGXQ_LOG_MAX_MB": "0.001"})
        sess_id = self.store.submit(argv=[], label="logcap", session={"idle_s": 5.0, "ttl_s": 15.0})
        self.start()
        from support.base import wait_for
        wait_for(lambda: ((self.store.get(sess_id).get("metrics") or {}).get("session") or {}).get("ready"), timeout=10)
        step, err, st = self.store.add_session_step_if_open(
            sess_id, ["python3", "-c", "import time; print('X'*50000, flush=True); time.sleep(5)"], admin=True
        )
        self.assertEqual(st, 201)
        self.worker.session_wake.set()
        done_step = wait_for(lambda: (s := self.store.get_session_step(step["id"]))["state"] not in ("queued", "running")
                             and s, timeout=10)
        self.assertEqual(done_step["state"], "failed")
        self.assertIn("log size cap", done_step["reason"])
        # Memory watchdog trips when available RAM drops below DGXQ_RUN_MEM_FLOOR_MB
        self.box.set_env({
            "DGXQ_LOG_MAX_MB": "64",
            "DGXQ_RUN_MEM_FLOOR_MB": "999999",
            "DGXQ_RUN_MEM_FLOOR_GRACE_S": "0",
            "DGXQ_RUN_MEM_FLOOR_HOLD_S": "0.2",
        })
        step2, _, st2 = self.store.add_session_step_if_open(sess_id, ["sleep", "10"], admin=True)
        self.assertEqual(st2, 201)
        self.worker.session_wake.set()
        done_step2 = wait_for(lambda: (s := self.store.get_session_step(step2["id"]))["state"] not in ("queued", "running")
                              and s, timeout=10)
        self.assertEqual(done_step2["state"], "failed")
        self.assertIn("memory watchdog", done_step2["reason"])
        self.box.set_env({"DGXQ_RUN_MEM_FLOOR_MB": "0"})
        self.store.request_session_end(sess_id, force=True)
        self.worker.session_wake.set()
        self.done(sess_id, timeout=10)

    def test_workspace_sweep_cleans_stale_incomplete_venv(self):
        home = Path(self.box.home)
        stale_venv = home / "venvs" / "deadbeef"
        stale_venv.mkdir(parents=True)
        old = time.time() - 7200
        os.utime(stale_venv, (old, old))
        rep = workspace.sweep(home, self.store, now=time.time())
        self.assertFalse(stale_venv.exists())
        self.assertEqual(rep["venvs_removed"], 1)


if __name__ == "__main__":
    import unittest
    unittest.main()
