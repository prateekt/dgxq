"""deploy/push.sh and deploy/activate.sh decide when the production daemon is restarted. They are tested with the real
scripts against stub trees: a fake ssh and scp that act on a temporary HOME, and a fake systemctl. The stub 'old'
client has no `free` command, like the 0.1.0 client that is running on the Spark today."""

import os
import shutil
import sqlite3
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# A dgxq client stub. `status` prints the version from the tree it lives in, then RUNNING/QUEUED from ~/running.txt
# and ~/queued.txt. `status --json`, `drain`, and `resume` support the 0.11 when-idle deploy path.
CLIENT = r'''#!/usr/bin/env bash
target="$(readlink "$0" 2>/dev/null || echo "$0")"
repo="$(cd "$(dirname "$target")/.." && pwd)"
case "${1:-}" in
  status)
    [ -e "$repo/BROKEN" ] && { echo "connection refused" >&2; exit 69; }
    ver="$(sed -n 's/^__version__ = "\(.*\)"/\1/p' "$repo/dgxq/__init__.py")"
    if [ "${2:-}" = "--json" ]; then
      python3 - "$ver" "$HOME/running.txt" "$HOME/queued.txt" <<'PY'
import json, sys
ver, run_path, q_path = sys.argv[1], sys.argv[2], sys.argv[3]
running = []
try:
    text = open(run_path).read()
except OSError:
    text = ""
for line in text.splitlines():
    if line.startswith("RUNNING") and "#" in line:
        try:
            jid = int(line.split("#", 1)[1].split()[0])
        except (ValueError, IndexError):
            continue
        running.append({"id": jid, "state": "running"})
queued = []
try:
    text = open(q_path).read()
except OSError:
    text = ""
for line in text.splitlines():
    if line.startswith("QUEUED") and "#" in line:
        try:
            jid = int(line.split("#", 1)[1].split()[0])
        except (ValueError, IndexError):
            continue
        queued.append({"id": jid, "state": "queued"})
print(json.dumps({
    "daemon": {"version": ver, "host": "test", "started_at": 0, "sha": None},
    "control": open(__import__("os").environ.get("HOME", "") + "/control.txt").read().strip()
               if __import__("os").path.isfile(__import__("os").environ.get("HOME", "") + "/control.txt")
               else "open",
    "running": running[0] if running else None,
    "running_all": running,
    "queued": queued,
    "recent": [],
}))
PY
      exit 0
    fi
    echo "dgxq $ver on test, up 1s"
    # the real clients print a RUNNING line either way: the job, or "none" (old: GPU slot free, new: box is empty)
    if [ -s "$HOME/running.txt" ]; then cat "$HOME/running.txt"
    elif [ -e "$repo/OLD_CLIENT" ]; then echo "RUNNING  none (GPU slot free)"
    else echo "RUNNING  none (box is empty)"; fi
    if [ -s "$HOME/queued.txt" ]; then cat "$HOME/queued.txt"; fi
    echo "DONE     #30 something-old (x) run 14s wait 0s exit 0"
    exit 0 ;;
  drain)
    echo draining > "$HOME/control.txt"
    exit 0 ;;
  resume)
    echo open > "$HOME/control.txt"
    exit 0 ;;
  free)
    [ -e "$repo/OLD_CLIENT" ] && { echo "dgxq: error: invalid choice: 'free'" >&2; exit 2; }
    # 0.14: draining/paused returns 25; activate must still treat the daemon as healthy.
    if [ -f "$HOME/control.txt" ] && grep -Eq '^(draining|paused)$' "$HOME/control.txt"; then exit 25; fi
    exit 0 ;;
esac
exit 2
'''

INSTALL = r'''#!/usr/bin/env bash
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
mkdir -p "$HOME/.local/bin"
ln -sf "$repo/bin/dgxq" "$HOME/.local/bin/dgxq"
systemctl --user restart dgxq.service
echo "installed from $repo"
'''

SSH = r'''#!/usr/bin/env bash
shift            # the host
cd "$HOME"      # a remote command starts in the remote home directory
exec bash -c "$*"
'''

SCP = r'''#!/usr/bin/env bash
args=(); for a in "$@"; do [ "$a" = "-q" ] || args+=("$a"); done
src="${args[0]}"; dst="${args[1]#*:}"
cd "$HOME" && cp "$src" "$dst"
'''

SYSTEMCTL = r'''#!/usr/bin/env bash
echo "$*" >> "$HOME/systemctl.log"
'''


def write(path: Path, text: str, mode=0o644):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    path.chmod(mode)


def git(cwd, *args):
    from dgxq.workspace import clean_env
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True,
                          env=clean_env()).stdout


class DeployBase(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.home = self.tmp / "home"
        (self.home / "bin").mkdir(parents=True)
        for name, text in (("ssh", SSH), ("scp", SCP), ("systemctl", SYSTEMCTL)):
            write(self.home / "bin" / name, text, 0o755)
        self.env = dict(os.environ, HOME=str(self.home), PATH=f"{self.home / 'bin'}:{os.environ['PATH']}",
                        DGXQ_HEALTH_WAIT_S="2", DGXQ_HEALTH_POLL_S="0.2", GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t",
                        GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@t")
        self.state = self.home / ".local/state/dgxq"
        self.state.mkdir(parents=True)
        db = sqlite3.connect(self.state / "queue.db")
        db.execute("CREATE TABLE jobs (id INTEGER PRIMARY KEY, label TEXT)")
        db.execute("INSERT INTO jobs (label) VALUES ('precious history')")
        db.commit()
        db.close()

    def tree(self, root: Path, version: str, old_client=False, broken=False):
        write(root / "dgxq/__init__.py", f'__version__ = "{version}"\n')
        write(root / "bin/dgxq", CLIENT, 0o755)
        write(root / "deploy/install.sh", INSTALL, 0o755)
        if old_client:
            write(root / "OLD_CLIENT", "")
        if broken:
            write(root / "BROKEN", "")

    def live_old_tree(self, version="0.1.0"):
        """What the Spark has today: an installed tree whose client is the old one."""
        live = self.home / "dgxq"
        self.tree(live, version, old_client=True)
        subprocess.run(["bash", str(live / "deploy/install.sh")], env=self.env, check=True, capture_output=True)
        (self.home / "systemctl.log").unlink()
        return live

    def source_repo(self, version, broken=False):
        """The Mac repo being deployed: stub tree plus the real deploy scripts, committed."""
        repo = self.tmp / f"repo-{version}"
        self.tree(repo, version, broken=broken)
        for name in ("push.sh", "activate.sh"):
            shutil.copy(ROOT / "deploy" / name, repo / "deploy" / name)
            (repo / "deploy" / name).chmod(0o755)
        git(repo, "init", "-q")
        git(repo, "add", "-A")
        git(repo, "-c", "commit.gpgsign=false", "commit", "-q", "-m", "release")
        return repo

    def push(self, repo, *flags):
        return subprocess.run([str(repo / "deploy/push.sh"), *flags], env=self.env, capture_output=True, text=True)

    def status_line(self):
        return subprocess.run([str(self.home / ".local/bin/dgxq"), "status"], env=self.env, capture_output=True,
                              text=True).stdout.splitlines()[0]

    def restarts(self):
        log = self.home / "systemctl.log"
        return log.read_text().count("restart") if log.exists() else 0

    def version_of(self, tree: Path):
        return (tree / "dgxq/__init__.py").read_text()


class StageTest(DeployBase):
    def test_staging_never_touches_the_running_daemon(self):
        self.live_old_tree()
        out = self.push(self.source_repo("0.2.0"))
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertTrue((self.home / "dgxq.next/dgxq/__init__.py").exists())
        self.assertIn("0.1.0", self.status_line())
        self.assertEqual(self.restarts(), 0)

    def test_a_dirty_tree_is_refused_and_a_dry_run_changes_nothing(self):
        self.live_old_tree()
        repo = self.source_repo("0.2.0")
        (repo / "stray.txt").write_text("x")
        self.assertEqual(self.push(repo).returncode, 1)
        (repo / "stray.txt").unlink()
        dry = self.push(repo, "--dry-run", "--activate")
        self.assertEqual(dry.returncode, 0)
        self.assertIn("would copy: bin/dgxq", dry.stdout)
        self.assertFalse((self.home / "dgxq.next").exists())

    def test_an_idle_box_is_not_counted_as_a_running_job(self):
        """`RUNNING  none (...)` is how both real clients say the box is empty."""
        for old_client in (True, False):
            with self.subTest(old_client=old_client):
                shutil.rmtree(self.home / "dgxq", ignore_errors=True)
                shutil.rmtree(self.home / "dgxq.next", ignore_errors=True)
                live = self.home / "dgxq"
                self.tree(live, "0.1.0", old_client=old_client)
                subprocess.run(["bash", str(live / "deploy/install.sh")], env=self.env, check=True,
                               capture_output=True)
                shown = subprocess.run([str(self.home / ".local/bin/dgxq"), "status"], env=self.env,
                                       capture_output=True, text=True).stdout
                self.assertIn("RUNNING  none", shown)
                out = self.push(self.source_repo(f"0.2.{int(old_client)}"))
                self.assertEqual(out.returncode, 0, out.stderr)

    def test_a_running_job_blocks_even_staging(self):
        self.live_old_tree()
        (self.home / "running.txt").write_text("RUNNING  #31 privacy-airflow-vision (x) running 8m48s lane=gpu\n")
        out = self.push(self.source_repo("0.2.0"))
        self.assertEqual(out.returncode, 1)
        self.assertIn("running=1", out.stderr)
        self.assertFalse((self.home / "dgxq.next").exists())

    def test_queued_jobs_block_staging_without_when_idle(self):
        """RUNNING none while QUEUED>0 is not idle (the 0.10 deploy race)."""
        self.live_old_tree()
        (self.home / "queued.txt").write_text("QUEUED   #99 night-bench (x) position 1 waiting 3s\n")
        out = self.push(self.source_repo("0.2.0"))
        self.assertEqual(out.returncode, 1, out.stderr)
        self.assertIn("queued=1", out.stderr)
        self.assertFalse((self.home / "dgxq.next").exists())

    def test_when_idle_drains_and_waits_for_queued_to_clear(self):
        self.live_old_tree()
        (self.home / "queued.txt").write_text("QUEUED   #99 night-bench (x) position 1 waiting 3s\n")
        repo = self.source_repo("0.2.0")
        # Clear the queue after the first idle poll so --when-idle can proceed.
        clear = self.home / "bin" / "clear-queue-soon"
        write(clear, f'''#!/usr/bin/env bash
sleep 0.4
rm -f "{self.home}/queued.txt" "{self.home}/running.txt"
''', 0o755)
        env = dict(self.env, DGXQ_WHEN_IDLE_POLL_S="0.2", DGXQ_WHEN_IDLE_TIMEOUT_S="5")
        subprocess.Popen([str(clear)], env=env)
        out = subprocess.run([str(repo / "deploy/push.sh"), "--activate", "--when-idle"],
                             env=env, capture_output=True, text=True)
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        self.assertIn("running=0 queued=0", out.stdout)
        self.assertIn("0.2.0", self.status_line())
        # Sticky-drain fix: when-idle leaves control draining before activate; healthy swap must resume.
        control = (self.home / "control.txt").read_text().strip() if (self.home / "control.txt").exists() else "open"
        self.assertEqual(control, "open", out.stdout + out.stderr)

    def test_when_idle_resumes_if_control_already_draining(self):
        """when-idle drains after idle; activate must claim resume even when control is already draining."""
        self.live_old_tree()
        (self.home / "control.txt").write_text("draining\n")
        out = self.push(self.source_repo("0.2.0"), "--activate", "--when-idle")
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        self.assertEqual((self.home / "control.txt").read_text().strip(), "open")
        self.assertIn("0.2.0", self.status_line())

    def test_the_old_client_without_a_free_command_is_not_mistaken_for_a_busy_queue(self):
        live = self.live_old_tree()
        free = subprocess.run([str(self.home / ".local/bin/dgxq"), "free"], env=self.env, capture_output=True)
        self.assertEqual(free.returncode, 2, "the stub really behaves like the 0.1.0 client")
        self.assertEqual(self.push(self.source_repo("0.2.0")).returncode, 0)
        self.assertEqual(self.version_of(live), '__version__ = "0.1.0"\n')

    def test_hand_edited_spark_files_are_refused(self):
        live = self.live_old_tree()
        self.assertEqual(self.push(self.source_repo("0.2.0"), "--activate").returncode, 0)
        (live / "dgxq/__init__.py").write_text('__version__ = "edited by hand"\n')
        again = self.push(self.source_repo("0.2.1"))
        self.assertEqual(again.returncode, 1)
        self.assertIn("hand edits", again.stderr)


class ActivateTest(DeployBase):
    def test_idle_old_daemon_is_upgraded_with_a_verified_backup_and_the_old_tree_kept(self):
        self.live_old_tree()
        out = self.push(self.source_repo("0.2.0"), "--activate")
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        self.assertIn("0.2.0", self.status_line())
        self.assertEqual(self.restarts(), 1)
        self.assertEqual(self.version_of(self.home / "dgxq.prev"), '__version__ = "0.1.0"\n')
        self.assertFalse((self.home / "dgxq.next").exists())
        backups = list((self.state / "backups").glob("pre-deploy-*.db"))
        self.assertEqual(len(backups), 1)
        copy = sqlite3.connect(backups[0])
        self.addCleanup(copy.close)
        self.assertEqual(copy.execute("SELECT label FROM jobs").fetchall(), [("precious history",)])

    def test_a_daemon_that_does_not_come_up_is_rolled_back(self):
        live = self.live_old_tree()
        out = self.push(self.source_repo("0.2.0", broken=True), "--activate")
        self.assertEqual(out.returncode, 1)
        self.assertIn("ROLLING BACK", out.stderr)
        self.assertIn("0.1.0", self.status_line(), "the old daemon is serving again")
        self.assertEqual(self.version_of(live), '__version__ = "0.1.0"\n')
        self.assertTrue((self.home / "dgxq.failed").exists(), "the failed tree is kept for inspection")
        self.assertEqual(self.restarts(), 2, "once to try the new tree, once to restore the old one")
        self.assertEqual(len(list((self.state / "backups").glob("pre-deploy-*.db"))), 1)

    def test_a_job_that_starts_after_staging_stops_the_swap(self):
        live = self.live_old_tree()
        self.assertEqual(self.push(self.source_repo("0.2.0")).returncode, 0)  # staged while idle
        (self.home / "running.txt").write_text("RUNNING  #32 someone-elses-job (x) running 3s lane=gpu\n")
        out = subprocess.run(["bash", str(ROOT / "deploy/activate.sh")], env=dict(self.env, SHA="x"),
                             capture_output=True, text=True)
        self.assertEqual(out.returncode, 1)
        self.assertIn("job(s) running", out.stderr)
        self.assertEqual(self.version_of(live), '__version__ = "0.1.0"\n', "nothing was swapped")
        self.assertEqual(self.restarts(), 0)
        self.assertFalse((self.state / "backups").exists(), "no backup is taken before the idle check passes")

    def test_activating_with_nothing_staged_is_refused(self):
        self.live_old_tree()
        out = subprocess.run(["bash", str(ROOT / "deploy/activate.sh")], env=self.env, capture_output=True, text=True)
        self.assertEqual(out.returncode, 1)
        self.assertIn("nothing is staged", out.stderr)

    def test_an_unreadable_database_stops_the_deploy_before_anything_changes(self):
        live = self.live_old_tree()
        (self.state / "queue.db").write_bytes(b"this is not a database" * 100)
        out = self.push(self.source_repo("0.2.0"), "--activate")
        self.assertEqual(out.returncode, 1)
        self.assertIn("backup failed", out.stderr)
        self.assertEqual(self.version_of(live), '__version__ = "0.1.0"\n')
        self.assertEqual(self.restarts(), 0)

    def test_a_first_install_with_no_previous_tree_works(self):
        # A fresh Spark has no daemon to ask, so the idle check cannot run: --force is how that case is deployed.
        out = self.push(self.source_repo("0.2.0"), "--force", "--activate")
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        self.assertIn("0.2.0", self.status_line())
        self.assertFalse((self.home / "dgxq.prev").exists())


if __name__ == "__main__":
    unittest.main()
