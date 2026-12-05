"""Exec wrapper for every job: runs the command and records how it ended in EXIT_FILE.

Usage: python3 runner.py EXIT_FILE -- COMMAND [ARGS...]

The daemon runs this file as a script (not as an import), so the job's own PYTHONPATH is untouched. The
file is written atomically. A daemon that restarts reads it to learn how a job ended, which is what lets it
adopt a job that was still running (see worker.py). Standard library only.

SIGTERM is caught here and does nothing once the child is running, so the command gets the signal, finishes,
and this process still writes the record. Its own exit re-raises the command's signal (with RLIMIT_CORE=0 so
a child crash never dumps a Python core), so the daemon sees the same exit status it would have seen without
the wrapper.

The daemon itself runs under UMask=0077 to protect queue state and secrets, so the child's preexec restores
DGXQ_JOB_UMASK (default 0022) before exec; files extracted or written by a job remain readable by non-root
containers instead of failing with Permission denied.
"""

import json
import os
import resource
import signal
import subprocess
import sys
import time


OOM_SCORE_MAX = 1000
DEFAULT_CHILD_OOM_BUMP = 300
DEFAULT_JOB_UMASK = 0o022


def child_oom_target(current: int, bump: int = DEFAULT_CHILD_OOM_BUMP) -> int:
    """The oom_score_adj a job's child gets: above the score it inherits, so a runaway job is killed before the daemon.

    An unprivileged process may raise its own oom_score_adj but not lower it. Writing 0 failed silently whenever the
    daemon's unit set a negative score (OOMScoreAdjust=-900 protects the daemon, and its children inherit that), and
    the job stayed as protected as the daemon. The target is the larger of 0 and the inherited score, plus `bump`,
    capped at 1000. It is never below the inherited score, so the write is always allowed. Kept in step with
    `dgxq.common.child_oom_target`; tests/test_oom.py checks both agree.
    """
    return min(OOM_SCORE_MAX, max(0, int(current)) + max(0, int(bump)))


def read_oom_score(pid="self"):
    """/proc/<pid>/oom_score_adj as an int, or None when it cannot be read."""
    try:
        with open(f"/proc/{pid}/oom_score_adj", encoding="ascii") as handle:
            return int(handle.read().strip())
    except (OSError, ValueError):
        return None


def _bump() -> int:
    try:
        return int(os.environ.get("DGXQ_CHILD_OOM_BUMP", DEFAULT_CHILD_OOM_BUMP))
    except ValueError:
        return DEFAULT_CHILD_OOM_BUMP


def parse_job_umask(raw=None) -> int | None:
    """Octal umask for job processes, or None when DGXQ_JOB_UMASK=keep leaves the inherited umask alone."""
    text = (os.environ.get("DGXQ_JOB_UMASK", "0022") if raw is None else str(raw)).strip().lower()
    if text in ("keep", "inherit", "none"):
        return None
    if not text:
        return DEFAULT_JOB_UMASK
    try:
        val = int(text, 8)
    except ValueError:
        return DEFAULT_JOB_UMASK
    if not (0 <= val <= 0o777):
        return DEFAULT_JOB_UMASK
    return val


def make_child_preexec(target: int, job_umask: int | None = DEFAULT_JOB_UMASK):
    """A preexec_fn that raises the child's oom_score_adj to `target` and sets its umask before exec."""
    def _prepare_child() -> None:
        if job_umask is not None:
            try:
                os.umask(job_umask)
            except OSError:
                pass
        try:
            with open("/proc/self/oom_score_adj", "w", encoding="ascii") as handle:
                handle.write(f"{target}\n")
        except OSError:
            pass  # the parent reads the score back and records what the child actually got
    return _prepare_child


def write_record(path: str, record: dict) -> None:
    tmp = f"{path}.tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump(record, handle)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        try:
            dfd = os.open(os.path.dirname(path) or ".", os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass
    except OSError:
        try:
            os.unlink(tmp)
        except OSError:
            pass


def main(argv) -> int:
    if len(argv) < 3 or argv[1] != "--":
        sys.stderr.write("usage: runner.py EXIT_FILE -- COMMAND [ARGS...]\n")
        return 2
    exit_file, command = argv[0], argv[2:]
    early_sig = {"num": None}
    spawned = {"done": False}

    def _on_signal(signum, _frame):
        if not spawned["done"] and early_sig["num"] is None:
            early_sig["num"] = signum

    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        try:
            signal.signal(sig, _on_signal)
        except (OSError, ValueError):
            pass
    record = {"started": time.time(), "pid": os.getpid()}
    current = read_oom_score()
    target = child_oom_target(current if current is not None else 0, _bump())
    job_umask = parse_job_umask()
    record["child_oom_target"] = target
    if job_umask is not None:
        record["child_umask"] = f"{job_umask:04o}"
    if early_sig["num"] is not None:
        sig = early_sig["num"]
        record.update(exit_code=-sig, ended=time.time())
        write_record(exit_file, record)
        return 128 + sig
    try:
        child = subprocess.Popen(command, preexec_fn=make_child_preexec(target, job_umask))
        spawned["done"] = True
    except OSError as exc:
        record.update(exit_code=127, error=f"cannot start: {exc}", ended=time.time())
        write_record(exit_file, record)
        return 127
    if early_sig["num"] is not None:
        try:
            child.send_signal(early_sig["num"])
        except OSError:
            pass
    record["child_pid"] = child.pid
    record["child_oom_adj"] = read_oom_score(child.pid)
    rc = child.wait()
    record.update(exit_code=rc, ended=time.time())
    write_record(exit_file, record)
    if rc < 0:
        sig = -rc
        try:
            resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        except (OSError, ValueError):
            pass
        try:
            signal.signal(sig, signal.SIG_DFL)
        except (OSError, ValueError):
            pass  # SIGKILL / SIGSTOP cannot have a handler changed; os.kill still delivers them
        try:
            os.kill(os.getpid(), sig)
            time.sleep(1)  # the signal is delivered at once; this is only a guard
        except OSError:
            pass
        return 128 + sig
    return rc


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
