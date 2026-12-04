"""Exec wrapper for every job: runs the command and records how it ended in EXIT_FILE.

Usage: python3 runner.py EXIT_FILE -- COMMAND [ARGS...]

The daemon runs this file as a script (not as an import), so the job's own PYTHONPATH is untouched. The
file is written atomically. A daemon that restarts reads it to learn how a job ended, which is what lets it
adopt a job that was still running (see worker.py). Standard library only.

SIGTERM is caught here and does nothing, so the command gets the signal, finishes, and this process still
writes the record. Its own exit re-raises the command's signal, so the daemon sees the same exit status
it would have seen without the wrapper.
"""

import json
import os
import signal
import subprocess
import sys
import time


def _reset_oom_score() -> None:
    """Keep the daemon's OOMScoreAdjust=-900 from protecting runaway child GPU jobs."""
    try:
        with open("/proc/self/oom_score_adj", "w", encoding="ascii") as handle:
            handle.write("0\n")
    except OSError:
        pass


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
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        try:
            signal.signal(sig, lambda *_: None)
        except (OSError, ValueError):
            pass
    record = {"started": time.time(), "pid": os.getpid()}
    try:
        child = subprocess.Popen(command, preexec_fn=_reset_oom_score)
    except OSError as exc:
        record.update(exit_code=127, error=f"cannot start: {exc}", ended=time.time())
        write_record(exit_file, record)
        return 127
    record["child_pid"] = child.pid
    rc = child.wait()
    record.update(exit_code=rc, ended=time.time())
    write_record(exit_file, record)
    if rc < 0:
        sig = -rc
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
