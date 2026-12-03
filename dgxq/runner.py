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


def write_record(path: str, record: dict) -> None:
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as handle:
        json.dump(record, handle)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def main(argv) -> int:
    if len(argv) < 3 or argv[1] != "--":
        sys.stderr.write("usage: runner.py EXIT_FILE -- COMMAND [ARGS...]\n")
        return 2
    exit_file, command = argv[0], argv[2:]
    signal.signal(signal.SIGTERM, lambda *_: None)
    record = {"started": time.time(), "pid": os.getpid()}
    try:
        child = subprocess.Popen(command)  # inherits env and cwd; signal dispositions reset to default
    except OSError as exc:
        record.update(exit_code=127, error=f"cannot start: {exc}", ended=time.time())
        write_record(exit_file, record)
        return 127
    record["child_pid"] = child.pid
    rc = child.wait()
    record.update(exit_code=rc, ended=time.time())
    write_record(exit_file, record)
    if rc < 0:
        signal.signal(-rc, signal.SIG_DFL)
        os.kill(os.getpid(), -rc)
        time.sleep(1)  # the signal is delivered at once; this is only a guard
    return rc


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
