"""Pull a model into Ollama, run as a queue job so a multi-gigabyte download is scheduled, logged and cancellable.

Usage (the daemon builds this command): python -m dgxq.pull URL MODEL

It talks to Ollama's HTTP API, so the daemon host needs no `ollama` binary on the job's PATH. Progress goes to the log
roughly every 5 percent of a layer. The exit status is 0 only when Ollama reports success and the model is listed.
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request

HEARTBEAT_S = 60.0  # the queue kills a job whose log is silent for 10 minutes; a slow layer must not look dead
STALL_S = 300.0  # no byte of progress for this long means the server or the network is gone


def pull(url: str, model: str, out=sys.stdout, timeout: float = STALL_S, heartbeat: float = HEARTBEAT_S) -> int:
    request = urllib.request.Request(url.rstrip("/") + "/api/pull", method="POST",
                                     data=json.dumps({"model": model, "stream": True}).encode(),
                                     headers={"Content-Type": "application/json"})
    last_status, last_bucket, ok = None, {}, False
    last_print = time.monotonic()
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            for raw in response:
                line = raw.strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if event.get("error"):
                    print(f"pull failed: {event['error']}", file=out, flush=True)
                    return 1
                status = event.get("status", "")
                total, done = event.get("total"), event.get("completed")
                if total and done is not None:
                    key = event.get("digest") or status
                    bucket = int(100 * done / total) // 5
                    quiet_for = time.monotonic() - last_print
                    if last_bucket.get(key) != bucket or quiet_for >= heartbeat:
                        last_bucket[key] = bucket
                        last_print = time.monotonic()
                        print(f"{status} {100 * done / total:.0f}% ({done / 2**20:.0f} of {total / 2**20:.0f} MB)",
                              file=out, flush=True)
                        _progress(done, total)
                elif status != last_status:
                    last_print = time.monotonic()
                    print(status, file=out, flush=True)
                last_status = status
                if status == "success":
                    ok = True
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            detail = json.load(exc).get("error", "")
        except Exception:
            pass
        print(f"pull failed: HTTP {exc.code} {detail}".strip(), file=out, flush=True)
        return 1
    except (urllib.error.URLError, OSError) as exc:
        print(f"pull failed: cannot reach {url}: {getattr(exc, 'reason', exc)}", file=out, flush=True)
        return 1
    if not ok:
        print("pull failed: the stream ended without success", file=out, flush=True)
        return 1
    from . import ollama
    info = ollama.describe(url, model)
    if info is None:
        print(f"pull failed: {model} is not listed after the pull", file=out, flush=True)
        return 1
    print(f"installed {model} digest {info['digest']} size {info['size_bytes'] // 2**20} MB", file=out, flush=True)
    return 0


def _progress(done, total) -> None:
    """Tell the job's progress file how far along it is (used by `dgxq status` when the daemon supports it)."""
    path = os.environ.get("DGXQ_PROGRESS")
    if not path:
        return
    tmp = f"{path}.{os.getpid()}.tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump({"percent": round(100 * done / total, 1)}, handle)
        os.replace(tmp, path)
    except OSError:
        try:
            os.unlink(tmp)
        except OSError:
            pass


def main(argv=None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if len(argv) != 2:
        print("usage: python -m dgxq.pull URL MODEL", file=sys.stderr)
        return 2
    return pull(argv[0], argv[1])


if __name__ == "__main__":
    sys.exit(main())
