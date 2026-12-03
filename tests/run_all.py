#!/usr/bin/env python3
"""Run the whole suite in parallel. The goal is a full run well under a minute.

    python3 tests/run_all.py              run everything, print a summary, exit 1 on any failure
    python3 tests/run_all.py -k residue   only tests whose id contains the text
    python3 tests/run_all.py -j 4         use 4 worker processes (default: every core)
    python3 tests/run_all.py -v           also list the slowest tests

Most of the suite waits on real subprocesses and timers, not on the CPU, so tests are spread over the cores in
balanced chunks (longest first, using the timings of the previous run) and one slow file cannot set the finish
time. Every test builds its own sandbox (fake /proc, /sys, nvidia-smi, docker, Ollama, its own HOME and ports),
so tests do not share state. Timings are kept in tests/.timings.json (not committed).
`python3 -m unittest discover -s tests` still runs everything serially.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

TESTS = Path(__file__).resolve().parent
ROOT = TESTS.parent
CACHE = TESTS / ".timings.json"
DEFAULT_S = 1.5  # a test with no recorded time


def collect_ids() -> list[str]:
    sys.path.insert(0, str(TESTS))
    sys.path.insert(0, str(ROOT))
    suite = unittest.defaultTestLoader.discover(str(TESTS), pattern="test_*.py", top_level_dir=str(TESTS))
    ids = []

    def walk(item):
        if isinstance(item, unittest.TestSuite):
            for child in item:
                walk(child)
        else:
            ids.append(item.id())

    walk(suite)
    broken = [i for i in ids if i.startswith("unittest.loader._FailedTest")]
    if broken:
        raise SystemExit("could not import some test modules: " + ", ".join(broken))
    return sorted(set(ids))


def load_timings() -> dict:
    try:
        return json.loads(CACHE.read_text())
    except (OSError, ValueError):
        return {}


def pack(ids: list[str], timings: dict, bins: int) -> list[list[str]]:
    """Longest-processing-time-first: each test goes to the chunk with the least work so far."""
    chunks = [{"load": 0.0, "ids": []} for _ in range(max(1, min(bins, len(ids))))]
    for test_id in sorted(ids, key=lambda i: -timings.get(i, DEFAULT_S)):
        chunk = min(chunks, key=lambda c: c["load"])
        chunk["ids"].append(test_id)
        chunk["load"] += timings.get(test_id, DEFAULT_S)
    return [c["ids"] for c in sorted(chunks, key=lambda c: -c["load"]) if c["ids"]]


def run_chunk(args) -> dict:
    index, ids, workdir = args
    out = Path(workdir) / f"chunk{index}.json"
    proc = subprocess.run([sys.executable, str(TESTS / "_shard.py"), str(out), *ids], cwd=ROOT,
                          capture_output=True, text=True, env=dict(os.environ))
    try:
        data = json.loads(out.read_text())
    except (OSError, ValueError):
        data = {"ran": 0, "skipped": 0, "ok": False, "times": {},
                "output": f"the test process died (exit {proc.returncode}) before reporting\n"
                          + proc.stdout[-2000:] + proc.stderr[-4000:]}
    data["chunk"] = index
    return data


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("-k", dest="match", default="", help="only tests whose id contains this")
    parser.add_argument("-j", dest="jobs", type=int, default=os.cpu_count() or 4)
    parser.add_argument("-v", dest="verbose", action="store_true")
    args = parser.parse_args(argv)

    ids = [i for i in collect_ids() if args.match in i]
    if not ids:
        print("no tests match", file=sys.stderr)
        return 2
    timings = load_timings()
    jobs = max(1, args.jobs)
    chunks = pack(ids, timings, jobs * 2)

    wall = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="dgxq-shards-") as workdir:
        with ThreadPoolExecutor(max_workers=jobs) as pool:
            results = list(pool.map(run_chunk, [(n, c, workdir) for n, c in enumerate(chunks)]))
    wall = time.monotonic() - wall

    times = {}
    for r in results:
        times.update(r["times"])
    failed = [r for r in results if not r["ok"]]
    for r in failed:
        print(f"--- chunk {r['chunk']} FAILED " + "-" * 50)
        print(r["output"].rstrip()[-6000:])
    if args.verbose or not failed:
        slow = sorted(times.items(), key=lambda kv: -kv[1])[:8]
        print("slowest: " + ", ".join(f"{t:.1f}s {i.split('.', 1)[1]}" for i, t in slow))
    ran = sum(r["ran"] for r in results)
    skipped = sum(r["skipped"] for r in results)
    print(f"{ran} tests ({skipped} skipped) in {wall:.1f}s on {len(chunks)} chunks / {jobs} workers: "
          + ("OK" if not failed else f"{len(failed)} chunk(s) FAILED"))

    if not args.match and not failed:
        try:
            CACHE.write_text(json.dumps({k: round(v, 2) for k, v in sorted(times.items())}, indent=0))
        except OSError:
            pass
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
