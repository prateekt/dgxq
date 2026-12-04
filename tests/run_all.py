#!/usr/bin/env python3
"""Run the whole suite in parallel. The goal is a full run well under a minute.

    python3 tests/run_all.py              run everything, print a summary, exit 1 on any failure
    python3 tests/run_all.py -k residue   only tests whose id contains the text
    python3 tests/run_all.py -j 4         use 4 worker processes (default: every core)
    python3 tests/run_all.py -v           also list the slowest tests
    python3 tests/run_all.py --phase bench    only the modules that gate one phase (see tests/phases.py)
    python3 tests/run_all.py --report tests/REPORT.md     also write a markdown report
    python3 tests/run_all.py --coverage   measure dgxq (needs coverage.py, a dev tool: pip install coverage)
    python3 tests/run_all.py --no-retry   do not rerun a failed test once

A test that fails is rerun once on its own. If it passes it is reported as FLAKY and the run still passes, but the
flake is written to tests/.flaky.json, and a test that has flaked FLAKY_LIMIT times in FLAKY_DAYS days fails the run:
a test that cannot be trusted has to be fixed, not retried forever. The full output of every real failure is saved
to tests/.last-failures.txt.

Most of the suite waits on real subprocesses and timers, not on the CPU, so tests are spread over the cores in
balanced chunks (longest first, using the timings of the previous run) and one slow file cannot set the finish
time. Every test builds its own sandbox (fake /proc, /sys, nvidia-smi, docker, Ollama, its own HOME and ports),
so tests do not share state. Timings are kept in tests/.timings.json (not committed).
`python3 -m unittest discover -s tests` still runs everything serially.
"""

from __future__ import annotations

import argparse
import io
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
FLAKY = TESTS / ".flaky.json"
FAILURES = TESTS / ".last-failures.txt"
FLAKY_LIMIT, FLAKY_DAYS = 3, 14
COVERAGE_TARGET = 90.0  # percent, on every module in CORE
CORE = ["store", "worker", "server", "reaper", "bench", "freeness", "workspace", "stacks", "models", "usage",
        "progress", "reservations", "preflight", "triage", "orphans", "notify", "ergonomics", "targets", "durable",
        "ollama", "runtimes", "housekeeping", "stages", "provenance", "report", "fairness", "auth", "docker",
        "capture", "sessions"]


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


def module_of(test_id: str) -> str:
    return test_id.split(".", 1)[0]


def retry(failed_ids: list[str], known: set, workdir: str, jobs: int) -> dict:
    """Rerun each failed test alone, once. {test id: result of the rerun}."""
    todo = [i for i in failed_ids if i in known]
    with ThreadPoolExecutor(max_workers=max(1, min(jobs, len(todo) or 1))) as pool:
        results = list(pool.map(run_chunk, [(f"retry{n}", [i], workdir) for n, i in enumerate(todo)]))
    return dict(zip(todo, results))


def flaky_history() -> dict:
    try:
        return json.loads(FLAKY.read_text())
    except (OSError, ValueError):
        return {}


def record_flakes(ids: list[str], now: float) -> dict:
    """Add this run's flakes, drop old ones. Returns {test id: flakes in the window}."""
    history = flaky_history()
    cutoff = now - FLAKY_DAYS * 86400
    for test_id in ids:
        history.setdefault(test_id, []).append(round(now))
    history = {k: [t for t in v if t >= cutoff] for k, v in history.items()}
    history = {k: v for k, v in history.items() if v}
    try:
        FLAKY.write_text(json.dumps(history, indent=0, sort_keys=True))
    except OSError:
        pass
    return {k: len(v) for k, v in history.items()}


def ranges(lines) -> str:
    """[3, 4, 5, 9] -> '3-5, 9'."""
    out, start, prev = [], None, None
    for n in sorted(lines):
        if start is None:
            start = prev = n
        elif n == prev + 1:
            prev = n
        else:
            out.append(f"{start}-{prev}" if prev != start else str(start))
            start = prev = n
    if start is not None:
        out.append(f"{start}-{prev}" if prev != start else str(start))
    return ", ".join(out)


def coverage_summary(directory: str):
    """(rows, ok): per core module percent from the shards' data, or None when nothing was measured."""
    import coverage
    cov = coverage.Coverage(data_file=str(Path(directory) / ".coverage"), source=[str(ROOT / "dgxq")])
    files = [str(p) for p in Path(directory).glob(".coverage.*")]
    if not files:
        return None
    cov.combine(files, keep=False)
    cov.save()
    data = cov.get_data()
    rows = []
    for name in CORE:
        path = ROOT / "dgxq" / f"{name}.py"
        if not path.exists():
            continue
        try:
            _, statements, _, missing, _ = cov.analysis2(str(path))
        except coverage.CoverageException:
            continue
        pct = 100.0 if not statements else 100.0 * (len(statements) - len(missing)) / len(statements)
        rows.append((name, len(statements), len(missing), pct, ranges(missing)))
    del data
    return rows


def git_sha() -> str:
    try:
        out = subprocess.run(["git", "-C", str(ROOT), "rev-parse", "--short", "HEAD"], capture_output=True,
                             text=True, timeout=10, env={k: v for k, v in os.environ.items()
                                                        if not k.startswith("GIT_")})
        return out.stdout.strip() or "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def write_report(path, *, ids, failed_final, flaky, times, wall, cov_rows, ran, skipped, selected):
    from phases import PHASES
    lines = ["# dgxq test report", "",
             f"- commit: `{git_sha()}`", f"- date: {time.strftime('%Y-%m-%d %H:%M:%S %Z')}",
             f"- python: {sys.version.split()[0]}",
             f"- result: {ran} tests ({skipped} skipped) in {wall:.1f}s: "
             + ("**OK**" if not failed_final else f"**{len(failed_final)} FAILED**"), ""]
    if selected:
        lines += ["_Partial run (a phase or a filter): the table lists only what was selected._", ""]
    lines += ["## Phases", "", "| phase | tests | failed | time | exit criterion |", "|---|---|---|---|---|"]
    for key, title, criterion, modules in PHASES:
        mine = [i for i in ids if module_of(i) in modules]
        if not mine:
            continue
        bad = [i for i in failed_final if module_of(i) in modules]
        spent = sum(times.get(i, 0.0) for i in mine)
        lines.append(f"| {title} (`{key}`) | {len(mine)} | {len(bad) or 'none'} | {spent:.0f}s | {criterion} |")
    lines += [""]
    if failed_final:
        lines += ["## Failed", ""] + [f"- `{i}`" for i in failed_final] + [""]
    if flaky:
        lines += ["## Flaky (passed on a rerun)", ""] + [f"- `{i}`: {n} in the last {FLAKY_DAYS} days"
                                                         for i, n in sorted(flaky.items())] + [""]
    if cov_rows:
        lines += ["## Coverage of core modules", "", f"Target: {COVERAGE_TARGET:.0f}% of statements. "
                  "Measured in-process only (a daemon started as a subprocess is not counted).", "",
                  "| module | statements | missed | covered |", "|---|---|---|---|"]
        for name, total, missed, pct, _ in cov_rows:
            mark = "" if pct >= COVERAGE_TARGET else " (below target)"
            lines.append(f"| {name} | {total} | {missed} | {pct:.0f}%{mark} |")
        lines += [""]
    slow = sorted(times.items(), key=lambda kv: -kv[1])[:10]
    lines += ["## Slowest tests", ""] + [f"- {t:.1f}s `{i}`" for i, t in slow] + [""]
    Path(path).write_text("\n".join(lines))


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("-k", dest="match", default="", help="only tests whose id contains this")
    parser.add_argument("-j", dest="jobs", type=int, default=min(16, (os.cpu_count() or 4) * 3 // 2))
    parser.add_argument("-v", dest="verbose", action="store_true")
    parser.add_argument("--phase", default="", help="only the modules of the phase with this key or title words")
    parser.add_argument("--report", metavar="FILE", help="write a markdown report")
    parser.add_argument("--coverage", action="store_true", help="measure dgxq with coverage.py")
    parser.add_argument("--no-retry", dest="retry", action="store_false", help="do not rerun a failed test once")
    args = parser.parse_args(argv)

    sys.path.insert(0, str(TESTS))
    all_ids = collect_ids()
    ids = [i for i in all_ids if args.match in i]
    if args.phase:
        from phases import modules_of
        wanted = modules_of(args.phase)
        if not wanted:
            print(f"no phase matches {args.phase!r}", file=sys.stderr)
            return 2
        ids = [i for i in ids if module_of(i) in wanted]
    if not ids:
        print("no tests match", file=sys.stderr)
        return 2
    partial = len(ids) != len(all_ids)
    timings = load_timings()
    jobs = max(1, args.jobs)
    chunks = pack(ids, timings, jobs)

    wall = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="dgxq-shards-") as workdir:
        cov_dir = None
        if args.coverage:
            try:
                import coverage  # noqa: F401
            except ImportError:
                print("--coverage needs coverage.py: python3 -m venv /tmp/cov && /tmp/cov/bin/pip install coverage, "
                      "then run this with /tmp/cov/bin/python", file=sys.stderr)
                return 2
            cov_dir = str(Path(workdir) / "cov")
            Path(cov_dir).mkdir()
            os.environ["DGXQ_COVERAGE_DIR"] = cov_dir
        with ThreadPoolExecutor(max_workers=jobs) as pool:
            results = list(pool.map(run_chunk, [(n, c, workdir) for n, c in enumerate(chunks)]))

        failed_ids = [i for r in results for i in r.get("failed", [])]
        dead = [r for r in results if not r["ok"] and not r.get("failed")]  # a chunk that died before reporting
        flaky_now: list[str] = []
        retried: dict = {}
        if args.retry and failed_ids and not dead:
            retried = retry(failed_ids, set(all_ids), workdir, jobs)
            flaky_now = [i for i, r in retried.items() if r["ok"]]
        real_failures = [i for i in failed_ids if i not in flaky_now]
        cov_rows = coverage_summary(cov_dir) if cov_dir else None
        if cov_dir:
            os.environ.pop("DGXQ_COVERAGE_DIR", None)
    wall = time.monotonic() - wall

    times = {}
    for r in results:
        times.update(r["times"])
    outputs = []
    for r in results:
        if r["ok"]:
            continue
        outputs.append(f"--- chunk {r['chunk']} " + "-" * 50 + "\n" + r["output"].rstrip())
    for test_id, r in retried.items():
        outputs.append(f"--- rerun of {test_id}: {'passed (flaky)' if r['ok'] else 'failed again'} " + "-" * 20
                       + "\n" + r["output"].rstrip())
    if outputs:
        FAILURES.write_text("\n\n".join(outputs) + "\n")
        for text in outputs:
            if "passed (flaky)" not in text.splitlines()[0]:
                print(text[-6000:])
        print(f"full output of the failures: {FAILURES}")
    else:
        FAILURES.unlink(missing_ok=True)

    flaky_counts = record_flakes(flaky_now, time.time()) if flaky_now else {}
    if flaky_now:
        print("FLAKY (failed, then passed when rerun alone):")
        for test_id in flaky_now:
            print(f"  {test_id}: {flaky_counts.get(test_id, 1)} time(s) in {FLAKY_DAYS} days")
    too_flaky = [i for i in flaky_now if flaky_counts.get(i, 0) >= FLAKY_LIMIT]
    if too_flaky:
        print(f"these have flaked {FLAKY_LIMIT} or more times in {FLAKY_DAYS} days and fail the run until fixed: "
              + ", ".join(too_flaky))
    cov_low = []
    if cov_rows is not None:
        cov_low = [row for row in cov_rows if row[3] < COVERAGE_TARGET]
        print(f"coverage of core modules (target {COVERAGE_TARGET:.0f}%):")
        for name, total, missed, pct, where in cov_rows:
            print(f"  {name:<14} {pct:5.1f}%  ({missed} of {total} statements missed)"
                  + (f"   BELOW TARGET, missing {where}" if pct < COVERAGE_TARGET else ""))

    ok = not real_failures and not dead and not too_flaky
    if args.verbose or ok:
        slow = sorted(times.items(), key=lambda kv: -kv[1])[:8]
        print("slowest: " + ", ".join(f"{t:.1f}s {i.split('.', 1)[1]}" for i, t in slow))
    ran = sum(r["ran"] for r in results)
    skipped = sum(r["skipped"] for r in results)
    verdict = "OK" if ok else (f"{len(real_failures) + len(dead)} FAILED" if (real_failures or dead)
                               else "FAILED (a test that keeps flaking)")
    print(f"{ran} tests ({skipped} skipped) in {wall:.1f}s on {len(chunks)} chunks / {jobs} workers: {verdict}"
          + (f" ({len(flaky_now)} flaky)" if flaky_now else ""))

    if args.report:
        write_report(args.report, ids=ids, failed_final=real_failures + [i for i in too_flaky],
                     flaky=flaky_counts or {i: 1 for i in flaky_now}, times=times, wall=wall, cov_rows=cov_rows,
                     ran=ran, skipped=skipped, selected=partial)
        print(f"report written to {args.report}")

    if not partial and ok:
        try:
            CACHE.write_text(json.dumps({k: round(v, 2) for k, v in sorted(times.items())}, indent=0))
        except OSError:
            pass
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
