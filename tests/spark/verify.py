#!/usr/bin/env python3
"""Opt-in verification of a deployed dgxq on the real DGX Spark. Not part of run_all.py.

    python3 tests/spark/verify.py                       checks that need no GPU
    python3 tests/spark/verify.py --model llama3.2:latest   also a GPU job that loads a small model, is cancelled
                                                            mid-run, and must leave the box as it found it

Everything goes through `dgxq`, never over a bare ssh, and every job carries a label starting `spark-verify-`.
It refuses to start unless `dgxq free` says the box is free, so it cannot run beside a person, a foreign GPU user,
a hold, a reservation or a benchmark. It never holds, drains, pauses, reboots, kills a daemon, fills a disk or stops
anything it did not start. Destructive checks (kill -9 of the daemon, restart adoption, reboot, Ollama kill, network
drop) are deliberately not here: they run only when the user says it is time.

The model check follows the local power-benchmark rule's shape: the job is a normal GPU-lane job, nothing is pinned,
and the model is left unloaded if it was unloaded before.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time

LABEL = "spark-verify-"
results: list[tuple[str, bool, str]] = []


def dgxq(*args, check=False, timeout=180):
    out = subprocess.run(["dgxq", *args], capture_output=True, text=True, timeout=timeout)
    if check and out.returncode != 0:
        raise SystemExit(f"dgxq {' '.join(args)} failed ({out.returncode}): {out.stderr.strip()[-300:]}")
    return out


def js(*args):
    out = dgxq(*args)
    try:
        return json.loads(out.stdout)
    except ValueError:
        raise SystemExit(f"dgxq {' '.join(args)} did not return JSON: {out.stdout[-200:]} {out.stderr[-200:]}")


def record(name, ok, detail=""):
    results.append((name, ok, detail))
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail else ""), flush=True)


def submit(name, cmd, *flags):
    job = js("submit", "--json", "-l", LABEL + name, "--cwd", "/home/prateekt", *flags, "--", *cmd)
    return job["id"]


def finish(job_id, timeout=120):
    end = time.time() + timeout
    while time.time() < end:
        job = js("show", str(job_id))
        if job["state"] in ("done", "failed", "cancelled", "lost"):
            return job
        time.sleep(0.5)
    raise SystemExit(f"job {job_id} did not finish within {timeout}s")


def wait_state(job_id, state, timeout=60):
    end = time.time() + timeout
    while time.time() < end:
        job = js("show", str(job_id))
        if job["state"] == state:
            return job
        if job["state"] in ("done", "failed", "cancelled", "lost"):
            return job
        time.sleep(0.3)
    return js("show", str(job_id))


def check_box_is_free():
    out = dgxq("free")
    if out.returncode != 0:
        raise SystemExit(f"the box is not free ({out.stdout.strip() or out.stderr.strip()}); not verifying now")
    record("the box is free and nothing is held or running", True)


def check_version_and_doctor():
    status = dgxq("status").stdout.splitlines()[0]
    record("daemon answers", status.startswith("dgxq "), status)
    problems = [line for line in dgxq("doctor").stdout.splitlines() if not line.startswith(("ok", "lanes:")) and line.strip()]
    record("doctor reports nothing wrong", not problems, "; ".join(problems)[:200])


def check_preflight():
    good = dgxq("submit", "--dry-run", "-l", LABEL + "dry", "--cwd", "/home/prateekt", "--", "python3", "-c", "pass")
    record("--dry-run passes a good job", good.returncode == 0, good.stdout.strip())
    bad = dgxq("submit", "--dry-run", "-l", LABEL + "dry", "--cwd", "/nowhere/at/all", "--", "no-such-tool-xyz")
    record("--dry-run refuses a bad job and lists the problems",
           bad.returncode == 2 and "no-such-tool-xyz" in bad.stderr and "/nowhere/at/all" in bad.stderr)
    refused = dgxq("submit", "--check", "--no-gpu", "-l", LABEL + "check", "--", "no-such-tool-xyz")
    record("--check refuses a bad job at submit", refused.returncode == 2 and "preflight failed" in refused.stderr)


def check_timed_light_job():
    job = finish(submit("timed", ["python3", "-c", "import time; print('ok'); time.sleep(1.2)"], "--no-gpu", "--timed"))
    power = (job.get("metrics") or {}).get("power") or {}
    record("a timed light job finishes with a power sample",
           job["state"] == "done" and power.get("samples", 0) >= 1, f"avg {power.get('avg_power_w')} W")
    record("a finished job leaves the reaper's record", "reaper" in (job.get("metrics") or {}))


def check_triage():
    job = finish(submit("triage", ["python3", "-c", "import definitely_not_installed_pkg"], "--no-gpu"))
    triage = (job.get("triage") or [{}])[0] if isinstance(job.get("triage"), list) else (job.get("triage") or {})
    record("a failed job is explained", job["state"] == "failed" and triage.get("kind") == "missing_package",
           triage.get("summary", ""))


def check_idempotency_and_chaining():
    a = js("submit", "--json", "--no-gpu", "--idem", f"spark-verify-{int(time.time())}", "-l", LABEL + "idem", "--",
           "python3", "-c", "pass")
    b = js("submit", "--json", "--no-gpu", "--idem", a["idem_key"], "-l", LABEL + "idem", "--", "python3", "-c", "pass")
    record("a retried submit with the same key returns the same job", a["id"] == b["id"])
    first = submit("chain-a", ["python3", "-c", "import time; time.sleep(1)"], "--no-gpu")
    second = submit("chain-b", ["python3", "-c", "pass"], "--no-gpu", "--after", str(first))
    one, two = finish(first), finish(second)
    record("--after starts the second job only after the first ended",
           one["state"] == two["state"] == "done" and two["started_at"] >= one["ended_at"])


def check_progress():
    code = ("import json,os,time\n"
            "p=os.environ['DGXQ_PROGRESS']\n"
            "json.dump({'percent': 50, 'message': 'halfway'}, open(p, 'w'))\n"
            "time.sleep(4)\n")
    job_id = submit("progress", ["python3", "-c", code], "--no-gpu")
    seen = None
    end = time.time() + 20
    while time.time() < end:
        job = js("show", str(job_id))
        seen = (job.get("progress") or {}).get("percent")
        if seen == 50 or job["state"] in ("done", "failed", "cancelled", "lost"):
            break
        time.sleep(0.4)
    finish(job_id)
    record("job progress reported through $DGXQ_PROGRESS reaches the queue", seen == 50.0, f"saw {seen}")


def check_cancel_leaves_nothing():
    marker = "61.7"
    job_id = submit("cancel", ["sh", "-c", f"sleep {marker}; echo not-reached"], "--no-gpu")
    running = wait_state(job_id, "running")
    dgxq("cancel", str(job_id))
    ended = finish(job_id, 60)
    scan = ("import os\n"
            f"print(sum(1 for p in os.listdir('/proc') if p.isdigit() and int(p) != os.getpid() and "
            f"b'sleep\\x00{marker}' in open('/proc/'+p+'/cmdline','rb').read()))\n")
    after = finish(submit("cancel-scan", ["python3", "-c", scan], "--no-gpu"))
    left = dgxq("show", str(after["id"]))
    log = dgxq("logs", str(after["id"])).stdout.strip().splitlines()
    count = log[-1].strip() if log else "?"
    record("a cancelled running job is stopped and leaves no process behind",
           running["state"] == "running" and ended["state"] == "cancelled" and count == "0",
           f"{count} left; {left.returncode}")


def check_models_and_usage():
    models = js("models", "--json")
    record("dgxq models reads the Ollama endpoint", any(e["reachable"] for e in models["endpoints"]))
    usage = dgxq("usage", "--since", "7d")
    record("dgxq usage answers", usage.returncode == 0 and "GPU-hours" in usage.stdout)


def check_model_cancel(model):
    """A normal GPU-lane job loads a small model, is cancelled mid-run, and the box must end as it began."""
    started = time.time() - 5
    before = js("models", "--json")
    names = {m["name"]: m for e in before["endpoints"] for m in e["models"]}
    if model not in names or not names[model]["installed"]:
        record(f"model check: {model} is installed", False, "not installed; nothing was run")
        return
    was_resident = names[model]["resident"]
    ram_before = before["ram_available_mb"]
    url = next(e["url"] for e in before["endpoints"] if e["reachable"])
    code = ("import json,time,urllib.request\n"
            f"req=urllib.request.Request('{url}/api/generate',data=json.dumps({{'model':'{model}','prompt':'hi',"
            "'stream':False,'keep_alive':'5m','options':{'num_predict':4}}).encode())\n"
            "urllib.request.urlopen(req,timeout=300).read()\n"
            "print('LOADED',flush=True)\n"
            "time.sleep(120)\n")
    job_id = submit("model-cancel", ["python3", "-c", code], "--model", model, "--timed")
    loaded = False
    end = time.time() + 240
    while time.time() < end:
        job = js("show", str(job_id))
        if job["state"] in ("failed", "cancelled", "lost", "done"):
            break
        log = dgxq("logs", str(job_id)).stdout
        if "LOADED" in log:
            loaded = True
            break
        time.sleep(1)
    dgxq("cancel", str(job_id))
    ended = finish(job_id, 180)
    time.sleep(3)
    after = js("models", "--json")
    now = {m["name"]: m for e in after["endpoints"] for m in e["models"]}
    resident_after = now.get(model, {}).get("resident")
    ram_after = after["ram_available_mb"]
    record("the job loaded the model and was cancelled mid-run", loaded and ended["state"] == "cancelled",
           f"state {ended['state']}")
    record("the model is unloaded again" if not was_resident else "the model is as it was (it was resident)",
           resident_after == was_resident, f"resident after: {resident_after}")
    record("available RAM is back near where it started", abs(ram_after - ram_before) < 4096,
           f"{ram_before} MB before, {ram_after} MB after")
    events = [e["kind"] for e in js("events", "--json", "--limit", "50")["events"] if e["ts"] >= started]
    record("no residue alert was raised by this check", "residue_left" not in events)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--model", help="a small installed Ollama model for the load-and-cancel check")
    args = parser.parse_args()

    check_box_is_free()
    for step in (check_version_and_doctor, check_preflight, check_timed_light_job, check_triage,
                 check_idempotency_and_chaining, check_progress, check_cancel_leaves_nothing, check_models_and_usage):
        step()
    if args.model:
        check_box_is_free()  # the model check is a GPU job: only when nothing else has arrived meanwhile
        check_model_cancel(args.model)
    failed = [name for name, ok, _ in results if not ok]
    print(f"\n{len(results) - len(failed)} of {len(results)} checks passed" + (f"; FAILED: {failed}" if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
