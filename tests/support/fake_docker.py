"""Fake docker CLI for tests. State lives in the JSON file named by FAKE_DOCKER_STATE.

State: {"containers": [{"id", "name", "image", "created" (RFC3339), "running" (bool),
        "ip", "labels": {}, "health": "healthy"|"unhealthy"|"none"}],
        "compose": {"<project>": {"up": bool}}, "fail": "none"|"hang", "fail_up": bool,
        "calls": [[action, project], ...]  (compose up/down/stop, in order)}

Commands dgxq uses:
  ps -q | ps -aq | ps -q --filter ... (filters ignored)
  inspect <id...>          -> JSON array
  stop <id...>             -> marks containers stopped
  compose -p P -f F up|stop|down|ps --format json
  version                  -> prints a version
"""

import json
import os
import sys
import time


def load():
    with open(os.environ["FAKE_DOCKER_STATE"]) as handle:
        return json.load(handle)


def save(state):
    tmp = os.environ["FAKE_DOCKER_STATE"] + ".tmp"
    with open(tmp, "w") as handle:
        json.dump(state, handle)
    os.replace(tmp, os.environ["FAKE_DOCKER_STATE"])


def full_id(cid):
    """Docker's full ids are 64 characters; `ps` prints the first 12. Fake ids are padded the same way."""
    return cid.ljust(64, "0")


def matches(container, ids):
    full = full_id(container["id"])
    return any(full.startswith(x) or x in (container["name"], container["id"]) for x in ids)


def main(argv):
    state = load()
    if state.get("fail") == "hang":
        time.sleep(60)
    if not argv:
        return 1
    cmd = argv[0]
    if cmd == "version":
        print("fake-docker 1.0")
        return 0
    if cmd == "ps":
        only_running = "-a" not in argv and "-aq" not in argv
        project_filter = None
        for i, arg in enumerate(argv):
            if arg == "--filter" and i + 1 < len(argv):
                val = argv[i + 1]
                if val.startswith("label=com.docker.compose.project="):
                    project_filter = val.split("=", 2)[2]
        for c in state["containers"]:
            if project_filter is not None and c.get("project") != project_filter:
                continue
            if not only_running or c["running"]:
                print(c["id"][:12])
        return 0
    if cmd == "inspect":
        ids = [a for a in argv[1:] if not a.startswith("-")]
        found = [c for c in state["containers"] if matches(c, ids)]
        out = []
        for c in found:
            out.append({
                "Id": full_id(c["id"]),
                "Name": "/" + c["name"],
                "Created": c["created"],
                "Config": {"Image": c["image"], "Labels": {
                    **c.get("labels", {}),
                    **({"com.docker.compose.project": c["project"]} if c.get("project") else {}),
                    **({"com.docker.compose.service": c["service"]} if c.get("service") else {})}},
                "State": {"Running": c["running"], "Health": {"Status": c.get("health", "none")},
                          "ExitCode": c.get("exit_code", 0),
                          "StartedAt": c.get("started", c["created"])},
                "NetworkSettings": {"IPAddress": c.get("ip", "")},
            })
        print(json.dumps(out))
        return 0
    if cmd in ("pause", "unpause"):
        ids = [a for a in argv[1:] if not a.startswith("-")]
        found = [c for c in state["containers"] if matches(c, ids)]
        if len(found) != len(ids):
            print("Error: No such container", file=sys.stderr)
            return 1
        for c in found:
            c["paused"] = cmd == "pause"
        save(state)
        return 0
    if cmd == "exec":
        # exec <id> <argv...>. A container with "nvml": "fail" reproduces NVML failing inside the container.
        cid = argv[1]
        found = [c for c in state["containers"] if matches(c, [cid]) and c["running"]]
        if not found:
            print(f"Error: No such container: {cid}", file=sys.stderr)
            return 1
        if found[0].get("nvml", "ok") != "ok":
            print("Failed to initialize NVML: Unknown Error", file=sys.stderr)
            return 1
        print("GPU 0: NVIDIA GB10 (UUID: GPU-fake)")
        return 0
    if cmd == "logs":
        cid = argv[-1]
        found = [c for c in state["containers"] if matches(c, [cid])]
        if not found:
            print(f"No such container: {cid}", file=sys.stderr)
            return 1
        sys.stdout.write(found[0].get("logs", ""))
        return 0
    if cmd == "cp":
        if len(argv) < 3 or ":" not in argv[1]:
            print("bad cp args", file=sys.stderr)
            return 1
        cid, src_path = argv[1].split(":", 1)
        dest = argv[2]
        found = [c for c in state["containers"] if matches(c, [cid])]
        if not found:
            print(f"No such container: {cid}", file=sys.stderr)
            return 1
        files = found[0].get("files") or {}
        if src_path not in files:
            print(f"Could not find {src_path} in container", file=sys.stderr)
            return 1
        with open(dest, "w", encoding="utf-8") as handle:
            handle.write(files[src_path])
        return 0
    if cmd == "rm":
        ids = [a for a in argv[1:] if not a.startswith("-")]
        before = len(state["containers"])
        kept = []
        for c in state["containers"]:
            if matches(c, ids):
                if c["running"]:
                    print("cannot remove a running container", file=sys.stderr)
                    return 1
                continue
            kept.append(c)
        state["containers"] = kept
        save(state)
        return 0 if len(kept) <= before else 1
    if cmd == "stop":
        ids = argv[1:]
        for c in state["containers"]:
            if matches(c, ids):
                c["running"] = False
        save(state)
        return 0
    if cmd == "compose":
        project = argv[argv.index("-p") + 1]
        action = [a for a in argv if a in ("up", "stop", "down", "ps", "config", "build", "pull")]
        action = action[0] if action else ""
        proj = state.setdefault("compose", {}).setdefault(project, {"up": False})
        if action in ("up", "down", "stop"):
            state.setdefault("calls", []).append([action, project])
        if action == "up" and state.get("fail_up"):
            save(state)
            print("pull access denied for nothing/real-image", file=sys.stderr)
            return 1
        if action == "up":
            proj["up"] = True
            for c in state["containers"]:
                if c.get("project") == project:
                    c["running"] = True
        elif action in ("stop", "down"):
            proj["up"] = False
            for c in state["containers"]:
                if c.get("project") == project:
                    c["running"] = False
        elif action == "ps":
            rows = [
                {"Name": c["name"], "State": "running" if c["running"] else "exited",
                 "Health": c.get("health", "none")}
                for c in state["containers"] if c.get("project") == project
            ]
            print("\n".join(json.dumps(r) for r in rows))
        elif action == "config":
            # host_contract_problems / missing_images parse compose config JSON.
            print(json.dumps({"services": {}, "volumes": {}, "networks": {}}))
        save(state)
        return 0
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
