"""Fake nvidia-smi for tests. Reads and writes a JSON state file named by FAKE_SMI_STATE.

Supported queries (only the ones dgxq uses):
  --query-gpu=power.draw,utilization.gpu          -> "<watts>, <util>"
  --query-gpu=temperature.gpu                     -> "<celsius>"
  --query-gpu=power.limit,power.management        -> refusal text, as on GB10
  --query-gpu=clocks_throttle_reasons.active      -> "0x0000000000000000" or set via state
  --query-gpu=driver_version,name                 -> driver line
  --query-compute-apps=pid,process_name,used_memory -> one line per app in state
  (no query)                                      -> health check: exit 1 if state.health is "fail"

State keys: power_w, util, temp_c, throttle, apps (list of [pid, name, mem_mb] or
[pid, name, mem_mb, "live"], the last form disappears when the pid is gone),
health ("ok" | "fail" | "hang"), apps_fail (true: the compute-apps query exits 9).
"""

import json
import os
import sys
import time


def load():
    path = os.environ["FAKE_SMI_STATE"]
    with open(path) as handle:
        return json.load(handle)


def main(argv):
    state = load()
    health = state.get("health", "ok")
    if health == "hang":
        time.sleep(60)
    if health == "fail" and not any(a.startswith("--query") for a in argv):
        sys.stderr.write("NVIDIA-SMI has failed because it couldn't communicate with the driver\n")
        return 9
    joined = " ".join(argv)
    if "--query-compute-apps" in joined:
        if state.get("apps_fail"):
            sys.stderr.write("Unable to determine the device handle\n")
            return 9
        for app in state.get("apps", []):
            pid, name, mem = app[:3]
            if len(app) > 3 and app[3] == "live":
                try:  # like the real driver, a process that is gone no longer holds a GPU context
                    os.kill(int(pid), 0)
                except ProcessLookupError:
                    continue
                except PermissionError:
                    pass
            print(f"{pid}, {name}, {mem}")
        return 0
    if "power.draw" in joined and "temperature.gpu" in joined and "clocks_throttle_reasons" in joined:
        print(f"{state.get('power_w', 30.0)}, {state.get('util', 80)}, "
              f"{state.get('temp_c', 40)}, {state.get('throttle', '0x0000000000000000')}")
        return 0
    if "temperature.gpu" in joined:
        print(state.get("temp_c", 40))
        return 0
    if "clocks_throttle_reasons" in joined or "clocks_event_reasons" in joined:
        print(state.get("throttle", "0x0000000000000000"))
        return 0
    if "power.limit" in joined:
        print("[N/A], [N/A]")
        return 0
    if "driver_version" in joined:
        print("580.126.09, NVIDIA GB10")
        return 0
    if "power.draw" in joined:
        print(f"{state.get('power_w', 30.0)}, {state.get('util', 80)}")
        return 0
    print("+-----------------------------------------------------------------------------------------+\n"
          "| NVIDIA-SMI 580.126.09             Driver Version: 580.126.09     CUDA Version: 13.0     |")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
