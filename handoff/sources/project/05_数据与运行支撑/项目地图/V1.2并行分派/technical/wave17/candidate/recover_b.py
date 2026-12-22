"""Retry missing original B checks when the same resource gate becomes healthy."""
import fcntl
from pathlib import Path
import shutil
import sys
from time import sleep

from driver import now, pressure, run_worker
from readback import successful
from shared import DISK_RESERVE, WAVE, checked, need, read, wire, write


def normal_pressure(run, log):
    streak = 0
    while streak < 3:
        current = pressure()
        free = shutil.disk_usage(run).free
        log.write(wire(dict(at=now(), vm_pressure=current, disk_free_bytes=free)) + b"\n")
        log.flush()
        streak = streak + 1 if current == 1 and free >= DISK_RESERVE else 0
        if streak < 3:
            sleep(5)


def main():
    name, token = sys.argv[1:]
    run = WAVE / name
    need(run.parent == WAVE and run.name.startswith("run_") and token.isdecimal()
         and (run / "complete_WAIT.json").is_file(), "Exact finished A queue")
    failures = run / ("B_RECOVERY_" + token + ".wait.json")
    exits = {}
    with (run / "driver.lock").open("ab") as lock, (run / ("B_RECOVERY_" + token + ".host.jsonl")).open("xb") as log:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # Complete the cross-year reuse case first.
        for native in (641950, 122988):
            for side in ("cold", "hot"):
                prefix = f"{native}_b_{side}"
                if any(successful(run, path.stem) for path in (run / "processes").glob(prefix + "*.json")
                       if not path.name.endswith(".launch.json")):
                    continue
                wait = read(run / "processes" / f"{native}_{side}_06.json")
                doc = read(checked(wait["receipt"]))
                need(wait["exit"] == 0 and doc["status"] == "PASS" and doc["result"]["complete"],
                     "Only recommence B for an unchanged fresh fully computed product")
                checked(doc["result"]["ready"])
                for number in range(1, 5):
                    normal_pressure(run, log)
                    label = f"{prefix}_replay{token}_{number:02d}"
                    rc = run_worker(run, label, native, "b_" + side)
                    exits[label] = rc
                    result = read(run / "processes" / (label + ".json"))
                    if rc == 0 or result["resource_stop"] is None:
                        break
                    sleep(15)
                if rc:
                    break
            if exits and next(reversed(exits.values())):
                break
    write(failures, dict(at=now(), exits=exits))
    return 0 if exits and list(exits.values())[-1] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
