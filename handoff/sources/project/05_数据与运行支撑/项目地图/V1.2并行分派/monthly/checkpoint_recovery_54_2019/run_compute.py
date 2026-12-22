"""Supervise a private candidate process and retain its real terminal result."""
from datetime import datetime
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
CAP = 2 << 30


def main():
    name, = sys.argv[1:]
    root = HERE / name
    if root.parent != HERE or root.exists():
        raise ValueError("NEW_PRIVATE_COMPUTE_ATTEMPT")
    command = [sys.executable, "-B", "-u", str(HERE / "compute.py"), name]
    ceiling_seconds = 3600
    beginning = time.monotonic()
    started = datetime.now().astimezone().isoformat()
    reason = None
    samples = []
    with (HERE / f"{name}.log").open("x") as log:
        process = subprocess.Popen(command, cwd=HERE, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            while process.poll() is None:
                view = subprocess.run(["ps", "-axo", "pgid=,rss="], capture_output=True, text=True,
                                      timeout=2, check=True).stdout
                size = sum(int(rss) * 1024 for group, rss in (line.split() for line in view.splitlines())
                           if int(group) == process.pid)
                elapsed = time.monotonic() - beginning
                samples.append([round(elapsed, 4), size])
                if size >= CAP or elapsed >= ceiling_seconds:
                    reason = "PRIVATE_GROUP_RSS_CAP" if size >= CAP else "PRIVATE_RUN_TIMEOUT"
                    os.killpg(process.pid, signal.SIGTERM)
                    break
                time.sleep(0.25)
        finally:
            if process.poll() is None:
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()
            status = {"command": command, "pid": process.pid, "exit": process.returncode, "reason": reason,
                      "started_local": started, "finished_local": datetime.now().astimezone().isoformat(),
                      "elapsed_seconds": time.monotonic() - beginning, "sample_period_seconds": 0.25,
                      "rss_cap_bytes": CAP, "peak_group_rss_sampled": max((v for _, v in samples), default=0),
                      "group_rss_samples": samples}
            with (HERE / f"{name}.exit.json").open("x") as output:
                json.dump(status, output, indent=2)
                output.write("\n")
    return process.returncode


if __name__ == "__main__":
    raise SystemExit(main())
