"""Wait on the repaired day/month custody and return the V3 unsigned preview."""
import argparse
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent


def main():
    arg = argparse.ArgumentParser(description=__doc__)
    arg.add_argument("--seconds", type=int, default=7200)
    args = arg.parse_args()
    if not 1 <= args.seconds <= 14400 or not sys.flags.isolated or not sys.flags.dont_write_bytecode:
        arg.error("use -I -B and 1 to 14400 seconds")
    until = time.monotonic() + args.seconds
    argv = [sys.executable, "-I", "-B", str(HERE / "controller.py"), "preview"]
    while True:
        probe = subprocess.run(argv, capture_output=True, text=True, timeout=40)
        remaining = until - time.monotonic()
        if probe.returncode != 75 or remaining <= 0:
            print(probe.stdout, end="")
            print(probe.stderr, file=sys.stderr, end="")
            return probe.returncode
        time.sleep(min(8, remaining))


if __name__ == "__main__":
    raise SystemExit(main())
