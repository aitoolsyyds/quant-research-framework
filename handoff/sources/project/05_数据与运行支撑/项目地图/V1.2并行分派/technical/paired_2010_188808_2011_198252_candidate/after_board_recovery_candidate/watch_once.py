"""Retain genuine launch/wait receipts for one read-only recovery bridge process."""
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = next(p for p in HERE.parents if p.name == "量化研究")


def now():
    return datetime.now(timezone.utc).isoformat()


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def save(path, row):
    with path.open("x") as stream:
        json.dump(row, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    return pin(path)


def main():
    if len(sys.argv) != 3 or sys.argv[1] not in ("preview", "watch"):
        raise ValueError("MODE_AND_SECONDS_REQUIRED")
    mode, seconds = sys.argv[1], int(sys.argv[2])
    if not 0 <= seconds <= 14400 or (mode == "preview" and seconds != 0):
        raise ValueError("BOUNDED_READ_ONLY_CHILD_ONLY")
    owner = HERE / ("actual-watch-001" if mode == "watch" else "actual-preview-001")
    owner.mkdir()
    argv = [str(PROJECT / ".venv-qlib/bin/python"), "-I", "-B", str(HERE / "bridge.py"),
            mode, "--wait-seconds", str(seconds)]
    stdout, stderr = owner / "RESULT.json", owner / "stderr.log"
    with stdout.open("x") as out, stderr.open("x") as err:
        with subprocess.Popen(argv, cwd=PROJECT, stdout=out, stderr=err) as child:
            launch = save(owner / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "intention": "READONLY_CROSS_RECOVERY",
                                                 "pid": child.pid, "at": now(), "argv": argv,
                                                 "entry": pin(HERE / "bridge.py"), "bounds_seconds": seconds})
            print(owner / "LAUNCH.json", flush=True)
            code = child.wait()
    save(owner / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "pid": child.pid, "launch": launch,
                               "native_exit": code, "at": now(), "stdout": pin(stdout), "stderr": pin(stderr)})
    print(owner / "WAIT.json", flush=True)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
