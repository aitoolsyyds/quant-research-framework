"""Run one isolated low-priority process under a wall and sampled RSS cap."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[5]
PYTHON = PROJECT / ".venv-qlib/bin/python"
CAP = 512 << 20
LIMIT = 100
THREADS = ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "POLARS_MAX_THREADS", "MKL_NUM_THREADS",
           "VECLIB_MAXIMUM_THREADS", "NUMEXPR_NUM_THREADS", "ARROW_NUM_THREADS", "BLIS_NUM_THREADS")


def now():
    return datetime.now(timezone.utc).isoformat()


def save(path, row):
    with path.open("x") as stream:
        json.dump(row, stream, ensure_ascii=False, indent=2)


def run(name):
    if not name.startswith("run-") or not name.removeprefix("run-").isdigit():
        raise ValueError("NUMBERED_PRIVATE_RUN")
    root = HERE / name
    root.mkdir()
    env = {k: v for k, v in os.environ.items() if k in ("PATH", "TMPDIR", "LANG", "LC_ALL", "TZ", "SYSTEM_VERSION_COMPAT")}
    env.update({n: "2" for n in THREADS})
    started = time.monotonic()
    argv = ["/usr/bin/nice", "-n", "19", str(PYTHON), "-I", "-B", str(HERE / "bench.py"), str(root)]
    host = {name: subprocess.check_output(command, text=True).strip() for name, command in (
        ("load", ["/usr/bin/uptime"]), ("logical_cpus", ["/usr/sbin/sysctl", "-n", "hw.logicalcpu"]))}
    with (root / "RESULT.json").open("x") as out, (root / "stderr.log").open("x") as err:
        with subprocess.Popen(argv, cwd=PROJECT, env=env, stdout=out, stderr=err) as child:
            save(root / "LAUNCH.json", {"pid": child.pid, "source": "ACTUAL_CHILD_LAUNCH", "argv": argv,
                                        "at": now(), "rss_cap_bytes": CAP, "wall_limit_s": LIMIT, "host": host})
            sampled = 0
            reason = None
            while child.poll() is None:
                ps = subprocess.run(["/bin/ps", "-p", str(child.pid), "-o", "rss="], capture_output=True, text=True, timeout=2)
                if ps.stdout.strip().isdigit():
                    sampled = max(sampled, int(ps.stdout.strip()) * 1024)
                if sampled > CAP or time.monotonic() - started > LIMIT:
                    reason = "RSS_CAP" if sampled > CAP else "WALL_CAP"
                    child.kill()
                    break
                time.sleep(.2)
            code = child.wait()
    save(root / "WAIT.json", {"pid": child.pid, "source": "OWN_SUBPROCESS_WAIT", "actual_exit": code,
                              "sampled_peak_rss_bytes": sampled, "wall_s": time.monotonic() - started,
                              "reason": reason, "at": now()})
    print(root / "WAIT.json")
    return code


if __name__ == "__main__":
    raise SystemExit(run(sys.argv[1]))
