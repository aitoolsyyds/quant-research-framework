"""Keep one measurement worker active and preserve each actual child wait."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import mkdtemp
import time

from freeze import AXES, BOUNDED_BUNDLES, HERE, need

RSS_LIMIT = 680 << 20
WALL_SECONDS = 240
ENV = {key: "1" for key in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "ARROW_NUM_THREADS",
                             "VECLIB_MAXIMUM_THREADS", "NUMEXPR_NUM_THREADS")}


def write(path, document):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(document, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())


def group(pgid):
    raw = subprocess.check_output(["/bin/ps", "-axo", "pgid=,rss="], text=True, timeout=5)
    values = [line.split() for line in raw.splitlines()]
    return 1024 * sum(int(rss) for pid, rss in values if int(pid) == pgid)


def measure(home, label):
    run = home / label
    run.mkdir()
    with (run / "CHILD_STDOUT.json").open("xb") as stdout, (run / "CHILD_STDERR.log").open("xb") as stderr:
        argv = [sys.executable, "-B", str(HERE / "measure.py"), str(run), label]
        stamp = datetime.now(timezone.utc).isoformat()
        child = subprocess.Popen(argv, start_new_session=True, stdout=stdout, stderr=stderr,
                                 env=os.environ | ENV | {"TMPDIR": str(run)})
        write(run / "LAUNCH.json", {"pid": child.pid, "parent": os.getpid(), "at": stamp, "argv": argv,
                                   "rss_cap_bytes": RSS_LIMIT, "wall_seconds_max": WALL_SECONDS})
        print(f"{label} pid={child.pid}", flush=True)
        started = time.monotonic()
        reason = None
        peak = 0
        while child.poll() is None:
            peak = max(peak, group(child.pid))
            if peak > RSS_LIMIT or time.monotonic() - started > WALL_SECONDS:
                reason = "PRIVATE_RESOURCE_CEILING"
                os.killpg(child.pid, signal.SIGTERM)
                break
            time.sleep(.35)
        try:
            status = child.wait(timeout=7)
        except subprocess.TimeoutExpired:
            os.killpg(child.pid, signal.SIGKILL)
            status = child.wait(timeout=8)
        write(run / "WAIT.json", {"pid": child.pid, "parent": os.getpid(), "at": datetime.now(timezone.utc).isoformat(),
                                 "source": "OWN_SUBPROCESS_WAIT", "exit_code": status, "reason": reason,
                                 "seconds": time.monotonic() - started, "max_observed_total_child_group_rss_bytes": peak})
        print(f"{label} exit={status} sampled_peak_mib={peak / (1 << 20):.1f}", flush=True)
    return status == 0


if __name__ == "__main__":
    labels = [f"{year}-{native}" for year, native, _ in AXES]
    default = labels[:3] if sys.argv[1:] == ["first-three"] else labels
    requested = sys.argv[1:] if sys.argv[1:] and sys.argv[1:] != ["first-three"] else default
    need(all(label in labels + ["joined", *BOUNDED_BUNDLES] for label in requested)
         and len(set(requested)) == len(requested), "FIXED_LABELS_ONLY")
    home = Path(mkdtemp(prefix="expanded-run-", dir=HERE)).resolve()
    print(f"parent={os.getpid()} output={home}", flush=True)
    completed = []
    for label in requested:
        if not measure(home, label):
            break
        completed.append(label)
    write(home / "BATCH_RESULT.json", {"selected": requested, "completed": completed, "failed": requested[len(completed):len(completed)+1],
                                       "survived": len(requested) == len(completed), "production_applied": False})
    raise SystemExit(0 if completed == requested else 1)
