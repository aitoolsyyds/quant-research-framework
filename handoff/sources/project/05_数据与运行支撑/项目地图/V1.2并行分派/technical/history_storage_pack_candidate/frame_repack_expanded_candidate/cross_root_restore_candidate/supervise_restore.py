"""Keep at most one original C140 cold readback active and collect its actual exit."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import mkdtemp
import time

from restore_bundle import BUNDLES, EXPANDED, HERE, JOBS, need


def observe(pid):
    listing = subprocess.check_output(["/bin/ps", "-axo", "pgid=,rss="], text=True, timeout=5)
    return 1024 * sum(int(rss) for group, rss in (line.split() for line in listing.splitlines()) if int(group) == pid)


def write(path, body):
    with path.open("x", encoding="utf-8") as f:
        json.dump(body, f, ensure_ascii=False, indent=2)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())


def now():
    return datetime.now(timezone.utc).isoformat()


def supervise(bundle):
    run = Path(mkdtemp(prefix=f"supervised-{bundle}-", dir=HERE)).resolve()
    job = JOBS / run.name
    source = json.loads((EXPANDED / "BOUNDED_BUNDLES_SUMMARY.json").read_bytes())
    selected, = (r for r in source["bounded_bundles"] if r["label"] == bundle)
    sha = selected["archives"]["frame"]["archive_ref"]["sha256"]
    argv = [sys.executable, "-B", str(HERE / "restore_bundle.py"), bundle, str(job), "--expect-sha256", sha]
    limits = {key: "1" for key in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS",
                                    "ARROW_NUM_THREADS", "VECLIB_MAXIMUM_THREADS")}
    with (run / "STDOUT.json").open("xb") as out, (run / "STDERR.log").open("xb") as err:
        time_begin = time.monotonic()
        child = subprocess.Popen(argv, stdout=out, stderr=err, start_new_session=True, env=os.environ | limits)
        write(run / "LAUNCH.json", {"pid": child.pid, "parent": os.getpid(), "argv": argv, "at": now(),
                                   "group_rss_limit": 640 << 20, "wall_limit_seconds": 245, "output": str(job)})
        print(f"pid={child.pid} parent={os.getpid()} evidence={run} job={job}", flush=True)
        peak = 0
        reason = None
        try:
            while child.poll() is None:
                peak = max(peak, observe(child.pid))
                if peak > 640 << 20 or time.monotonic() - time_begin > 245:
                    reason = "PRIVATE_RESOURCE_CEILING"
                    os.killpg(child.pid, signal.SIGTERM)
                    break
                time.sleep(.6)
        finally:
            try:
                rc = child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(child.pid, signal.SIGKILL)
                rc = child.wait(timeout=10)
            write(run / "WAIT.json", {"pid": child.pid, "parent": os.getpid(), "source": "OWN_SUBPROCESS_WAIT",
                                     "actual_exit": rc, "reason": reason, "at": now(), "observed_group_peak": peak})
        print(f"{bundle} exit={rc}; sampled_group_peak={peak}", flush=True)
    if rc == 0:
        need((job / "COMPLETE.json").is_file() and json.loads((job / "COMPLETE.json").read_bytes()) ==
             json.loads((run / "STDOUT.json").read_bytes()), "PRIVATE_NATIVE_RECEIPT_MISMATCH")
    return rc


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("bundles", nargs="+", choices=BUNDLES)
    args = cli.parse_args()
    need(len(args.bundles) == len(set(args.bundles)), "DISTINCT_BUNDLES_ONLY")
    for name in args.bundles:
        code = supervise(name)
        if code:
            raise SystemExit(code)
