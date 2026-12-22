"""Resume disjoint monthly-market shards from their committed local receipts."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from functools import partial
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from monthly_jkp_first import ROOT, sha


RUNS = ROOT / "runs"
COHORT = Path(__file__).with_name("monthly_market7_cohort.py")
WORKER_ENV = {**os.environ, **dict.fromkeys(
    ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "ARROW_NUM_THREADS", "VECLIB_MAXIMUM_THREADS"), "1")}


def committed(period, offset, count):
    stage = RUNS / f"monthly-market7-{period}-offset{offset}-n{count}"
    receipt = stage / "receipt.json"
    if not receipt.exists():
        return False
    doc = json.loads(receipt.read_text())
    assert doc["period"] == period and doc["expected_keys"] == 7 * count
    assert sha(stage / "rows.jsonl.gz") == doc["raw_sha256"]
    return True


def resume_year(year, months):
    if not (RUNS / f"monthly-market7-prior-v2-{year}/receipt.json").is_file():
        raise ValueError(f"Missing prior-value audit for {year}")
    problems = []
    for month in dict.fromkeys(months):
        period = f"{year}{month:02d}"
        blocks = [(offset, 50) for offset in range(0, 400, 50)]
        if period == "202501":
            blocks[:1] = [(0, 8), (8, 42)]
        for offset, count in blocks:
            if committed(period, offset, count):
                continue
            while int(subprocess.check_output(
                    ["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"])) > 1:
                time.sleep(20)
            child = subprocess.run([sys.executable, "-B", str(COHORT), period, "--offset", str(offset),
                                    "--count", str(count)], cwd=ROOT, env=WORKER_ENV,
                                   capture_output=True, text=True, check=False)
            if child.returncode:
                path = RUNS / f"monthly-market7-{period}-offset{offset}-n{count}.error.txt"
                path.write_text(child.stdout + child.stderr)
                problems.append(str(path))
            else:
                assert committed(period, offset, count)
                print(child.stdout.rstrip(), flush=True)
    return problems


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--years", nargs="+", type=int, choices=range(2021, 2026), required=True)
    parser.add_argument("--months", nargs="+", type=int, choices=range(1, 13), default=range(1, 13))
    parser.add_argument("--workers", type=int, choices=range(1, 5), default=1)
    args = parser.parse_args()
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        run_year = partial(resume_year, months=args.months)
        failures = [path for problems in pool.map(run_year, dict.fromkeys(args.years)) for path in problems]
    print(json.dumps({"failed_shard_logs": failures}), flush=True)
    raise SystemExit(bool(failures))
