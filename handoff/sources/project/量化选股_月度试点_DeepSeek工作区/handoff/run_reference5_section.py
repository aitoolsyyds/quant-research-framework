"""Resume disjoint five-indicator reference cohorts after the fiscal archive closes."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from audit_first_fiscal_reuse import ROOT


RUNS = ROOT / "runs"
AUDIT = ROOT / "handoff/财报162项Section总对账.json"
SCRIPT = Path(__file__).with_name("reference5_cohort.py")
WORKER_ENV = {**os.environ, **dict.fromkeys(
    ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "ARROW_NUM_THREADS", "VECLIB_MAXIMUM_THREADS"), "1")}


def run_month(period):
    receipt = RUNS / f"reference5-{period}-month-receipt.json"
    if receipt.is_file():
        prior = json.loads(receipt.read_bytes())
        assert prior["period"] == period and prior["keys"] == prior["keys_verified"] == 2000
        return {"period": period, "state": "REUSED_MONTH_RECEIPT"}
    log = RUNS / f"reference5-sequential-{period}.log"
    while int(subprocess.check_output(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"])) > 1:
        time.sleep(20)
    with log.open("a", encoding="utf-8") as stream:
        command = [sys.executable, "-B", str(SCRIPT), "--whole-month", "--period", period]
        child = subprocess.run(command, cwd=ROOT, env=WORKER_ENV, stdout=stream,
                               stderr=subprocess.STDOUT, check=False)
    if child.returncode or not receipt.is_file():
        return {"period": period, "state": "PENDING", "exit": child.returncode,
                "evidence": str(log.relative_to(ROOT))}
    return {"period": period, "state": "COMMITTED", "evidence": str(receipt.relative_to(ROOT))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, choices=range(1, 9), default=6)
    parser.add_argument("--exclude", nargs="*", default=())
    args = parser.parse_args()
    fiscal = json.loads(AUDIT.read_bytes())
    assert fiscal["committed_periods"] == 60 and fiscal["all_current_archive_hashes_readback"]
    assert not fiscal["uncommitted_periods"]
    plan = json.loads((ROOT / "handoff/市场参考五项时点对账.json").read_bytes())
    assert plan["source_periods"] == plan["archive_allowed"] == 300 and plan["original_allowed"] == 0
    periods = [r["period"] for r in plan["periods"] if r["period"] not in args.exclude]
    assert len(periods) + len(set(args.exclude)) == 60
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        results = []
        for result in pool.map(run_month, periods):
            results.append(result)
            print(json.dumps(result, ensure_ascii=False), flush=True)
    return int(any(result["state"] == "PENDING" for result in results))


if __name__ == "__main__":
    raise SystemExit(main())
