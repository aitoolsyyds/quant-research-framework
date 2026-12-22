"""Resume the active fiscal section month by month using its accepted checkpoints."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from audit_first_fiscal_reuse import ROOT, fiscal_raw, hash_file


RUNS = ROOT / "runs"
SCRIPTS = Path(__file__).resolve().parent
WORKER_ENV = {**os.environ, **dict.fromkeys(
    ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "ARROW_NUM_THREADS", "VECLIB_MAXIMUM_THREADS"), "1")}
REPAIRS = (
    ("--repair-missing", "independent-repair.json"),
    ("--repair-missing-v2", "independent-repair-v2.json"),
    ("--repair-annual-context", "independent-repair-v3.json"),
)


def run_script(log, period, script, *args, month_flag="--period"):
    while int(subprocess.check_output(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"])) > 1:
        time.sleep(20)
    command = [sys.executable, "-B", str(SCRIPTS / script), month_flag, period, *args]
    with log.open("a", encoding="utf-8") as stream:
        print(script, period, *args, file=stream, flush=True)
        return subprocess.run(command, cwd=ROOT, env=WORKER_ENV, stdout=stream,
                              stderr=subprocess.STDOUT, check=False).returncode


def resume(period):
    finished = RUNS / f"fiscal-162-complete-{period}"
    receipt = finished / "receipt.json"
    if receipt.exists():
        saved = json.loads(receipt.read_bytes())
        assert saved["period"] == period and saved["keys"] == saved["independent_keys"] == 64800
        assert hash_file(fiscal_raw(finished)) == saved["raw_sha256"]
        return {"period": period, "state": "RESUMED_COMMITTED"}

    log = RUNS / f"fiscal-sequential-{period}.log"
    production = RUNS / f"fiscal-current-cohort-{period}/receipt.json"
    comparison = RUNS / f"fiscal-independent-cohort-{period}/comparison.json"
    revised = RUNS / f"fiscal-revised-cohort-{period}"

    def run(script, *args, **kwargs):
        return run_script(log, period, script, *args, **kwargs)

    def pending(phase):
        return {"period": period, "state": "PENDING", "phase": phase, "evidence": str(log.relative_to(ROOT))}

    early_ready = comparison.parent / "oracle-source-clock/READY.json"
    if period.startswith("2021") and not production.exists() and not early_ready.exists():
        if run("fiscal_independent_202503.py", "--prepare-only") or not early_ready.exists():
            return pending("EARLY_INDEPENDENT_EXPECTATIONS")
    if not production.exists() and run("fiscal_cohort_pilot.py", month_flag="--full-month"):
        return pending("CURRENT_CALCULATION")
    if not comparison.exists():
        run("fiscal_independent_202503.py")
    checked = json.loads(comparison.read_bytes()) if comparison.exists() else None

    if not (revised / "receipt.json").exists() and run("fiscal_revised_cohort.py", "--full"):
        return pending("REVISED_CALCULATION")
    check = revised / "independent.json"
    if not check.exists():
        run("fiscal_revised_independent.py")
    if not check.exists():
        return pending("REVISED_COMPARISON")
    for option, name in REPAIRS:
        if not json.loads(check.read_bytes())["unresolved"]:
            break
        following = revised / name
        if not following.exists():
            if run("fiscal_revised_cohort.py", option):
                return pending("REVISED_REPAIR_CALCULATION")
            run("fiscal_revised_independent.py", option)
        if not following.exists():
            return pending("REVISED_REPAIR_COMPARISON")
        check = following
    if json.loads(check.read_bytes())["unresolved"]:
        return pending("REVISED_COMPARISON_DIFFERENCES")
    if checked is None:
        return pending("CURRENT_COMPARISON_FAILED")
    if checked["proven_keys"] != 58800 or checked["differences"]:
        return pending("CURRENT_COMPARISON_DIFFERENCES")
    if run("audit_fiscal_complete_202503.py") or not receipt.exists():
        return pending("FINAL_MONTH_RECONCILIATION")
    return {"period": period, "state": "COMMITTED", "evidence": str(receipt.relative_to(ROOT))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--periods", nargs="+", required=True)
    args = parser.parse_args()
    for period in dict.fromkeys(args.periods):
        if len(period) != 6 or not period.isascii() or not period.isdecimal() or not (
            2021 <= int(period[:4]) <= 2025 and 1 <= int(period[4:]) <= 12
        ):
            parser.error(f"Unsupported fiscal calculation month {period}")
    monthly = json.loads((ROOT / "handoff/月频56项Section总对账.json").read_bytes())
    assert monthly["all_targets_accounted_for"] and not monthly["total"]["uncommitted"]
    for period in dict.fromkeys(args.periods):
        try:
            result = resume(period)
        except (AssertionError, OSError, KeyError, ValueError) as error:
            result = {"period": period, "state": "PENDING", "phase": "CHECKPOINT_INTEGRITY",
                      "detail": f"{type(error).__name__}: {error}"}
        line = json.dumps(result, ensure_ascii=False)
        with (RUNS / f"fiscal-sequential-{period}.log").open("a", encoding="utf-8") as stream:
            print(line, file=stream)
        print(line, flush=True)


if __name__ == "__main__":
    main()
