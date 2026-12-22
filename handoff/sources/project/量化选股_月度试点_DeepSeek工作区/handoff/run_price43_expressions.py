"""Run calibrated finite daily cohorts using disjoint local shards."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
import fcntl
import json
from pathlib import Path
import subprocess
import sys
import time

from audit_first_fiscal_reuse import ROOT, hash_file
from candle_full_dispatch import atomic_json
from price6_corrections_cohort import verify_gate
from run_price6_corrections import ENV, receipt_at


RUNS = ROOT / "runs"
EXPRESSION_SCRIPT = Path(__file__).with_name("price43_finite_cohort.py")
WINDOW_SCRIPT = Path(__file__).with_name("price35_window_cohort.py")


def artifact(prefix, period, offset, count):
    return RUNS / f"{prefix}-{period}-offset{offset}-n{count}"


def run_job(job, scope_sha, prefix, script, components):
    period, offset, count, sessions = job
    folder = artifact(prefix, period, offset, count)
    if not folder.exists():
        while int(subprocess.check_output(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"])) > 1:
            time.sleep(15)
        with (RUNS / f"{folder.name}.log").open("a", encoding="utf-8") as stream:
            command = [sys.executable, "-B", str(script), period, "--offset", str(offset), "--count", str(count)]
            subprocess.run(command, cwd=ROOT, env=ENV, stdout=stream, stderr=subprocess.STDOUT, check=True)
    return receipt_at(folder, components * count * sessions, scope_sha)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, choices=range(1, 9), default=7)
    parser.add_argument("--technical", action="store_true")
    parser.add_argument("--technical-older", action="store_true", help="Assist the running technical dispatcher with 2021–24 shards.")
    args = parser.parse_args()
    if args.technical_older:
        args.technical = True
    verify_gate()
    scope = ROOT / "handoff/余下158项日频范围与种子.json"
    scope_sha = hash_file(scope)
    plan = json.loads(scope.read_bytes())
    if args.technical:
        prefix, script, components = "price35-finite-technical", WINDOW_SCRIPT, 44
    else:
        prefix, script, components = "price43-expressions", EXPRESSION_SCRIPT, 43
    target = components * 502000
    sample = receipt_at(artifact(prefix, "202501", 0, 2), components * 2 * plan["months"]["202501"]["sessions"], scope_sha)
    assert not sample["states"].get("HELD_INDEPENDENT_DISAGREEMENT")
    if not args.technical:
        assert sample["frozen_endpoint_compatibility_pairs"] == 240
    else:
        assert len(sample["independent_pins"]) == 3
    jobs = []
    for period, win in sorted(plan["months"].items(), reverse=True):
        blocks = [(0, 2), (2, 48)] if period == "202501" else [(0, 50)]
        blocks.extend((offset, 50) for offset in range(50, 400, 50))
        jobs.extend((period, offset, count, win["sessions"]) for offset, count in blocks)
    assert len(jobs) == 481 and sum(components * count * n for _, _, count, n in jobs) == target
    ledger = prefix
    if args.technical_older:
        jobs = [job for job in reversed(jobs) if job[0] < "202501"]
        target = sum(components * count * n for _, _, count, n in jobs)
        ledger += "-older"
    with (RUNS / f".{ledger}.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        states, completed, errors = Counter(), {}, {}
        by_source = {}
        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            futures = {pool.submit(run_job, job, scope_sha, prefix, script, components): job for job in jobs}
            for handle in as_completed(futures):
                period, offset, count, _ = futures[handle]
                folder = artifact(prefix, period, offset, count)
                try:
                    receipt = handle.result()
                    states.update(receipt["states"])
                    for source, counts in receipt["by_source"].items():
                        by_source.setdefault(source, Counter()).update(counts)
                    completed[folder.name] = hash_file(folder / "receipt.json")
                except (OSError, ValueError, KeyError, AssertionError, subprocess.CalledProcessError) as exc:
                    errors[folder.name] = f"{type(exc).__name__}: {exc}"
                atomic_json(RUNS / f"{ledger}-progress.json", {
                    "expected_shards": len(jobs), "target_keys": target, "states": dict(states),
                    "by_source": by_source, "completed": completed, "failures": errors,
                })
        print({"committed_shards": len(completed), "keys": states.total(), "states": dict(states),
               "failed_shards": len(errors)}, flush=True)
        return int(bool(errors or states["HELD_INDEPENDENT_DISAGREEMENT"]))


if __name__ == "__main__":
    raise SystemExit(main())
