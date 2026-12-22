"""Resume the six corrected technical indicators on the frozen 60-month scope."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from audit_first_fiscal_reuse import ROOT, hash_file
from candle_full_dispatch import atomic_json
from price6_corrections_cohort import verify_gate


SCRIPT = Path(__file__).with_name("price6_corrections_cohort.py")
RUNS = ROOT / "runs"
ENV = {**os.environ, **dict.fromkeys(("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "ARROW_NUM_THREADS",
                                    "VECLIB_MAXIMUM_THREADS"), "1")}


def artifact(period, offset, size):
    return RUNS / f"price6-current-corrections-{period}-offset{offset}-n{size}"


def receipt_at(path, expected, scope_hash):
    receipt = json.loads((path / "receipt.json").read_bytes())
    assert receipt["scope_sha256"] == scope_hash and receipt["keys"] == expected
    assert receipt["raw_sha256"] == hash_file(path / "raw.jsonl.gz")
    assert sum(receipt["states"].values()) == expected
    return receipt


def run_job(job, scope_hash):
    period, offset, size, sessions = job
    folder = artifact(period, offset, size)
    if not folder.exists():
        while int(subprocess.check_output(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"])) > 1:
            time.sleep(15)
        log = RUNS / f"{folder.name}.log"
        with log.open("a", encoding="utf-8") as stream:
            command = [sys.executable, "-B", str(SCRIPT), period, "--offset", str(offset), "--count", str(size)]
            subprocess.run(command, cwd=ROOT, env=ENV, stdout=stream, stderr=subprocess.STDOUT, check=True)
    return receipt_at(folder, 6 * size * sessions, scope_hash)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, choices=range(1, 7), default=6)
    args = parser.parse_args()
    verify_gate()
    scope = ROOT / "handoff/余下158项日频范围与种子.json"
    scope_hash = hash_file(scope)
    plan = json.loads(scope.read_bytes())
    initial = receipt_at(artifact("202501", 0, 8), 6 * 8 * plan["months"]["202501"]["sessions"], scope_hash)
    assert not initial["states"].get("HELD_INDEPENDENT_DISAGREEMENT", 0)
    jobs = []
    for period, window in sorted(plan["months"].items(), reverse=True):
        sizes = [(0, 8), (8, 42)] if period == "202501" else [(0, 50)]
        sizes.extend((offset, 50) for offset in range(50, 400, 50))
        jobs.extend((period, offset, size, window["sessions"]) for offset, size in sizes)
    assert len(jobs) == 481 and sum(6 * count * n for _, _, count, n in jobs) == 3012000
    with (RUNS / ".price6-corrections-dispatch.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        counts, completed, errors = Counter(), {}, {}
        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            future = {pool.submit(run_job, job, scope_hash): job for job in jobs}
            for handle in as_completed(future):
                period, offset, size, _ = future[handle]
                folder = artifact(period, offset, size)
                try:
                    rec = handle.result()
                    counts.update(rec["states"])
                    completed[folder.name] = hash_file(folder / "receipt.json")
                except (OSError, ValueError, KeyError, AssertionError, subprocess.CalledProcessError) as exc:
                    errors[folder.name] = f"{type(exc).__name__}: {exc}"
                atomic_json(RUNS / "price6-corrections-progress.json", {
                    "expected_shards": len(jobs), "target_keys": 3012000, "states": dict(counts),
                    "completed": completed, "failures": errors,
                })
        print({"committed_shards": len(completed), "keys": counts.total(), "states": dict(counts),
               "failed_shards": len(errors)}, flush=True)
        return int(bool(errors or counts["HELD_INDEPENDENT_DISAGREEMENT"]))


if __name__ == "__main__":
    raise SystemExit(main())
