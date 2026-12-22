"""Dispatch and read back the fixed-seed daily cohort by security."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date
import fcntl
import gzip
import json
import math
import os
from pathlib import Path
import subprocess
import sys
from threading import Condition
import time

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import daily_price_roster
from candle_full_dispatch import atomic_json
from price74_prefix_cohort import SCOPE, pinned_routes, rosters
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import WorkspaceRuntime
from run_price6_corrections import ENV


RUNS = ROOT / "runs"
WORKER = Path(__file__).with_name("price74_prefix_cohort.py")
STATUS = {"FINITE", "SOURCE_NULL", "HELD_MISSING_REGISTERED_SEED", "HELD_REFERENCE_OR_KERNEL_ERROR",
          "HELD_INDEPENDENT_DISAGREEMENT", "HELD_UNCERTIFIED_RECURSION"}


def readback(folder, native, targets, ready, specs, scope_hash):
    path = folder / "receipt.json"
    rec = json.loads(path.read_bytes())
    raw = folder / "raw.jsonl.gz"
    pinned = {day.isoformat(): ready[day].isoformat() for day in targets}
    assert hash_file(raw) == rec["raw_sha256"] and rec["scope_sha256"] == scope_hash
    assert rec["actual_historical_publication_verified"] is False
    if "target_sessions" in rec:
        assert sorted(pinned) == rec["target_sessions"] and rec["native"] == native
    keys, states = set(), Counter()
    by_source = {sid: Counter() for sid in specs}
    with gzip.open(raw, "rt", encoding="utf-8") as stream:
        for row in map(json.loads, stream):
            day, sid, component = (row[k] for k in ("period_id", "source_id", "component_id"))
            spec = specs[sid]
            identity = day, sid, component
            assert row["security_id"] == f"SHARADAR:{native}" and row["signal_available_at"] == pinned[day]
            assert component in spec["components"] and identity not in keys
            assert row["project_version"] == spec["definition_version"] and row["seed_date"] == spec["registered_seed"]
            state, raw_value = row["state"], row["raw"]
            assert state in STATUS and (raw_value is not None) == (state == "FINITE")
            assert raw_value is None or math.isfinite(raw_value)
            if state in {"SOURCE_NULL", "HELD_MISSING_REGISTERED_SEED"}:
                first = row.get("first_invalid_session")
                assert first is None or spec["registered_seed"] <= first <= day
                assert state != "HELD_MISSING_REGISTERED_SEED" or first == spec["registered_seed"]
            keys.add(identity)
            states[state] += 1
            by_source[sid][state] += 1
    assert len(keys) == rec["keys"] == len(targets) * 104
    assert states == rec["states"] and by_source == rec["by_source"]
    return {"receipt_sha256": hash_file(path), "states": states, "by_source": by_source}


class LocalWorkerSlots:
    def __init__(self, maximum, reserved):
        self.maximum = maximum
        self.reserved = reserved
        self.active = 0
        self.changed = Condition()

    def acquire(self):
        with self.changed:
            while True:
                reserved = 0
                for parent, workers in self.reserved:
                    try:
                        os.kill(parent, 0)
                    except ProcessLookupError:
                        continue
                    reserved += workers
                if self.active < min(self.maximum, 8 - reserved):
                    self.active += 1
                    return
                self.changed.wait(timeout=5)

    def release(self):
        with self.changed:
            self.active -= 1
            self.changed.notify_all()


def run_one(native, targets, ready, specs, scope_hash, slots):
    folder = RUNS / f"price74-timeline-{native}"
    if not folder.exists():
        slots.acquire()
        try:
            while int(subprocess.check_output(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"])) > 1:
                time.sleep(15)
            with (RUNS / f"{folder.name}.log").open("a", encoding="utf-8") as stream:
                subprocess.run([sys.executable, "-B", str(WORKER), "--native", str(native)],
                               cwd=ROOT, env=ENV, stdout=stream, stderr=subprocess.STDOUT, check=True)
        finally:
            slots.release()
    return readback(folder, native, targets, ready, specs, scope_hash)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, choices=range(1, 9), default=1)
    parser.add_argument("--reserve-for", action="append", default=[], metavar="PID:WORKERS")
    args = parser.parse_args()
    reserved = [tuple(map(int, setting.split(":"))) for setting in args.reserve_for]
    assert len(set(parent for parent, _ in reserved)) == len(reserved)
    assert all(parent > 0 and 1 <= workers <= 8 for parent, workers in reserved)
    assert sum(workers for _, workers in reserved) <= 8
    slots = LocalWorkerSlots(args.workers, reserved)
    plan = json.loads(SCOPE.read_bytes())
    scope_hash = hash_file(SCOPE)
    rt = WorkspaceRuntime()
    specs = {sid: plan["sources"][sid] for sid in pinned_routes(rt, plan)}
    cal = pilot_inputs.calendar()
    grid = sorted(cal)
    ready = pilot_inputs.delivery_index(grid, cal)
    memberships, _ = rosters(plan, grid, ready)
    sample_id = daily_price_roster("202501")[0][0]
    win = plan["months"]["202501"]
    sample_targets = [day for day in grid if date.fromisoformat(win["first_session"])
                      <= day <= date.fromisoformat(win["last_session"])]
    sample = readback(RUNS / "price74-prefix-202501-offset0-n1", sample_id, sample_targets, ready, specs, scope_hash)
    assert sample["states"]["FINITE"] >= 1900 and not sample["states"]["HELD_REFERENCE_OR_KERNEL_ERROR"]
    states, by_source = sample["states"], sample["by_source"]
    complete = {"price74-prefix-202501-offset0-n1": sample["receipt_sha256"]}
    failures = {}
    jobs = sorted((i for i in memberships if memberships[i]), key=lambda n: (n != sample_id, -len(memberships[n]), n))
    with (RUNS / ".price74-prefix.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            futures = {pool.submit(run_one, native, memberships[native], ready, specs, scope_hash, slots): native
                       for native in jobs}
            for future in as_completed(futures):
                native = futures[future]
                folder = f"price74-timeline-{native}"
                try:
                    receipt = future.result()
                    states.update(receipt["states"])
                    for source, counts in receipt["by_source"].items():
                        by_source[source].update(counts)
                    complete[folder] = receipt["receipt_sha256"]
                except (ArithmeticError, AssertionError, KeyError, OSError, ValueError, subprocess.CalledProcessError) as exc:
                    failures[folder] = {"error": f"{type(exc).__name__}: {exc}",
                                        "keys": len(memberships[native]) * 104}
                atomic_json(RUNS / "price74-prefix-progress.json", {
                    "expected_shards": len(jobs) + 1, "target_keys": 502000 * 104, "states": states,
                    "by_source": by_source, "completed": complete, "failures": failures,
                })
    print({"completed_shards": len(complete), "states": states, "failed_shards": len(failures)})
    return int(bool(failures) or any(count for state, count in states.items() if state.startswith("HELD")))


if __name__ == "__main__":
    raise SystemExit(main())
