"""Read two real existing bucket commits in fresh processes, with zero production calls."""
from collections import Counter
from fractions import Fraction
import gzip
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HOME = Path(__file__).resolve().parent
sys.path.insert(0, str(HOME.parents[1]))
import run_pair as pair

A = pair.A
PERIODS = ["201712", "201801"]
HIST = pair.HOME.parent / "wave11"
AXES = ("source_id", "security_id", "period_id", "signal_available_at")
ARGV_PREFIX = [str(A.PYTHON), "-B", "-u", str(Path(__file__).resolve())]


def key(row):
    return tuple(row[name] for name in AXES)


def verify_bucket(period):
    started_ns = time.monotonic_ns()
    import pyarrow as pa
    from check_fiscal import comparator

    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    policy_pin, policy, factory = pair.frozen.context()
    batch, old, runtime, plans, _, frozen = factory(policy, PERIODS, execution=True)
    plan = plans[period]
    prior_terminal = A.read(HIST / "DAILY6_FISCAL_TERMINAL.json")
    assert prior_terminal["scope"] == "fiscal162.201712.201801" and prior_terminal["exit_code"] == 0
    proof_ref = prior_terminal["verification"]
    assert Path(proof_ref["path"]) == HIST / "VERIFICATION.json"
    proof = A.read(A.checked(proof_ref))
    assert proof["staged"]["path"] == str(HIST / "STAGING.json")
    assert A.read(A.checked(proof["staged"]))["policy"] == policy_pin
    ready = frozen["independent_ready"][period]
    expected_ref = A.read(A.checked(ready))["months"][period]["expected_rows"]
    assert proof["expected"][period]["expected_rows"] == expected_ref
    prepared = {v["path"] for v in frozen["calculation_plan"]["prepared"]}

    def avoid_prepared_bodies(event, args):
        if event == "open" and isinstance(args[0], (str, bytes)):
            assert os.fsdecode(args[0]) not in prepared, "readback attempted producer input"

    sys.addaudithook(avoid_prepared_bodies)
    # Lowest frozen sample bucket. Its selection depends on fixed keys, not on results.
    candidates = runtime.sample_by_month[period]
    bucket_num = min(int(native.split(":")[1]) % 64 for native in candidates)
    runtime.samples = candidates
    month_dir = HIST / "run-001/output" / f"period={period}"
    reference = proof["commit_pins"][period][bucket_num]
    assert Path(reference["path"]) == month_dir / f"bucket={bucket_num:02d}/commit.json"
    commit = batch.verified_commit(old, runtime, reference, plan, "REAL", True, expected_dir=month_dir)

    with gzip.open(A.checked(expected_ref), "rt", encoding="utf-8") as stream:
        expected = {key(row): row for line in stream if int((row := json.loads(line))["security_id"].split(":")[1]) % 64 == bucket_num}
    assert len(expected) == commit["samples"] > 0
    _, reader, schema, _ = comparator(policy)
    partition = reader(schema, {table: A.checked(ref).read_bytes() for table, ref in commit["files"].items()})
    assert len(commit["files"]) == 7
    numeric = Counter()
    matched = set()
    for observed in partition.rows():
        k = key(observed)
        if k not in expected:
            continue
        target = expected[k]
        assert k not in matched and observed["state"] == target["state"]
        matched.add(k)
        if target["state"] == "FINITE":
            actual, value = Fraction(observed["raw_exact"]), Fraction(target["raw_exact"])
            if actual == value:
                numeric["finite_exact"] += 1
            else:
                assert observed["source_id"].split(":")[-1] in ("ocfq_saleq_std", "saleq_su")
                assert abs(actual - value) <= Fraction(1, 10**12) * (1 + abs(value))
                numeric["finite_tolerance"] += 1
        else:
            numeric[target["state"]] += 1
    assert matched == set(expected) and sum(numeric.values()) == len(expected)
    return {"period": period, "bucket": bucket_num, "keys": commit["keys"], "typed_sha256": commit["typed_rows_sha256"],
            "key_sha256": commit["key_sha256"], "sample_counts": dict(numeric), "sample_rows": len(matched),
            "difference_count": 0, "commit": reference, "payload_files": list(commit["files"].values()),
            "frozen_sample": expected_ref, "comparator": policy["adapter_controls"]["fiscal_comparator"],
            "original_historic_terminal": A.pin(HIST / "DAILY6_FISCAL_TERMINAL.json"),
            "peak_rss_bytes": runtime.provider.d92.rss(), "pid": os.getpid(),
            "verified_started_monotonic_ns": started_ns, "verified_finished_monotonic_ns": time.monotonic_ns()}


def actual_workers(overlap):
    children = []
    outcome = []
    start = time.monotonic()
    for period in PERIODS:
        argv = [*ARGV_PREFIX, "--bucket", period]
        child = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        children.append((argv, child))
        if not overlap:
            outcome.append(child.communicate(timeout=45))
    if overlap:
        outcome = [child.communicate(timeout=45) for _, child in children]

    workers = []
    for (argv, child), (output, error) in zip(children, outcome, strict=True):
        assert child.returncode == 0, (argv, child.returncode, error)
        result = json.loads(output)
        assert result["pid"] == child.pid and result["difference_count"] == 0
        workers.append({"argv": argv, "exit_code": child.returncode, "result": result})
    starts = [w["result"]["verified_started_monotonic_ns"] for w in workers]
    ends = [w["result"]["verified_finished_monotonic_ns"] for w in workers]
    overlap_ns = max(0, min(ends)-max(starts))
    assert bool(overlap_ns) is overlap
    return {"processes": workers, "overlap_ns": overlap_ns, "elapsed_s": round(time.monotonic() - start, 4),
            "sum_process_peaks_bytes": sum(x["result"]["peak_rss_bytes"] for x in workers)}


def demonstrate_loader_race():
    from importlib.machinery import SourceFileLoader
    from threading import Event, Thread

    _, policy, factory = pair.frozen.context()
    _, _, runtime, _, _, _ = factory(policy, PERIODS, execution=True)
    hook = runtime.stack.legacy.pure_source_loading
    original = SourceFileLoader.get_code
    first, second, first_left = Event(), Event(), Event()
    records = {}
    def a():
        with hook():
            first.set()
            assert second.wait(3)
        first_left.set()
    def b():
        assert first.wait(3)
        with hook():
            second.set()
            assert first_left.wait(3)
            records["second_active_but_default_loader_restored"] = SourceFileLoader.get_code is original
    left, right = Thread(target=a), Thread(target=b)
    try:
        left.start()
        right.start()
        left.join()
        right.join()
        records["loader_left_replaced_after_both_exit"] = SourceFileLoader.get_code is not original
    finally:
        SourceFileLoader.get_code = original
    assert all(records.values()) and len(records) == 2
    return records | {"original_restored_in_private_process": True}


def main():
    runs = {"serial": actual_workers(False), "overlap": actual_workers(True)}
    dynamic = {"pid", "peak_rss_bytes", "verified_started_monotonic_ns", "verified_finished_monotonic_ns"}
    for serial, overlap in zip(runs["serial"]["processes"], runs["overlap"]["processes"], strict=True):
        assert serial["result"]["pid"] != overlap["result"]["pid"]
        assert {k: v for k, v in serial["result"].items() if k not in dynamic} == {
            k: v for k, v in overlap["result"].items() if k not in dynamic}
    result = {"at": A.now(), "status": "PASS_READONLY_ORIGINAL_BUCKET_REPLAY_AND_LOADER_RACE",
              "executed_serial_and_overlap": runs, "production_thread_global_race": demonstrate_loader_race(),
              "cold_scope": "fresh operating system processes; disk page cache uncontrolled",
              "worker_numerics": "frozen month sample subset and existing real output only",
              "production_numeric_read": False, "shared_lock_acquired": False,
              "end_to_end_production_speedup_measured": False, "write_scope": str(HOME)}
    path = HOME / "COMMITTED_REPLAY_CHECKED_OVERLAP.json"
    A.save(path, result)
    print(json.dumps(A.pin(path), ensure_ascii=False))


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--bucket":
        print(json.dumps(verify_bucket(sys.argv[2]), ensure_ascii=False))
    else:
        assert not sys.argv[1:]
        main()
