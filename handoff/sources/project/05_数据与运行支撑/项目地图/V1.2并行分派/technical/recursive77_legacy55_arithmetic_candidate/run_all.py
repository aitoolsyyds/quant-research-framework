"""Run each inventoried legacy bucket in its own process and preserve actual waits."""
from collections import Counter, defaultdict
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
ENTRY = HERE / "old_buckets.py"
INVENTORY = HERE / "ACTUAL_INVENTORY.json"


def now():
    return datetime.now(timezone.utc).isoformat()


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    with path.open("x") as file:
        json.dump(value, file, ensure_ascii=False, indent=2, allow_nan=False)
        file.write("\n")
        file.flush()
        os.fsync(file.fileno())
    return pin(path)


def capacity():
    try:
        status = subprocess.check_output(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"],
                                         text=True, timeout=5).strip()
    except (OSError, subprocess.SubprocessError):
        status = "unknown"
    return (2 if status == "1" else 1), status


def dispatch(root, row, script):
    bucket = row["bucket"]
    home = root / f"bucket_{bucket:02}"
    home.mkdir()
    if pin(ENTRY) != script:
        raise ValueError("PER_BUCKET_SOURCE_CHANGED")
    argv = [sys.executable, "-I", "-B", str(ENTRY), "--bucket", str(bucket)]
    with (home / "stdout.json").open("xb") as stdout, (home / "stderr.log").open("xb") as stderr:
        child = subprocess.Popen(argv, cwd=HERE, stdout=stdout, stderr=stderr)
    launch = write(home / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "pid": child.pid, "at": now(),
                                         "bucket": bucket, "argv": argv, "entry": script})
    return child, home, launch


def observed(row, pending):
    proc, home, launch = pending
    code = proc.wait()
    stdout, stderr = home / "stdout.json", home / "stderr.log"
    wait = write(home / "WAIT.json", {"source": "ACTUAL_OWN_SUBPROCESS_WAIT", "pid": proc.pid,
        "bucket": row["bucket"], "native_exit": code, "at": now(), "launch": launch, "stdout": pin(stdout), "stderr": pin(stderr)})
    try:
        actual = read(stdout)
    except json.JSONDecodeError:
        return {"bucket": row["bucket"], "wait": wait, "status": "SUBPROCESS_FAILED_PRESERVE", "native_exit": code}
    expected = row["seven_source_expected_cases"]
    examined = actual["finite"] + actual["source_null"]
    if (actual["bucket"] != row["bucket"] or examined != expected or actual["securities"] != row["securities"]
            or actual["source_commit"] != row["original_commit"] or actual["window"] != row["window"]
            or actual["original_B"] != row["original_independent_receipt"]
            or actual["D74_body_opens"] != 0 or actual["original_raw_body_opens"] != 0):
        return {"bucket": row["bucket"], "wait": wait, "status": "RESULT_SCOPE_MISMATCH_PRESERVE", "native_exit": code}
    status = ("PASSED" if code == 0 and not actual["differences"] else
              "ARITHMETIC_DIFFERENCES_PRESERVED" if code == 2 and actual["differences"] else "SUBPROCESS_FAILED_PRESERVE")
    return {"bucket": row["bucket"], "wait": wait, "status": status, "native_exit": code, "finite": actual["finite"],
            "source_null": actual["source_null"], "sources": actual["sources"], "differences": len(actual["differences"]),
            "max_abs_error": actual["max_abs_error"], "layout": row["layout"], "actual_report": pin(stdout)}


def run(root):
    root.mkdir()
    inventory = read(INVENTORY)
    source = pin(ENTRY)
    scope = inventory["buckets"]
    if (len(scope) != 55 or inventory["analyzable_buckets"] != 55 or inventory["licensed_payload_opens"] != 0
            or inventory["seven_source_expected_cases"] != 20520):
        raise ValueError("EXACT_55_BUCKET_METADATA_REQUIRED")
    write(root / "START.json", {"at": now(), "source": source, "formal_inventory": pin(INVENTORY),
                                "bucket_ids": [r["bucket"] for r in scope], "max_parallel": 2, "production_started": False})
    remaining = scope.copy()
    active, done = {}, {}
    maximum, pressures = 0, set()
    while remaining or active:
        for bucket, (row, pending) in list(active.items()):
            if pending[0].poll() is not None:
                done[bucket] = observed(row, pending)
                del active[bucket]
        if remaining:
            available, pressure = capacity()
            pressures.add(pressure)
            while remaining and len(active) < available:
                row = remaining.pop(0)
                active[row["bucket"]] = row, dispatch(root, row, source)
            maximum = max(maximum, len(active))
        if active:
            time.sleep(.1)
    buckets = [done[n] for n in sorted(done)]
    all_sources = defaultdict(Counter)
    for row in buckets:
        for key, value in row.get("sources", {}).items():
            all_sources[key].update(value)
    passed = sum(r["status"] == "PASSED" for r in buckets)
    totals = {"finite": sum(r.get("finite", 0) for r in buckets), "source_null": sum(r.get("source_null", 0) for r in buckets)}
    exact = sum(totals.values()) == inventory["seven_source_expected_cases"]
    result = {"status": "55_OLD_BUCKETS_7_SOURCE_ARITHMETIC_REPLAYED" if passed == 55 and exact else "LEGACY_BATCH_DIFFERENCES_OR_FAILURES_PRESERVED",
              "terminal_bucket_count": len(buckets), "passed_buckets": passed, "expected_cases": 20520,
              **totals, "differences": sum(r.get("differences", 0) for r in buckets),
              "max_abs_error": max((r["max_abs_error"] for r in buckets if r.get("max_abs_error") is not None), default=None),
              "sources": dict(all_sources), "max_parallel_observed": maximum, "pressure_levels": sorted(pressures),
              "buckets": buckets, "new_formal_credit": 0, "read_original_raw_or_D74": False}
    write(root / "SUMMARY.json", result)
    print(json.dumps({k: v for k, v in result.items() if k != "buckets"}, indent=2))
    return 0 if passed == 55 and exact else 2


if __name__ == "__main__":
    raise SystemExit(run(HERE / "all55-001"))
