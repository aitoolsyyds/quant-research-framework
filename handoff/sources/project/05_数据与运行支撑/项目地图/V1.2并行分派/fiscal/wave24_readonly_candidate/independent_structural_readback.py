"""Independently read back the two real Wave24 fiscal outputs from their original producer."""

import argparse
from collections import Counter
from datetime import datetime, timezone
from hashlib import file_digest
import json
import os
from pathlib import Path
import time

from pyarrow.parquet import ParquetFile


HERE = Path(__file__).resolve().parent
ATTEMPT = HERE / "attempt-001"
RUN = ATTEMPT / "run-001"
OUTPUT = RUN / "output"
SCOPE = "fiscal162.202002.202003"
MONTHS = {"202002": 391068, "202003": 390096}
FILES = {"facts", "envelopes", "leaves", "leaf_paths", "refs", "versions", "version_paths"}
COLUMNS = ("security_id", "source_id", "component_id", "period_id", "state", "signal_available_at",
           "latest_input_available_at", "actual_published_at", "actual_available_at")


def require(value, reason):
    if not value:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    require(path.resolve() == path and path.is_file(), f"NONCANONICAL_OUTPUT:{path}")
    with path.open("rb") as handle:
        digest = file_digest(handle, "sha256").hexdigest()
        size = os.fstat(handle.fileno()).st_size
    return {"path": str(path), "bytes": size, "sha256": digest}


def check_pin(path, expected):
    require(pin(path) == expected, f"OUTPUT_PIN_DRIFT:{path}")


def check_period(month, expected, cutoff):
    marker = OUTPUT / f"commit_{month}.json"
    snapshot = pin(marker)
    report = read(marker)
    require(report["keys"] == expected and report["new_buckets"] + report["retained_buckets"] == 64,
            f"MONTH_KEY_OR_BUCKET_COUNT_DRIFT:{month}")
    states = Counter()
    securities = Counter()
    clocks = Counter()
    keys = set()
    for bucket, summary in enumerate(report["buckets"]):
        directory = OUTPUT / f"period={month}" / f"bucket={bucket:02d}"
        local_marker = directory / "commit.json"
        check_pin(local_marker, summary["commit"])
        commit = read(local_marker)
        stop = datetime.fromisoformat(commit["decision_at"])
        require(summary["bucket"] == commit["bucket"] == bucket and commit["origin"] == "REAL"
                and commit["period"] == month and stop == datetime.fromisoformat(cutoff)
                and commit["keys"] == summary["keys"] and commit["typed_rows_sha256"] == summary["typed_rows_sha256"]
                and set(commit["files"]) == FILES, f"FISCAL_BUCKET_LINEAGE_DRIFT:{month}:{bucket}")
        for name, expected_file in commit["files"].items():
            check_pin(directory / f"{name}.parquet", expected_file)
        tab = ParquetFile(directory / "facts.parquet").read(columns=COLUMNS).to_pydict()
        bucket_states = Counter()
        for security, source, component, period, state, signal, latest, published, available in zip(
                *(tab[name] for name in COLUMNS), strict=True):
            key = (security, source, component)
            require(period == month and all(key) and key not in keys, f"FISCAL_DUPLICATE_OR_WRONG_KEY:{month}:{key}")
            keys.add(key)
            securities[security] += 1
            bucket_states[state] += 1
            for column, value in zip(COLUMNS[5:], (signal, latest, published, available), strict=True):
                if value:
                    moment = datetime.fromisoformat(value)
                    require(moment.utcoffset() is not None, f"FISCAL_UNZONED_CLOCK:{column}:{key}")
                    clocks[f"{column}_present"] += 1
                    if moment > stop:
                        clocks[f"{column}_later_than_cutoff"] += 1
        require(bucket_states == commit["states"] and sum(bucket_states.values()) == commit["keys"],
                f"FISCAL_BUCKET_RECOUNT_MISMATCH:{month}:{bucket}")
        states.update(bucket_states)
    check_pin(marker, snapshot)
    require(len(keys) == expected and set(securities.values()) == {162} and states == report["states"]
            and len(report["buckets"]) == 64
            and not any(clocks[f"{column}_later_than_cutoff"] for column in COLUMNS[5:7]),
            f"FISCAL_FULL_MONTH_INDEPENDENT_RECOUNT_MISMATCH:{month}")
    return {"period": month, "producer_month_commit": snapshot, "keys": len(keys), "securities": len(securities),
            "components_per_security": 162, "bucket_commits": 64, "parquet_pins": 448, "states": dict(states),
            "clocks_observed": dict(clocks), "cutoff": cutoff}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wait-seconds", type=int, default=0)
    args = parser.parse_args()
    wait_file = RUN / "compute.exit.json"
    deadline = time.monotonic() + args.wait_seconds
    while not wait_file.is_file() or wait_file.stat().st_size == 0:
        require(time.monotonic() < deadline, "WAIT_FOR_ORIGINAL_COMPUTE_EXIT")
        time.sleep(min(3, max(0, deadline - time.monotonic())))
    native = pin(wait_file)
    wait = read(wait_file)
    launch_path = RUN / "compute.launch.json"
    check_pin(launch_path, wait["launched"])
    launch = read(launch_path)
    identity = read(RUN / "compute.identity.json")
    stage_path = ATTEMPT / "STAGING.json"
    stage = read(stage_path)
    require(wait["source"] == "OWN_SUBPROCESS_WAIT" and type(wait["exit_code"]) is int
            and wait["exit_code"] == 0 and wait["pid"] == launch["pid"] == identity["pid"]
            and launch["observed_process_identity"] == [identity["pid"], identity["start_identity"]]
            and wait["argv_sha256"] == launch["argv_sha256"] and wait["argv"] == launch["argv"]
            and launch["argv"][3:6] == [str(HERE / "managed.py"), "child", "compute"]
            and launch["argv"][-1] == identity["staged_sha256"] == pin(stage_path)["sha256"]
            and stage["scope"] == SCOPE and stage["expected_keys"] == sum(MONTHS.values())
            and set(stage["periods"]) == set(MONTHS), "REQUIRE_ACTUAL_WAVE24_ORIGINAL_COMPUTE_EXIT")
    months = [check_period(month, expected, stage["calendar"][month]["decision_at"]) for month, expected in MONTHS.items()]
    check_pin(wait_file, native)
    result = {"status": "WAVE24_BOTH_REAL_MONTHS_FULL_STRUCTURAL_READBACK", "scope": SCOPE, "compute_wait": native,
              "compute_pid": wait["pid"], "keys": sum(item["keys"] for item in months),
              "files": sum(item["parquet_pins"] for item in months),
              "months": months, "independent_numeric_samples_checked_here": 0, "formal_written_here": False,
              "at": datetime.now(timezone.utc).isoformat()}
    result_path = ATTEMPT / "controller_launch/MODERATOR_FULL_STRUCTURAL_READBACK.json"
    with result_path.open("x", encoding="utf-8") as out:
        json.dump(result, out, ensure_ascii=False, indent=2)
        out.write("\n")
        out.flush()
        os.fsync(out.fileno())
    require(read(result_path) == result, "STRUCTURAL_EVIDENCE_READBACK_FAILED")
    print(json.dumps(pin(result_path), ensure_ascii=False))


if __name__ == "__main__":
    main()
