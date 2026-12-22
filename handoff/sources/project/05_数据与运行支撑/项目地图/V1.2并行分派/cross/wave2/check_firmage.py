"""Independently check every previously unsampled eligible FirmAge key in bucket 61, 2024."""

from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import date, datetime
import gzip
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import sys

import numpy as np
import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
BOARD = ROOT / "因子研究与量化选股"
GOAL = BOARD / "Goal接手推进_2026-12-03"
FIRMAGE = GOAL / "firmage_real_context_v2"
BUCKET = 61
YEAR = "2024"
SID = "OSAP:2026.10:FirmAge"
LEFT_BOUNDARY = date(1997, 12, 31)
EXPECTED = HERE / "firmage_expected.json"
COLS = [
    "permaticker", "month", "vendor_history_origin", "vendor_left_censored",
    "vendor_observed_month_count", "first_observed_date", "last_observed_date",
    "source_daily_rows", "source_observed_month_row", "endpoint_source_row_id", "assumed_available_at",
]


def pin(path, data=None):
    data = path.read_bytes() if data is None else data
    return {"path": str(path), "bytes": len(data), "sha256": sha256(data).hexdigest()}


def checked(ref):
    path = Path(ref["path"])
    data = path.read_bytes()
    assert path.resolve() == path and pin(path, data) == ref, path
    return data


def doc(ref):
    return json.loads(checked(ref))


def save(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def month_of(day):
    return day.isoformat()[:7]


def source_history(input_refs, target_natives):
    observations = defaultdict(dict)
    for ref in input_refs:
        source = pq.read_table(BytesIO(checked(ref)), columns=COLS, use_threads=False)
        for row in source.to_pylist():
            native, month = row["permaticker"], row["month"]
            if native not in target_natives or month > f"{YEAR}-12":
                continue
            assert month not in observations[native], (native, month)
            assert row["source_observed_month_row"] is True and row["source_daily_rows"] > 0
            assert month_of(row["first_observed_date"]) == month_of(row["last_observed_date"]) == month
            assert row["first_observed_date"] <= row["last_observed_date"]
            assert row["assumed_available_at"].utcoffset() is not None
            observations[native][month] = row
    return observations


def expected():
    # No production factor values are opened until the separate compare phase.
    root_ref = pin(FIRMAGE / "ROOT_ACCEPTANCE.json")
    acceptance = doc(root_ref)
    release_ref = pin(FIRMAGE / "RELEASE.json")
    release = {Path(ref["path"]).name: ref for ref in doc(release_ref)["pins"]}
    assert acceptance["independent_expected"] == release["EXPECTED_CANDIDATE.json"]
    assert acceptance["definition_decision"] == release["DEFINITION_DECISION.json"]
    assert acceptance["source_id"] == SID
    definition = doc(acceptance["definition_decision"])
    prior = doc(acceptance["independent_expected"])
    prior_keys = {tuple(row["key"]) for row in prior["values"]}
    assert len(prior_keys) == prior["sample_count"] == 2304
    scope = doc(release["SCOPE_READY.json"])
    assert scope["qualification"] == release["MONTHLY_QUALIFICATION.npz"]
    meta = {entry["month"]: entry["qualification_node"] for entry in scope["monthly"]}

    with np.load(BytesIO(checked(scope["qualification"])), allow_pickle=False) as data:
        month_axis, native_axis, states = data["months"], data["native"], data["state"]
        assert len(set(native_axis.tolist())) == len(native_axis)
        eligible = sorted(
            (period, int(native), SID, "value")
            for period, row in zip(month_axis.tolist(), states, strict=True) if period.startswith(YEAR)
            for native in native_axis[(native_axis % 64 == BUCKET) & (row == 1)]
        )
    assert len(eligible) == len(set(eligible)) and len({key[0] for key in eligible}) == 12
    targets = [key for key in eligible if key not in prior_keys]
    collection = doc(release["FINAL_INPUT_ACCEPTANCE.json"])
    bucket_record, = [entry for entry in collection["records"] if entry["bucket"] == BUCKET]
    native_exits = [doc(ref) for ref in bucket_record["native"] if ref["path"].endswith(".exit.json")]
    assert len(native_exits) == 2 and all(row["native_exit"] == 0 and row["reason"] is None for row in native_exits)
    ready = doc(bucket_record["ready"])
    input_refs = [ready["prefix"], ready["monthly_extension"]]
    assert all(ref in prior["input_files"] for ref in input_refs)
    history = source_history(input_refs, {key[1] for key in targets})
    months_by_native = {native: sorted(rows) for native, rows in history.items()}

    result = []
    for key in targets:
        period, native, _, _ = key
        month = f"{period[:4]}-{period[4:]}"
        node = meta[period]
        assert node["actual_available_at"] is node["actual_published_at"] is None
        signal = datetime.fromisoformat(node["asof_at"])
        known = datetime.fromisoformat(node["known_at_model"])
        assert known <= signal and signal.utcoffset() is not None
        months = months_by_native.get(native, [])
        observed_count = bisect_right(months, month)
        prefix = [history[native][label] for label in months[:observed_count]]
        first_date = prefix[0]["first_observed_date"] if prefix else None
        censored = first_date == LEFT_BOUNDARY
        for rank, row in enumerate(prefix, start=1):
            assert row["vendor_observed_month_count"] == rank
            assert row["vendor_history_origin"] == first_date and row["vendor_left_censored"] is censored
            assert row["assumed_available_at"] <= signal
        current = history.get(native, {}).get(month)
        state, value, reason = "SOURCE_NULL", None, "NO_OBSERVED_TARGET_MONTH"
        if current is not None:
            if censored:
                reason = "NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED"
            else:
                state, value, reason = "FINITE", observed_count, "FINITE_VENDOR_OBSERVED_MONTH_COUNT"
        result.append({
            "key": key, "state": state, "value": value, "reason": reason,
            "observed_prefix_count": observed_count, "signal_available_at": node["asof_at"],
            "qualification_model_at": node["known_at_model"],
            "latest_input_available_at": node["asof_at"], "input_bundle": bucket_record["ready"],
            "target_input_ordinal": current["endpoint_source_row_id"] if current else None,
            "target_observation": "OBSERVED" if current else "CONFIRMED_NO_OBSERVATION",
        })
    save(EXPECTED, {
        "scope": {"factor": SID, "bucket": BUCKET, "year": YEAR},
        "method": "Count unique frozen vendor-observed months through each target; evaluate censor and absent-target rules",
        "eligible_keys": eligible, "excluded_prior_sample_keys": sorted(set(eligible) & prior_keys),
        "value_cases": result, "source_history_rows_read_for_new_target_securities": sum(map(len, history.values())),
        "project_version": definition["project_version"], "source_version": definition["source_version"],
        "actual_source_publication_verified": False, "production_values_opened": False,
        "input_pins": [root_ref, release_ref, acceptance["independent_expected"], acceptance["definition_decision"],
                       release["SCOPE_READY.json"], scope["qualification"], release["FINAL_INPUT_ACCEPTANCE.json"],
                       bucket_record["ready"], *bucket_record["native"], *input_refs],
    })


def compare():
    expected_ref = pin(EXPECTED)
    gold = doc(expected_ref)
    assert gold["production_values_opened"] is False
    for ref in gold["input_pins"]:
        checked(ref)
    root_ref = gold["input_pins"][0]
    acceptance = doc(root_ref)
    manifest = doc(acceptance["result"])
    partition = acceptance["partitions"][BUCKET]
    part, = [entry for entry in manifest["parts"] if entry["bucket"] == BUCKET]
    assert part["pin"] == partition
    values = {tuple(row["key"]): row for row in gold["value_cases"]}
    eligible = {tuple(key) for key in gold["eligible_keys"]}
    seen = set()
    counts = Counter()
    reasons = Counter()
    differences = []
    for line in gzip.decompress(checked(partition)).splitlines():
        row = json.loads(line)
        if not row["period"].startswith(YEAR):
            continue
        key = (row["period"], row["native"], row["source_id"], row["component"])
        if key in seen or key not in eligible:
            differences.append({"key": key, "kind": "duplicate_or_ineligible"})
            continue
        seen.add(key)
        shared = {"origin": "REAL", "project_version": gold["project_version"],
                  "source_version": gold["source_version"], "prefix_complete": True,
                  "actual_published_at": None, "actual_available_at": None,
                  "whole_reference_pool_not_a_dependency": True}
        mismatches = [field for field, value in shared.items() if row[field] != value]
        if key in values:
            target = values[key]
            mismatches += [field for field, value in target.items() if field != "key" and row[field] != value]
            if type(row["value"]) is not type(target["value"]):
                mismatches.append("value_type")
            counts[target["state"]] += 1
            reasons[target["reason"]] += 1
        if mismatches:
            differences.append({"key": key, "fields": sorted(set(mismatches))})
    differences.extend({"key": key, "kind": "missing_output"} for key in sorted(eligible - seen))
    report = {
        "scope": gold["scope"], "status": "PASS" if not differences else "ISSUES",
        "structural_output_keys": len(seen), "preexisting_arithmetic_keys_excluded": len(gold["excluded_prior_sample_keys"]),
        "new_numeric_or_state_cases": sum(counts.values()), "new_cases_by_state": dict(counts),
        "new_cases_by_reason": dict(reasons), "differences": differences,
        "expected": expected_ref, "production_manifest": acceptance["result"], "production_partition": partition,
        "full_vendor_publication_times_verified": False, "new_formal_production_credit": 0,
    }
    save(HERE / "firmage_comparison.json", report)
    if differences:
        return 1
    assert sum(counts.values()) + len(gold["excluded_prior_sample_keys"]) == len(eligible)
    return 0


if __name__ == "__main__":
    phase, = sys.argv[1:]
    if phase == "expected":
        expected()
    elif phase == "compare":
        raise SystemExit(compare())
    else:
        raise ValueError(phase)
