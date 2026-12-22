"""Compare verified fiscal archives with the current cohort and cutoff."""
import argparse
import csv
from collections import Counter
from datetime import datetime
from fractions import Fraction
import gzip
import hashlib
import json
from pathlib import Path
import sys

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from quant_pilot.pilot_inputs import calendar
INDEX = ROOT.parent / ("因子研究与量化选股/中控/新中控接手_2026-12-01/"
                       "自动财报162阶段验收索引_v1.json")
COLUMNS = ["security_id", "source_id", "component_id", "project_version", "state",
           "signal_available_at", "latest_input_available_at", "actual_available_at", "raw_exact"]


def hash_file(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def fiscal_raw(folder):
    plain = folder / "raw.jsonl"
    return plain if plain.is_file() else folder / "raw.jsonl.gz"


def open_fiscal_raw(path):
    if path.suffix == ".gz":
        return gzip.open(path, "rt", encoding="utf-8")
    return path.open(encoding="utf-8")


def to_time(value):
    return datetime.fromisoformat(str(value)) if value is not None else None


def result_key(row):
    return row["security_id"], row["source_id"], row["component_id"]


def independent_match(row, expected):
    if row["state"] != expected["state"]:
        return "state_difference"
    if row["state"] != "FINITE":
        return "matched_nonfinite_state"
    actual, wanted = Fraction(row["raw_exact"]), Fraction(expected["raw_exact"])
    if actual == wanted:
        return "matched_finite_exact"
    if row["source_id"].split(":")[-1] in {"ocfq_saleq_std", "saleq_su"}:
        if abs(actual - wanted) <= Fraction(1, 10**12) * (1 + abs(wanted)):
            return "matched_finite_tolerance"
    return "value_difference"


def inspect_pair(run, version, close_clocks):
    pin = run["recovery"]["verification"]
    path = Path(pin["path"])
    assert path.stat().st_size == pin["bytes"] and hash_file(path) == pin["sha256"]
    old = json.loads(path.read_text())
    assert old["task_id"] == run["task_id"] and old["prespecified_differences"] == 0
    assert old["keys"] == run["structure_keys"] and old["native"]["compute"]["exit_code"] == 0
    report = {}
    for month in run["months"]:
        target = ROOT / "runs" / f"pilot6-{month}-delayed-v1"
        cutoff = to_time(json.loads((target / "receipt.json").read_text())["cutoff"])
        with (target / "raw_factors.csv").open(newline="") as f:
            ids = {r["security_id"] for r in csv.DictReader(f)}
        assert len(ids) == 400
        sample_pin = old["expected"][month]["expected_rows"]
        sample_file = Path(sample_pin["path"])
        assert hash_file(sample_file) == sample_pin["sha256"]
        with gzip.open(sample_file, "rt") as f:
            iter_rows = map(json.loads, f)
            expected_rows = {result_key(row): row for row in iter_rows if row["security_id"] in ids}
        counts, sample_counts, seen = Counter(), Counter(), set()
        prior_cutoff = to_time(run["months"][month]["decision_at"])
        assert cutoff in close_clocks and (prior_cutoff - cutoff).total_seconds() == 1
        assert old["structure"][month]["decision_at"] == prior_cutoff.isoformat()
        close_events = [at for at in close_clocks if cutoff < at <= prior_cutoff]
        for binding in old["payload_pins"]:
            table = Path(binding["path"])
            if f"period={month}" not in str(table) or table.name not in {"facts.parquet", "versions.parquet"}:
                continue
            assert hash_file(table) == binding["sha256"]
            if table.name == "versions.parquet":
                for part in pq.ParquetFile(table).iter_batches(columns=["wire"]):
                    for wire in part.column(0).to_pylist():
                        value = json.loads(wire)
                        clock = to_time(value["modeled_version_clock"])
                        counts["historical_version_rows_scanned"] += 1
                        if clock is not None and cutoff < clock <= prior_cutoff:
                            counts["historical_version_rows_at_boundary"] += 1
                continue
            for part in pq.ParquetFile(table).iter_batches(columns=COLUMNS):
                for row in part.to_pylist():
                    sid, sec = row["source_id"], row["security_id"]
                    if sec not in ids:
                        continue
                    assert sid in version and to_time(row["signal_available_at"]) == prior_cutoff
                    key = result_key(row)
                    assert key not in seen
                    seen.add(key)
                    latest = to_time(row["latest_input_available_at"])
                    actual = to_time(row["actual_available_at"])
                    if version.get(sid) != row["project_version"]:
                        counts["version_drift"] += 1
                    elif row["state"] != "FINITE":
                        counts["nonfinite_old_scope"] += 1
                    elif latest is None or latest > cutoff:
                        counts["used_input_late_or_unknown"] += 1
                    elif actual is None:
                        counts["candidate_archive_clock_only"] += 1
                    elif actual > cutoff:
                        counts["actual_input_late"] += 1
                    else:
                        counts["candidate_actual_clock"] += 1
                    expected = expected_rows.get(key)
                    if expected:
                        if row["project_version"] != version.get(sid) or expected["project_version"] != version.get(sid):
                            sample_counts["version_drift"] += 1
                        else:
                            sample_counts[independent_match(row, expected)] += 1
        boundary = {"lineage_rows_scanned": counts.pop("historical_version_rows_scanned", 0),
                    "lineage_rows_in_old_only_second": counts.pop("historical_version_rows_at_boundary", 0),
                    "modeled_next_session_closes_in_old_only_second": len(close_events),
                    "scope": "published prior lineage and the research clock grid; actual filings' publication unobserved"}
        assert not close_events and sum(counts.values()) == len(seen)
        assert sum(sample_counts.values()) == len(expected_rows)
        report[month] = {"expected_keys": 400 * len(version), "existing_keys": len(seen),
                         "missing_keys": 400 * len(version) - len(seen), "classification": dict(counts),
                         "target_cutoff": cutoff.isoformat(), "prior_cutoff": prior_cutoff.isoformat(),
                         "lineage_boundary": boundary,
                         "independent_samples_in_cohort": {"keys": len(expected_rows),
                                                            "checks": dict(sample_counts)},
                         "source_receipt_sha256": pin["sha256"]}
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--all-recorded-2021-2025", action="store_true")
    args = parser.parse_args()
    index = json.loads(INDEX.read_text())
    with (ROOT / "contracts/527逐项计算入口.csv").open(newline="") as f:
        version = {row["source_id"]: row["current_version"]
                   for row in csv.DictReader(f) if row["family"] == "FISCAL162"}
    assert len(version) == 162
    close_clocks = {close for _, close in calendar().values()}
    pairs = ([v for v in index["pairs"].values() if all("202101" <= m <= "202512" for m in v["months"])]
             if args.all_recorded_2021_2025 else [index["pairs"]["fiscal162.202101.202102"]])
    report = {}
    for run in pairs:
        assert report.keys().isdisjoint(run["months"])
        report.update(inspect_pair(run, version, close_clocks))
        print(json.dumps({"checked_pair": run["task_id"]}), flush=True)
    totals = Counter()
    samples = Counter()
    for result in report.values():
        totals.update(result["classification"])
        totals.update(expected_keys=result["expected_keys"], existing_keys=result["existing_keys"],
                      missing_keys=result["missing_keys"])
        samples.update(result["independent_samples_in_cohort"]["checks"])
    name = "财报目标窗口旧结果复用审计.json" if args.all_recorded_2021_2025 else "财报首两月旧结果复用审计.json"
    output = ROOT / "handoff" / name
    staged = output.with_suffix(".json.tmp")
    staged.write_text(json.dumps({"source_index_sha256": hash_file(INDEX), "months": report,
                                 "totals": dict(totals), "sample_totals": dict(samples),
                                 "note": "候选不入新台账。实际披露时钟与输入版本覆盖单列。"},
                                ensure_ascii=False, indent=2) + "\n")
    staged.replace(output)
    print(json.dumps({"totals": totals, "samples": samples}, ensure_ascii=False))


if __name__ == "__main__":
    main()
