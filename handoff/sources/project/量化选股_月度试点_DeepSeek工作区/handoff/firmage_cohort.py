"""Reconcile standalone vendor-observed FirmAge for the Nasdaq 400."""
from collections import Counter, defaultdict
import csv
from datetime import date, timedelta
import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from audit_first_fiscal_reuse import ROOT, hash_file, to_time
from calculation527.catalog import registry
from quant_pilot.pilot_inputs import real_pilot

SID = "OSAP:2026.10:FirmAge"
BASE = ROOT.parent / "因子研究与量化选股/Goal接手推进_2026-12-03/firmage_real_context_v2"
OUT = ROOT / "runs/firmage-cohort-202101-2512"
COLUMNS = ["permaticker", "month", "vendor_observed_month_count", "vendor_history_origin",
           "vendor_left_censored", "source_observed_month_row", "source_daily_rows",
           "first_observed_date", "assumed_available_at", "endpoint_source_row_id"]


def checked(pin):
    path = Path(pin["path"])
    assert ("bytes" not in pin or path.stat().st_size == pin["bytes"]) and hash_file(path) == pin["sha256"]
    return path


def rosters():
    stocks = defaultdict(dict)
    rosters = {}
    for year in range(2021, 2026):
        for month in range(1, 13):
            period = year * 100 + month
            folder = ROOT / "runs" / f"pilot6-{period}-delayed-v1"
            receipt = json.loads((folder / "receipt.json").read_text())
            raw = folder / "raw_factors.csv"
            digest = hash_file(raw)
            assert receipt["values_sha256"] == digest and receipt["complete_400_seats_2400_keys"]
            with raw.open(newline="") as stream:
                ids = {int(row["security_id"].split(":")[1]) for row in csv.DictReader(stream)}
            assert len(ids) == 400
            rosters[period] = digest
            for native in ids:
                stocks[native][period] = to_time(receipt["cutoff"])
    source = (real_pilot.DATA / "Sharadar研究适用性审查_2026-12-01/review_batch_v2/derived/"
              "monthly_eligibility_native.parquet")
    wanted = [(n, p) for n, months in stocks.items() for p in months]
    eligibility = {}
    columns = ["permaticker", "score_month", "eligibility_asof_utc", "eligible", "eligibility_unknown",
               "exchange_reconstructed", "category_snapshot"]
    for batch in pq.ParquetFile(source).iter_batches(columns=columns, use_threads=False):
        for row in batch.to_pylist():
            n, p = row["permaticker"], row["score_month"]
            if p not in stocks.get(n, {}):
                continue
            key = (n, p)
            assert key not in eligibility and row["eligible"] is True and row["eligibility_unknown"] is False
            assert row["exchange_reconstructed"] == "NASDAQ"
            assert row["category_snapshot"] in ("Domestic Common Stock", "Domestic Common Stock Primary Class")
            at = to_time(row["eligibility_asof_utc"])
            assert at <= stocks[n][p]
            eligibility[key] = at
    assert eligibility.keys() == set(wanted)
    return stocks, rosters, eligibility, source


def input_history(ready, natives):
    coverage = {r["native"]: r["prefix_rows"] + r["extension_rows"] for r in ready["native_summary"]}
    rows = defaultdict(list)
    for role in ("prefix", "monthly_extension"):
        path = checked(ready[role])
        table = pq.read_table(path, columns=COLUMNS, filters=[("permaticker", "in", sorted(natives))],
                              use_threads=False)
        for row in table.to_pylist():
            rows[row["permaticker"]].append(row)
    for native, values in rows.items():
        values.sort(key=lambda r: r["month"])
        assert len(values) == coverage[native]
        assert len({r["month"] for r in values}) == len(values)
        origin = values[0]["first_observed_date"]
        for index, row in enumerate(values, 1):
            assert row["source_observed_month_row"] is True and row["source_daily_rows"] > 0
            assert row["vendor_history_origin"] == origin and row["vendor_observed_month_count"] == index
            assert row["vendor_left_censored"] == (origin == date(1997, 12, 31))
    return {n: {int(r["month"].replace("-", "")): (index, r) for index, r in enumerate(history, 1)}
            for n, history in rows.items()}, coverage


def independent(coverage, match, cutoff):
    if coverage is None:
        return "HELD", "HISTORY_NAMESPACE_NOT_IN_ACCEPTED_PREFIX", None
    if match is None:
        return "SOURCE_NULL", "NO_OBSERVED_TARGET_MONTH", None
    count, endpoint = match
    if to_time(endpoint["assumed_available_at"]) > cutoff:
        return "HELD", "ENDPOINT_AFTER_CUTOFF", None
    if endpoint["vendor_history_origin"] == date(1997, 12, 31):
        return "SOURCE_NULL", "NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED", None
    return "FINITE", "FINITE_VENDOR_OBSERVED_MONTH_COUNT", count


def run():
    if OUT.exists():
        receipt = json.loads((OUT / "receipt.json").read_text())
        assert hash_file(OUT / "raw.jsonl") == receipt["raw_sha256"]
        print(json.dumps(receipt["counts"]))
        return
    version = dict(registry())[SID]["current_version"]
    old_receipt = BASE / "ROOT_ACCEPTANCE.json"
    accepted = json.loads(old_receipt.read_text())
    assert accepted["project_version"] == version and len(accepted["partitions"]) == 64
    independent_receipt = json.loads(checked(accepted["independent_expected"]).read_text())
    manifest = independent_receipt["source_input_acceptance"]
    sources = json.loads(checked(manifest).read_text())
    assert sources["buckets"] == 64 and sources["full_reference_unknowns_preserved"]
    stocks, roster_hashes, qualification, census = rosters()
    results, totals, classifications = {}, Counter(), Counter()
    for bucket, (prepared, published) in enumerate(zip(sources["records"], accepted["partitions"], strict=True)):
        ids = {n for n in stocks if n % 64 == bucket}
        context = json.loads(checked(prepared["ready"]).read_text())
        assert context["bucket"] == prepared["bucket"] == bucket and context["full_reference_membership_preserved_in_scope"]
        history, coverage = input_history(context, ids)
        prior = {}
        with gzip.open(checked(published), "rt") as stream:
            for row in map(json.loads, stream):
                n, period = row["native"], int(row["month"].replace("-", ""))
                if n in ids and period in stocks[n]:
                    key = (n, period)
                    assert key not in prior and row["project_version"] == version and row["source_id"] == SID
                    prior[key] = row
        for n in sorted(ids):
            for p, cutoff in stocks[n].items():
                key = (n, p)
                matched = history.get(n, {}).get(p)
                state, reason, expected = independent(coverage.get(n), matched, cutoff)
                old = prior.get(key)
                reuse = (old is not None and state != "HELD"
                         and (old["state"], old["reason"], old["value"]) == (state, reason, expected))
                if old and state != "HELD":
                    assert reuse and old["prefix_complete"] is True, (bucket, state, reason)
                    assert to_time(old["signal_available_at"]) == cutoff + timedelta(seconds=1)
                    if matched:
                        assert old["target_input_ordinal"] == matched[1]["endpoint_source_row_id"]
                value = old["value"] if reuse else expected
                totals[state] += 1
                classifications["reuse_raw" if reuse else "no_bound_source" if state == "HELD" else "new_cohort_key"] += 1
                latest = max(qualification[key], to_time(matched[1]["assumed_available_at"])) if matched and state != "HELD" else cutoff
                results[key] = {"source_id": SID, "component_id": "raw", "security_id": f"SHARADAR:{n}",
                                "period": str(p), "project_version": version, "raw": value, "state": state,
                                "reason": reason, "reused": reuse, "signal_available_at": cutoff.isoformat(),
                                "latest_input_available_at": latest.isoformat() if state != "HELD" else None,
                                "source_bucket": bucket,
                                "past_observed_months": matched[0] if matched else None}
    assert results.keys() == qualification.keys() and totals.total() == 60 * 400
    with TemporaryDirectory(dir=OUT.parent, prefix=".age-cohort-") as scratch:
        staged = Path(scratch) / "result"
        staged.mkdir()
        with (staged / "raw.jsonl").open("w") as stream:
            for key in sorted(results):
                stream.write(json.dumps(results[key]) + "\n")
        receipt = {"counts": {"keys": len(results), "states": dict(totals), **classifications},
                   "raw_sha256": hash_file(staged / "raw.jsonl"), "roster_hashes": roster_hashes,
                   "formal_output_receipt_sha256": hash_file(old_receipt), "prepared_inputs": manifest,
                   "qualification_source_sha256": hash_file(census),
                   "clock": "modeled next exchange close; actual historical publication unknown"}
        (staged / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        staged.rename(OUT)
    print(json.dumps(receipt["counts"], ensure_ascii=False))


if __name__ == "__main__":
    run()
