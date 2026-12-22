"""Reconcile current-version daily price groups across all 60 archive months."""
import argparse
from collections import Counter
import csv
from itertools import product
import json

import price8_first_batch as batches
from calculation527.catalog import registry
from quant_pilot import pilot_inputs as inputs


def aggregate(include_ratios, shared_only, ohlcv_only, fixed_only):
    if shared_only or ohlcv_only or fixed_only:
        batches.configure(False, shared_full=shared_only, ohlcv_full=ohlcv_only, fixed_full=fixed_only)
        folders = [(batches.OUTPUT, batches.build_jobs())]
    else:
        batches.configure(False, closed_full=True)
        full = batches.OUTPUT
        full_jobs = batches.build_jobs()
        batches.configure(False, closed_pilot=True)
        pilot = batches.OUTPUT
        folders = [(full, full_jobs), (pilot, batches.build_jobs())]
    specs = {s: r for s, r in registry() if s in batches.SOURCES}
    assert len(specs) == (3 if fixed_only else 15 if ohlcv_only else 12 if shared_only else 8)
    ratios = {"TALIB::ROCP", "TALIB::ROCR", "TALIB::ROCR100"}
    if include_ratios:
        batches.configure(False, ratio_full=True)
        folders.append((batches.OUTPUT, batches.build_jobs()))
    sessions = sorted(inputs.calendar())
    delivery = {d.isoformat(): at.isoformat()
                for d, at in inputs.delivery_index(sessions, inputs.calendar()).items()}
    days = {}
    for date in sessions:
        days.setdefault(date.isoformat()[:7], []).append(date.isoformat())
    totals = Counter()
    months = {}
    excluded = Counter()
    for folder, jobs in folders:
        summary = json.loads((folder / "summary.json").read_text())
        assert summary["existing_ledgers_unchanged"] and summary["verified_shards"] == len(jobs)
        assert len(summary["jobs"]) == len(jobs)
        batches.OUTPUT = folder
        for job in jobs:
            receipt = batches.read_verified(job)
            period = job["month"]
            ids, by_status = months.setdefault(period, ({}, Counter()))
            assert 0 < len(job["ids"]) <= 100 if fixed_only else len(job["ids"]) == 100
            sources = set(job["sources"]) if folder.name.startswith("price3-ratio-current") else set(job["sources"]) - ratios
            for source in sources:
                scope = ids.setdefault(source, set())
                assert scope.isdisjoint(job["ids"])
                scope.update(job["ids"])
            expected = {(source, component, security, day)
                        for source in job["sources"]
                        for component, security, day in product(
                            specs[source]["components"], (f"SHARADAR:{i}" for i in job["ids"]), days[period])}
            states = Counter()
            current_states = Counter()
            with (folder / job["name"] / "raw.csv").open(newline="") as stream:
                for row in csv.DictReader(stream):
                    key = (row["source_id"], row["component_id"], row["security_id"], row["session_date"])
                    spec = specs[key[0]]
                    assert delivery[key[3]] == row["signal_available_at"]
                    expected.remove(key)
                    state = "finite" if row["status"] == "FINITE" else "unavailable"
                    states[state] += 1
                    if key[0] in sources:
                        assert spec["current_version"] == row["project_version"]
                        current_states[state] += 1
                    else:
                        assert spec["prior_version"] == row["project_version"]
                        excluded[key[0]] += 1
            assert not expected and states.total() == receipt["keys"]
            assert all(states[k] == receipt[k] for k in ("finite", "unavailable"))
            by_status.update(current_states)
    assert len(months) == 60 and sum(len(days[m]) for m in months) == 1255
    verified_sources = set(specs) if include_ratios or shared_only or ohlcv_only or fixed_only else set(specs) - ratios
    components = sum(len(specs[s]["components"]) for s in verified_sources)
    for month, (ids, states) in months.items():
        assert set(ids) == verified_sources and all(len(v) == 400 for v in ids.values())
        assert states.total() == len(days[month]) * 400 * components
        totals.update(states)
    return {"release": "archive diagnostic; original four-hour availability pending",
            "sources": sorted(verified_sources), "shards": sum(len(jobs) for _, jobs in folders),
            "superseded_old_version_keys": dict(excluded),
            "securities_per_month": 400, "target_trading_days": 1255, "components": components,
            "totals": {**totals, "keys": totals.total()},
            "months": {m: dict(months[m][1]) for m in sorted(months)}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--include-current-ratios", action="store_true")
    modes.add_argument("--shared-12", action="store_true")
    modes.add_argument("--ohlcv-15", action="store_true")
    modes.add_argument("--fixed-3", action="store_true")
    args = parser.parse_args()
    result = aggregate(args.include_current_ratios, args.shared_12, args.ohlcv_15, args.fixed_3)
    name = ("固定起算三项日频400股诊断总对账.json" if args.fixed_3 else
            "第五组日频400股诊断总对账.json" if args.ohlcv_15 else
            "第四组日频400股诊断总对账.json" if args.shared_12 else
            "第三组日频400股诊断总对账.json" if args.include_current_ratios else "第三组日频现行五项对账.json")
    batches.json_write(batches.WORKSPACE / "handoff" / name, result)
    print(json.dumps(result["totals"]))
