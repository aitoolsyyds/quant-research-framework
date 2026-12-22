"""Calculate current-version fiscal sample keys in the Nasdaq 400 worktree."""
import argparse
from collections import Counter
import csv
from datetime import date, timedelta
import gzip
import json
from pathlib import Path
import resource
import subprocess
from tempfile import TemporaryDirectory

import pyarrow as pa

from audit_first_fiscal_reuse import ROOT, calendar, fiscal_raw, hash_file, independent_match, result_key, to_time
from calculation527.catalog import NATIVE, registry
from fiscal_legacy_reuse import MIXED_GROUP, load_reuse
from quant_pilot.price265_workspace import load_module

def production_scope(runtime, full_plans, months, full):
    frozen = {s: spec for s, spec in registry() if spec["family"] == "FISCAL162"}
    sources = {s for s, spec in frozen.items() if spec["route"] == "EXISTING_NATIVE"}
    assert len(frozen) == 162 and len(sources) == 147
    closes = {close for _, close in calendar().values()}
    plans, pins, excluded = {}, {}, {}
    for month in months:
        roster = ROOT / "runs" / f"pilot6-{month}-delayed-v1"
        with (roster / "raw_factors.csv").open(newline="") as stream:
            ids = {row["security_id"] for row in csv.DictReader(stream)}
        assert len(ids) == 400
        with (roster / "receipt.json").open() as stream:
            cutoff = to_time(json.load(stream)["cutoff"])
        original = full_plans[month]
        old_cutoff = to_time(original["decision_at"])
        assert cutoff in closes and old_cutoff == cutoff + timedelta(seconds=1)
        assert not any(cutoff < at <= old_cutoff for at in closes)
        intersection = sorted(ids & set(runtime.sample_by_month[month]) & set(original["targets"]))
        assert intersection, month
        cards = [entry for entry in original["operator_cards"] if entry["source_id"] in sources]
        assert {entry["source_id"] for entry in cards} == sources
        targets = sorted(ids) if full else intersection
        plans[month] = dict(original, decision_at=cutoff.isoformat(), targets=targets,
                            sources=sorted(sources), operator_cards=cards, expected_keys=len(targets) * len(sources),
                            independent_target_ids=intersection)
        pins[month] = hash_file(roster / "raw_factors.csv")
        excluded[month] = len(targets) * (len(frozen) - len(sources))
    return frozen, plans, pins, excluded


def comparison(factory, independent_ready, month, plan, rows, frozen):
    meta = factory.read_pin(independent_ready[month])["months"][month]
    pin = meta["expected_rows"]
    path = Path(pin["path"])
    assert path.stat().st_size == pin["bytes"] and hash_file(path) == pin["sha256"]
    expected = {(sid, src, "raw_exact") for sid in plan["targets"] for src in plan["sources"]}
    sampled = {(sid, src, "raw_exact") for sid in plan["independent_target_ids"] for src in plan["sources"]}
    with gzip.open(path, "rt") as stream:
        oracle = {result_key(row): row for row in map(json.loads, stream) if result_key(row) in sampled}
    assert oracle.keys() == sampled
    observed = set()
    states, checks = Counter(), Counter()
    unresolved_sample_keys = []
    cutoff = to_time(plan["decision_at"])
    for row in rows:
        key = result_key(row)
        assert key in expected and key not in observed
        assert row["project_version"] == frozen[row["source_id"]]["current_version"]
        assert to_time(row["signal_available_at"]) == cutoff and row["origin"] == "REAL"
        assert row.get("actual_available_at") is None and row.get("actual_published_at") is None
        latest = to_time(row.get("latest_input_available_at"))
        assert latest is None or latest <= cutoff
        if key in sampled:
            assert oracle[key]["project_version"] == row["project_version"]
            match = independent_match(row, oracle[key])
            checks[match] += 1
            if match.endswith("difference"):
                unresolved_sample_keys.append(key)
        states[row["state"]] += 1
        observed.add(key)
    assert observed == expected
    assert checks.total() == len(sampled)
    matched = len(sampled) - len(unresolved_sample_keys)
    result = {"keys": len(expected), "statuses": dict(states), "checks": dict(checks),
              "keys_with_independent_arithmetic_or_state": matched,
              "keys_pending_independent_arithmetic_or_state": len(expected) - matched,
              "independent": pin}
    if unresolved_sample_keys:
        result["unresolved_sample_keys"] = sorted(unresolved_sample_keys)
    return result


def verified_pilot_rows(month, plan, roster_sha):
    if month not in {"202501", "202502"}:
        return {}, None
    folder = ROOT / "runs/fiscal-current-cohort-pilot-202501-02"
    receipt = json.loads((folder / "receipt.json").read_text())
    detail = receipt["months"][month]
    assert detail["keys"] == sum(detail["checks"].values())
    assert not any(count for state, count in detail["checks"].items() if state.endswith("difference"))
    assert receipt["roster_sha256"][month] == roster_sha
    assert receipt["research_clock"][month] == plan["decision_at"]
    raw = folder / "raw.jsonl"
    assert hash_file(raw) == receipt["result_sha256"]
    rows = {}
    with raw.open() as stream:
        for row in map(json.loads, stream):
            if row["period_id"] == month:
                rows.setdefault(row["security_id"], []).append(row)
    assert set(rows) <= set(plan["independent_target_ids"])
    assert sum(map(len, rows.values())) == detail["keys"]
    assert all({row["source_id"] for row in group} == set(plan["sources"]) for group in rows.values())
    return rows, {"keys": detail["keys"], "receipt_sha256": hash_file(folder / "receipt.json"),
                  "raw_sha256": receipt["result_sha256"]}


def compute_missing(old, runtime, plan, view, native, mixed_stack, retained):
    if not retained:
        return old.calculate_native(runtime, plan, view, "REAL", native, mixed_stack)
    assert view.query_scope == old.scope_id(plan) and native in plan["targets"]
    missing = {card["source_id"]: card["group"] for card in plan["operator_cards"]
               if card["source_id"] not in retained}
    rows = list(retained.values())
    annual = [sid for sid, group in missing.items() if group == "A_ARY_ONLY"]
    mixed = [sid for sid, group in missing.items() if group == MIXED_GROUP]
    other = [sid for sid, group in missing.items() if group not in {"A_ARY_ONLY", MIXED_GROUP}]
    request = lambda sources: dict(plan, targets=[native], sources=sources)
    emit = lambda security, result: rows.extend(result)
    d92 = runtime.provider.d92
    if annual:
        current = to_time(plan["decision_at"])
        annual_view = old.annual_view(runtime.stack, view, native, current)
        d92.calculate_pool(request(annual), runtime.stack, annual_view, "REAL", emit)
    if mixed:
        assert len(mixed) == 8
        runtime.mixed.calculate_mixed(request(mixed), mixed_stack, view, "REAL", emit, d92)
    if other:
        d92.calculate_pool(request(other), runtime.stack, view, "REAL", emit)
    assert len(rows) == len(plan["sources"]) and {row["source_id"] for row in rows} == set(plan["sources"])
    return rows


def fiscal_rows(month, plan, previous, legacy, batch, old, runtime, shared, mixed):
    for index, native in enumerate(plan["targets"], 1):
        if native in previous:
            yield from previous[native]
        else:
            retained = legacy.get(native, {})
            if len(retained) == len(plan["sources"]):
                yield from retained.values()
            else:
                view = batch.month_view(old, plan, shared, native)
                yield from compute_missing(old, runtime, plan, view, native, mixed, retained)
        if index % 100 == 0:
            print(json.dumps({"month": month, "computed_securities": index}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--full-202503", action="store_true")
    selection.add_argument("--full-month", metavar="YYYYMM")
    args = parser.parse_args()
    full = args.full_month or ("202503" if args.full_202503 else None)
    if full:
        year, month = int(full[:4]), int(full[4:])
        selected = date(year, month, 1)
        assert date(2021, 1, 1) <= selected <= date(2025, 12, 1) and selected.strftime("%Y%m") == full
        neighbor = date(year, month + 1 if month < 12 else 11, 1).strftime("%Y%m")
        months, controls = (full,), tuple(sorted((full, neighbor)))
    else:
        months = controls = ("202501", "202502")
    out = ROOT / "runs" / (f"fiscal-current-cohort-{full}" if full else "fiscal-current-cohort-pilot-202501-02")
    if out.exists():
        receipt = json.loads((out / "receipt.json").read_text())
        assert hash_file(fiscal_raw(out)) == receipt["result_sha256"]
        print(json.dumps({"reused": True, "months": receipt["months"]}, ensure_ascii=False))
        return
    pressure = int(subprocess.check_output(["sysctl", "-n", "kern.memorystatus_vm_pressure_level"]))
    if pressure > 1:
        raise SystemExit("Resume fiscal pilot when memory pressure is normal")
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    path = NATIVE.parent / "D_财报通用二月批次配置工厂_v117/factory.py"
    factory = load_module("_local_fiscal_factory", path)
    batch, old, runtime, full_plans, _, authority = factory.controls(controls)
    frozen, plans, rosters, excluded = production_scope(runtime, full_plans, months, bool(full))
    pilot = {month: verified_pilot_rows(month, plan, rosters[month]) for month, plan in plans.items()} if full else {}
    ready = authority["independent_ready"]
    legacy, legacy_evidence = {}, None
    if full and full.startswith("2021"):
        sample = factory.read_pin(ready[full])["months"][full]["expected_rows"]
        legacy, legacy_evidence = load_reuse(full, plans[full], frozen, runtime.codec, sample)
        print(json.dumps({"stage": "accepted_old_values", "keys": legacy_evidence["keys"]}), flush=True)
    events = Counter()
    d92 = runtime.provider.d92
    def count(event):
        events[event["event"]] += 1
    reader = d92.PreparedReader(runtime.pins, count, old.CAPS["prepared_bytes"])
    print(json.dumps({"stage": "approved_prepared_input", "overlap": {m: len(p["targets"]) for m,p in plans.items()}}),
          flush=True)
    shared = (old.prepare(runtime, plans[months[0]], reader, "REAL", old.CAPS["rss_bytes"])
              if full else batch.prepare(old, runtime, plans, reader, "REAL"))
    assert len(reader.seen) == len(runtime.pins) and reader.bytes == sum(p["bytes"] for p in runtime.pins)
    mixed = old.mixed_stack(runtime)
    reuse_evidence = {}
    checks = {}
    with TemporaryDirectory(dir=out.parent, prefix=".fiscal-pilot-") as scratch:
        staged = Path(scratch) / "result"
        staged.mkdir()
        result_file = staged / ("raw.jsonl.gz" if full else "raw.jsonl")
        destination = gzip.open(result_file, "wb", compresslevel=3) if full else result_file.open("wb")
        with destination as stream:
            def write_rows(rows):
                for row in rows:
                    stream.write(d92.jsonline(row))
                    yield row

            for month, plan in plans.items():
                reused, reuse = pilot.get(month, ({}, None))
                if reuse is not None:
                    reuse_evidence[month] = reuse
                rows = fiscal_rows(month, plan, reused, legacy, batch, old, runtime, shared, mixed)
                checks[month] = comparison(factory, ready, month, plan, write_rows(rows), frozen)
        receipt = {"months": checks, "roster_sha256": rosters, "excluded_changed_keys": excluded,
                   "research_clock": {m: p["decision_at"] for m,p in plans.items()},
                   "old_decision_clock": {m: full_plans[m]["decision_at"] for m in months},
                   "prepared_objects": len(reader.seen), "prepared_bytes": reader.bytes,
                   "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                   "events": dict(events), "result_sha256": hash_file(result_file),
                   "release": "retrospective assumed filing clock; historical actual publication unknown"}
        if reuse_evidence:
            receipt["verified_pilot_reuse"] = reuse_evidence
        if legacy_evidence is not None:
            receipt["verified_legacy_reuse"] = legacy_evidence
        (staged / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        staged.rename(out)
    summary = {m: {k: v for k, v in detail.items() if k != "unresolved_sample_keys"} for m, detail in checks.items()}
    print(json.dumps({"months": summary, "excluded": excluded, "rss": receipt["peak_rss_bytes"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
