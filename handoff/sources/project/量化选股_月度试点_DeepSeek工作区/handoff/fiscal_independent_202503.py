"""Independently verify unsampled fiscal outputs for one cohort month."""
import argparse
import ast
from collections import Counter
from contextlib import closing
import csv
from datetime import timedelta
import gzip
import json
from pathlib import Path
import subprocess

from audit_first_fiscal_reuse import (ROOT, calendar, fiscal_raw, hash_file, independent_match,
                                     open_fiscal_raw, result_key, to_time)
from calculation527.catalog import NATIVE, registry
from quant_pilot.price265_workspace import load_module

MONTH = "202503"
BASE = ROOT / "runs" / f"fiscal-independent-cohort-{MONTH}"
PRODUCER = ROOT / "runs" / f"fiscal-current-cohort-{MONTH}"
ORACLE = BASE / "oracle-source-clock"


def checked(pin):
    path = Path(pin["path"])
    assert path.stat().st_size == pin["bytes"] and hash_file(path) == pin["sha256"]
    return path


def cohort():
    folder = ROOT / "runs" / f"pilot6-{MONTH}-delayed-v1"
    r = json.loads((folder / "receipt.json").read_text())
    raw = folder / "raw_factors.csv"
    assert hash_file(raw) == r["values_sha256"]
    with raw.open(newline="") as stream:
        ids = {row["security_id"] for row in csv.DictReader(stream)}
    assert len(ids) == 400
    return r["cutoff"], ids, r["values_sha256"]


def build_oracle():
    stage = NATIVE.parent
    bootstrap_path = stage / "C_财报162逐年独立预期通用适配_v118/launch.py"
    ready = json.loads((bootstrap_path.parent / f"runs/year_{MONTH[:4]}_v1/READY.json").read_text())
    checked(ready["inputs"]["code_ready"])
    checked(ready["inputs"]["release"])
    manifest = json.loads((bootstrap_path.parent / "delivery_manifest.json").read_text())
    assert checked(manifest["members"]["launch.py"]) == bootstrap_path
    bootstrap = load_module("_fiscal_cohort_independent_bootstrap", bootstrap_path)
    engine = bootstrap.base()
    hist = engine.load(engine.HIST, "_fiscal_cohort_historical")
    authority, _, all_cards, parts, pins, _, flows = hist.scope()
    mods = hist.modules()
    carrier = engine.load(engine.CARRIER, "_fiscal_cohort_immutable_carrier")
    cutoff, targets, roster_sha = cohort()
    archive_cutoff = to_time(cutoff)
    original_cutoff = to_time(ready["months"][MONTH]["decision_at"])
    assert original_cutoff == archive_cutoff + timedelta(seconds=1)
    closes = {close for _, close in calendar().values()}
    assert archive_cutoff in closes and not any(archive_cutoff < t <= original_cutoff for t in closes)
    with gzip.open(checked(ready["months"][MONTH]["expected_rows"]), "rt") as stream:
        sampled = {row["security_id"] for row in map(json.loads, stream)}
    todo = targets - sampled
    assert len(sampled) == 18 and len(todo) + len(targets & sampled) == 400
    specs = dict(registry())
    cards = [c for c in all_cards if specs[c["source_id"]]["route"] == "EXISTING_NATIVE"]
    assert len(cards) == 147 and all(c["project_version"] == specs[c["source_id"]]["current_version"] for c in cards)
    keys = {(n, c["source_id"], MONTH, "raw_exact") for n in todo for c in cards}
    scopes = {MONTH: {"natives": sorted(todo), "cutoff": original_cutoff.isoformat(), "keys": keys,
                      "c110_tab_key_sha256": engine.key_digest(keys)}}
    data_dir = BASE / "carrier"
    carrier_ready = data_dir / "CARRIER_READY.json"
    if not carrier_ready.exists():
        reference = pins[0]
        raw = carrier.P_PATH.read_bytes()
        assert carrier.sha(raw) == carrier.P_SHA
        builder = carrier.frozen_prepare(raw)
        carrier.build(data_dir, "REAL", todo, parts, reference, pins, carrier.LIMITS, builder,
                      authority["prepared_once_bytes"],
                      {"project": "isolated historical Nasdaq 400", "roster_sha256": roster_sha})
    carrier_pin = carrier.manifest_pin(carrier_ready)
    overlap_evidence = install_annual_overlap(mods[4])
    with closing(carrier.Carrier(carrier_pin, "REAL")) as data:
        assert set(data.doc["targets"]) == todo
        return engine.calculate(ORACLE, data, scopes, hist, cards, mods, flows, "REAL",
                                {"carrier_ready": carrier_pin, "independent_formulas": mods[-1],
                                 "target_archive_cutoff": cutoff, "no_modeled_close_in_boundary": True,
                                 "annual_overlap_rule": overlap_evidence,
                                 "verified_samples_retained": len(targets & sampled) * len(cards)})


def recheck_legacy_sample(keys, legacy_pin):
    """Evaluate only the keys on which the earlier sample and producer differed."""
    launch = NATIVE.parent / "C_财报162逐年独立预期通用适配_v118/launch.py"
    manifest = json.loads(launch.with_name("delivery_manifest.json").read_text())
    assert checked(manifest["members"]["launch.py"]) == launch
    year = json.loads((launch.parent / f"runs/year_{MONTH[:4]}_v1/READY.json").read_text())
    assert year["months"][MONTH]["expected_rows"] == legacy_pin
    checked(legacy_pin)
    carrier_pin = year["inputs"]["carrier_ready"]
    checked(carrier_pin)
    engine = load_module("_fiscal_sample_oracle_bootstrap", launch).base()
    hist = engine.load(engine.HIST, "_fiscal_sample_oracle_historical")
    _, _, all_cards, _, _, _, flows = hist.scope()
    mods = hist.modules()
    _, ref, _, _, mixed, _ = mods
    install_annual_overlap(mixed)
    cards = {c["source_id"]: c for c in all_cards}
    oracle = hist.AtDate(mods, list(cards.values()), flows)
    carrier = engine.load(engine.CARRIER, "_fiscal_sample_oracle_carrier")
    by_native = {}
    for key in keys:
        by_native.setdefault(key[0], []).append(key)
    cutoff = to_time(year["months"][MONTH]["decision_at"])
    with closing(carrier.Carrier(carrier_pin, "REAL")) as data:
        assert by_native.keys() <= set(data.doc["targets"])
        jkp_ref, osap_ref = ref.Reference(data.reference), mixed.O.Reference(data.reference)
        for native, group in by_native.items():
            context = oracle.context(native, MONTH, cutoff, tuple(data.records(native)), jkp_ref, osap_ref)
            for key in group:
                row = oracle.answer(context, cards[key[1]])
                assert result_key(row) == key
                yield row
            oracle.cross_views.clear()


def verify(oracle):
    producer_receipt = json.loads((PRODUCER / "receipt.json").read_text())
    producer = fiscal_raw(PRODUCER)
    assert hash_file(producer) == producer_receipt["result_sha256"]
    fields = ("source_id", "signal_available_at", "project_version", "latest_input_available_at", "state", "raw_exact")
    with open_fiscal_raw(producer) as stream:
        produced = {result_key(row): {k: row[k] for k in fields} for row in map(json.loads, stream)}
    remaining = oracle["months"][MONTH]["keys"]
    counts = Counter()
    differences = Counter()
    unresolved = []
    seen = set()
    month_receipt = producer_receipt["months"][MONTH]
    pending_sample = {tuple(k) for k in month_receipt.get("unresolved_sample_keys", ())}

    def compare(rows):
        for row in rows:
            key = result_key(row)
            assert key not in seen
            seen.add(key)
            actual = produced[key]
            cutoff = to_time(actual["signal_available_at"])
            assert to_time(row["signal_available_at"]) == cutoff + timedelta(seconds=1)
            assert row["project_version"] == actual["project_version"]
            latest = to_time(row.get("latest_input_available_at"))
            outcome = "cutoff_difference" if latest is not None and latest > cutoff else independent_match(actual, row)
            counts[outcome] += 1
            if outcome.endswith("difference"):
                differences[row["source_id"], outcome] += 1
                unresolved.append({k: row[k] for k in ("security_id", "source_id", "component_id", "period_id")})
                unresolved[-1]["outcome"] = outcome
    with gzip.open(checked(oracle["months"][MONTH]["expected_rows"]), "rt") as stream:
        compare(map(json.loads, stream))
    assert len(seen) == remaining and seen.isdisjoint(pending_sample)
    if pending_sample:
        compare(recheck_legacy_sample(pending_sample, month_receipt["independent"]))
    prior = month_receipt["keys_with_independent_arithmetic_or_state"]
    assert len(seen) == remaining + len(pending_sample) and len(seen) + prior == len(produced)
    summary = {"compared": len(seen), "previously_compared": prior, "counts": dict(counts),
               "differences": {f"{s}:{r}": n for (s, r), n in differences.items()},
               "production_sha256": producer_receipt["result_sha256"],
               "oracle": oracle["months"][MONTH]["expected_rows"],
               "oracle_annual_overlap_rule": oracle.get("inputs", {}).get("annual_overlap_rule"),
               "proven_keys": prior + len(seen) - differences.total()}
    if pending_sample:
        summary["legacy_sample_keys_rechecked"] = len(pending_sample)
    mismatch_stage = BASE / ".unresolved.tmp"
    mismatch_stage.write_text(json.dumps(unresolved, ensure_ascii=False, indent=2) + "\n")
    mismatch_stage.replace(BASE / "unresolved.json")
    staged = BASE / ".comparison.tmp"
    staged.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
    staged.replace(BASE / "comparison.json")
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    return int(bool(differences))


def install_annual_overlap(mixed):
    path = (NATIVE.parents[2] / "数据备份/OSAP_2026.10/公式源码/解压源码/"
            "CrossSection-9f053398c4995651d822e90d81526d0644c6f3e5/Signals/pyCode/"
            "DataDownloads/CompustatAnnual.py")
    authority_hash = "231343c3f9d54c88d4fbc303b28556571e07e09f778134519f5d45595b68701d"
    assert hash_file(path) == authority_hash
    old_grid = mixed.O.month_grid

    def latest_report_grid(reports, target):
        grid = {}
        for report_month in sorted(reports):
            for month in range(report_month + 6, min(report_month + 18, target + 1)):
                grid[month] = reports[report_month]
        return grid

    assert old_grid({100: "older", 107: "newer"}, 117)[114] == "older"
    assert latest_report_grid({100: "older", 107: "newer"}, 117)[114] == "newer"
    mixed.O.month_grid = latest_report_grid
    original = Path(mixed.__file__).read_text()
    node, = [n for n in ast.parse(original).body if isinstance(n, ast.FunctionDef) and n.name == "projected"]
    code = ast.get_source_segment(original, node)
    assert code.count("for (dim,rp),item in reports.items():") == code.count("grid.setdefault(m,{}).setdefault(f,cell)") == 1
    code = code.replace("for (dim,rp),item in reports.items():", "for (dim,rp),item in sorted(reports.items()):")
    code = code.replace("grid.setdefault(m,{}).setdefault(f,cell)", "grid.setdefault(m,{})[f]=cell")
    exec(compile(code, str(mixed.__file__) + ":latest_overlapping_report", "exec"), vars(mixed))
    return {"authority_sha256": authority_hash, "authority_path": str(path),
            "policy": "latest report date for overlapping annual report windows"}


def repair_annual_overlap():
    """Recheck only keys affected by competing annual report windows."""
    launch = NATIVE.parent / "C_财报162逐年独立预期通用适配_v118/launch.py"
    manifest = json.loads(launch.with_name("delivery_manifest.json").read_text())
    assert checked(manifest["members"]["launch.py"]) == launch
    engine = load_module("_fiscal_annual_overlap_bootstrap", launch).base()
    hist = engine.load(engine.HIST, "_fiscal_annual_overlap_historical")
    _, _, cards, _, _, _, flows = hist.scope()
    mods = hist.modules()
    carrier = engine.load(engine.CARRIER, "_fiscal_annual_overlap_carrier")
    _, ref, _, _, mixed, _ = mods
    authority = install_annual_overlap(mixed)

    comparison = json.loads((BASE / "comparison.json").read_text())
    evidence = BASE / "unresolved.json"
    if not evidence.exists() and MONTH == "202503":
        evidence = BASE / "unresolved-45.json"
    ledger = json.loads(evidence.read_text())
    forced = {result_key(row) for row in ledger}
    producer = fiscal_raw(PRODUCER)
    assert hash_file(producer) == comparison["production_sha256"]
    with open_fiscal_raw(producer) as stream:
        actual = {result_key(r): r for r in map(json.loads, stream) if r["source_id"].startswith("OSAP:")}
    with gzip.open(checked(comparison["oracle"]), "rt") as stream:
        baseline = {result_key(r): r for r in map(json.loads, stream) if r["source_id"].startswith("OSAP:")}
    cards = [c for c in cards if c["source_id"] in {k[1] for k in baseline}]
    indexed = {c["source_id"]: c for c in cards}
    oracle = hist.AtDate(mods, cards, flows)
    ready = BASE / "carrier/CARRIER_READY.json"
    rechecked = set()
    differences = []
    statuses = Counter()
    with closing(carrier.Carrier(carrier.manifest_pin(ready), "REAL")) as data:
        jkp_ref, osap_ref = ref.Reference(data.reference), mixed.O.Reference(data.reference)
        by_native = {}
        for key in baseline:
            by_native.setdefault(key[0], []).append(key)
        for n, keys in by_native.items():
            example = baseline[keys[0]]
            cutoff = to_time(example["signal_available_at"])
            context = oracle.context(n, MONTH, cutoff, tuple(data.records(n)), jkp_ref, osap_ref)
            overlap = {m for m, count in Counter(
                t for end in context["reports"] for t in range(end + 6, end + 18)).items() if count > 1}
            for key in keys:
                lag_months = {context["target"] - item["requested_calendar_lag"]
                              for row in (actual[key], baseline[key]) for item in row.get("used", [])
                              if item.get("dimension") == "ARY" and type(item.get("requested_calendar_lag")) is int}
                if key not in forced and not overlap.intersection(lag_months):
                    continue
                corrected = oracle.answer(context, indexed[key[1]])
                r = actual[key]
                assert result_key(corrected) == key and corrected["project_version"] == r["project_version"]
                assert to_time(corrected["signal_available_at"]) == to_time(r["signal_available_at"]) + timedelta(seconds=1)
                latest = to_time(corrected.get("latest_input_available_at"))
                match = ("cutoff_difference" if latest is not None and latest > to_time(r["signal_available_at"])
                         else independent_match(r, corrected))
                rechecked.add(key)
                statuses[match] += 1
                if match.endswith("difference"):
                    differences.append({"security_id": key[0], "source_id": key[1], "component_id": key[2],
                                        "outcome": match})
            oracle.cross_views.clear()
    assert forced <= rechecked
    receipt = {"rechecked": len(rechecked), "original_mismatched_keys_rechecked": len(forced),
               "states": dict(statuses), "unresolved": differences, "producer_sha256": comparison["production_sha256"],
               "prior_comparison_sha256": hash_file(BASE / "comparison.json"),
               **authority}
    stage = BASE / "annual-overlap.tmp"
    stage.write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
    stage.replace(BASE / "annual-overlap.json")
    print(json.dumps({k:v for k,v in receipt.items() if k != "unresolved"}), flush=True)
    return int(bool(differences))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--period", default=MONTH, metavar="YYYYMM")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--repair-overlap", action="store_true")
    modes.add_argument("--prepare-only", action="store_true")
    args = parser.parse_args()
    if len(args.period) != 6 or not args.period.isascii() or not args.period.isdigit() or not (
            2021 <= int(args.period[:4]) <= 2025 and 1 <= int(args.period[-2:]) <= 12):
        parser.error("choose a valid month in 2021–2025")
    MONTH = args.period
    BASE = ROOT / "runs" / f"fiscal-independent-cohort-{MONTH}"
    PRODUCER = ROOT / "runs" / f"fiscal-current-cohort-{MONTH}"
    ORACLE = BASE / "oracle-source-clock"
    if int(subprocess.check_output(["sysctl", "-n", "kern.memorystatus_vm_pressure_level"])) > 1:
        raise SystemExit("Resume the fiscal independent path when memory pressure is normal")
    BASE.mkdir(exist_ok=True)
    if args.repair_overlap:
        raise SystemExit(repair_annual_overlap())
    ready = ORACLE / "READY.json"
    result = json.loads(ready.read_text()) if ready.exists() else build_oracle()
    if args.prepare_only:
        expected = result["months"][MONTH]
        checked(expected["expected_rows"])
        print(json.dumps({"period": MONTH, "expected_rows": expected["keys"],
                          "receipt": str(ready.relative_to(ROOT))}), flush=True)
        raise SystemExit(0)
    raise SystemExit(verify(result))
