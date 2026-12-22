"""Assemble and reconcile a month's independently checked 162 fiscal indicators."""

import argparse
from collections import Counter, defaultdict
import csv
import gzip
from itertools import groupby
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from audit_first_fiscal_reuse import ROOT, fiscal_raw, hash_file, open_fiscal_raw, result_key
from calculation527.catalog import registry

def iter_rows(folder, digest):
    raw = fiscal_raw(folder)
    assert hash_file(raw) == digest
    with open_fiscal_raw(raw) as stream:
        yield from map(json.loads, stream)


def read_rows(folder, digest):
    result = {}
    for row in iter_rows(folder, digest):
        key = result_key(row)
        assert key not in result
        result[key] = row
    return result


def merge_month(main, production_hash, revised, specs, targets, cutoff, period, stream):
    corrected = {sid for sid, spec in specs.items() if spec["route"] == "CURRENT_CORRECTION"}
    assert len(corrected) == 15
    unchanged = specs.keys() - corrected
    revised_by_security = defaultdict(dict)
    for key, row in revised.items():
        revised_by_security[key[0]][key] = row
    assert revised_by_security.keys() == targets

    counts = Counter()
    observed = set()
    for native, group in groupby(iter_rows(main, production_hash), key=lambda row: row["security_id"]):
        assert native in targets and native not in observed
        observed.add(native)
        rows = {}
        for row in group:
            key = result_key(row)
            assert key not in rows
            rows[key] = row
        assert rows.keys() == {(native, sid, "raw_exact") for sid in unchanged}
        correction = revised_by_security.pop(native)
        assert correction.keys() == {(native, sid, "raw_exact") for sid in corrected}
        rows.update(correction)
        for key, row in sorted(rows.items()):
            sid = key[1]
            assert row["project_version"] == specs[sid]["current_version"] and row["period_id"] == period
            assert row["signal_available_at"] == cutoff
            assert (row["raw_exact"] is not None) == (row["state"] == "FINITE")
            assert row["actual_available_at"] is None and row["actual_published_at"] is None
            counts[row["state"]] += 1
            if stream is not None:
                stream.write(json.dumps(row, ensure_ascii=False) + "\n")
    assert observed == targets and not revised_by_security and counts.total() == 64800
    return counts


def run(period):
    out = ROOT / "runs" / f"fiscal-162-complete-{period}"
    main = ROOT / "runs" / f"fiscal-current-cohort-{period}"
    changed = ROOT / "runs" / f"fiscal-revised-cohort-{period}"
    independent = ROOT / "runs" / f"fiscal-independent-cohort-{period}"
    unchanged_receipt = json.loads((main / "receipt.json").read_text())
    prior = json.loads((independent / "comparison.json").read_text())
    assert prior["production_sha256"] == unchanged_receipt["result_sha256"]
    if period == "202503":
        overlap = json.loads((independent / "annual-overlap.json").read_text())
        assert overlap["producer_sha256"] == prior["production_sha256"]
        assert overlap["prior_comparison_sha256"] == hash_file(independent / "comparison.json")
        assert not overlap["unresolved"] and prior["proven_keys"] + overlap["original_mismatched_keys_rechecked"] == 58800
    else:
        assert prior["proven_keys"] == 58800 and not prior["differences"]
    changed_receipt = json.loads((changed / "receipt.json").read_text())
    revised = read_rows(changed, changed_receipt["sha256"])
    assert len(revised) == 6000
    check_path = changed / "independent.json"
    checks = [json.loads(check_path.read_text())]
    applied_kinds = []
    for kind in ("repair", "repair-v2", "repair-v3"):
        if not checks[-1]["unresolved"]:
            break
        check_path = changed / f"independent-{kind}.json"
        checks.append(json.loads(check_path.read_text()))
        applied_kinds.append(kind)
    assert all(check["source_values"] == changed_receipt["sha256"] and check["keys"] == 6000 for check in checks)
    assert all(a["covered"] == b["previously_covered"] and len(a["unresolved"]) == b["retried"]
               for a,b in zip(checks[:-1], checks[1:], strict=True))
    assert checks[-1]["covered"] == 6000 and not checks[-1]["unresolved"]
    observed = set()
    for before, after, kind in zip(checks[:-1], checks[1:], applied_kinds, strict=True):
        if after["repair_values_sha256"] is None:
            continue
        overlay = read_rows(ROOT / "runs" / f"fiscal-revised-{kind}-{period}", after["repair_values_sha256"])
        pending = {(r["security_id"], r["source_id"], r.get("component_id", "raw_exact"))
                   for r in before["unresolved"]}
        assert overlay.keys() <= revised.keys() and overlay.keys() <= pending
        observed.update(overlay)
        revised.update(overlay)
    specs = {s: r for s,r in registry() if r["family"] == "FISCAL162"}
    roster = ROOT / "runs" / f"pilot6-{period}-delayed-v1/raw_factors.csv"
    digest = hash_file(roster)
    assert digest == unchanged_receipt["roster_sha256"][period] == changed_receipt["roster_sha256"]
    with roster.open(newline="") as stream:
        ids = {row["security_id"] for row in csv.DictReader(stream)}
    assert len(ids) == 400 and len(specs) == 162
    cutoff = unchanged_receipt["research_clock"][period]
    receipt = {"targets": len(ids), "indicators": len(specs), "overlay_keys": len(observed),
               "period": period, "roster_sha256": digest, "archive_cutoff": cutoff,
               "actual_historical_publication_verified": False,
               "independent_unchanged_receipt": hash_file(independent / "comparison.json"),
               "independent_current_revised_receipt": hash_file(check_path)}
    with TemporaryDirectory(dir=out.parent, prefix=".fiscal-complete-") as scratch:
        stage = Path(scratch) / "result"
        stage.mkdir()
        existing = out.exists()
        result_file = fiscal_raw(out) if existing else stage / "raw.jsonl.gz"
        if existing:
            counts = merge_month(main, prior["production_sha256"], revised, specs, ids, cutoff, period, None)
        else:
            with gzip.open(result_file, "wt", encoding="utf-8", compresslevel=3) as stream:
                counts = merge_month(main, prior["production_sha256"], revised, specs, ids, cutoff, period, stream)
        receipt.update(keys=counts.total(), independent_keys=counts.total(), states=dict(counts),
                       raw_sha256=hash_file(result_file))
        if existing:
            assert json.loads((out / "receipt.json").read_text()) == receipt
        else:
            (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
            stage.rename(out)
    print(json.dumps(receipt))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--period", default="202503")
    args = parser.parse_args()
    if len(args.period) != 6 or not args.period.isdecimal() or not 1 <= int(args.period[4:]) <= 12:
        parser.error("--period must use YYYYMM format")
    run(args.period)
