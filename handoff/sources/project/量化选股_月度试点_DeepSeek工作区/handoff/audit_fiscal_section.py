"""Index the 60 fiscal cohorts and extract exact unresolved keys without recomputing values."""

import argparse
from collections import Counter
import csv
import gzip
import json
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory

from audit_first_fiscal_reuse import ROOT, fiscal_raw, hash_file, open_fiscal_raw, result_key, to_time
from calculation527.catalog import registry


def audit_month(period, source_versions, committed, destination):
    receipt = committed / "receipt.json"
    receipt_digest = hash_file(receipt)
    report = json.loads(receipt.read_bytes())
    raw = fiscal_raw(committed)
    assert report["raw_sha256"] == hash_file(raw)
    assert report["period"] == period and report["independent_keys"] == report["keys"] == 64800
    assert report["targets"] == 400 and report["indicators"] == 162
    independent = ROOT / "runs" / f"fiscal-independent-cohort-{period}/comparison.json"
    assert hash_file(independent) == report["independent_unchanged_receipt"]
    revised = ROOT / "runs" / f"fiscal-revised-cohort-{period}"
    assert any(hash_file(path) == report["independent_current_revised_receipt"]
               for path in revised.glob("independent*.json"))

    roster = ROOT / "runs" / f"pilot6-{period}-delayed-v1"
    targets_file = roster / "raw_factors.csv"
    assert report["roster_sha256"] == hash_file(targets_file)
    roster_receipt = json.loads((roster / "receipt.json").read_bytes())
    cutoff = to_time(roster_receipt["cutoff"])
    assert cutoff == to_time(report["archive_cutoff"])
    with targets_file.open(newline="", encoding="utf-8") as stream:
        targets = {r["security_id"] for r in csv.DictReader(stream)}
    assert len(targets) == 400

    seen, states, causes = set(), Counter(), Counter()
    with TemporaryDirectory(prefix=".fiscal-audit-", dir=destination.parent) as temp:
        stage = Path(temp) / "result"
        stage.mkdir()
        pending = stage / "pending.jsonl.gz"
        with open_fiscal_raw(raw) as source, gzip.open(pending, "wt", encoding="utf-8", compresslevel=3) as sink:
            for row in map(json.loads, source):
                key = result_key(row)
                native, sid, component = key
                assert key not in seen and native in targets and component == "raw_exact"
                assert row["project_version"] == source_versions[sid] and row["period_id"] == period
                assert to_time(row["signal_available_at"]) == cutoff
                assert row["actual_available_at"] is None and row["actual_published_at"] is None
                state = row["state"]
                assert state in {"FINITE", "SOURCE_NULL", "HELD"}
                assert (row["raw_exact"] is not None) == (state == "FINITE")
                latest = to_time(row.get("latest_input_available_at"))
                assert state == "HELD" or latest is None or latest <= cutoff
                seen.add(key)
                states[state] += 1
                if state == "HELD":
                    reason = row.get("reason") or "NATIVE_UNCLASSIFIED_HOLD"
                    causes[reason.split(":", 1)[0]] += 1
                    item = {"period": period, "security_id": native, "source_id": sid, "component_id": component,
                            "reason": reason, "follow_up": "VERIFY_REPORT_COVERAGE_FIELDS_OR_ARCHIVE_AVAILABILITY"}
                    sink.write(json.dumps(item, ensure_ascii=False) + "\n")
        assert len(seen) == len(targets) * len(source_versions) and states == report["states"]
        assert causes.total() == states["HELD"]
        audit = {"period": period, "states": dict(states), "pending_reasons": dict(causes),
                 "evidence": str(receipt.relative_to(ROOT)), "receipt_sha256": receipt_digest,
                 "source_raw_sha256": report["raw_sha256"], "pending_sha256": hash_file(pending)}
        (stage / "receipt.json").write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")
        stage.rename(destination)
    return audit


def reuse_counts(period, merge_receipt):
    unchanged = ROOT / "runs" / f"fiscal-current-cohort-{period}/receipt.json"
    shifted = ROOT / "runs" / f"fiscal-revised-cohort-{period}/receipt.json"
    comparison = ROOT / "runs" / f"fiscal-independent-cohort-{period}/comparison.json"
    independent = json.loads(comparison.read_bytes())
    raw_receipt = json.loads(unchanged.read_bytes())
    revised_receipt = json.loads(shifted.read_bytes())
    assert hash_file(comparison) == merge_receipt["independent_unchanged_receipt"]
    assert independent["production_sha256"] == raw_receipt["result_sha256"]
    revised_proofs = shifted.parent.glob("independent*.json")
    revision_proof, = (p for p in revised_proofs if hash_file(p) == merge_receipt["independent_current_revised_receipt"])
    assert json.loads(revision_proof.read_bytes())["source_values"] == revised_receipt["sha256"]
    reused = {"legacy_archive": raw_receipt.get("verified_legacy_reuse", {}).get("keys", 0),
              "unchanged_pilot": raw_receipt.get("verified_pilot_reuse", {}).get(period, {}).get("keys", 0),
              "revised_pilot": revised_receipt["counts"]["reused"]}
    assert reused["legacy_archive"] + reused["unchanged_pilot"] <= 58800 and reused["revised_pilot"] <= 6000
    return reused


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-archive", action="store_true", help="Rehash every committed result, including cached audits")
    args = parser.parse_args()
    source_versions = {sid: row["current_version"] for sid, row in registry() if row["family"] == "FISCAL162"}
    assert len(source_versions) == 162
    periods = [f"{year}{month:02d}" for year in range(2021, 2026) for month in range(1, 13)]
    indexed, missing = {}, []
    counts, reuse, pending_reasons = Counter(), Counter(), Counter()
    for period in periods:
        committed = ROOT / "runs" / f"fiscal-162-complete-{period}"
        receipt = committed / "receipt.json"
        if not receipt.is_file():
            missing.append(period)
            continue
        location = ROOT / "runs" / f"fiscal-section-audit-{period}"
        if location.exists():
            audit = json.loads((location / "receipt.json").read_bytes())
            assert audit["receipt_sha256"] == hash_file(receipt) and audit["period"] == period
            assert audit["pending_sha256"] == hash_file(location / "pending.jsonl.gz")
            if args.verify_archive:
                assert audit["source_raw_sha256"] == hash_file(fiscal_raw(committed))
        else:
            audit = audit_month(period, source_versions, committed, location)
            print(period, audit["states"], flush=True)
        reused = reuse_counts(period, json.loads(receipt.read_bytes()))
        indexed[period] = {"audit": str((location / "receipt.json").relative_to(ROOT)), "reused": reused, **audit}
        counts.update(audit["states"])
        reuse.update(reused)
        pending_reasons.update(audit["pending_reasons"])
    assert counts.total() + len(missing) * 64800 == 60 * 64800
    assert pending_reasons.total() == counts["HELD"]
    result = {"target_periods": 60, "target_keys": 60 * 64800, "committed_periods": len(indexed),
              "committed_keys": counts.total(), "states": dict(counts), "uncommitted_periods": missing,
              "reused": dict(reuse), "pending_reasons": dict(pending_reasons.most_common()),
              "periods": indexed, "actual_historical_publication_verified": False,
              "all_current_archive_hashes_readback": args.verify_archive}
    output = ROOT / "handoff/财报162项Section总对账.json"
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=output.parent, delete=False) as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
    Path(stream.name).replace(output)
    assert json.loads(output.read_bytes()) == result
    print(json.dumps({k: v for k, v in result.items() if k not in {"periods", "pending_reasons"}},
                     ensure_ascii=False), flush=True)
    return int(bool(missing))


if __name__ == "__main__":
    raise SystemExit(main())
