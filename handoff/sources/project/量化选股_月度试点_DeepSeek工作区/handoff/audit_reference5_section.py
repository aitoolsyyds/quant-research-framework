"""Reconcile exact reference keys against the accepted roster, clocks and raw local receipts."""

from collections import Counter
import csv
import json
import math
from pathlib import Path
from tempfile import NamedTemporaryFile

from audit_first_fiscal_reuse import ROOT, hash_file
from calculation527.catalog import CORRECTIONS, registry
from quant_pilot import pilot_inputs
from reference5_cohort import shard_ranges


def roster_keys(window):
    path = ROOT / "runs" / f"pilot6-{window['period']}-delayed-v1/raw_factors.csv"
    assert hash_file(path) == window["roster_sha256"]
    with path.open(newline="", encoding="utf-8") as stream:
        ids = {r["security_id"] for r in csv.DictReader(stream)}
    assert len(ids) == 400
    return sorted(ids, key=lambda native: int(native.split(":")[1]))


def audit_shard(path, window, spec, targets, offset, fingerprints, input_pins, pending, null_reasons, by_source):
    receipt = path / "receipt.json"
    record = json.loads(receipt.read_bytes())
    assert record["period"] == window["period"] and record["offset"] == offset
    assert record["securities"] == len(targets) and record["keys"] == len(targets) * len(spec)
    assert record["archive_cutoff"] == window["archive_cutoff"] and record["roster_sha256"] == window["roster_sha256"]
    assert not record["actual_historical_publication_verified"]
    assert all(record[k] == digest for k, digest in fingerprints.items())
    for pin in record["source_pins"]:
        source = Path(pin["path"])
        assert source.stat().st_size == pin["bytes"]
        if source not in input_pins:
            input_pins[source] = hash_file(source)
        assert input_pins[source] == pin["sha256"]
    raw = path / "raw.jsonl"
    assert record["raw_sha256"] == hash_file(raw)
    expected = {(native, sid) for native in targets for sid in spec}
    seen, statuses, states = set(), Counter(), Counter()
    issue_path = path / "unresolved.json"
    issues = {}
    if issue_path.is_file():
        issue_rows = json.loads(issue_path.read_bytes())
        issues = {(r["security_id"], r["source"]): r for r in issue_rows}
        assert len(issues) == len(issue_rows)
    with raw.open(encoding="utf-8") as stream:
        for row in map(json.loads, stream):
            native, sid = key = row["security_id"], row["source_id"]
            assert key in expected and key not in seen
            seen.add(key)
            assert row["project_version"] == spec[sid] and row["component_id"] == "raw"
            assert row["period_id"] == window["period"] and row["signal_available_at"] == window["archive_cutoff"]
            assert not row["strict_PIT_proven"] and row["actual_published_available_at"] is None
            assert row["origin"] == "REAL" and not row["real_permission"] and row["FF3_is_boolean_only"]
            assert row["RF_role"] == "JKP_FF_MONTHLY_DIV21_FALLBACK_VINTAGE_202609"
            assert row["latest_dependency_available_at"] == window["archive_cutoff"]
            statuses[row["status"]] += 1
            if not row["independent_reference_passed"]:
                detail = issues.pop(key)
                pending.append({"period": window["period"], "security_id": native, "source_id": sid,
                                "evidence": str(issue_path.relative_to(ROOT)), "details": detail,
                                "follow_up": "RESOLVE_INDEPENDENT_RESULT_OR_SELECTED_DATE_DISAGREEMENT"})
                disposition = "pending"
            elif row["status"] == "VALID":
                assert row["raw"] is not None and math.isfinite(row["raw"])
                disposition = "finite"
            else:
                assert row["status"] == "NULL" and row["raw"] is None
                disposition = "rule_null"
                reason = row.get("known_null_reason") or "INDEPENDENT_FORMULA_RETURNED_NULL"
                if not isinstance(reason, str):
                    reason = json.dumps(reason, ensure_ascii=False, sort_keys=True)
                null_reasons[reason] += 1
            states[disposition] += 1
            by_source[sid][disposition] += 1
    assert seen == expected and not issues and statuses == record["counts"]
    assert states["finite"] + states["rule_null"] == record["keys_verified"]
    return states, {"receipt": str(receipt.relative_to(ROOT)), "sha256": hash_file(receipt)}


def main():
    clock = ROOT / "handoff/市场参考五项时点对账.json"
    plan = json.loads(clock.read_bytes())
    assert plan["source_periods"] == plan["archive_allowed"] == 300 and plan["original_allowed"] == 0
    spec = {sid: r["current_version"] for sid, r in registry() if r["family"] == "REFERENCE5"}
    assert {sid: r["version"] for sid, r in plan["source_windows"].items()} == spec and len(spec) == 5
    store = pilot_inputs.daily_store()
    fingerprints = {"clock_plan_sha256": hash_file(clock),
                    "typed_store_manifest_sha256": hash_file(store / "manifest.json"),
                    "reader_sha256": hash_file(store.parent / "daily_store.py"),
                    "current_price_high_correction_sha256": hash_file(CORRECTIONS / "jkp_price_to_high_v2.py")}
    committed, pending, missing, periods = Counter(), [], [], {}
    source_pins, null_reasons = {}, Counter()
    by_source = {sid: Counter() for sid in spec}
    folders = set()
    for window in plan["periods"]:
        period = window["period"]
        month = ROOT / "runs" / f"reference5-{period}-month-receipt.json"
        month_committed = month.is_file()
        ids = roster_keys(window)
        states, pins = Counter(), []
        for offset, count in shard_ranges(period):
            normal = ROOT / "runs" / f"reference5-{period}-offset{offset}-n{count}"
            held = normal.with_name(normal.name + "-unresolved")
            candidates = [p for p in (normal, held) if (p / "receipt.json").is_file()]
            assert len(candidates) <= 1
            if not candidates:
                states["uncommitted"] += count * len(spec)
                for source in by_source.values():
                    source["uncommitted"] += count
                missing.append({"period": period, "offset": offset, "securities": count,
                                "roster_sha256": window["roster_sha256"]})
                continue
            path, = candidates
            folders.add(path)
            tally, pin = audit_shard(path, window, spec, ids[offset:offset + count], offset,
                                     fingerprints, source_pins, pending, null_reasons, by_source)
            states.update(tally)
            pins.append(pin)
        item = {"states": dict(states), "shards": pins}
        if month_committed:
            report = json.loads(month.read_bytes())
            assert report["period"] == period and report["keys"] == report["keys_verified"] == 2000
            assert report["roster_sha256"] == window["roster_sha256"] and report["shards"] == pins
            assert not states["uncommitted"] and not states["pending"]
            assert report["counts"].get("VALID", 0) == states["finite"]
            assert report["counts"].get("NULL", 0) == states["rule_null"]
            item["month_receipt"] = str(month.relative_to(ROOT))
            item["month_receipt_sha256"] = hash_file(month)
        assert states.total() == 2000 and period not in periods
        periods[period] = item
        committed.update(states)

    observed = {p.parent for p in (ROOT / "runs").glob("reference5-*-offset*-n*/receipt.json")}
    # A live worker may atomically commit a new shard after its period was scanned.
    assert folders <= observed
    assert len(periods) == 60 and committed.total() == 120000
    assert all(source.total() == 24000 for source in by_source.values())
    assert null_reasons.total() == committed["rule_null"] and len(pending) == committed["pending"]
    result = {"target_keys": 120000, "states": dict(committed), "target_periods": 60,
              "committed_periods": sum("month_receipt" in p for p in periods.values()),
              "verified_keys": committed["finite"] + committed["rule_null"],
              "uncommitted_shards": missing, "pending_keys": pending, "null_reasons": dict(null_reasons),
              "by_source": by_source,
              "periods": periods, "actual_historical_publication_verified": False}
    output = ROOT / "handoff/市场参考5项Section总对账.json"
    with NamedTemporaryFile(mode="w", dir=output.parent, encoding="utf-8", delete=False) as stage:
        json.dump(result, stage, ensure_ascii=False, indent=2)
        stage.write("\n")
    Path(stage.name).replace(output)
    assert json.loads(output.read_bytes()) == result
    print(json.dumps({k: result[k] for k in ("target_keys", "states", "committed_periods", "verified_keys")},
                     ensure_ascii=False), flush=True)
    return int(bool(committed["pending"] or committed["uncommitted"] or result["committed_periods"] != 60))


if __name__ == "__main__":
    raise SystemExit(main())
