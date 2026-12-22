"""Close out the 56-indicator monthly section using the committed archives."""

from collections import Counter
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from audit_monthly_legacy import MARKET7
from audit_monthly_returns_complete import archive_targets, reconcile
from calculation527.catalog import digest, registry
from monthly_jkp_first import NATIVE, ROOT, sha
from monthly_nominal_cohort import SOURCES


HANDOFF = ROOT / "handoff"
KNOWN_NULL_REASONS = {
    "JKP31": {"INSUFFICIENT_MONTH_COUNT"},
    "OSAP16": {"ALL_LAGS_STRUCTURALLY_MISSING", "ALL_ORIGINAL_LAGS_MISSING", "MISSING_REQUIRED_LAGS"},
}


def counts(expected, finite, rule_null, pending, uncommitted):
    assert expected == finite + rule_null + pending + uncommitted
    return {"expected": expected, "finite": finite, "rule_null": rule_null,
            "pending": pending, "uncommitted": uncommitted}


def reconcile_returns(group, targets, pending_rows):
    observed, reasons = Counter(), Counter()
    periods = {period: Counter() for period in targets}

    def observe(period, row, source):
        state, reason = row["state"], row["reason"]
        if state == "FINITE":
            category = "finite"
        elif state in {"SOURCE_NULL", "MISSING_OR_HELD"} and reason in KNOWN_NULL_REASONS[group]:
            category = "rule_null"
        else:
            category = "pending"
            reasons[reason] += 1
            pending_rows.append({"period": period, "security_id": row["security_id"],
                                 "source_id": row["source_id"], "state": state, "reason": reason,
                                 "archive": str(source.relative_to(ROOT)),
                                 "follow_up": "RESOLVE_REQUIRED_MONTHLY_RETURN_OR_PROVE_RULE_NULL"})
        observed[category] += 1
        periods[period][category] += 1

    archive = reconcile(group, targets, observe)
    assert observed.total() == archive["verified_keys"]
    return counts(archive["target_keys"], observed["finite"], observed["rule_null"],
                  observed["pending"], archive["unverified_keys"]) | {
        "pending_reasons": dict(reasons), "receipts": archive["receipts"],
        "periods": {str(period): counts(
            archive["periods"][str(period)]["expected_keys"], states["finite"], states["rule_null"],
            states["pending"], archive["periods"][str(period)]["unverified_keys"])
            for period, states in sorted(periods.items())},
    }


def read_report(name):
    path = HANDOFF / name
    assert path.is_file()
    data = path.read_bytes()
    return json.loads(data), {"path": str(path.relative_to(ROOT)), "sha256": digest(data)}


def run():
    plan = json.loads((NATIVE.parent / "C_REAL月窗与市场56共享接入_v45/plan.json").read_text())["monthly48"]
    source_groups = {group: sorted(sid for sid, route in plan.items() if route["group"] == group)
                     for group in KNOWN_NULL_REASONS}
    source_groups |= {"NOMINAL2": sorted(SOURCES), "MARKET7": sorted(MARKET7)}
    catalog = {sid: row["components"] for sid, row in registry() if row["family"] == "MONTH56"}
    source_ids = [sid for members in source_groups.values() for sid in members]
    assert len(source_ids) == len(set(source_ids)) == 56 and set(source_ids) == catalog.keys()
    assert all(components == ["raw"] for components in catalog.values())

    targets, pending_rows = archive_targets(), []
    groups = {group: reconcile_returns(group, targets, pending_rows) for group in KNOWN_NULL_REASONS}
    nominal, nominal_report = read_report("名义月末价格两项最终归档对账.json")
    for name, checksum in nominal["receipts"].items():
        receipt_path = ROOT / name
        assert sha(receipt_path) == checksum
        receipt = json.loads(receipt_path.read_bytes())
        assert sha(receipt_path.with_name("raw.jsonl")) == receipt["raw_sha256"]
        assert sha(receipt_path.with_name("issues.json")) == receipt["issues_sha256"]
    assert nominal["states"] == {"FINITE": nominal["verified_keys"]}
    assert nominal["unresolved_keys"] == 0
    groups["NOMINAL2"] = counts(nominal["expected_keys"], nominal["verified_keys"], 0, 0, 0) | nominal_report

    market, market_report = read_report("月频市场七项归档总对账.json")
    groups["MARKET7"] = counts(market["target_keys"], market["states"].get("FINITE", 0),
                              market["states"].get("SOURCE_NULL", 0), len(market["pending_committed_keys"]),
                              market["target_keys"] - market["covered_keys"]) | market_report | {
        "periods": market["periods"], "uncommitted_by_source": market["unverified_missing_by_source"],
    }
    total = {name: sum(group[name] for group in groups.values())
             for name in ("expected", "finite", "rule_null", "pending", "uncommitted")}
    assert total["expected"] == 56 * 60 * 400
    assert total["pending"] == len(pending_rows) + len(market["pending_committed_keys"])
    result = {"source_groups": source_groups, "groups": groups, "total": total,
              "all_targets_accounted_for": total["uncommitted"] == 0,
              "pending_monthly_returns": pending_rows,
              "pending_market7": market["pending_committed_keys"],
              "actual_historical_publication_verified": False}
    out = HANDOFF / "月频56项Section总对账.json"
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=out.parent, delete=False) as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    Path(stream.name).replace(out)
    assert json.loads(out.read_bytes()) == result
    print(json.dumps(total, ensure_ascii=False), flush=True)
    return int(not result["all_targets_accounted_for"])


if __name__ == "__main__":
    raise SystemExit(run())
