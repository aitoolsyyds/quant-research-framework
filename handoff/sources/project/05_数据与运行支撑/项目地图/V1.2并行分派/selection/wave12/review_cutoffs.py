"""Reconcile published cutoff evidence for the 16 unpriced research keys."""
from argparse import ArgumentParser
from collections import Counter
from csv import DictReader
from datetime import date, datetime
from decimal import Decimal
from fractions import Fraction
from io import StringIO
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave7"))
from reconcile_spac_cases import checked_bytes, iso_row, json_ref, key, parquet, provider, ref, require


WAVE11 = HERE.parent / "wave11"
INPUT_DIGESTS = {
    "wave11_receipt": ("RESULT.json", "bb381e754927408515992485b46f223af449324a1e2476e35d99645e3e60a45d"),
    "prior_cash": ("cash_counterfactual.json", "10d18020d5b2e33f3e5c4ceda230112ef9dc84fcd0167e1e6669006959fa6cf4"),
    "prior_warrants": ("warrant_audit.json", "b5357beda82450a8dc81ff8efa058300f1301f249bae627196191899e2d80d1c"),
    "cash_policy": ("cash_policy.json", "bbcaa3dea43085bf1181b77a1231c28f5eb1e0a8b3b9641d44d917bf642fe3f4"),
}
FIELDS = ("permaticker date ticker open high low close closeunadj volume zero_volume field_issue_mask").split()
WATFORD_CUTOFF = ("SHARADAR:111074", "2021-07-01")


def trade_evidence(volume_files, file, symbol, expected):
    source = volume_files[file]
    record = source["queries"][symbol]
    require((record["total_executed_volume_reported"] if record is not None else None) == expected,
            f"FINRA_VOLUME_CHANGED:{file}:{symbol}")
    if record is not None:
        parts = record["raw_row"].split("|")
        require(parts[:2] == [source["trade_day"], symbol] and int(parts[4]) == expected and expected > 0,
                f"FINRA_ROW_DISAGREES:{file}:{symbol}")
    return {"historical_symbol": symbol, "date": str(date.fromisoformat(source["trade_day"])),
            "facility_file": source["facility_file"], "source": source["url"],
            "source_response_sha256": source["response_sha256"], "record": record,
            "counts_as_exact_open_evidence": False}


def nms_file(day):
    return f"CNMSshvol{day.replace('-', '')}"


def legal_clocks(edgar):
    lookup = {
        "wtre_form25": ("wtre", "0001354457-21-000752", "2021-07-01T16:03:15-04:00"),
        "apxt_vote": ("apxt", "0001193125-21-205267", "2021-06-30T21:35:31-04:00"),
        "apxt_form25": ("apxt", "0001354457-21-000755", "2021-07-01T16:42:46-04:00"),
        "fcac_form25": ("fcac", "0001354457-21-000754", "2021-07-01T16:41:34-04:00"),
        "fcac_form8a": ("fcac", "0001213900-21-035363", "2021-07-01T17:53:44-04:00"),
        "tlnd_form25": ("tlnd", "0001354457-21-000880", "2021-07-29T16:03:28-04:00"),
        "hcap_close_8k": ("hcap", "0001193125-21-186946", "2021-06-09T18:00:35-04:00"),
    }
    results = {}
    for name, (issuer, accession, expected) in lookup.items():
        document = edgar[issuer]["filings"][accession]
        eastern = datetime.fromisoformat(document["acceptanceDateTime"]).astimezone(ZoneInfo("America/New_York"))
        require(eastern.isoformat() == expected, f"EDGAR_SOURCE_TIMING_CHANGED:{name}")
        results[name] = {"accession": accession, "accepted_et": eastern.isoformat(), "document": document,
                         "source": edgar[issuer]["url"], "bound": "SEC receipt only"}
    return results


def build():
    sources = {k: ref(WAVE11 / filename, digest) for k, (filename, digest) in INPUT_DIGESTS.items()}
    for name in ("public_capture", "case_evidence"):
        sources[name] = ref(HERE / f"{name}.json")
    cash = json_ref(sources["prior_cash"])
    warrants = json_ref(sources["prior_warrants"])
    data = json_ref(sources["case_evidence"])
    public = json_ref(sources["public_capture"])
    receipt = json_ref(sources["wave11_receipt"])
    policy = json_ref(sources["cash_policy"])
    require(receipt["business_evidence"]["formal_increment"] == 0 and cash["cash_policy"] == policy
            and cash["formal_frozen_unlabeled_count"] == 81 and cash["cumulative_counterfactual_return"] is None
            and policy["policy_status"] == "PENDING_POLICY_DECISION_RESEARCH_COUNTERFACTUAL", "WAVE11_BASELINE_DRIFT")
    volumes = public["finra"]
    require(len(volumes) == 4 and len(public["edgar"]) == 6
            and all(x["http_status"] == 200 and len(x["response_sha256"]) == 64
                    for x in (*volumes.values(), *public["edgar"].values())), "PUBLIC_CAPTURES_INCOMPLETE")
    remaining = {key(row): row for p in cash["periods"].values() for row in p["remaining_unknown_seats"]}
    cases = {key(row): row for row in data["ordinary_and_public_share_cases"]}
    units = {key(row): row for row in warrants["findings"]}
    require(len(cases) == 9 and len(units) == 7 and not (cases.keys() & units.keys())
            and remaining.keys() == cases.keys() | units.keys(), "WAVE11_SCOPE_MISMATCH")
    sources["quotes"] = warrants["inputs"]["quotes"]
    sources["frozen_label_files"] = cash["inputs"]["frozen_label_files"]
    sources["security_master"] = warrants["inputs"]["security_master"]
    sources["wave10_hcap_observation"] = cash["inputs"]["wave10_moderator"]
    wave10 = json_ref(sources["wave10_hcap_observation"])
    hcap = next(row["research_candidates"] for row in wave10["findings"]
                if key(row) == ("202105", "SHARADAR:191714"))
    require(Decimal(str(hcap["frozen_receiver_july1"]["open"])) *
            Decimal(hcap["frozen_receiver_split"]["value"]) == Decimal(hcap["nominal_july1_open_usd"])
            == Decimal("2.39") and hcap["economic_return"] is None, "HCAP_SUCCESSOR_OPEN_CHANGED")
    sids = {sid for _, sid in remaining}
    labels = {}
    for period in ("202105", "202106"):
        for row in DictReader(StringIO(checked_bytes(sources["frozen_label_files"][period]).decode())):
            k = (period, row["security_id"])
            if row["horizon_id"] == "1m" and k in remaining:
                require(k not in labels and row["period_id"] == period and not row["forward_return"]
                        and row["label_status"] != "valid", f"FORMAL_LABEL_DRIFT:{k}")
                labels[k] = row
    master = {r["security_id"]: r for r in DictReader(StringIO(checked_bytes(sources["security_master"]).decode()))
              if r["security_id"] in sids}
    require(labels.keys() == remaining.keys() and master.keys() == sids, "MISSING_FROZEN_CASE_ID")
    days = sorted({date.fromisoformat(row[field]) for row in remaining.values()
                   for field in ("expected_entry_day", "expected_exit_day")})
    rows = parquet(sources["quotes"], FIELDS, [[("permaticker", "in", sorted(provider(sid) for sid in sids)),
                                               ("date", "in", days)]])
    frozen_quotes = {(f"SHARADAR:{row['permaticker']}", str(row["date"])): iso_row(row) for row in rows}
    require(len(rows) == len(frozen_quotes), "DUPLICATE_FROZEN_OPEN")

    findings = []
    for k, remaining_row in sorted(remaining.items()):
        period, sid = k
        entry_day, exit_day = remaining_row["expected_entry_day"], remaining_row["expected_exit_day"]
        entry, exit = (frozen_quotes.get((sid, day)) for day in (entry_day, exit_day))
        label = labels[k]
        require(all(label[field] == f"{day} 13:30:00+00:00"
                    for field, day in (("expected_entry_at", entry_day), ("expected_exit_at", exit_day))),
                f"EXACT_SESSION_BINDING_DRIFT:{k}")
        for raw, old in ((entry, remaining_row["frozen_entry_quote"]), (exit, remaining_row["frozen_exit_quote"])):
            require((raw is None and old is None) or (raw and old and
                    all(raw[name] == old[name] for name in ("date", "ticker", "open", "zero_volume", "field_issue_mask"))),
                    f"FROZEN_OPEN_REPLAY_DIFF:{k}")
        require(entry is not None and entry["open"] > 0 and entry["field_issue_mask"] == 0, f"BASE_ENTRY_DRIFT:{k}")
        if k in units:
            unit = units[k]
            unit_symbol, successor = unit["historical_unit"], unit["successor_warrant_symbol"]
            entry_count, exit_count = data["unit_volume_expected"][unit_symbol]
            require(unit["successor_warrant_exact_open"] is None and unit["accepted_new_economic_return"] is None
                    and unit["historical_unit_cusip"] in master[sid]["cusips"].split(),
                    f"WARRANT_OPEN_OR_IDENTITY_CHANGED:{k}")
            issue = {
                "ACACU": "ORIGINAL_UNIT_OPEN_ALSO_UNPROVED", "ROCCU": "ORIGINAL_UNIT_OPEN_ALSO_UNPROVED",
                "APXTU": "APXT_COMMON_AND_UNIT_CLOSING_SEQUENCE", "SVACU": "CYXT_UNIT_WARRANT_ALLOCATION",
            }.get(unit_symbol, "WARRANT_EXACT_OPEN")
            findings_detail = {
                "issue": issue, "entry_status": unit["entry_open_status"],
                "identity": [[unit_symbol, unit["historical_unit_cusip"]], [successor, unit["successor_warrant_cusip"]]],
                "event": unit["public_entitlement_evidence"]["settlement_note"],
                "conditional_equal_lot": unit["sample_integral_lot_if_fixed"],
                "conditional_agent_allocation": unit["cyxtera_aggregate_warrant_allocation"],
                "first_successor_market_day": unit["public_entitlement_evidence"]["first_successor_market_day"],
                "legal_close_date": unit["public_entitlement_evidence"]["legal_close_date"],
                "need": unit["missing_minimum_evidence"],
                "sources": [pair[0] for pair in unit["public_entitlement_evidence"]["sources"]]
                            + [unit["captured_exchange_identity"]["url"]],
                "required_exact_successor_warrant_open": None,
                "known_successor_common_nominal_open_usd_exact": unit["successor_common_nominal_open_usd_exact"],
            }
            counts = [trade_evidence(volumes, nms_file(day), name, expected)
                      for day, name, expected in ((entry_day,unit_symbol,entry_count),(exit_day,successor,exit_count))]
        else:
            case = cases[k]
            require(all(cusip in master[sid]["cusips"].split()
                        for _, cusip in case["identity"] if cusip != "23284C110"), f"CASE_MASTER_MISMATCH:{k}")
            findings_detail = {name: case[name] for name in ("identity", "entry", "event", "issue", "cutoff", "need", "sources")}
            counts = [trade_evidence(volumes, *query) for query in case["finra"]]
        findings.append({
            "period": period, "security_id": sid, "frozen_symbol_alias": master[sid]["ticker"],
            "frozen_entry_open_at": label["expected_entry_at"], "frozen_horizon_open_at": label["expected_exit_at"],
            "frozen_label_status": label["label_status"], "entry_vendor_bar": entry, "exit_vendor_bar": exit,
            "normal_hours_activity": counts, "details": findings_detail,
            "permitted_exact_gap_price_obtained": False,
            "formal_stock_label_return": None, "new_admissible_research_mark": None,
            "actual_account_entry_fill_at": None, "actual_account_delivery_or_cash_credit_at": None,
        })

    counts = Counter(row["period"] for row in findings)
    require(counts == {"202105":6,"202106":10}, "REMAINING_COUNT_DRIFT")
    bundle_keys = {normalized for bundle in data["minimal_bundles_for_202105"]
                   for normalized in bundle["clears_with_related_requirements"]}
    require(bundle_keys == {f"{period}/{sid}" for period,sid in remaining if period == "202105"},
            "MINIMUM_NEXT_WINDOW_BUNDLE_NOT_EXACT")
    watford = [row for row in findings if row["security_id"] == WATFORD_CUTOFF[0]]
    require(watford[0]["exit_vendor_bar"] == watford[1]["entry_vendor_bar"] == frozen_quotes[WATFORD_CUTOFF],
            "WTRE_TWO_PERIODS_MUST_SHARE_THE_SAME_QUOTE")
    snax = next(row for row in findings if row["security_id"] == "SHARADAR:111303")
    snax_diffs = [Decimal(str(row["close"])) - Decimal(str(row["closeunadj"])) * 15
                  for row in (snax["entry_vendor_bar"],snax["exit_vendor_bar"])]
    require(snax_diffs == [Decimal("-0.001")]*2, "SNAX_SCALE_PRECISION_CHANGED")
    tlnd = next(row for row in findings if row["security_id"] == "SHARADAR:124320")
    first_tender = Fraction(66) / Fraction(str(tlnd["entry_vendor_bar"]["open"])) - 1
    require(first_tender == Fraction(1,119), "CONDITIONAL_TLND_ARITHMETIC_CHANGED")
    return {
        "status": "ISSUES",
        "inputs": sources, "findings": findings, "public_filing_timestamps": legal_clocks(public["edgar"]),
        "priority_research_window": "202105", "minimum_evidence_bundles": data["minimal_bundles_for_202105"],
        "input_use": {
            "frozen_quote_master_and_labels": "Inherited local project-approved read set; stable security and exact boundary projection only.",
            "public_filings_and_finra_aggregate": "Official public read for internal research corroboration; no opening benchmark admission.",
            "new_historical_tick_or_opening_provider_permission_observed": False,
            "external_order_or_settlement_access_observed": False,
        },
        "hcap_wave10_bound_successor_open": hcap,
        "verified_price_precision": {"SNAX_frozen_close_minus_nominal_close_times_15": [str(x) for x in snax_diffs]},
        "guarded_tender_arithmetic": {
            "period": "202106", "security_id": "SHARADAR:124320", "requires": "Verified and accepted valid original ADS tender by July 28 or backing-share acceptance by Aug 2 cutoff.",
            "account_condition_observed": False, "cash_offer_per_ads_gross_usd": "66",
            "if_condition_is_later_satisfied_gross_economic_return_fraction": str(first_tender),
            "adopted_coverage_increment": 0, "actual_cash_credit_at": None,
        },
        "coverage": {
            "cases_reviewed": len(findings), "research_remaining_by_period": {"202104":0, **counts},
            "research_remaining_including_named_cash_and_spac_scenarios": len(findings),
            "strict_frozen_labels_unknown": cash["formal_frozen_unlabeled_count"],
            "warrant_regulatory_exact_day_activity_with_quote_still_missing": len(units),
            "distinct_unpriced_warrant_security_day_pairs": len(units),
            "new_qualified_price_rows": 0, "formal_increment": 0, "new_admissible_research_marks": 0,
            "formal_same_pool_return": None, "cash_research_policy_status": policy["policy_status"],
        },
    }


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=HERE / "cutoff_review.json")
    output = parser.parse_args().output.resolve()
    require(output.parent == HERE and output.name != "RESULT.json", "OUTPUT_OUTSIDE_WAVE12")
    document = build()
    output.write_text(json.dumps(document, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(document["coverage"], sort_keys=True))


if __name__ == "__main__":
    main()
