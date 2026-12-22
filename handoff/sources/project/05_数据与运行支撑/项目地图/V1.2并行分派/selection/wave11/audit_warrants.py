"""Validate original unit and successor identities and look for exact permitted warrant opens."""
from argparse import ArgumentParser
import csv
from datetime import date, datetime, time
from fractions import Fraction
from gzip import decompress
from io import StringIO
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave7"))
from reconcile_spac_cases import checked_bytes, iso_row, json_ref, key, parquet, provider, ref, require


WAVE10_SHA = "e0677e074af278a4f80103692c9b7b7b50392107386065253e94149c5fc249fc"
FROZEN_FIELDS = ("permaticker date ticker open low high close closeunadj volume "
                 "field_issue_mask zero_volume").split()


def frac(value):
    return Fraction(str(value))


def clean(row):
    return (row is not None and not row["zero_volume"] and row["field_issue_mask"] == 0
            and frac(row["volume"]) > 0 and 0 < frac(row["low"]) <= frac(row["open"]) <= frac(row["high"]))


def check_exchange(case, notice):
    common, warrant = notice["rows"]
    require(notice["http_status"] == 200 and len(notice["html_sha256"]) == 64
            and common["old_symbol"] == case["old_common_symbol"]
            and common["old_cusip"] == case.get("known_notice_old_common_cusip_conflict",case["old_common_cusip"])
            and common["new_symbol"] == case["common_symbol"] and common["new_cusip"] == case["common_cusip"]
            and warrant["old_symbol"] == case["old_warrant_symbol"] and warrant["old_cusip"] == case["old_warrant_cusip"]
            and warrant["new_symbol"] == case["warrant_symbol"] and warrant["new_cusip"] == case["warrant_cusip"],
            f"NASDAQ_SECURITY_IDENTITY:{case['unit_symbol']}")
    market = date.fromisoformat(case["first_successor_market_day"])
    expected_text = f"{market:%B} {market.day}, {market.year}"
    require(all(row["market_effective_date_text"] == expected_text for row in (common,warrant)),
            f"NASDAQ_MARKET_DATE:{case['unit_symbol']}")


def extra_allocation(terms):
    attached = Fraction(1,6)
    base = Fraction(terms["base_distributable_warrant_per_nonredeemed_share"])
    surviving = terms["issued_public_shares"] - terms["redeemed_public_shares"]
    forward = terms["forward_purchase_shares"]
    pool = terms["scheduled_distributable_warrant_pool"]
    public_increase = terms["public_warrants_after_close"] - terms["detachable_public_warrants_before_close"]
    private_increase = terms["private_warrants_after_close"] - terms["private_warrants_before_close"]
    remain = pool - public_increase - private_increase
    require(base == attached and pool == terms["detachable_public_warrants_before_close"] and remain >= 0
            and surviving > 0 and forward > 0 and not terms["fractional_cash_for_distributable_warrants"],
            "SVAC_PUBLIC_DISTRIBUTION_INPUT_DRIFT")
    redistributed = (pool - surviving*base)/(surviving+forward)
    return {"unredeemed_public_shares":surviving,"added_public_warrants_aggregate":public_increase,
            "added_private_warrants_aggregate":private_increase,
            "aggregate_pool_minus_observed_issues":remain,
            "before_whole_warrant_rounding":{
                "charter_base_per_nonredeemed_share_exact":str(base),
                "extra_pro_rata_per_nonredeemed_share_exact":str(redistributed),
                "distributable_per_nonredeemed_share_exact":str(base+redistributed),
                "detachable_plus_distributable_per_unit_exact":str(attached+base+redistributed),
            },
            "actual_account_warrants_allocated":None,"has_exact_whole_lot_for_actual_account":False,
            "purpose":"Arithmetic reconciliation of official aggregate counts. 288-warrant net difference is recorded without assuming its cause or allocating it to a particular account."}


def assess(case, prior, gap, notice, calendar, security_master, by_key, warrant_master, warrant_rows):
    sid, common = case["security_id"], case["common_id"]
    entry_day, exit_day = prior["expected_entry_day"], prior["expected_exit_day"]
    require(entry_day == gap["entry"] and exit_day == gap["exit_at"]
            and entry_day <= case["legal_close_date"] < case["first_successor_market_day"] <= exit_day
            and bool(case["sources"]), f"UNIT_TIMELINE:{sid}")
    for day in (entry_day, exit_day):
        opening = datetime.fromisoformat(calendar[day]).astimezone(ZoneInfo("America/New_York"))
        require(opening.date().isoformat() == day and opening.time() == time(9, 30),
                f"EXPECTED_REGULAR_OPENING:{sid}:{day}")
    check_exchange(case,notice)
    unit_master, common_master = security_master[sid],security_master[common]
    require(unit_master["ticker"] == case["frozen_unit_ticker"]
            and case["unit_cusip"] in unit_master["cusips"].split() and unit_master["currency"] == "USD"
            and common_master["ticker"] == case["common_vendor_ticker"] and common_master["currency"] == "USD"
            and {case["common_cusip"],case["old_common_cusip"]} <= set(common_master["cusips"].split()),
            f"FROZEN_MASTER_IDENTITY:{sid}")
    entry = by_key[(sid,entry_day)]
    require(entry["ticker"] == unit_master["ticker"]
            and frac(entry["open"]) == frac(prior["frozen_entry_quote"]["open"])
            and entry["zero_volume"] == prior["frozen_entry_quote"]["zero_volume"]
            and (sid,exit_day) not in by_key, f"ENTRY_SNAPSHOT_DRIFT_OR_OLD_EXIT_PRESENT:{sid}")
    common_row = by_key[(common,exit_day)]
    scale = Fraction(case["common_frozen_shares_per_nominal"])
    require(clean(common_row) and common_row["ticker"] == common_master["ticker"]
            and frac(common_row["closeunadj"])/frac(common_row["close"]) == scale,
            f"SUCCESSOR_COMMON_OPEN_OR_BASIS:{sid}")
    attached = Fraction(case["nominal_attached_warrant_per_unit"])
    common_qty = Fraction(case["nominal_common_per_unit"])
    require(common_qty == 1 and 0 < attached < 1, f"FIXED_UNIT_TERMS:{sid}")
    names = {case["warrant_symbol"],case["old_warrant_symbol"]}
    cusips = {case["warrant_cusip"],case["old_warrant_cusip"]}
    matched_master = [r for r in warrant_master if r["ticker"] in names or cusips & set(r["cusips"].split())]
    candidate_ids = {r["permaticker"] for r in matched_master}
    exact_warrant_rows = [r for r in warrant_rows if r["date"] == exit_day and (
        r["ticker"] in names or str(r["permaticker"]) in candidate_ids)]
    require(not matched_master and not exact_warrant_rows,
            f"REVIEW_DISCOVERED_WARRANT_SOURCE_BEFORE_ADOPTING_ANY_PRICE:{sid}")
    extra = case["extra_entitlement"]
    if not clean(entry):
        entry_status = "FROZEN_ENTRY_IS_UNTRADED_ZERO_VOLUME"
        require(entry["zero_volume"] and frac(entry["volume"]) == 0
                and case["entry_boundary_additional_evidence"],f"UNIT_ENTRY_STATUS_CHANGED:{sid}")
    elif case["legal_close_date"] == entry_day:
        entry_status = "VENDOR_OPEN_QUALITY_PASS_SAME_DAY_LEGAL_SEQUENCE_UNKNOWN"
        require(case["entry_boundary_additional_evidence"],f"SAME_DAY_UNIT_BOUNDARY:{sid}")
    else:
        entry_status = "VENDOR_UNIT_OPEN_QUALITY_PASS"
    return {
        "period":case["period"],"security_id":sid,"status":"UNPRICED_DISTINCT_WARRANT_LEG",
        "frozen_label_status":gap["label_status"],"frozen_label_return":None,
        "historical_unit":case["unit_symbol"],"historical_unit_cusip":case["unit_cusip"],
        "unit_snapshot_category":unit_master["category"],"actual_security_type":"equity_unit",
        "expected_entry_day":entry_day,"expected_exit_day":exit_day,
        "expected_entry_at":calendar[entry_day],"expected_exit_at":calendar[exit_day],
        "entry_open_row":entry,"entry_open_status":entry_status,
        "successor_common_open_row":common_row,
        "successor_common_frozen_shares_per_nominal":str(scale),
        "successor_common_nominal_open_usd_exact":str(frac(common_row["open"])*scale),
        "successor_common_open_use":"Known leg only",
        "successor_warrant_cusip":case["warrant_cusip"],"successor_warrant_symbol":case["warrant_symbol"],
        "successor_warrant_exact_open":None,"warrant_source_matches":{"frozen_master":len(matched_master),
                                                                      "exact_frozen_rows":len(exact_warrant_rows)},
        "sample_integral_lot_if_fixed":{"original_units":attached.denominator,
                                        "nominal_successor_common":attached.denominator,
                                        "nominal_whole_detached_warrants":attached.numerator}
                                       if extra is None else None,
        "cyxtera_aggregate_warrant_allocation":extra_allocation(extra) if extra else None,
        "public_entitlement_evidence":case,"captured_exchange_identity":notice,
        "missing_minimum_evidence":{
            "every_case":f"Approved Nasdaq official regular opening (or permitted equivalent with exact opening provenance) for {case['warrant_symbol']} CUSIP {case['warrant_cusip']} at 09:30 ET on {exit_day}.",
            "additional_entry":case["entry_boundary_additional_evidence"],
            "additional_distribution":"Transfer-agent eligible-holder record, exact whole warrants or account-size rounding for the attached and distributable entitlements." if extra else None,
        },
        "accepted_new_economic_return":None,"actual_delivery_or_sale_at":None,
    }


def build():
    inputs = {"unit_terms":ref(HERE/"unit_terms.json"),"exchange_notices":ref(HERE/"exchange_notices.json"),
              "wave10_moderator":ref(HERE.parent/"wave10/moderator_replay.json",WAVE10_SHA)}
    terms, notices, prior = [json_ref(value) for value in inputs.values()]
    for name in ("security_master","quotes","calendar","gap_trace","contract"):
        inputs[name] = prior["inputs"][name]
    trace = json_ref(inputs["gap_trace"])
    contract = json_ref(inputs["contract"])
    require(inputs["quotes"] == contract["inputs"]["quotes"] == trace["sources"]["quotes"],"QUOTE_READSET_DRIFT")
    calendar = {row["session_date"]: row["open"] for row in
                csv.DictReader(StringIO(decompress(checked_bytes(inputs["calendar"])).decode()))}
    remainder = {key(row):row for row in prior["outside_this_scope"]
                 if row["remaining_evidence"].get("reason") == "distinct_warrant_open"}
    cases = {key(row):row for row in terms["cases"]}
    require(len(cases) == len(terms["cases"]) == len(notices) == 7 and cases.keys() == remainder.keys(),
            "WARRANT_SCOPE_DRIFT")
    inputs["frozen_label_files"] = {period: prior["inputs"]["frozen_label_files"][period]
                                     for period in sorted({k[0] for k in cases})}
    matching_labels = set()
    for period, source in inputs["frozen_label_files"].items():
        for label in csv.DictReader(StringIO(checked_bytes(source).decode())):
            k = (period, label["security_id"])
            if label["horizon_id"] != "1m" or k not in cases:
                continue
            row = remainder[k]
            require(k not in matching_labels and label["period_id"] == period and not label["forward_return"]
                    and label["expected_entry_at"] == calendar[row["expected_entry_day"]]
                    and label["expected_exit_at"] == calendar[row["expected_exit_day"]],
                    f"CALENDAR_AND_LABEL_BOUNDARY_DRIFT:{k}")
            matching_labels.add(k)
    require(matching_labels == cases.keys(), "MISSING_EXACT_FROZEN_LABEL_BOUNDARY")
    original = {key(row):row for row in trace["gaps"]}
    scope = {sid for _,sid in cases} | {row["common_id"] for row in cases.values()}
    warrant_names = {row[field] for row in cases.values() for field in ("old_warrant_symbol","warrant_symbol")}
    warrant_cusips = {row[field] for row in cases.values() for field in ("old_warrant_cusip","warrant_cusip")}
    reader = csv.DictReader(StringIO(checked_bytes(inputs["security_master"]).decode()))
    master, warrant_master = {}, []
    for row in reader:
        if row["security_id"] in scope:
            require(row["security_id"] not in master,"DUPLICATE_STABLE_SECURITY")
            master[row["security_id"]] = row
        if row["ticker"] in warrant_names or warrant_cusips & set(row["cusips"].split()):
            warrant_master.append(row)
    days = sorted({date.fromisoformat(row[field]) for row in remainder.values()
                   for field in ("expected_entry_day","expected_exit_day")})
    warrant_days = sorted({date.fromisoformat(row["expected_exit_day"]) for row in remainder.values()})
    requested = [
        [("permaticker","in",[provider(sid) for sid in sorted(scope)]),("date","in",days)],
        [("ticker","in",sorted(warrant_names)),("date","in",warrant_days)],
    ]
    warrant_ids = {int(row["permaticker"]) for row in warrant_master}
    if warrant_ids:
        requested.append([("permaticker","in",sorted(warrant_ids)),
                          ("date","in",warrant_days)])
    rows = parquet(inputs["quotes"], FROZEN_FIELDS, requested)
    by_key, warrant_rows = {}, []
    for row in rows:
        k = (f"SHARADAR:{row['permaticker']}",str(row["date"]))
        require(k not in by_key,"DUPLICATE_EXACT_QUOTE")
        by_key[k] = iso_row(row)
        if row["ticker"] in warrant_names or row["permaticker"] in warrant_ids:
            warrant_rows.append(by_key[k])
    findings = [assess(case,remainder[k],original[k],notices[str(case["notice"])],calendar,master,by_key,
                       warrant_master,warrant_rows) for k,case in sorted(cases.items())]
    return {
        "status":"SEVEN_IDENTITIES_AND_TERMS_RECONSTRUCTED_WITHOUT_ALLOWED_WARRANT_OPENS",
        "inputs":inputs,"findings":findings,"coverage":{
            "units_reviewed":len(findings),"successor_common_leg_exact_opens":len(findings),
            "approved_exact_warrant_open_values":0,
            "original_unit_entries_volume_blocked":sum("ZERO_VOLUME" in row["entry_open_status"] for row in findings),
            "original_unit_entries_same_day_clock_blocked":sum("SAME_DAY" in row["entry_open_status"] for row in findings),
            "new_eligible_stock_returns":0,"reference_sources":"public issuer and Nasdaq",
        }}


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output",required=True,type=Path)
    output = parser.parse_args().output.resolve()
    require(output.parent == HERE and output.name != "RESULT.json","OUTPUT_MUST_BE_ISOLATED")
    doc = build()
    output.write_text(json.dumps(doc,ensure_ascii=False,indent=2)+"\n")
    print(json.dumps(doc["coverage"],sort_keys=True))


if __name__ == "__main__":
    main()
