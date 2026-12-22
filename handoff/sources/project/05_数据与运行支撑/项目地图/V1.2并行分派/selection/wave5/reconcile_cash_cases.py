"""Read frozen Nasdaq research inputs and resolve six separate cash-equivalent labels."""
from argparse import ArgumentParser
from collections import Counter
import csv
from datetime import date
from decimal import Decimal, localcontext
from fractions import Fraction
from io import StringIO
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
CONTROL = HERE.parents[2] / "V1.2中控联调"
sys.path.insert(0, str(CONTROL))
from audit_same_pool_gaps import CONTRACT, CONTRACT_SHA, RESEARCH, RESEARCH_SHA, file_sha, parquet, require
from selection import checked_bytes, instant

TRACE = CONTROL / "same_pool_gap_trace.json"
TRACE_SHA = "98a17f650cd429bc589348ae4b0464f3b47b167c8ef67f819956d45485e379d6"
PRIOR = CONTROL / "same_pool_cash_mergers.json"
PRIOR_SHA = "a2dd97af6ac7c31d6b361e0d709813e6c843def0abe9acedf489178e9239a79e"
SPAC = HERE.parent / "wave2/run_001/label_overlay.json"
SPAC_SHA = "8f9801e352a0a97ebe1a2013ee28dd989fb577cf9592b3047f1afca894325ad6"
MASTER_SHA = "d2e27eda5c7ac49ad91d2602a3ab04d79e8f997006d63b4386ae2b3ed5b4d928"
ROUTE = "bind_action_amount_units_entitlement_and_timing"


def ref(path, sha=None):
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": sha or file_sha(path)}


def json_ref(reference):
    return json.loads(checked_bytes(reference))


def key(row):
    return row["period"], row["security_id"]


def on_day(value):
    return date.fromisoformat(str(value)[:10])


def positive(raw):
    value = Decimal(str(raw))
    require(value.is_finite() and value > 0, "PRICE_OR_AMOUNT_NOT_POSITIVE")
    return value


def buy_and_hold(case, gap, label, eligible, master, opening, events):
    start, end = instant(label["expected_entry_at"]), instant(label["expected_exit_at"])
    enter, exit_day = start.date().isoformat(), end.date().isoformat()
    close = case["legal_close_date"]
    policy_time = case["legal_close_clock"]
    require(instant(label["signal_available_at"]) < start < end
            and (enter, exit_day) == (gap["entry"], gap["exit_at"])
            and enter < close <= exit_day
            and (close != exit_day or policy_time == "before_nasdaq_open_confirmed"),
            "LEGAL_EFFECTIVE_TIME_OUTSIDE_ECONOMIC_WINDOW")
    require(gap["label_status"] == label["label_status"] == "action_unresolved"
            and label["forward_return"] == "" and label["return_unit"] == "decimal"
            and gap["missing_open_sides"] == ["exit"] and gap["exit_quote"] is None
            and not gap["fixed_exceptions"], "PREEXISTING_LABEL_OR_EXIT_CHANGED")
    require(eligible["eligible"] and eligible["exchange_reconstructed"] == "NASDAQ"
            and not eligible["label_availability_filters_membership"]
            and master["ticker"] == case["vendor_ticker"] == opening["ticker"]
            and master["currency"] == "USD" and case["cusip"] in master["cusips"].split(),
            "SECURITY_OR_FROZEN_UNIVERSE_MISMATCH")
    require(not opening["zero_volume"] and opening["field_issue_mask"] == 0
            and opening["open"] == gap["entry_quote"]["open"]
            and opening["ticker"] == gap["entry_quote"]["ticker"], "ENTRY_OPEN_MISMATCH")

    observed = positive(opening["open"])
    unadjusted_close = positive(opening["closeunadj"])
    normalized_close = positive(opening["close"])
    scale = unadjusted_close / normalized_close
    later_scales = [row for row in events if on_day(row["date"]) >= start.date()
                    and row["action"] in ("split", "adrratiosplit", "stockdividend", "splitdividend")]
    require(scale == 1 and not later_scales, "PRICE_BASIS_REQUIRES_SEPARATE_UNIT_BRIDGE")
    in_window = [row for row in events if enter <= str(row["date"]) <= exit_day]
    typed_codes = Counter(row["action"] for row in in_window)
    require(typed_codes == Counter(case["vendor_event_codes"])
            == Counter(row["action"] for row in gap["actions"]), "UNMODELLED_ECONOMIC_ACTION")
    cash_event, = [row for row in in_window if row["action"] == "acquisitioncash"]
    merger_amount = positive(case["cash_per_nominal_traded_security"])
    require(str(cash_event["date"]) == case["vendor_cash_event_date"]
            and enter < str(cash_event["date"]) <= close
            and cash_event["ticker"] == case["vendor_ticker"]
            and cash_event["official_unittype"] == "USD/share"
            and cash_event["source_unit_mode"] == "USD_PER_EVENT_NOMINAL_TARGET_SHARE"
            and positive(cash_event["value"]) == merger_amount, "OFFICIAL_AND_FROZEN_CASH_DISAGREE")
    if case["vendor_ticker"] != case["market_ticker"]:
        alias, = [row for row in in_window if row["action"] == "tickerchangefrom"]
        require(alias["contraticker"] == case["market_ticker"], "UNPROVEN_VENDOR_ALIAS")

    dividends = [row for row in in_window if row["action"] == "dividend"]
    div_total = Decimal(0)
    for term, row in zip(case["dividends"], dividends, strict=True):
        dividend = positive(term["cash_per_nominal_traded_security"])
        require(term["vendor_date"] == str(row["date"])
                and enter < term["record_date"] <= close
                and term["record_date"] <= term["issuer_payment_date"]
                and row["source_unit_mode"] == "USD_PER_FIXED_SNAPSHOT_SPLIT_ADJUSTED_SHARE"
                and positive(row["value"]) == dividend / scale
                and term["included_in_merger_cash"] is False, "DIVIDEND_ENTITLEMENT_OR_UNIT_MISMATCH")
        div_total += dividend
    if "cash_components" in case:
        require(sum(map(positive, case["cash_components"])) == merger_amount,
                "PAIRED_SHARE_MERGER_LEGS_MISMATCH")
        require(merger_amount + div_total == positive(case["all_in_disclosed_total"]),
                "PAIRED_DIVIDEND_DOUBLE_COUNTED")

    native_open = observed * scale
    economic_receipt = merger_amount + div_total
    adjusted_receipt = economic_receipt / scale
    result = adjusted_receipt / observed - 1
    exact = Fraction(economic_receipt) / Fraction(native_open) - 1
    require(abs(Fraction(result) - exact) < Fraction(1, 10**29), "NOMINAL_AND_ADJUSTED_RETURNS_DIFFER")
    return {
        "status": "SUPPLEMENTAL_GROSS_ECONOMIC_ESTIMATE",
        "period": case["period"], "security_id": case["security_id"], "horizon_id": "1m",
        "stable_security_class": case["class"], "vendor_ticker": case["vendor_ticker"],
        "historical_ticker": case["market_ticker"], "cusip": case["cusip"], "currency": "USD",
        "original_label_status": label["label_status"], "original_forward_return": None,
        "entry_at": start.isoformat(), "horizon_exit_at": end.isoformat(),
        "frozen_entry_open": str(observed), "nominal_entry_open_from_bound_unit": str(native_open),
        "entry_nominal_close": str(unadjusted_close), "entry_normalized_close": str(normalized_close),
        "nominal_close_to_normalized_close_ratio": str(scale), "original_exit_open": None,
        "legal_effective_date": close, "legal_effective_clock": policy_time,
        "vendor_acquisitioncash_event_date": str(cash_event["date"]),
        "exchange_trade_end_evidence": case["exchange_trade_end"],
        "nominal_merger_cash_per_traded_security": str(merger_amount),
        "nominal_dividends_per_traded_security": str(div_total),
        "dividend_components": case["dividends"],
        "economic_value_per_frozen_unit_at_horizon": str(adjusted_receipt),
        "entitlement_policy": case["entitlement"], "gross_economic_return": str(result),
        "exact_gross_economic_return_fraction": str(exact),
        "cash_credited_to_account_at": None, "cash_reinvestment_at": None,
        "source_roles": {
            "vendor_action_counts": dict(typed_codes), "primary_sources": case["primary_sources"],
            "acquisitionby": "context only; no market-cap values added to consideration",
        },
    }


def build():
    source_refs = {
        "gap_trace": ref(TRACE, TRACE_SHA), "existing_cash_overlays": ref(PRIOR, PRIOR_SHA),
        "separate_BRPA_SPAC_overlay": ref(SPAC, SPAC_SHA),
        "formal_contract": ref(CONTRACT, CONTRACT_SHA), "parent_frozen_replay": ref(RESEARCH, RESEARCH_SHA),
        "official_terms_register": ref(HERE / "public_terms.json"),
    }
    trace = json_ref(source_refs["gap_trace"])
    cash = json_ref(source_refs["existing_cash_overlays"])
    spac = json_ref(source_refs["separate_BRPA_SPAC_overlay"])
    contract = json_ref(source_refs["formal_contract"])
    frozen = json_ref(source_refs["parent_frozen_replay"])
    spac_key = (spac["period_id"], spac["security_id"])

    cases = json_ref(source_refs["official_terms_register"])["cases"]
    gaps = {key(row): row for row in trace["gaps"]}
    prior_keys = {key(row) for row in cash["overlays"]}
    selected = {key(row): row for row in cases}
    require(len(gaps) == 81 and len(prior_keys) == 5 and prior_keys <= gaps.keys()
            and len(cases) == len(selected) == 6 and not selected.keys() & prior_keys
            and spac_key in gaps and spac_key not in selected and spac_key not in prior_keys
            and trace["source_report_sha256"] == RESEARCH_SHA
            and all(gaps[k]["resolution_route"] == ROUTE for k in selected),
            "WRONG_FROZEN_ROUTES_OR_DUPLICATE_OVERLAYS")
    require(all(trace["sources"][name] == contract["inputs"][name] for name in ("quotes", "actions")),
            "TRACE_INPUTS_DIFFER_FROM_FORMAL_CONTRACT")

    ids = sorted({int(row["security_id"].split(":")[1]) for row in cases})
    dates = sorted({date.fromisoformat(gaps[k][field]) for k in selected for field in ("entry", "exit_at")})
    quotes = parquet(trace["sources"]["quotes"],
                     ["permaticker", "date", "open", "close", "closeunadj", "zero_volume", "ticker", "field_issue_mask"],
                     [("permaticker", "in", ids), ("date", "in", dates)])
    price_grid = {(row["permaticker"], row["date"].isoformat()): row for row in quotes}
    require(len(price_grid) == len(quotes), "AMBIGUOUS_QUOTE_GRID")
    actions = parquet(trace["sources"]["actions"],
                      ["permaticker", "date", "action", "ticker", "value", "contraticker",
                       "official_unittype", "source_unit_mode"], [("permaticker", "in", ids)])
    eligibility_ref = contract["inputs"]["eligibility"]
    eligible_rows = parquet(eligibility_ref, ["score_month", "security_id", "eligible",
                                              "exchange_reconstructed", "label_availability_filters_membership"],
                            [("permaticker", "in", ids),
                             ("score_month", "in", sorted({int(k[0]) for k in selected}))])
    eligible = {(str(row["score_month"]), row["security_id"]): row for row in eligible_rows}
    require(len(eligible) == len(eligible_rows), "DUPLICATE_ELIGIBILITY")
    master_ref = ref(Path(trace["sources"]["quotes"]["path"]).with_name("security_master_native.csv"), MASTER_SHA)
    reader = csv.DictReader(StringIO(checked_bytes(master_ref).decode()))
    security_ids = {k[1] for k in selected}
    master_rows = [row for row in reader if row["security_id"] in security_ids]
    master = {row["security_id"]: row for row in master_rows}
    require(len(master_rows) == len(master) == len(security_ids), "AMBIGUOUS_SECURITY_MASTER")
    label_rows = []
    for period in sorted({k[0] for k in selected}):
        rows = csv.DictReader(StringIO(checked_bytes(frozen["label_refs"][period]).decode()))
        label_rows.extend(row for row in rows if row["horizon_id"] == "1m"
                          and (row["period_id"], row["security_id"]) in selected)
    labels = {(row["period_id"], row["security_id"]): row for row in label_rows}
    require(len(labels) == len(label_rows) == len(selected), "MISSING_OR_DUPLICATE_FROZEN_LABEL")
    results = []
    with localcontext() as context:
        context.prec = 36
        for k, case in selected.items():
            sid = int(case["security_id"].split(":")[1])
            gap = gaps[k]
            require((sid, gap["exit_at"]) not in price_grid, "TERMINAL_PRICE_EXISTS_REQUIRES_REVIEW")
            events = [row for row in actions if row["permaticker"] == sid]
            results.append(buy_and_hold(case, gap, labels[k], eligible[k], master[k[1]],
                                        price_grid[sid, gap["entry"]], events))
    outstanding = [dict(period=k[0], security_id=k[1],
                        status=row["label_status"], route=row["resolution_route"])
                   for k, row in gaps.items() if k not in selected and k not in prior_keys]
    return {
        "status": "SIX_ISOLATED_CASH_ECONOMIC_CASES_REPRODUCED",
        "scope": "original time windows, ordinary eligible holder carried through close, no appraisal",
        "valuation_policy": "Undiscounted gross entitlement, expressed in the same frozen split unit as entry. No assumed broker credit or reinvestment.",
        "prior_SPAC_kept_separate": {"period": spac_key[0], "security_id": spac_key[1],
                                    "exclusion_from_this_batch": "Only already-accepted five cash overlays and six new cases deducted in gap inventory."},
        "input_references": {**source_refs, **trace["sources"], "security_master": master_ref,
                             "eligibility": eligibility_ref, "frozen_label_files": frozen["label_refs"]},
        "cash_cases": results,
        "inventory": {
            "original_frozen_gaps": len(gaps), "prior_cash_cases": len(prior_keys),
            "new_cash_cases": len(results), "remaining_after_11_cash_cases": len(outstanding),
            "original_route_candidates": trace["resolution_routes"][ROUTE],
            "remaining_by_period": dict(Counter(row["period"] for row in outstanding)),
            "remaining_by_route": dict(Counter(row["route"] for row in outstanding)),
            "remaining_cases": outstanding,
        },
    }


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    require(args.output.resolve().parent == HERE, "OUTPUT_MUST_STAY_IN_WAVE5")
    report = build()
    with args.output.open("x", encoding="utf-8") as handle:
        json.dump(report, handle, ensure_ascii=False, allow_nan=False, indent=2)
        handle.write("\n")
