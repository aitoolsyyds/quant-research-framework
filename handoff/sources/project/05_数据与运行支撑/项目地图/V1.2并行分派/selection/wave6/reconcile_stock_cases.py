"""Price eight proven share-exchange entitlements at their frozen one-month exit opens."""
from argparse import ArgumentParser
from collections import Counter
import csv
from datetime import date, time
from decimal import Decimal, localcontext
from fractions import Fraction
from io import StringIO
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
CONTROL = HERE.parents[2] / "V1.2中控联调"
sys.path.insert(0, str(CONTROL))
sys.path.insert(0, str(HERE.parent / "wave5"))
from reconcile_cash_cases import (CONTRACT, CONTRACT_SHA, MASTER_SHA, PRIOR, PRIOR_SHA,
                                  RESEARCH, RESEARCH_SHA, ROUTE, SPAC, SPAC_SHA,
                                  TRACE, TRACE_SHA, checked_bytes, instant, json_ref,
                                  key, parquet, positive, ref, require)

WAVE5 = HERE.parent / "wave5/moderator_overlays.json"
WAVE5_SHA = "275fe5901ec4f1c4b3f996eeab4d188c09f0e6a3418a59d1a2ccf36a275ef038"
UNIT_ACTIONS = {"split", "adrratiosplit", "stockdividend", "splitdividend"}
DENOMINATORS = {"202104": 2848, "202105": 2913, "202106": 2957}


def provider(security_id):
    namespace, number = security_id.split(":")
    require(namespace == "SHARADAR", "SECURITY_NAMESPACE_MISMATCH")
    return int(number)


def bound_open(row, security, day):
    require(row["permaticker"] == provider(security["security_id"])
            and row["date"] == day and row["ticker"] == security["vendor_ticker"]
            and row["field_issue_mask"] == 0 and not row["zero_volume"], "EXACT_OPEN_MISMATCH")
    scale = positive(row["closeunadj"]) / positive(row["close"])
    return {
        "frozen_source_row": row,
        "frozen_open_per_normalized_unit": str(positive(row["open"])),
        "nominal_to_frozen_unit_multiplier": str(scale),
        "nominal_open_inferred_from_frozen_open_and_unit": str(positive(row["open"]) * scale),
    }


def recipient_scale(case, recipient_events, acquisition_day, observed_scale):
    unit_events = [row for row in recipient_events
                   if row["date"] >= acquisition_day and row["action"] in UNIT_ACTIONS]
    if "recipient_unit_event" not in case:
        require(observed_scale == 1 and not unit_events, "UNPROVEN_RECIPIENT_UNIT_BASIS")
        return unit_events
    bridge = case["recipient_unit_event"]
    require(bridge["date"] > acquisition_day and len(unit_events) == 2,
            "UNEXPECTED_RECIPIENT_UNIT_EVENT_SET")
    signatures = {(row["action"], row["source_unit_mode"]): (row["date"], positive(row["value"]))
                  for row in unit_events}
    require(signatures == {
        ("split", "EVENT_POST_SHARES_PER_EVENT_PRE_SHARE"):
            (bridge["date"], Decimal(bridge["nominal_to_frozen"])),
        ("adrratiosplit", "ADR_UNDERLYING_SHAREFACTOR_TRANSFORM_NOT_ADDITIVE_STOCK_SPLIT"):
            (bridge["date"], Decimal(bridge["vendor_adrratiosplit"])),
    } and observed_scale == Decimal(bridge["nominal_to_frozen"]), "RECIPIENT_UNIT_BRIDGE_MISMATCH")
    return unit_events


def economic_case(case, gap, label, eligibility, quotes, actions):
    target, recipient = case["target"], case["recipient"]
    target_id, recipient_id = map(provider, (target["security_id"], recipient["security_id"]))
    start, end = instant(label["expected_entry_at"]), instant(label["expected_exit_at"])
    enter, exit_day = start.date().isoformat(), end.date().isoformat()
    legal_day, event_day = case["legal_effective_date"], case["vendor_event_date"]
    require(instant(label["signal_available_at"]) < start < end and start.time() == end.time() == time(13, 30)
            and (enter, exit_day) == (gap["entry"], gap["exit_at"])
            and enter < event_day <= legal_day <= exit_day
            and (legal_day < exit_day or case["legal_effective_time_eastern"] == "before_open"),
            "EFFECTIVE_ACTION_MUST_BE_BEFORE_HORIZON_OPEN")
    require(gap["label_status"] == label["label_status"] == "action_unresolved"
            and label["forward_return"] == "" and label["return_unit"] == "decimal"
            and not gap["fixed_exceptions"] and eligibility["eligible"]
            and eligibility["exchange_reconstructed"] == "NASDAQ"
            and not eligibility["label_availability_filters_membership"], "FROZEN_LABEL_OR_ELIGIBILITY_CHANGED")

    entry = bound_open(quotes[target_id, enter], target, enter)
    exit_mark = bound_open(quotes[recipient_id, exit_day], recipient, exit_day)
    target_exit = quotes.get((target_id, exit_day))
    require(entry["frozen_source_row"]["open"] == gap["entry_quote"]["open"], "TRACE_ENTRY_MISMATCH")
    if "quarantined_target_exit" in case:
        require(target_exit is not None and target_exit["open"] == gap["exit_quote"]["open"] == 165.21
                and case["target_last_trade_date"] < legal_day == exit_day
                and not gap["missing_open_sides"], "PRAH_TRADING_CESSATION_CONFLICT_CHANGED")
    else:
        require(target_exit is None and gap["exit_quote"] is None
                and gap["missing_open_sides"] == ["exit"], "UNEXPLAINED_TARGET_EXIT_BAR")

    target_factor = Decimal(entry["nominal_to_frozen_unit_multiplier"])
    recipient_factor = Decimal(exit_mark["nominal_to_frozen_unit_multiplier"])
    require(target_factor == 1 and not any(row["date"] >= enter and row["action"] in UNIT_ACTIONS
                                           for row in actions[target_id]), "UNPROVEN_TARGET_UNIT_BASIS")
    unit_evidence = recipient_scale(case, actions[recipient_id], legal_day, recipient_factor)
    require(not unit_evidence or min(row["date"] for row in unit_evidence) > exit_day,
            "IN_WINDOW_RECIPIENT_UNIT_CHANGE_REQUIRES_A_SEPARATE_BRIDGE")
    target_events = [row for row in actions[target_id] if enter <= row["date"] <= exit_day]
    recipient_events = [row for row in actions[recipient_id] if event_day <= row["date"] <= exit_day]

    ratio = positive(case["nominal_stock_ratio"])
    gross_cash = Decimal(case["cash_contract_per_target"])
    depositary_fees = sum(map(positive, case.get("fixed_depositary_fees", ())), Decimal(0))
    cash = gross_cash - depositary_fees
    require(cash >= 0, "NEGATIVE_CONTRACT_CASH")
    expected_codes = ["delisted", "acquisitionby", "acquisitionstock"]
    if cash:
        expected_codes.append("acquisitioncash")
    if "target_relation" in case:
        expected_codes.append("relation")
    require(Counter(row["action"] for row in target_events) == Counter(expected_codes)
            == Counter(row["action"] for row in gap["actions"])
            and all(row["date"] == event_day and row["ticker"] == target["vendor_ticker"]
                    for row in target_events), "UNCLASSIFIED_TARGET_ACTION")
    legs = {row["action"]: row for row in target_events}
    stock = legs["acquisitionstock"]
    require(positive(stock["value"]) == ratio and stock["official_unittype"] == "ratio"
            and stock["source_unit_mode"] == "EVENT_NOMINAL_RECEIVER_SHARES_PER_EVENT_NOMINAL_TARGET_SHARE"
            and stock["contraticker"] == recipient["vendor_ticker"], "FROZEN_STOCK_TERMS_DISAGREE")
    if cash:
        cash_leg = legs["acquisitioncash"]
        require(positive(cash_leg["value"]) == cash and cash_leg["official_unittype"] == "USD/share"
                and cash_leg["source_unit_mode"] == "USD_PER_EVENT_NOMINAL_TARGET_SHARE"
                and cash_leg["contraticker"] == recipient["vendor_ticker"], "FROZEN_CASH_TERMS_DISAGREE")
    if "target_relation" in case:
        require(legs["relation"]["contraticker"] == case["target_relation"], "PREFERRED_RELATION_CHANGED")

    dividend_term = case.get("recipient_dividend")
    dividend_rows = [row for row in recipient_events if row["action"] == "dividend"]
    require(all(row["action"] in {"acquisitionof", "dividend"} for row in recipient_events)
            and len(dividend_rows) == bool(dividend_term), "UNBOUND_RECIPIENT_ACTION_OR_DIVIDEND")
    dividend = Decimal(0)
    if dividend_term:
        dividend = positive(dividend_term["nominal_cash_per_recipient"])
        row, = dividend_rows
        require(row["date"] == dividend_term["ex_date"]
                and legal_day < row["date"] <= exit_day
                and row["date"] <= dividend_term["record_date"] <= exit_day
                and dividend_term["record_date"] <= dividend_term["payment_date"]
                and row["official_unittype"] == "USD/share"
                and row["source_unit_mode"] == "USD_PER_FIXED_SNAPSHOT_SPLIT_ADJUSTED_SHARE"
                and positive(row["value"]) == dividend / recipient_factor, "DIVIDEND_ENTITLEMENT_OR_UNIT_MISMATCH")

    theoretical_lot = Fraction(ratio)
    quantity = ratio * recipient_factor / target_factor
    stock_value = quantity * positive(exit_mark["frozen_open_per_normalized_unit"])
    dividend_value = quantity * dividend / recipient_factor
    cash_value = cash / target_factor
    economic = stock_value + dividend_value + cash_value
    result = economic / positive(entry["frozen_open_per_normalized_unit"]) - 1
    return {
        "period": case["period"], "security_id": case["security_id"], "horizon_id": "1m",
        "status": "SUPPLEMENTAL_ECONOMIC_MARK_BEFORE_ACCOUNT_SPECIFIC_COSTS",
        "target": target, "recipient": recipient, "currency": "USD",
        "entry_at": start.isoformat(), "horizon_exit_at": end.isoformat(),
        "original_label_status": label["label_status"], "original_forward_return": None,
        "target_entry_open_evidence": entry, "recipient_exit_open_evidence": exit_mark,
        "quarantined_target_exit_quote": target_exit,
        "quarantine_reason": case.get("quarantined_target_exit"),
        "legal_effective_date": legal_day, "legal_effective_time_eastern": case["legal_effective_time_eastern"],
        "nominal_recipient_units_per_nominal_target": str(ratio),
        "theoretical_exact_lot_in_nominal_target_units": theoretical_lot.denominator,
        "theoretical_exact_lot_in_nominal_recipient_units": theoretical_lot.numerator,
        "fraction_terms": case["fraction_terms"],
        "frozen_recipient_units_per_frozen_target": str(quantity),
        "recipient_unit_events": unit_evidence, "target_vendor_events": target_events,
        "recipient_vendor_events_in_window": recipient_events,
        "merger_cash_contract_per_nominal_target": str(gross_cash),
        "fixed_depositary_fees_per_nominal_target": str(depositary_fees),
        "merger_cash_economic_value_per_frozen_target": str(cash_value),
        "recipient_dividend": dividend_term, "recipient_dividend_economic_value_per_frozen_target": str(dividend_value),
        "recipient_stock_economic_value_per_frozen_target": str(stock_value),
        "economic_value_per_frozen_target_at_horizon": str(economic),
        "economic_return_decimal": str(result),
        "cash_credited_at": None, "cash_available_to_reinvest_at": None, "securities_delivered_at": None,
        "account_specific_cash_in_lieu": None, "executed_exit_at": None,
        "election_policy": case.get("election_policy"),
        "holder_specific_deductions": case.get("holder_specific_deductions"),
        "sources": case["sources"],
    }


def build():
    refs = {
        "gap_trace": ref(TRACE, TRACE_SHA), "prior_cash_overlays": ref(PRIOR, PRIOR_SHA),
        "wave5_independently_replayed": ref(WAVE5, WAVE5_SHA), "separate_BRPA": ref(SPAC, SPAC_SHA),
        "contract": ref(CONTRACT, CONTRACT_SHA), "frozen_replay": ref(RESEARCH, RESEARCH_SHA),
        "public_terms": ref(HERE / "public_terms.json"),
    }
    trace, cash, wave5, spac, contract, frozen, official = map(json_ref, refs.values())
    selected = {key(row): row for row in official["cases"]}
    gaps = {key(row): row for row in trace["gaps"]}
    prior_cash = {key(row) for row in cash["overlays"]}
    prior_wave5 = {key(row) for row in wave5["cash_cases"]}
    used = prior_cash | prior_wave5
    spac_key = (spac["period_id"], spac["security_id"])
    require(len(gaps) == len(trace["gaps"]) == 81 and len(prior_cash) == 5 and len(prior_wave5) == 6
            and len(used) == 11 and used <= gaps.keys() and len(selected) == len(official["cases"]) == 8
            and not selected.keys() & used and spac_key not in (selected.keys() | used)
            and trace["source_report_sha256"] == RESEARCH_SHA
            and all(gaps[k]["resolution_route"] == ROUTE for k in selected.keys() | used),
            "WRONG_SCOPE_OR_PREVIOUSLY_APPLIED_CASE")
    require(all(trace["sources"][name] == contract["inputs"][name] for name in ("quotes", "actions")),
            "TRACE_DIFFERS_FROM_CONTRACT")
    identities = {row[side]["security_id"]: row[side] for row in selected.values()
                  for side in ("target", "recipient")}
    ids = sorted(map(provider, identities))
    days = sorted({date.fromisoformat(gaps[k][field]) for k in selected for field in ("entry", "exit_at")})
    quote_rows = parquet(trace["sources"]["quotes"], ["permaticker", "date", "ticker", "open", "close",
                         "closeunadj", "volume", "zero_volume", "field_issue_mask"],
                         [("permaticker", "in", ids), ("date", "in", days)])
    quotes = {(row["permaticker"], row["date"].isoformat()): dict(row, date=row["date"].isoformat())
              for row in quote_rows}
    require(len(quotes) == len(quote_rows), "NON_UNIQUE_QUOTE_GRID")
    action_rows = parquet(trace["sources"]["actions"], ["permaticker", "date", "action", "ticker",
                          "value", "contraticker", "official_unittype", "source_unit_mode"],
                          [("permaticker", "in", ids)])
    actions = {sid: [dict(row, date=str(row["date"])) for row in action_rows if row["permaticker"] == sid]
               for sid in ids}
    eligibility_ref = contract["inputs"]["eligibility"]
    allowed = parquet(eligibility_ref, ["score_month", "security_id", "eligible",
                                       "exchange_reconstructed", "label_availability_filters_membership"],
                      [("permaticker", "in", sorted({provider(k[1]) for k in selected})),
                       ("score_month", "in", list(map(int, DENOMINATORS)))])
    eligibility = {(str(row["score_month"]), row["security_id"]): row for row in allowed}
    require(len(eligibility) == len(allowed), "NON_UNIQUE_ELIGIBILITY")

    master_ref = ref(Path(trace["sources"]["quotes"]["path"]).with_name("security_master_native.csv"), MASTER_SHA)
    master = list(csv.DictReader(StringIO(checked_bytes(master_ref).decode())))
    for sid, security in identities.items():
        row, = [row for row in master if row["security_id"] == sid]
        require(row["currency"] == "USD" and row["ticker"] == security["vendor_ticker"]
                and security["cusip"] in row["cusips"].split(), "SECURITY_MASTER_CONTRADICTION")
        security["frozen_master_category"] = row["category"]

    labels = {}
    denominator = {}
    original_valid = {}
    for period in DENOMINATORS:
        rows = list(csv.DictReader(StringIO(checked_bytes(frozen["label_refs"][period]).decode())))
        one_month = [row for row in rows if row["horizon_id"] == "1m"]
        require(len({row["security_id"] for row in one_month}) == len(one_month)
                and all(row["period_id"] == period for row in one_month), "NON_UNIQUE_ONE_MONTH_DENOMINATOR")
        denominator[period] = len(one_month)
        original_valid[period] = sum(row["label_status"] == "valid" for row in one_month)
        labels.update({(period, row["security_id"]): row for row in one_month
                       if (period, row["security_id"]) in selected})
    require(denominator == DENOMINATORS and all(
            (denominator[p], original_valid[p]) ==
            (frozen["same_pool_benchmark"][p]["eligible"], frozen["same_pool_benchmark"][p]["valid"])
            and frozen["same_pool_benchmark"][p]["full_eligible_equal_weight_return"] is None
            for p in denominator), "FROZEN_POLICY_DENOMINATOR_CHANGED")

    with localcontext() as context:
        context.prec = 40
        output = [economic_case(case, gaps[k], labels[k], eligibility[k], quotes, actions)
                  for k, case in selected.items()]
    remaining = [dict(period=k[0], security_id=k[1], route=row["resolution_route"])
                 for k, row in gaps.items() if k not in used and k not in selected]
    return {
        "status": "EIGHT_ISOLATED_SHARE_EXCHANGE_ECONOMIC_MARKS",
        "scope": "Original eligible same-pool 1m seats. Hold old security through merger and retain consideration. Use default ADS route for ALXN and a standardized exact-share lot in each case.",
        "availability": "Undiscounted economic entitlements before account-specific deductions. Broker credit, access to shares, executable trade and reinvestment remain unknown.",
        "quote_policy": "Exact horizon-date frozen provider open. close and closeunadj only establish the normalization ratio. Historical nominal open is inferred from that ratio.",
        "input_references": {**refs, **trace["sources"], "eligibility": eligibility_ref,
                             "security_master": master_ref, "label_files": frozen["label_refs"]},
        "overlays": output,
        "inventory": {
            "eligible_denominators": denominator, "original_valid_counts": original_valid,
            "original_missing_count": len(gaps), "prior_cash_supplements": len(used),
            "new_stock_supplements": len(output), "economically_marked_after_19": sum(denominator.values()) - len(remaining),
            "remaining_missing_count": len(remaining),
            "remaining_by_period": dict(Counter(row["period"] for row in remaining)),
            "remaining_by_route": dict(Counter(row["route"] for row in remaining)),
            "full_same_pool_return": None, "remaining": remaining,
            "separate_BRPA_not_deducted": {"period": spac_key[0], "security_id": spac_key[1]},
        },
    }


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    require(args.output.resolve().parent == HERE, "OUTPUT_MUST_STAY_IN_WAVE6")
    with args.output.resolve().open("x", encoding="utf-8") as handle:
        try:
            json.dump(build(), handle, ensure_ascii=False, allow_nan=False, indent=2)
            handle.write("\n")
        except Exception:
            args.output.resolve().unlink()
            raise
