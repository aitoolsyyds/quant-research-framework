"""Replay only wave9's frozen gap keys, leaving historical labels untouched."""

from argparse import ArgumentParser
from collections import Counter, defaultdict
import csv
from datetime import date
from decimal import Decimal, localcontext
from fractions import Fraction
import gzip
from io import StringIO
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave7"))
from reconcile_spac_cases import (CALENDAR_BINDINGS, CODEBOOK, CONTRACT, CONTRACT_SHA,
    DENOMINATORS, MASTER_SHA, METADATA, RESEARCH, RESEARCH_SHA, ROUTE, TRACE, TRACE_SHA,
    UNIT_EVENTS, checked_bytes, instant, iso_row, json_ref, key, parquet, positive,
    provider, ref, require, single)


WAVE8 = HERE.parent / "wave8/moderator_replay.json"
WAVE8_SHA = "9155652abcb840fa22243f94be918c51b3dc4f9b72440deebe5f11b0653f896c"
POLICY_SHA = "c478e046bf791a8826aa5733d624fad16a042189353a0606f3876bae52d4ea12"
ADDENDUM_SHA = "cbd91e95a6b85c988d2064302caac27f4152837b74596ccc94a3ed05883341d3"
UNIT_POLICY_SHA = "a9ade1d41a652704b351982abb141ebf829cd6f3ff4f774a5f8edfb9c28f2062"
JULY_POLICY_SHA = "8dfcb991c935cd6e2c2295a7f17f4a99ed0ce4241e03d0f2a988b9bde07063ca"
EXACT = "exact_open_needed"
ORDINARY = "bind_action_amount_units_entitlement_and_timing"


def dec(value):
    return Decimal(str(value))


def mark(row, vendor, symbol, cusip, at, ratio):
    require(row["ticker"] == vendor and not row["zero_volume"] and row["field_issue_mask"] == 0
            and positive(row["volume"]), f"QUOTE_QUALITY:{symbol}:{at}")
    opening = positive(row["open"])
    require(positive(row["low"]) <= opening <= positive(row["high"])
            and Fraction(positive(row["closeunadj"])) / Fraction(positive(row["close"])) == ratio,
            f"QUOTE_UNIT_OR_RANGE:{symbol}:{at}")
    nominal = opening * ratio.numerator / ratio.denominator
    return {"symbol":symbol,"historical_cusip":cusip,"opening_at_utc":at.isoformat(),"frozen_row":row,
            "frozen_open_usd":str(opening),"historical_nominal_open_usd":str(nominal),
            "frozen_shares_per_historical_nominal_share":str(ratio)}


def assert_identity(master, ticker, cusips):
    require(master["ticker"] == ticker and master["currency"] == "USD"
            and "Common Stock" in master["category"] and set(cusips) <= set(master["cusips"].split()),
            f"FROZEN_IDENTITY:{ticker}")


def assert_rename(actions, old, new, first):
    for kind, ticker in (("tickerchangefrom",old),("tickerchangeto",new)):
        row = single(row for row in actions if row["action"] == kind)
        require(row["contraticker"] == ticker and row["date"] == first, f"RENAME_MISMATCH:{ticker}")
    require(single(row for row in actions if row["action"] == "spacmerger")["date"] == first,
            f"MARKET_EFFECTIVE_MISMATCH:{new}")


def price(case, gap, label, eligible, master, bars, actions, sessions):
    period, sid = key(case)
    start, end = gap["entry"], gap["exit_at"]
    at_start, at_end = sessions[start], sessions[end]
    method = case.get("method", "conditional_no_redemption")
    symbol = case.get("symbol", case.get("new_symbol"))
    event = case["event"]
    require(not gap["fixed_exceptions"] and label["label_status"] == gap["label_status"]
            and label["forward_return"] == "" and label["return_unit"] == "decimal"
            and eligible["eligible"] and eligible["exchange_reconstructed"] == "NASDAQ"
            and not eligible["label_availability_filters_membership"]
            and instant(label["signal_available_at"]) < at_start
            and all(instant(label[col]) == expected for col,expected in (
                ("entry_at",at_start),("expected_entry_at",at_start),
                ("exit_at",at_end),("expected_exit_at",at_end))),
            f"FROZEN_LABEL_POPULATION_OR_CALENDAR:{period}:{sid}")
    assert_identity(master[sid], case["vendor"], case["cusips"])
    window = [row for row in actions[sid] if start <= row["date"] <= end]
    require(Counter((row["action"],row["date"]) for row in window)
            == Counter((row["action"],row["date"]) for row in gap["actions"])
            and all(row["ticker"] == case["vendor"] for row in window), f"ACTION_TRACE_CHANGED:{sid}")
    if method == "conditional_no_redemption":
        require(all(row["action"] in METADATA for row in window), f"UNPRICED_ACTUAL_ACTION:{sid}")
    else:
        require(Counter(row["action"] for row in window) == Counter(case["event_codes"]),
                f"UNBOUND_ACTION:{sid}")
    unit_changes = sorted((row for row in actions[sid] if row["date"] >= start and row["action"] in UNIT_EVENTS),
                          key=lambda row: row["date"])
    specs = case.get("ordered_frozen_share_adjustments", [])
    if "frozen_share_adjustment" in case:
        specs = [case["frozen_share_adjustment"]]
    require(len(unit_changes) == len(specs), f"UNACCOUNTED_UNIT_EVENTS:{sid}")
    ratio = Fraction(1)
    splits = []
    for row, spec in zip(unit_changes, specs, strict=True):
        unit = Fraction(1, spec["old_to_new_denominator"])
        vendor_value = dec(row["value"])
        max_rounding = Fraction(Decimal(1).scaleb(vendor_value.as_tuple().exponent)) / 2
        require(end < row["date"] == spec["effective"] and row["action"] == "split"
                and row["ticker"] == case["vendor"]
                and row["source_unit_mode"] == "EVENT_POST_SHARES_PER_EVENT_PRE_SHARE"
                and row["value"] == spec["vendor_value"] and abs(Fraction(vendor_value) - unit) <= max_rounding
                and ("after_cusip" not in spec or spec["after_cusip"] in case["cusips"]),
                f"FROZEN_SPLIT_BRIDGE:{sid}:{row['date']}")
        ratio *= unit
        splits.append({"frozen_action":row,"source_terms":spec})

    old_cusip = new_cusip = case["cusips"][0]
    old_symbol = symbol
    if method in {"mandatory_spinoff","conditional_no_redemption","fresh_successor_open"}:
        new_cusip = case["cusips"][1]
    if method == "fresh_successor_open":
        old_cusip = new_cusip
        require(event < start == case["first_successor_open"]
                and all(row["date"] == start for row in window),
                f"SUCCESSOR_MUST_BE_A_FRESH_PURCHASE:{sid}")
        assert_rename(window, case["from_ticker"], symbol, start)
    if method == "conditional_no_redemption":
        old_symbol = case["old_symbol"]
        first = case["first_successor_open"]
        early_same_day = event == first and case.get("effective_clock") == "exchange_confirms_before_open"
        require(start <= case["redemption_deadline"] < event <= first <= end
                and (event < first or early_same_day)
                and all(day in sessions for day in (event,first,case["redemption_deadline"]))
                and case["share_delivery"] == "1" and case["cash"] == "0",
                f"SPAC_ORDINARY_CONTINUATION_TERMS:{sid}")
        assert_rename(window, old_symbol, symbol, first)

    entry_row = bars[(sid,start)]
    require(entry_row["open"] == gap["entry_quote"]["open"], f"ENTRY_TRACE_MISMATCH:{sid}")
    entry = mark(entry_row, case["vendor"], old_symbol, old_cusip, at_start, ratio)
    exit_quote = child_mark = None
    cash, parent_units, child_units = Decimal(0), 1, Fraction(0)
    dividend = None
    if method == "mandatory_cash":
        require(start < event <= end and case["effective_clock"] == "exchange_confirms_before_open"
                and gap["missing_open_sides"] == ["exit"] and (sid,end) not in bars and ratio == 1,
                f"NO_LEGAL_CASH_IN_PLACE_OF_EXIT:{sid}")
        cash = positive(case["cash"])
        if case["cash_sources"] == "frozen_cash_action_and_issuer":
            row = single(row for row in window if row["action"] == "acquisitioncash")
            require(row["date"] < event and dec(row["value"]) == cash
                    and row["source_unit_mode"] == "USD_PER_EVENT_NOMINAL_TARGET_SHARE",
                    f"WRONG_FROZEN_ACQUISITION_CASH:{sid}")
        else:
            require(case["cash_sources"] == "direct_issuer_and_exchange"
                    and not any(row["action"] == "acquisitioncash" for row in window),
                    f"ADJUDICATED_CASH_DIFFERS_FROM_TRACE:{sid}")
            dividend = case["dividend"]
            row = single(row for row in window if row["action"] == "dividend")
            require(start < row["date"] == dividend["vendor_ex_date"] < dividend["record_date"]
                    <= dividend["payment_date"] <= end and dec(row["value"]) == dec(dividend["amount"])
                    and row["source_unit_mode"] == "USD_PER_FIXED_SNAPSHOT_SPLIT_ADJUSTED_SHARE",
                    f"DIVIDEND_ENTITLEMENT_OR_UNITS:{sid}")
        terminal = cash + (dec(dividend["amount"]) if dividend else Decimal(0))
        parent_units = 0
    else:
        exit_row = bars[(sid,end)]
        require(not gap["missing_open_sides"] and exit_row["open"] == gap["exit_quote"]["open"],
                f"EXIT_TRACE_MISMATCH:{sid}")
        exit_quote = mark(exit_row, case["vendor"], symbol, new_cusip, at_end, ratio)
        terminal = dec(exit_quote["historical_nominal_open_usd"])
        if method == "quote_before_legal_action":
            require(end < event and all(row["date"] == end for row in window),
                    f"VENDOR_LAST_DAY_IS_NOT_LEGAL_CONVERSION:{sid}")
        if method == "mandatory_spinoff":
            require(start < event < end, f"SPINOFF_OUTSIDE_WINDOW:{sid}")
            child = case["child"]
            child_id = child["security_id"]
            assert_identity(master[child_id], child["ticker"], [child["cusip"]])
            child_units = Fraction(child["per_parent"])
            paired_parent = {row["action"]:row for row in window}
            reciprocal = single(row for row in actions[child_id] if row["action"] == "spunofffrom"
                                and row["date"] == event)
            require(all(row["contraticker"] == child["ticker"] and row["date"] == event for row in window)
                    and reciprocal["contraticker"] == case["vendor"] and Fraction(reciprocal["value"]) == child_units
                    and Fraction(paired_parent["spinoff"]["value"]) == child_units
                    and paired_parent["spinoffdividend"]["value"] == child["vendor_spinoff_reference"]
                    and not any(row["date"] >= event and (row["action"] in UNIT_EVENTS or
                                row["date"] <= end and row["action"] not in METADATA | {"spunofffrom"})
                                for row in actions[child_id]), f"INCORRECT_SPINOFF_BINDING:{sid}")
            child_mark = mark(bars[(child_id,end)], child["ticker"], child["ticker"], child["cusip"],
                              at_end, Fraction(1))
            terminal += dec(child_mark["historical_nominal_open_usd"]) * child_units.numerator / child_units.denominator
    return {
        "period":period,"security_id":sid,"horizon_id":"1m","route":gap["resolution_route"],
        "status":"CONDITIONAL_NO_REDEMPTION_ECONOMIC_OVERLAY" if method == "conditional_no_redemption"
                 else "ISOLATED_ECONOMIC_MARK",
        "method":method,"original_label":label,"terms":case,"entry":entry,"exit_quote":exit_quote,
        "child_exact_exit_quote":child_mark,"horizon_open_at_utc":at_end.isoformat(),
        "cash_merger_receivable_usd_per_nominal_share":str(cash),"declared_dividend":dividend,
        "nominal_parent_or_successor_shares":parent_units,
        "nominal_child_shares_per_parent_exact":str(child_units),
        "exact_whole_share_spinoff_lot":{"parent":child_units.denominator,"child":child_units.numerator}
                                        if child_units else None,
        "economic_end_per_historical_nominal_share_usd":str(terminal),
        "economic_end_per_original_frozen_unit_usd":str(terminal * ratio.denominator / ratio.numerator),
        "gross_economic_return_decimal":str(terminal / dec(entry["historical_nominal_open_usd"]) - 1),
        "frozen_action_window":window,"post_window_frozen_splits":splits,
        "actual_broker_election":None,"actual_broker_delivery_at":None,"actual_fill_at":None,
        "actual_cash_available_at":None,"post_outcome_only":True,
    }


def csv_rows(reference):
    return csv.DictReader(StringIO(checked_bytes(reference).decode()))


def build():
    inputs = {
        "policy":ref(HERE/"policy.json",POLICY_SHA),"terms":ref(HERE/"public_terms.json"),
        "missing_prices":ref(HERE/"missing_prices.json"),
        "scope_addendum":ref(HERE/"scope_addendum.json",ADDENDUM_SHA),
        "unit_scope":ref(HERE/"unit_scope.json",UNIT_POLICY_SHA),
        "july_scope":ref(HERE/"july_scope.json",JULY_POLICY_SHA),
        "prior_moderator_result":ref(WAVE8,WAVE8_SHA),"gap_trace":ref(TRACE,TRACE_SHA),
        "contract":ref(CONTRACT,CONTRACT_SHA),"label_registry":ref(RESEARCH,RESEARCH_SHA),
        "calendar_registry":ref(CALENDAR_BINDINGS),"price_dictionary":ref(CODEBOOK),
    }
    policy, terms, missing, addendum, unit_scope, july_scope, prior, trace, contract, original, calendar_registry = [
        json_ref(inputs[name]) for name in inputs if name != "price_dictionary"
    ]
    inputs["calendar"] = calendar_registry["calendar"]
    inputs["quotes"] = trace["sources"]["quotes"]
    inputs["actions"] = trace["sources"]["actions"]
    inputs["eligibility"] = contract["inputs"]["eligibility"]
    inputs["frozen_label_files"] = original["label_refs"]
    inputs["security_master"] = ref(Path(inputs["quotes"]["path"]).with_name("security_master_native.csv"), MASTER_SHA)
    require(trace["source_report_sha256"] == RESEARCH_SHA
            and trace["sources"] == {k:contract["inputs"][k] for k in ("quotes","actions")},
            "WRONG_SOURCE_QUOTE_OR_ACTION")
    codebook = csv.reader(StringIO(checked_bytes(inputs["price_dictionary"]).decode()))
    price_basis = single(row for row in codebook if row[:2] == ["stocks","open"])
    require("Split Adjusted" in price_basis[4] and "official exchange opening price" in price_basis[5],
            "WRONG_PRICE_DICTIONARY")
    calendar = list(csv.DictReader(StringIO(gzip.decompress(checked_bytes(inputs["calendar"])).decode())))
    sessions = {row["session_date"]:instant(row["open"]) for row in calendar}
    require(len(sessions) == len(calendar), "CALENDAR_DUPLICATE_DATE")

    unpriced = {key(row):row for row in prior["remaining_all"]}
    gaps = {key(row):row for row in trace["gaps"]}
    cases = {key(row):row for row in terms["cases"] + terms["conditional_spac"]}
    proposed = {tuple(raw.split("/")) for raw in policy["economic_candidates"] +
                policy["additional_spac_candidates"] + addendum["cases"] +
                unit_scope["cases"] + july_scope["cases"]}
    omitted = {key(row):row for row in terms["unresolved_spac_special"]}
    require(len(gaps) == len(trace["gaps"]) == 81 and len(unpriced) == len(prior["remaining_all"]) == 43
            and unpriced.keys() <= gaps.keys() and all(row["route"] == gaps[k]["resolution_route"]
                                                    for k,row in unpriced.items())
            and len(cases) == len(terms["cases"]) + len(terms["conditional_spac"]) == 19
            and cases.keys() <= proposed <= unpriced.keys() and proposed - cases.keys() <= omitted.keys()
            and len(gaps.keys()-unpriced.keys()) == policy["wave8_outcomes_reused_as_coverage_only"] == 38,
            "WAVE9_SCOPE_OVERLAP_OR_OMISSION")
    replay_ids = {k[1] for k in cases} | {case["child"]["security_id"]
                                        for case in cases.values() if "child" in case}
    planned = [(gaps[k]["entry"],gaps[k]["exit_at"]) for k in cases]
    boundary_days = sorted({day for pair in planned for day in pair})
    ids = sorted(provider(sid) for sid in replay_ids)
    freeze_master = list(csv_rows(inputs["security_master"]))
    master = {row["security_id"]:row for row in freeze_master if row["security_id"] in replay_ids}
    require(master.keys() == replay_ids, "MASTER_MISSING_BOUND_SECURITY")
    bars = {}
    for row in parquet(inputs["quotes"],["permaticker","date","ticker","open","low","high","close",
                        "closeunadj","volume","field_issue_mask","zero_volume"],
                       [("permaticker","in",ids),("date","in",[date.fromisoformat(day) for day in boundary_days])]):
        index = (f"SHARADAR:{row['permaticker']}",str(row["date"]))
        require(index not in bars,"DUPLICATE_EXACT_OPEN")
        bars[index] = iso_row(row)
    actions = defaultdict(list)
    for row in parquet(inputs["actions"],["permaticker","date","action","ticker","contraticker","value",
                        "source_unit_mode"],[("permaticker","in",ids)]):
        actions[f"SHARADAR:{row['permaticker']}"].append(iso_row(row))
    eligible = {}
    for row in parquet(inputs["eligibility"],["score_month","security_id","eligible","exchange_reconstructed",
                       "label_availability_filters_membership"],[("permaticker","in",ids),
                       ("score_month","in",[int(month) for month in DENOMINATORS])]):
        index = (str(row["score_month"]),row["security_id"])
        require(index not in eligible, "DUPLICATE_ELIGIBILITY")
        eligible[index] = row
    labels, denominators, valid = {}, {}, {}
    for month, reference in inputs["frozen_label_files"].items():
        rows = [row for row in csv_rows(reference) if row["horizon_id"] == "1m"]
        require(len({row["security_id"] for row in rows}) == len(rows),"DUPLICATE_1M_LABEL")
        denominators[month] = len(rows)
        valid[month] = sum(row["label_status"] == "valid" for row in rows)
        labels.update({(month,row["security_id"]):row for row in rows if (month,row["security_id"]) in cases})
    coverage = prior["coverage"]
    require(denominators == DENOMINATORS == coverage["frozen_eligible_by_period"]
            and valid == coverage["frozen_valid_by_period"],"DENOMINATORS_MOVED")

    with localcontext() as ctx:
        ctx.prec = 40
        priced = [price(cases[k],gaps[k],labels[k],eligible[k],master,bars,actions,sessions) for k in sorted(cases)]
    details = {(p,s):{"symbol":symbol,"reason":reason,"proof":proof,"sources":sources}
               for p,s,symbol,reason,proof,sources in missing}
    ordinary_unresolved = {key(row):row for row in terms["unresolved_special"]}
    remaining = unpriced.keys() - cases.keys()
    require(details.keys() == {k for k in remaining if unpriced[k]["route"] == EXACT}
            and ordinary_unresolved.keys() == {k for k in remaining if unpriced[k]["route"] == ORDINARY},
            "MISSING_EXACT_OR_ORDINARY_TRIAGE")
    warrant_symbols = {row["symbol"] for row in details.values() if row["reason"] == "distinct_warrant_open"}
    require(len(warrant_symbols) == 7 and not warrant_symbols & {row["ticker"] for row in freeze_master},
            "FROZEN_MASTER_WARRANT_MATCH_REQUIRES_REVIEW")
    all_native_symbols = {row["security_id"]:row["ticker"] for row in freeze_master}
    missed = []
    for k in sorted(remaining):
        row = gaps[k]
        evidence = omitted[k] if unpriced[k]["route"] == ROUTE else (
            details[k] if k in details else ordinary_unresolved[k])
        missed.append({"period":k[0],"security_id":k[1],"route":unpriced[k]["route"],
                       "expected_entry_day":row["entry"],"expected_exit_day":row["exit_at"],
                       "frozen_vendor_symbol":all_native_symbols[k[1]],
                       "frozen_entry_quote":row["entry_quote"],"frozen_exit_quote":row["exit_quote"],
                       "original_label_status":row["label_status"],
                       "gross_economic_return_decimal":None,"remaining_evidence":evidence})
    ordinary_cases = [row for row in priced if row["method"] != "conditional_no_redemption"]
    spac_cases = [row for row in priced if row["method"] == "conditional_no_redemption"]
    ordinary_total = coverage["ordinary_action_supplemental_economic_marks"] + len(ordinary_cases)
    spac_total = coverage["SPAC_conditioned_economic_marks_with_wave"] + len(spac_cases)
    require(81 - ordinary_total - spac_total == len(missed),"COVERAGE_DOES_NOT_RECONCILE")
    return {"status":"WAVE9_ISOLATED_COVERAGE_REPLAY","inputs":inputs,
            "ordinary_economic_marks":ordinary_cases,"conditional_no_redemption_marks":spac_cases,
            "remaining":missed,"coverage":{
                "frozen_eligible_by_period":denominators,"frozen_valid_by_period":valid,
                "frozen_eligible_total":sum(denominators.values()),"frozen_valid_total":sum(valid.values()),
                "original_frozen_gap_count":81,"prior_moderator_replayed_reused_count":38,
                "wave9_ordinary_economic_mark_count":len(ordinary_cases),
                "wave9_conditional_spac_count":len(spac_cases),
                "total_non_spac_conditioned_economic_marks":ordinary_total,
                "unpriced_without_apply_spac_scenario":81-ordinary_total,
                "total_separate_conditional_spac_marks":spac_total,
                "remaining_after_both_supplements":len(missed),
                "remaining_by_period":dict(Counter(row["period"] for row in missed)),
                "remaining_by_route":dict(Counter(row["route"] for row in missed)),
                "economic_coverage_including_scenario":sum(valid.values())+ordinary_total+spac_total,
                "additional_observed_actual_account_settlements":0,
                "formal_same_pool_full_benchmark_return":None}}


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    output = parser.parse_args().output.resolve()
    require(output.parent == HERE and output.name != "RESULT.json","OUTPUT_MUST_BE_ISOLATED_WAVE9_RESULT")
    result = build()
    output.write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
    print(json.dumps(result["coverage"],ensure_ascii=False,sort_keys=True))


if __name__ == "__main__":
    main()
