"""Generate isolated SPAC continuations and retain the frozen label denominator."""
from argparse import ArgumentParser
from collections import Counter
import csv
from datetime import date, datetime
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
    CROSS, DENOMINATORS, MASTER_SHA, METADATA, RESEARCH, RESEARCH_SHA, ROUTE, SPAC,
    SPAC_SHA, TRACE, TRACE_SHA, UNIT_EVENTS, WAVE6, checked_bytes, instant, iso_row,
    json_ref, key, parquet, plain_html, positive, provider, ref, require, single)


WAVE7 = HERE.parent / "wave7/moderator_recheck_a.json"
WAVE7_SHA = "c75de38ada37f35645ffc2b9a1c6504aae6279a13a6823225e45bcede8c6aac7"
POLICY_SHA = "0d87815c17b33cd9cd1ef6f8dcc4825e77f7fdeecda091b2d24e1e23596ba3b6"


def notice_binding(case):
    local = ref(HERE / case["exchange_notice"])
    text = plain_html(checked_bytes(local))
    old, new = case["old_ticker"], case["new_ticker"]
    old_cusip, new_cusip = case["old_cusip"], case["new_cusip"]
    market = date.fromisoformat(case["first_successor_market_day"])
    market_text = f"{market:%B} {market.day}, {market.year}"
    tuple_line = f"Current CUSIP: {old_cusip} New CUSIP: {new_cusip} Current Symbol: {old} New Symbol: {new} "
    two_lines = f"CUSIP#: {old_cusip} Symbol: {old} " in text and f"CUSIP#: {new_cusip} Symbol: {new} " in text
    require(market_text in text and (tuple_line in text or two_lines), f"NASDAQ_EQUITY_NOTICE_MISMATCH:{new}")
    if new == "PNT":
        require("common shares of Therapeutics Acquisition" in text, "RACA_PUBLIC_COMMON_NOT_IDENTIFIED")
    else:
        require("warrant" in text.casefold() and "unit" in text.casefold(), f"DISTINCT_CLASSES_NOT_SEEN:{new}")
    if new == "PAYO":
        require("One (1) share of Payoneer Global Inc. Common Stock (PAYO) for each share held" in text,
                "PAYONEER_PUBLIC_SHARE_RATIO_NOT_IN_EXCHANGE_NOTICE")
    return local


def unit_binding(case, actions, start, end):
    changes = [row for row in actions if row["date"] >= start and row["action"] in UNIT_EVENTS]
    bridge = case.get("unit_bridge")
    if bridge is None:
        require(not changes, f"UNACCOUNTED_UNIT_CHANGES:{case['new_ticker']}")
        return Fraction(1), None
    row = single(changes)
    notice = ref(HERE / bridge["local_split_notice"])
    text = plain_html(checked_bytes(notice))
    ratio = Fraction(bridge["split_count_new"], bridge["split_count_old"])
    require(bridge["date"] > end and row["date"] == bridge["date"] == "2023-09-14"
            and row["action"] == "split" and row["ticker"] == "ASTR"
            and row["source_unit_mode"] == "EVENT_POST_SHARES_PER_EVENT_PRE_SHARE"
            and row["value"] == bridge["vendor_reported_post_pre_ratio"]
            and ratio == Fraction(bridge["frozen_shares_per_2021_share_exact"]) == Fraction(1, 15)
            and abs(Fraction(row["value"]) - ratio) <= Fraction(1, 2_000_000_000)
            and "one-for-fifteen (1-15) reverse split of its Class A Common Stock" in text
            and "September 14, 2023" in text and bridge["after_split_cusip"] in text,
            "ASTR_UNIT_BRIDGE_OR_VENDOR_ROUNDING_MISMATCH")
    return ratio, {"official_split_notice": notice, "frozen_vendor_action": row, **bridge}


def economic_case(case, gap, original, eligible, master, bars, actions, sessions):
    start, end = gap["entry"], gap["exit"]
    close, first = case["legal_close"], case["first_successor_market_day"]
    at_start, at_end = sessions[start], sessions[end]
    require(start < close < first <= end and close in sessions and first in sessions
            and (first == end) == case.get("first_open_at_horizon_confirmed", False),
            "WRONG_LEGAL_OR_FIRST_MARKET_BOUNDARY")
    cutoff = case["redemption_cutoff"]
    if cutoff is not None:
        require(start < cutoff[:10] < close and (len(cutoff) == 10 or
                at_start < datetime.fromisoformat(cutoff) < sessions[first]), "REDEMPTION_DATE_OUTSIDE_HOLDING")
    require(original["label_status"] == gap["original_label_state"] == "action_unresolved"
            and original["forward_return"] == "" and original["return_unit"] == "decimal"
            and eligible["eligible"] and eligible["exchange_reconstructed"] == "NASDAQ"
            and not eligible["label_availability_filters_membership"] and not gap["missing_open_sides"]
            and instant(original["signal_available_at"]) < at_start
            and all(instant(original[field]) == moment for field, moment in (("entry_at", at_start),
                    ("expected_entry_at", at_start), ("exit_at", at_end), ("expected_exit_at", at_end))),
            "FROZEN_POPULATION_OR_LABEL_CONFLICT")
    require(master["ticker"] == case["vendor_ticker"] and master["currency"] == "USD"
            and "Common Stock" in master["category"]
            and {case["old_cusip"], case["new_cusip"]} <= set(master["cusips"].split()),
            "FROZEN_MASTER_NOT_SAME_SECURITY")
    factor, bridge = unit_binding(case, actions, start, end)
    if bridge is not None:
        require(bridge["after_split_cusip"] in master["cusips"].split(), "SPLIT_CUSIP_MISSING_FROM_MASTER")
    window = [row for row in actions if start <= row["date"] <= end]
    require(Counter((row["action"],row["date"]) for row in window)
            == Counter((row["action"],row["date"]) for row in gap["vendor_events"])
            and all(row["action"] in METADATA and row["ticker"] == case["vendor_ticker"] for row in window),
            "UNRESOLVED_DIVIDEND_OR_OTHER_CORPORATE_ACTION")
    for action, ticker in (("tickerchangefrom",case["old_ticker"]),("tickerchangeto",case["new_ticker"])):
        row = single(row for row in window if row["action"] == action)
        require(row["contraticker"] == ticker and row["date"] == first, f"VENDOR_RENAME_MISMATCH:{ticker}")
    require(single(row for row in window if row["action"] == "spacmerger")["date"] == first,
            "VENDOR_SPAC_EVENT_IS_NOT_OBSERVED_MARKET_CHANGE_DATE")
    quote_map = {row["date"]: row for row in bars}
    require(len(bars) == len(quote_map) and {start,end} <= quote_map.keys()
            and all(day in sessions for day in quote_map), "MISSING_BOUNDARY_OR_AMBIGUOUS_QUOTE")
    for row in bars:
        require(Fraction(positive(row["closeunadj"])) / Fraction(positive(row["close"])) == factor
                and row["ticker"] == case["vendor_ticker"] and not row["zero_volume"]
                and row["field_issue_mask"] == 0 and positive(row["volume"])
                and positive(row["low"]) <= positive(row["open"]) <= positive(row["high"]),
                "FROZEN_PRICE_UNIT_OR_QUALITY_UNVERIFIED")
    marks = {}
    qty = Decimal(factor.numerator) / factor.denominator
    for side, day, prefix in (("entry",start,"old"),("exit",end,"new")):
        row = quote_map[day]
        require(row["open"] == gap["frozen_boundary_quote_evidence"][side]["open"],
                "EXACT_OPEN_DIFFERS_FROM_ACCEPTED_WAVE7_TRIAGE")
        snapshot = positive(row["open"])
        nominal = snapshot * factor.numerator / factor.denominator
        marks[side] = {"historical_ticker":case[f"{prefix}_ticker"],"historical_cusip":case[f"{prefix}_cusip"],
                       "time":sessions[day].isoformat(),"frozen_row":row,"snapshot_open_usd":str(snapshot),
                       "nominal_2021_open_usd":str(nominal), "frozen_units_per_nominal_unit_exact":str(factor)}
    units = positive(case["nominal_share_ratio"])
    cash = Decimal(case["cash_for_nonredeemed_public_share_usd"])
    require(units == 1 and cash == 0, "TERMS_OUTSIDE_ORDINARY_SHARE_CONTINUATION")
    nominal_end = units * Decimal(marks["exit"]["nominal_2021_open_usd"]) + cash
    gross = nominal_end / Decimal(marks["entry"]["nominal_2021_open_usd"]) - 1
    return {
        "status":"CONDITIONAL_NO_REDEMPTION_ECONOMIC_OVERLAY",
        "period":case["period"], "security_id":case["security_id"], "horizon_id":"1m",
        "original_label_state":original["label_status"],"original_forward_return":None,
        "legal_close_date":close,"exchange_first_successor_open_at":sessions[first].isoformat(),
        "first_successor_open_is_target_horizon":first==end,
        "legal_share_route":case["legal_share_route"],"redemption_cutoff":case["redemption_cutoff"],
        "alternative_redemption":case["alternative_redemption"],"class_before_and_after":case["share_classes"],
        "entry":marks["entry"], "exit":marks["exit"], "checked_frozen_window_rows":len(quote_map),
        "contractual_successor_nominal_units":str(units),"frozen_successor_units_per_starting_2021_share":str(qty*units),
        "cash_in_continuing_share_usd":str(cash),"economic_mark_per_old_nominal_public_share_usd":str(nominal_end),
        "economic_mark_per_old_frozen_portfolio_unit_usd":str(nominal_end*factor.denominator/factor.numerator),
        "gross_economic_return_decimal":str(gross),"split_basis":bridge,"frozen_actions":window,
        "sources":case["sources"],"exchange_notice":notice_binding(case),"actual_account_redemption_election":None,
        "actual_securities_delivered_at":None,"actual_exit_fill_at":None,"cash_available_at":None,
        "post_outcome_only":True
    }


def build():
    refs = {
        "policy":ref(HERE/"policy.json",POLICY_SHA),"public_terms":ref(HERE/"public_terms.json"),
        "original_trace":ref(TRACE,TRACE_SHA),"formal_contract":ref(CONTRACT,CONTRACT_SHA),
        "frozen_replay":ref(RESEARCH,RESEARCH_SHA),
        "wave6_ordinary_recheck":ref(WAVE6,"0bcd242a741c95c56616a2145a2690225c803f3b5805cc21c06b5590617ef018"),
        "wave7_SPAC_recheck":ref(WAVE7,WAVE7_SHA),
        "separate_MAPS_NAUT":ref(CROSS,"4c917885cd0d580fb4a670841761de14550a0f35de38996cef62b3520f472d41"),
        "separate_BRPA":ref(SPAC,SPAC_SHA),"calendar_binding":ref(CALENDAR_BINDINGS),
        "official_price_dictionary":ref(CODEBOOK),
    }
    policy, terms, trace, contract, frozen, prior6, prior7, cross, brpa, cal = [
        json_ref(reference) for name, reference in refs.items() if name != "official_price_dictionary"]
    rows = {key(row):row for row in prior7["remaining_SPAC"]}
    cases = {key(row):row for row in terms["cases"]}
    spac3 = {(row["period_id"],row["security_id"]) for row in cross["label_overlays"]}
    spac3.add((brpa["period_id"],brpa["security_id"]))
    spac7 = {key(row) for row in prior7["overlays"]}
    original = {key(row):row for row in trace["gaps"]}
    original_spac = {k for k,row in original.items() if row["resolution_route"] == ROUTE}
    remaining_after_ordinary = {key(row) for row in prior6["inventory"]["remaining"]}
    ordinary = original.keys() - remaining_after_ordinary
    require(len(original)==81 and len(original_spac)==39 and len(ordinary)==19 and not ordinary & original_spac
            and len(spac3)==3 and len(spac7)==8 and not spac3 & spac7 and len(rows)==28
            and rows.keys()==original_spac - (spac3 | spac7)
            and prior7["remaining_all_routes_if_combined"]==51 and len(cases)==len(terms["cases"])==policy["cohort_limit"]==8
            and cases.keys()=={tuple(x.split("/")) for x in policy["cases"]} and cases.keys() <= rows.keys(),
            "WRONG_SCOPE_OR_OVERLAPPING_PRIOR_OVERLAY")
    quotes = trace["sources"]["quotes"]
    action_ref = trace["sources"]["actions"]
    eligibility_ref = contract["inputs"]["eligibility"]
    require(trace["source_report_sha256"] == RESEARCH_SHA
            and trace["sources"] == {k:contract["inputs"][k] for k in ("quotes","actions")},
            "WRONG_FROZEN_QUOTES_OR_ACTIONS")
    price_basis = single(row for row in csv.reader(StringIO(checked_bytes(refs["official_price_dictionary"]).decode()))
                         if row[:2]==["stocks","open"])
    require("Split Adjusted" in price_basis[4] and "official exchange opening price" in price_basis[5],
            "PRICE_FIELD_CONTRACT_MISMATCH")
    calendar_ref = cal["calendar"]
    calendar = list(csv.DictReader(StringIO(gzip.decompress(checked_bytes(calendar_ref)).decode())))
    sessions = {row["session_date"]:instant(row["open"]) for row in calendar}
    require(len(sessions)==len(calendar),"MISSING_CALENDAR_UNIQUENESS")
    master_ref = ref(Path(quotes["path"]).with_name("security_master_native.csv"),MASTER_SHA)
    masters = list(csv.DictReader(StringIO(checked_bytes(master_ref).decode())))
    ids = sorted({provider(k[1]) for k in cases})
    window_start = min(rows[k]["entry"] for k in cases)
    window_end = max(rows[k]["exit"] for k in cases)
    bars = parquet(quotes, ["permaticker","date","ticker","open","low","high","close","closeadj","closeunadj",
                           "volume","field_issue_mask","zero_volume"],
                   [("permaticker","in",ids),("date",">=",date.fromisoformat(window_start)),
                    ("date","<=",date.fromisoformat(window_end))])
    actions = parquet(action_ref, ["permaticker","date","action","ticker","contraticker","value","source_unit_mode"],
                      [("permaticker","in",ids)])
    eligibility_rows = parquet(eligibility_ref,["score_month","security_id","eligible","exchange_reconstructed",
                                               "label_availability_filters_membership"],
                               [("permaticker","in",ids),("score_month","in",[202105,202106])])
    eligible = {(str(row["score_month"]),row["security_id"]):row for row in eligibility_rows}
    require(len(eligible)==len(eligibility_rows),"DUPLICATE_FROZEN_ELIGIBILITY")
    original_rows = {}
    denominators, valid = {}, {}
    for period, reference in frozen["label_refs"].items():
        ll = [row for row in csv.DictReader(StringIO(checked_bytes(reference).decode()))
              if row["horizon_id"]=="1m"]
        require(len({row["security_id"] for row in ll})==len(ll),"NON_UNIQUE_FROZEN_LABEL_ROWS")
        denominators[period] = len(ll)
        valid[period] = sum(row["label_status"]=="valid" for row in ll)
        original_rows.update({(period,row["security_id"]):row for row in ll if (period,row["security_id"]) in cases})
    require(denominators == DENOMINATORS == prior7["denominators"]
            and valid == prior7["frozen_valid_counts"],"DENOMINATOR_MOVED")
    with localcontext() as ctx:
        ctx.prec = 40
        priced = []
        for k, case in cases.items():
            seat = rows[k]
            sid = provider(k[1])
            require(not original[k]["fixed_exceptions"],"EXCEPTION_PATH_REQUIRES_ADJUDICATION")
            priced.append(economic_case(case,seat,original_rows[k],eligible[k],
                single(row for row in masters if row["security_id"]==k[1]),
                [iso_row(row) for row in bars if row["permaticker"]==sid and seat["entry"] <= str(row["date"]) <= seat["exit"]],
                [iso_row(row) for row in actions if row["permaticker"]==sid],sessions))
    all_spac = spac3 | spac7 | cases.keys()
    leftovers = original.keys() - (ordinary | all_spac)
    remain_rows = [{"period":k[0],"security_id":k[1],"route":row["resolution_route"]}
                   for k,row in original.items() if k in leftovers]
    still_spac = [row for k,row in rows.items() if k not in cases]
    require(len(leftovers)==43 and len(still_spac)==20 and len(all_spac)==19,"COVERAGE_COUNT_DRIFT")
    return {
        "status":"EIGHT_ISOLATED_PUBLIC_SHARE_NO_REDEMPTION_ECONOMIC_MARKS", "policy_id":policy["policy_id"],
        "coverage":{
          "frozen_eligible_by_period":denominators,"frozen_valid_by_period":valid,
          "frozen_eligible_total":sum(denominators.values()),"frozen_valid_total":sum(valid.values()),
          "frozen_missing_original":len(original),"original_missing_now":len(original),
          "ordinary_action_supplemental_economic_marks":len(ordinary),"remaining_after_ordinary_only":81-len(ordinary),
          "SPAC_conditioned_economic_marks_before_wave":len(spac3 | spac7),"wave8_new_SPAC_conditions":len(priced),
          "SPAC_conditioned_economic_marks_with_wave":len(all_spac),"SPAC_unpriced_in_this_scenario":len(still_spac),
          "remaining_after_all_conditions_counted":len(leftovers),
          "remaining_combined_by_period":dict(Counter(row["period"] for row in remain_rows)),
          "remaining_combined_by_route":dict(Counter(row["route"] for row in remain_rows)),
          "economic_coverage_with_both_supplement_types":sum(denominators.values())-len(leftovers),
          "observed_additional_account_settlements":0,"full_benchmark_return":None
        },
        "resolved_from_previous_51":priced, "remaining_SPAC":still_spac, "remaining_all":remain_rows,
        "inputs":{**refs,**trace["sources"],"eligibility":eligibility_ref,"security_master":master_ref,
                  "calendar":calendar_ref,"labels":frozen["label_refs"]}}


if __name__ == "__main__":
    parser=ArgumentParser(description=__doc__)
    parser.add_argument("output",type=Path)
    args=parser.parse_args()
    require(args.output.resolve().parent==HERE,"OUTPUT_MUST_STAY_IN_WAVE8")
    report=build()
    with args.output.resolve().open("x",encoding="utf-8") as out:
        json.dump(report,out,ensure_ascii=False,indent=2,allow_nan=False)
        out.write("\n")
