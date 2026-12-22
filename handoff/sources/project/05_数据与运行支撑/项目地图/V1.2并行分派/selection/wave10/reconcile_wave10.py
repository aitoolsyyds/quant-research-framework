"""Reconstruct security status and legal timing for 12 unpriced same-pool keys."""
from argparse import ArgumentParser
from collections import Counter
import csv
from datetime import date, timedelta
from decimal import Decimal, localcontext
import gzip
from io import StringIO
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave7"))
from reconcile_spac_cases import (DENOMINATORS, checked_bytes, instant, iso_row, json_ref,
    key, parquet, provider, ref, require, single)


PRIOR_SHA = "d2085ed8a5d520a137c6460eaa787eb7ea6d82e160ef013bb84a754a4cb75fe2"
EXACT = "exact_open_needed"
ORDINARY = "bind_action_amount_units_entitlement_and_timing"
STALE_PRAH = ("202106", "SHARADAR:187458")
BEFORE = {"VENUE_WITHDRAWN_AS_OF_SIGNAL","ORIGINAL_UNIT_CONVERTED_BEFORE_SIGNAL_WRONG_SECURITY_TYPE"}
AFTER = "TRADED_THROUGH_SIGNAL_THEN_RETIRED"
UNKNOWN = "SAME_DAY_EFFECTIVE_CLOCK_UNRESOLVED"
ACCEPTANCES = {
    "apha_exchange_removal": "2021-04-30T21:00:04Z",
    "rnet_issuer_completion": "2021-04-30T20:58:10Z",
    "rnet_exchange_removal": "2021-04-30T20:41:44Z",
    "stnd_issuer_completion": "2021-05-28T21:05:05Z",
    "stnd_exchange_removal": "2021-05-28T20:49:16Z",
    "holuu_public_issuer_filing": "2021-06-30T21:13:31Z",
    "holuu_exchange_removal": "2021-06-30T20:55:51Z",
    "bpfh_purchaser_completion": "2021-07-01T12:06:44Z",
    "prah_issuer_completion": "2021-07-01T12:54:20Z",
    "prah_exchange_removal": "2021-07-01T13:26:31Z",
    "wtre_issuer_completion": "2021-07-02T13:01:12Z",
    "wtre_exchange_removal": "2021-07-01T20:03:15Z",
    "tlnd_tender_update": "2021-07-29T13:20:27Z",
    "tlnd_issuer_initial_acceptance": "2021-07-30T12:45:36Z",
    "tlnd_exchange_removal": "2021-07-29T20:03:28Z",
    "tlnd_final_tender_results": "2021-08-10T13:27:21Z",
    "tlnd_buyer_subsequent_acceptance": "2021-08-10T21:37:27Z",
}


def decimal(value):
    return Decimal(str(value))


def csv_rows(reference):
    return csv.DictReader(StringIO(checked_bytes(reference).decode()))


def quote(bars, sid, day):
    return bars.get((sid,day))


def checked_open(row):
    require(row is not None and not row["zero_volume"] and row["field_issue_mask"] == 0
            and decimal(row["volume"]) > 0
            and 0 < decimal(row["low"]) <= decimal(row["open"]) <= decimal(row["high"]),
            "INVALID_EXACT_QUOTE_ROW")
    return decimal(row["open"])


def timing(state, master, eligibility, label, gap, prior, sessions, bars):
    sid = state["security_id"]
    at_signal = instant(label["signal_available_at"])
    at_eligibility = instant(eligibility["eligibility_asof_utc"])
    entry_day, exit_day = prior["expected_entry_day"], prior["expected_exit_day"]
    entry, exit_ = instant(sessions[entry_day]["open"]), instant(sessions[exit_day]["open"])
    require(at_eligibility == instant(sessions[at_signal.date().isoformat()]["close"])
            and at_signal == at_eligibility + timedelta(seconds=1) < entry < exit_
            and all(instant(label[field]) == expected for field, expected in (
                ("entry_at",entry),("expected_entry_at",entry),("exit_at",exit_),("expected_exit_at",exit_)))
            and gap["entry"] == entry_day and gap["exit_at"] == exit_day,
            f"{key(state)} PRICE_HORIZON_OR_SIGNAL_DRIFT")
    require(master["ticker"] == prior["frozen_vendor_symbol"] and state["cusip"] in master["cusips"].split()
            and master["currency"] == "USD" and bool(state["sources"]), f"{key(state)} IDENTITY_DRIFT")
    require(eligibility["eligible"] and eligibility["has_exact_month_end_price"]
            and eligibility["exchange_reconstructed"] == "NASDAQ" and eligibility["last_trade_session_inclusive"]
            and not eligibility["label_availability_filters_membership"]
            and label["label_status"] == gap["label_status"] == prior["original_label_status"]
            and not label["forward_return"] and label["return_unit"] == "decimal"
            and len(gap["fixed_exceptions"]) == 0, f"{key(state)} FROZEN_CASE_CHANGED")
    found_quotes = {}
    for side, day in (("entry",entry_day),("exit",exit_day)):
        raw = quote(bars,sid,day)
        prior_row = prior[f"frozen_{side}_quote"]
        require((raw is None) == (prior_row is None), f"{key(state)} {side} PRESENCE_CHANGED")
        if raw is not None:
            require(checked_open(raw) == decimal(prior_row["open"]) and raw["ticker"] == master["ticker"],
                    f"{key(state)} EXACT_QUOTE_CHANGED")
        found_quotes[side] = raw
    return {
        "period":state["period"], "security_id":sid, "historical_symbol":state["symbol"],
        "venue":"NASDAQ", "security_cusip":state["cusip"], "sources":state["sources"],
        "frozen_membership":eligibility,"frozen_label":label,"frozen_quote":found_quotes,
        "signal_available_at_utc":at_signal.isoformat(), "entry_open_at_utc":entry.isoformat(),
        "horizon_open_at_utc":exit_.isoformat(), "formal_replacement_return":None,
        "account_fill_at":None, "account_delivered_or_cash_available_at":None,
    }


def retirement(case, row, master):
    status = case["legal_market_state_at_signal"]
    signal = instant(row["signal_available_at_utc"])
    entry = instant(row["entry_open_at_utc"])
    upper = instant(case["proved_no_original_open_by_utc"])
    require(upper <= entry and case["last_trade_session"] == signal.date().isoformat()
            and case["legal_effective_date"] in (signal.date().isoformat(), entry.date().isoformat())
            and (master["lastpricedate"] == case["last_trade_session"] or key(case) == STALE_PRAH),
            f"{key(case)} RETIREMENT_BOUNDARY_DRIFT")
    if status in BEFORE:
        signal_eligible = False
        by_signal = instant(case.get("proved_legal_conversion_by_utc",case["proved_no_original_open_by_utc"]))
        require(by_signal < signal,"BEFORE_SIGNAL_BOUND_MISSING")
    elif status == AFTER:
        signal_eligible = True
        require(signal < upper and case["legal_effective_date"] > signal.date().isoformat(),
                "AFTER_SIGNAL_BOUND_MISSING")
    else:
        signal_eligible = None
        require(status == UNKNOWN and signal < upper and case["legal_effective_date"] == signal.date().isoformat(),
                "SAME_DAY_CLOCK_STATE_DRIFT")
    if key(case) == STALE_PRAH:
        require(checked_open(row["frozen_quote"]["entry"]) == Decimal("165.21")
                and master["lastpricedate"] == entry.date().isoformat(), "PRAH_STALE_QUOTE_EVIDENCE_CHANGED")
    else:
        require(row["frozen_quote"]["entry"] is None,"RETIRED_ORIGINAL_HAS_PRICE")
    if case["instrument"] == "unit":
        require("Common Stock" in master["category"], "UNIT_MISCLASSIFICATION_EVIDENCE_CHANGED")
    return dict(row, classification=status, reconstructed_signal_membership_candidate=signal_eligible,
                reconstructed_original_entry_eligible=False, authority_bound_for_no_valid_original_open_at_planned_entry_utc=upper.isoformat(),
                market_and_legal_timing=case,
                candidate_policy={
                    "strict_signal_eligibility":"candidate_exclusion" if signal_eligible is False else
                        "retain_signal_eligibility" if signal_eligible is True else "defer_signal_reclassification",
                    "entry_disposition":"original_order_ineligible",
                    "portfolio_cash_reallocation_or_weight_rule":None,
                    "unchanged_frozen_population":True,
                })


def action_candidates(case, row, bars, actions, finals, masters):
    kind = case["kind"]
    at_horizon, entry = map(instant,(row["horizon_open_at_utc"],row["entry_open_at_utc"]))
    start_quote = row["frozen_quote"]["entry"]
    require(start_quote is not None and case["missing_evidence"],"MISSING_ACTION_START_OR_CLOSURE_REQUIREMENT")
    details = {}
    if kind == "same_day_merger_clock_unresolved":
        require(masters["SHARADAR:111074"]["ticker"] == "WTRE1"
                and checked_open(quote(bars,"SHARADAR:111074","2021-07-01")) == Decimal("35.01")
                and instant(finals["wtre_exchange_removal"]) > instant("2021-07-01T13:30:00Z"),
                "WTRE_SAME_OPEN_OR_FILING_TIME_CHANGED")
        details = {
            "reference_day":"2021-07-01","unselected_frozen_reference_open_usd":"35.01",
            "unselected_contractual_receivable_usd":"35.00",
            "boundary_role":"planned_exit" if at_horizon.date().isoformat() == "2021-07-01" else "planned_entry",
            "contemporaneous_legal_clock":None,"economic_return":None,
        }
    elif kind == "election_proration_unresolved":
        receiver = "SHARADAR:194352"
        require(masters[receiver]["ticker"] == "BCIC" and "73688F102" in masters[receiver]["cusips"].split(),
                "PTMN_RECEIVER_IDENTITY_DRIFT")
        incoming = [r for r in actions if r["permaticker"] == 191714 and
                    r["action"] in {"acquisitioncash","acquisitionstock"}]
        expected = {
            ("acquisitionstock","0.74","EVENT_NOMINAL_RECEIVER_SHARES_PER_EVENT_NOMINAL_TARGET_SHARE"),
            ("acquisitioncash","7.43","USD_PER_EVENT_NOMINAL_TARGET_SHARE"),
        }
        require(len(incoming) == 2 and all(r["contraticker"] == "BCIC" and r["date"] == "2021-06-08" for r in incoming)
                and {(r["action"],r["value"],r["source_unit_mode"]) for r in incoming} == expected,
                "HCAP_FROZEN_ELECTION_BRANCH_CHANGED")
        split = single(r for r in actions if r["permaticker"] == provider(receiver) and r["action"] == "split")
        opening = quote(bars,receiver,at_horizon.date().isoformat())
        price = checked_open(opening)
        share_scale = Decimal("0.1")
        require(split["date"] == "2021-08-26" > at_horizon.date().isoformat()
                and split["value"] == "0.1" and split["source_unit_mode"] == "EVENT_POST_SHARES_PER_EVENT_PRE_SHARE"
                and opening["ticker"] == "BCIC" and decimal(opening["closeunadj"]) / decimal(opening["close"]) == share_scale
                and entry < instant("2021-06-02T21:00:00Z") < at_horizon,
                "HCAP_RECEIVER_BASIS_OR_TIME_CHANGED")
        nominal = price * share_scale
        details = {
            "receiver_security_id":receiver,"receiver_ticker_2021":"PTMN","frozen_receiver_july1":opening,
            "frozen_receiver_split":split,"nominal_july1_open_usd":str(nominal),
            "reported_precision_leg_subtotals_only":{
                "electing_cash_7.43_plus_0.74_times_open":str(Decimal("7.43") + Decimal("0.74") * nominal),
                "non_electing_3.86_times_open":str(Decimal("3.86") * nominal),
            },
            "final_allocations_or_sierra_crest_cash":None,"actual_election":None,"economic_return":None,
        }
    else:
        require(kind == "elective_tender_guaranteed_delivery_or_sweep_unresolved"
                and checked_open(start_quote) == Decimal("65.45")
                and row["frozen_quote"]["exit"] is None
                and entry < instant("2021-07-28T21:00:00Z") < instant(finals["tlnd_tender_update"]) < at_horizon
                < instant("2021-08-09T21:00:00Z") < instant(finals["tlnd_buyer_subsequent_acceptance"]),
                "TLND_TENDER_TIER_CLOCK_CHANGED")
        with localcontext() as ctx:
            ctx.prec = 40
            conditional = Decimal("66.00") / checked_open(start_quote) - 1
        details = {
            "counterfactual_initial_election_gross_only":{
                "condition":"A timely affirmative tender for this pre-existing ADS lot and confirmed initial acceptance",
                "offer_price_usd_per_ads":"66.00","entry_price_usd_per_ads":"65.45",
                "conditional_gross_decimal":str(conditional),"count_as_label":False,
            },
            "untendered_depositary_sweep_timestamp":None,"cash_available_at":None,"economic_return":None,
        }
    return dict(row, classification=kind, legal_timing_evidence=case, research_candidates=details)


def build():
    inputs = {
        "prior_moderator_replay":ref(HERE.parent/"wave9/moderator_replay.json",PRIOR_SHA),
        "source_assertions":ref(HERE/"scope_and_sources.json"),
        "edgar_metadata":ref(HERE/"edgar_acceptance.json"),
    }
    prior = json_ref(inputs["prior_moderator_replay"])
    staged = json_ref(inputs["source_assertions"])
    edgar = json_ref(inputs["edgar_metadata"])
    for name in ("calendar","security_master","contract","gap_trace","frozen_label_files","eligibility","quotes","actions"):
        inputs[name] = prior["inputs"][name]
    contract = json_ref(inputs["contract"])
    trace = json_ref(inputs["gap_trace"])
    require(all(inputs[name] == contract["inputs"][name] for name in ("eligibility","quotes","actions"))
            and staged["prior_report_sha256"] == PRIOR_SHA, "FROZEN_CONTRACT_OR_SCOPE_DRIFT")
    accepted = edgar["filing_acceptances"]
    require(accepted.keys() == ACCEPTANCES.keys() and all(
        instant(accepted[name]["acceptanceDateTime"]) == instant(at) for name,at in ACCEPTANCES.items()),
        "OFFICIAL_FILING_ACCEPTANCE_CHANGED")

    remaining = {key(row):row for row in prior["remaining"]}
    retired = {key(row):row for row in staged["retirement_cases"]}
    ordinary = {key(row):row for row in staged["other_action_cases"]}
    exact_retired = {k for k,r in remaining.items() if r["route"] == EXACT and
                     r["remaining_evidence"].get("reason") == "retired_before_entry"}
    ordinary_route = {k for k,r in remaining.items() if r["route"] == ORDINARY}
    require(len(remaining) == len(prior["remaining"]) == 24 and len(exact_retired) == 7
            and len(retired) == len(staged["retirement_cases"]) == 8 and retired.keys() == exact_retired | {STALE_PRAH}
            and len(ordinary) == len(staged["other_action_cases"]) == 4 and ordinary.keys() | {STALE_PRAH} == ordinary_route,
            "TASK_SCOPE_DRIFT_OR_OVERLAP")
    wanted = retired.keys() | ordinary.keys()
    original = {key(row):row for row in trace["gaps"]}
    require(len(original) == len(trace["gaps"]) == 81 and wanted <= original.keys(), "ORIGINAL_GAP_DRIFT")
    sessions = {row["session_date"]:row for row in csv.DictReader(
        StringIO(gzip.decompress(checked_bytes(inputs["calendar"])).decode()))}
    security_ids = {k[1] for k in wanted} | {"SHARADAR:194352"}
    masters = {row["security_id"]:row for row in csv_rows(inputs["security_master"]) if row["security_id"] in security_ids}
    ids = [provider(sid) for sid in sorted(security_ids)]
    dates = sorted({date.fromisoformat(remaining[k][bound]) for k in wanted
                    for bound in ("expected_entry_day","expected_exit_day")})
    bars = {}
    for row in parquet(inputs["quotes"],"permaticker date ticker open low high close closeunadj volume field_issue_mask zero_volume".split(),
                       [("permaticker","in",ids),("date","in",dates)]):
        ix = (f"SHARADAR:{row['permaticker']}",str(row["date"]))
        require(ix not in bars,"DUPLICATE_QUOTE_BOUNDARY")
        bars[ix] = iso_row(row)
    actions = [iso_row(row) for row in parquet(inputs["actions"],
        "permaticker date action ticker contraticker value source_unit_mode".split(),
        [("permaticker","in",[191714,194352]),("date",">=","2021-06-01"),("date","<=","2021-09-01")])]
    elig = {}
    for row in parquet(inputs["eligibility"],
        ("score_month permaticker security_id eligible eligibility_reason eligibility_asof_utc exchange_reconstructed "
         "venue_evidence_basis category_snapshot has_exact_month_end_price last_trade_session_inclusive "
         "label_availability_filters_membership").split(),
        [("permaticker","in",ids),("score_month","in",[int(month) for month in DENOMINATORS])]):
        ix = (str(row["score_month"]),row["security_id"])
        require(ix not in elig,"DUPLICATE_ELIGIBILITY")
        elig[ix] = row
    labels, valid, denominators = {}, {}, {}
    for period, binding in inputs["frozen_label_files"].items():
        rows = [r for r in csv_rows(binding) if r["horizon_id"] == "1m"]
        require(len({r["security_id"] for r in rows}) == len(rows),"DUPLICATE_LABEL")
        valid[period] = sum(r["label_status"] == "valid" for r in rows)
        denominators[period] = len(rows)
        labels.update({(period,r["security_id"]):r for r in rows if (period,r["security_id"]) in wanted})
    coverage = prior["coverage"]
    require(denominators == DENOMINATORS == coverage["frozen_eligible_by_period"]
            and valid == coverage["frozen_valid_by_period"], "FORMAL_DENOMINATOR_DRIFT")

    all_rows = {}
    for k in sorted(wanted):
        case = retired[k] if k in retired else ordinary[k]
        row = timing(case,masters[k[1]],elig[k],labels[k],original[k],remaining[k],sessions,bars)
        all_rows[k] = retirement(case,row,masters[k[1]]) if k in retired else action_candidates(
            case,row,bars,actions,ACCEPTANCES,masters)
    findings = list(all_rows.values())
    blocked = Counter(row["classification"] for k,row in all_rows.items() if k in retired)
    return {
        "status":"12_KEYS_ADJUDICATED_OR_TRIAGED_WITH_NO_NUMERIC_REPLACEMENT",
        "inputs":inputs,"findings":findings,
        "outside_this_scope":[remaining[k] for k in sorted(remaining.keys() - wanted)],
        "coverage":{
            "wave9_remaining_carry_forward":24,"wave10_scope":len(wanted),
            "exact_open_no_valid_entry":len(exact_retired),"ordinary_corporate_action_reviewed":len(ordinary_route),
            "all_no_valid_original_entry_including_PRAH":len(retired),"no_entry_by_signal_category":dict(blocked),
            "actual_new_unconditional_returns":0,"actual_new_conditional_returns_applied":0,
            "frozen_denominators":denominators,"frozen_valid_by_period":valid,
            "frozen_total":sum(denominators.values()),"frozen_valid_total":sum(valid.values()),
            "formal_frozen_gaps":sum(denominators.values())-sum(valid.values()),
            "isolated_overlay_unpriced_total":24,"formal_full_benchmark_return":None,
        }}


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output",required=True,type=Path)
    output = parser.parse_args().output.resolve()
    require(output.parent == HERE and output.name != "RESULT.json","OUTPUT_MUST_BE_ISOLATED")
    report = build()
    output.write_text(json.dumps(report,ensure_ascii=False,indent=2)+"\n")
    print(json.dumps(report["coverage"],sort_keys=True))


if __name__ == "__main__":
    main()
