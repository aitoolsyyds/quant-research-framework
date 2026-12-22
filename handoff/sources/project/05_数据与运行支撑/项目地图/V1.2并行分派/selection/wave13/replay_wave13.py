"""Replay the HCAP rounded scenario and Watford evidence at frozen session boundaries."""
from argparse import ArgumentParser
from csv import DictReader
from datetime import date, timedelta
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP, localcontext
from gzip import decompress
from io import StringIO
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave7"))
from reconcile_spac_cases import checked_bytes, iso_row, json_ref, key, parquet, ref, require


WAVE12 = HERE.parent / "wave12"
PINNED_REFS = {
    "wave12_receipt": ("RESULT.json", "afbeb0a640a0df4fd9e89a3b260862a8a0b1c85839cf63a6e9da4c72f70fbd53"),
    "wave12_cutoff_review": ("cutoff_review.json", "0b9514900f0f47bd35f72140a4ce364b62e5e7b52e9769463d9f707830cb7acb"),
    "wave12_public_capture": ("public_capture.json", "c1dcd3f9219c4ad1cb3efcda40603f85b3d84d236207f6c57ead1caebfddaeb1"),
}
QUOTE_FIELDS = ("permaticker date ticker open high low close closeunadj volume zero_volume field_issue_mask").split()
MONTH = "202105"
HORIZON = "2021-07-01"
ENTRY = "2021-06-01"
HCAP = "SHARADAR:191714"
PTMN = "SHARADAR:194352"
WTRE = "SHARADAR:111074"


def amount(value):
    return Decimal(str(value))


def modeled_record_holder_fraction(old_shares, shares_per_old):
    equivalent = (old_shares * shares_per_old).quantize(Decimal(".001"), rounding=ROUND_HALF_UP)
    whole = int(equivalent.to_integral_value(rounding=ROUND_DOWN))
    residue = equivalent - whole
    return {
        "old_shares": old_shares, "equivalent_before_whole_conversion": str(equivalent),
        "whole_receivers_in_rounded_example": whole, "fraction_economic_interest": str(residue),
        "cash_in_lieu_usd": str(Decimal(0)) if not residue else None,
        "scope": "Hypothetical pooled lot under the rounded 3.86 ratio. Exact agent distribution has no observed account evidence."
    }


def hcap_scenario(period, public, original_open, receiver_open):
    count = period["eligible_denominator"]
    total_cash = amount(public["sierra_crest_cash_aggregate_usd"])
    shares = amount(public["published_default_stock_per_old_share_approximate"])
    cash = amount(public["published_sierra_cash_per_old_share_approximate"])
    require((count, original_open, receiver_open, shares, cash) ==
            (2913, Decimal("9.28"), Decimal("2.39"), Decimal("3.86"), Decimal(".36")), "HCAP_SCENARIO_DRIFT")
    require(period["unknown_after_cash_counterfactual"] == 6
            and period["research_idle_cash_return_contribution_decimal"] == "0"
            and period["full_period_return_only_under_named_scenario_decimal"] is None
            and period["formal_same_pool_return"] is None, "UNRESOLVED_WINDOW_DRIFT")
    fraction_of_pool = Decimal(1) / count
    covered_partial = amount(period["covered_contribution_to_original_pool_decimal"])
    rounding_half_unit = Decimal(".005")

    def valuation(ratio, cash_per_old):
        gross = ratio * receiver_open + cash_per_old
        ret = gross / original_open - 1
        contribution = ret * fraction_of_pool
        return {
            "shares_per_old": str(ratio), "cash_usd_per_old": str(cash_per_old),
            "gross_wealth_usd_per_old": str(gross), "gross_security_return_decimal": str(ret),
            "additional_original_pool_contribution_bps": str(contribution * 10_000),
            "known_contribution_after_candidate_decimal": str(covered_partial + contribution),
        }

    nominal_outstanding = public["financial_report_old_outstanding_on_2021_03_31"]
    require(nominal_outstanding == public["voting_record_date_2021_04_16_outstanding"], "EARLIER_SHARE_COUNT_DRIFT")
    earlier_denominator_cash = total_cash / nominal_outstanding
    return {
        "status": "UNADOPTED_ROUNDED_NON_ELECTION_SENSITIVITY",
        "method": "Assume the default non-election path, no withholding/costs and divisible economic equivalents. Apply the two published point estimates to the frozen 9.28 entry and nominal 2.39 horizon opening. Preserve the original 1/2913 slot weight.",
        "prior_named_scenario_covered_contribution_decimal": str(covered_partial),
        "original_period_denominator": count, "slot_weight_fraction": f"1/{count}",
        "point_estimate": valuation(shares, cash),
        "rounding_sensitivity": {
            "assumption": "The two positive inputs were each independently rounded to nearest 0.01, ties up. This evaluates only that convention and is not a contractual bound on an account's receipts.",
            "lower_inclusive": valuation(shares - rounding_half_unit, cash - rounding_half_unit),
            "upper_exclusive": valuation(shares + rounding_half_unit, cash + rounding_half_unit),
        },
        "alternate_cash_calculation_if_earlier_count_were_unchanged": {
            "numerator_aggregate_usd": str(total_cash), "dated_count_proxy": nominal_outstanding,
            "dated_count_status": "March 31 balance sheet and April 16 voting record only; no proof of June 7 eligible count.",
            "valuation": valuation(shares, earlier_denominator_cash),
        },
        "record_holder_fraction_examples": [modeled_record_holder_fraction(size, shares) for size in (1,100)],
        "new_coverage_if_scenario_specifically_adopted": period["after_cash_and_archived_spac_coverage"] + 1,
        "unknown_if_scenario_specifically_adopted": period["unknown_after_cash_counterfactual"] - 1,
        "strict_research_unknown_retained": period["unknown_after_cash_counterfactual"],
        "formal_label_return": None, "full_202105_research_return": None, "actual_cash_credit_or_security_delivery": None,
    }


def build():
    inputs = {k: ref(WAVE12 / filename, digest) for k, (filename, digest) in PINNED_REFS.items()}
    inputs["public_document_evidence"] = ref(HERE / "public_evidence.json")
    prior = json_ref(inputs["wave12_cutoff_review"])
    receipt = json_ref(inputs["wave12_receipt"])
    regulation = json_ref(inputs["wave12_public_capture"])
    public = json_ref(inputs["public_document_evidence"])
    require(receipt["business_evidence"]["coverage"] == prior["coverage"]
            and prior["coverage"]["formal_increment"] == 0
            and prior["coverage"]["research_remaining_by_period"] == {"202104":0,"202105":6,"202106":10},
            "WAVE12_COVERAGE_DRIFT")
    for name in ("prior_cash", "quotes", "wave10_hcap_observation", "frozen_label_files", "security_master"):
        inputs[name] = prior["inputs"][name]
    cash_replay = json_ref(inputs["prior_cash"])
    require(cash_replay["cash_policy"]["policy_status"] == "PENDING_POLICY_DECISION_RESEARCH_COUNTERFACTUAL"
            and cash_replay["formal_frozen_unlabeled_count"] == 81, "FROZEN_OR_CASH_POLICY_CHANGED")
    inputs["approved_calendar_origin"] = prior["inputs"]["prior_warrants"]
    inputs["calendar"] = json_ref(inputs["approved_calendar_origin"])["inputs"]["calendar"]
    session_rows = DictReader(StringIO(decompress(checked_bytes(inputs["calendar"])).decode()))
    sessions = [row["session_date"] for row in session_rows]
    determination = (date.fromisoformat(public["hcap"]["close_date"]) - timedelta(days=2)).isoformat()
    require(determination == public["hcap"]["determination_date_derived_from_agreement"], "DETERMINATION_DATE_DRIFT")
    end = sessions.index(determination)
    days = sessions[end + 1 - public["hcap"]["contract_price_lookback_sessions"]:end + 1]
    settle = sessions[sessions.index(ENTRY) + 2]
    require(len(days) == 10 and days[0] == "2021-05-24" and settle == "2021-06-03"
            and settle > public["hcap"]["election_deadline_et"][:10], "CALENDAR_SCOPE_CHANGED")
    selected_keys = {(MONTH,HCAP),(MONTH,WTRE),("202106",WTRE)}
    rows = {key(row): row for row in prior["findings"] if key(row) in selected_keys}
    require(rows.keys() == selected_keys and all(row["formal_stock_label_return"] is None for row in rows.values()),
            "FORMAL_LABEL_ABSENCE_CHANGED")
    labels = {}
    for month in (MONTH, "202106"):
        reader = DictReader(StringIO(checked_bytes(inputs["frozen_label_files"][month]).decode()))
        for label in reader:
            stable_key = (month,label["security_id"])
            if label["horizon_id"] == "1m" and stable_key in selected_keys:
                require(stable_key not in labels and not label["forward_return"]
                        and label["expected_entry_at"] == rows[stable_key]["frozen_entry_open_at"]
                        and label["expected_exit_at"] == rows[stable_key]["frozen_horizon_open_at"]
                        and label["label_status"] == rows[stable_key]["frozen_label_status"], "FORMAL_LABEL_ROW_DRIFT")
                labels[stable_key] = label["label_status"]
    require(labels.keys() == selected_keys, "MISSING_FROZEN_LABEL_KEYS")
    masters = {row["security_id"]: row for row in DictReader(StringIO(checked_bytes(inputs["security_master"]).decode()))
               if row["security_id"] in {HCAP, PTMN, WTRE}}
    require(masters[HCAP]["cusips"].split() == [public["hcap"]["old_cusip"]]
            and masters[WTRE]["cusips"].split() == [public["wtre"]["old_cusip"]]
            and masters[PTMN]["ticker"] == "BCIC", "FROZEN_SECURITY_IDS_CHANGED")
    wanted = [[("permaticker","=",permaticker),("date","in",[date.fromisoformat(day) for day in days_for_id])]
              for permaticker,days_for_id in ((191714,[ENTRY,HORIZON]),(194352,[HORIZON]),(111074,[ENTRY,HORIZON,"2021-08-02"]))]
    observed = {(row["permaticker"], str(row["date"])): iso_row(row)
                for row in parquet(inputs["quotes"], QUOTE_FIELDS, wanted)}
    require(len(observed) == 4, "EXACT_QUOTE_KEY_COUNT_DRIFT")
    hcap_row = observed[191714,ENTRY]
    wtre_horizon = observed[111074,HORIZON]
    ptmn_row = observed[194352,HORIZON]
    require(hcap_row == rows[MONTH,HCAP]["entry_vendor_bar"] and (191714,HORIZON) not in observed
            and wtre_horizon == rows[MONTH,WTRE]["exit_vendor_bar"] == rows["202106",WTRE]["entry_vendor_bar"]
            and observed[111074,ENTRY] == rows[MONTH,WTRE]["entry_vendor_bar"], "LOCAL_REPLAY_QUOTE_DIFF")
    require(all(row["volume"] > 0 and not row["zero_volume"] and row["field_issue_mask"] == 0
                for row in observed.values()), "QUOTE_QUALITY_CHANGED")

    old_hcap_findings = json_ref(inputs["wave10_hcap_observation"])["findings"]
    old_hcap = next(row for row in old_hcap_findings if key(row) == (MONTH,HCAP))["research_candidates"]
    conversion = amount(old_hcap["frozen_receiver_split"]["value"])
    nominal_open = amount(ptmn_row["open"]) * conversion
    require(ptmn_row == old_hcap["frozen_receiver_july1"]
            and nominal_open == amount(old_hcap["nominal_july1_open_usd"]), "SUCCESSOR_UNIT_DRIFT")
    count_row = regulation["finra"]["CNMSshvol20210701"]["queries"]["WTRE"]
    require(count_row["raw_row"] == "20210701|WTRE|10728|0|46914|Q,N" and wtre_horizon["volume"] == 259856
            and amount(wtre_horizon["open"]) == Decimal("35.01"), "WTRE_MARKET_ACTIVITY_DRIFT")
    clock = prior["public_filing_timestamps"]["wtre_form25"]
    require(clock["accepted_et"] == public["wtre"]["nasdaq_form25_acceptance_et"], "WTRE_FILING_TIMESTAMP_DRIFT")
    for field in ("sierra_exact_eligible_determination_date_denominator", "exchange_agent_exact_final_default_stock_ratio",
                  "contract_price_ten_nasdaq_daily_vwap_mean", "actual_holder_share_count_election_and_cash_credit"):
        require(public["hcap"][field] is None, f"REVIEW_NEW_HCAP_EVIDENCE:{field}")
    for field in ("actual_bda_certificate_timestamp", "actual_nasdaq_halt_timestamp", "approved_opening_message"):
        require(public["wtre"][field] is None, f"REVIEW_NEW_WTRE_EVIDENCE:{field}")

    with localcontext() as precision:
        precision.prec = 48
        scenario = hcap_scenario(cash_replay["periods"][MONTH], public["hcap"], amount(hcap_row["open"]), nominal_open)
    return {
        "status": "ISSUES", "inputs": inputs, "scope_reviewed_keys": sorted(selected_keys),
        "hcap": {
            "security_id": HCAP, "period": MONTH, "frozen_entry_quote": hcap_row,
            "receiver_horizon_quote": ptmn_row, "receiver_nominal_scale": str(conversion),
            "receiver_nominal_horizon_open_usd": str(nominal_open), "case_terms": public["hcap"],
            "contractual_vwap_expected_sessions": days, "ordinary_t_plus_two_settlement_day_under_assumption": settle,
            "rounding_scenario": scenario,
        },
        "wtre": {
            "security_id": WTRE, "shared_open_vendor_record": wtre_horizon,
            "corroborating_finra_regular_hours_reported_subset": count_row,
            "after_close_filing_receipt": clock, "evidence": public["wtre"],
            "opening_eligibility_and_legal_sequence": "UNRESOLVED",
            "formal_returns_by_period": {"202105":None,"202106":None},
        },
        "strict": {
            "remaining_frozen_label_gaps": 81, "same_pool_benchmark_return": None,
            "research_remaining_by_period": prior["coverage"]["research_remaining_by_period"],
            "new_admitted_economic_marks": 0, "new_frozen_labels": 0, "actual_new_fills_or_receipts": 0,
            "cash_research_policy": cash_replay["cash_policy"]["policy_status"],
        },
    }


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=HERE / "review.json")
    output = parser.parse_args().output.resolve()
    require(output.parent == HERE and output.name != "RESULT.json", "OUTPUT_OUTSIDE_WAVE13")
    result = build()
    output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(result["strict"], sort_keys=True))


if __name__ == "__main__":
    main()
