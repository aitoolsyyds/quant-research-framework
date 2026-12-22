"""Preserve original per-period equal weights under the isolated cash counterfactual."""
from argparse import ArgumentParser
from collections import Counter
import csv
from decimal import Decimal, localcontext
from fractions import Fraction
from io import StringIO
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave7"))
from reconcile_spac_cases import DENOMINATORS, checked_bytes, json_ref, key, ref, require


MAP = HERE.parents[2]
WAVE10_SHA = "e0677e074af278a4f80103692c9b7b7b50392107386065253e94149c5fc249fc"
ARCHIVES = [
    ("base_cash", MAP/"V1.2中控联调/same_pool_cash_mergers.json",
     "a2dd97af6ac7c31d6b361e0d709813e6c843def0abe9acedf489178e9239a79e",
     "overlays", "period", "exact_return_fraction", "ordinary"),
    ("wave5", HERE.parent/"wave5/moderator_overlays.json",
     "275fe5901ec4f1c4b3f996eeab4d188c09f0e6a3418a59d1a2ccf36a275ef038",
     "cash_cases", "period", "exact_gross_economic_return_fraction", "ordinary"),
    ("wave6", HERE.parent/"wave6/moderator_recheck_a.json",
     "0bcd242a741c95c56616a2145a2690225c803f3b5805cc21c06b5590617ef018",
     "overlays", "period", "economic_return_decimal", "ordinary"),
    ("wave9_ordinary", HERE.parent/"wave9/moderator_replay.json",
     "d2085ed8a5d520a137c6460eaa787eb7ea6d82e160ef013bb84a754a4cb75fe2",
     "ordinary_economic_marks", "period", "gross_economic_return_decimal", "ordinary"),
    ("brpa", HERE.parent/"wave2/run_001/label_overlay.json",
     "8f9801e352a0a97ebe1a2013ee28dd989fb577cf9592b3047f1afca894325ad6",
     None, "period_id", "forward_return", "spac"),
    ("maps_naut", MAP/"V1.2并行分派/cross/wave4/spac_label_overlays.json",
     "4c917885cd0d580fb4a670841761de14550a0f35de38996cef62b3520f472d41",
     "label_overlays", "period_id", "gross_forward_return_exact", "spac"),
    ("wave7", HERE.parent/"wave7/moderator_recheck_a.json",
     "c75de38ada37f35645ffc2b9a1c6504aae6279a13a6823225e45bcede8c6aac7",
     "overlays", "period", "gross_economic_return_decimal", "spac"),
    ("wave8", HERE.parent/"wave8/moderator_replay.json",
     "9155652abcb840fa22243f94be918c51b3dc4f9b72440deebe5f11b0653f896c",
     "resolved_from_previous_51", "period", "gross_economic_return_decimal", "spac"),
    ("wave9_spac", HERE.parent/"wave9/moderator_replay.json",
     "d2085ed8a5d520a137c6460eaa787eb7ea6d82e160ef013bb84a754a4cb75fe2",
     "conditional_no_redemption_marks", "period", "gross_economic_return_decimal", "spac"),
]


def approx(number):
    with localcontext() as ctx:
        ctx.prec = 42
        return str(Decimal(number.numerator)/number.denominator)


def build():
    inputs = {"policy":ref(HERE/"cash_policy.json"),
              "wave10_moderator":ref(HERE.parent/"wave10/moderator_replay.json",WAVE10_SHA)}
    wave10 = json_ref(inputs["wave10_moderator"])
    policy = json_ref(inputs["policy"])
    require(not policy["reweight_after_failed_trade"] and not policy["rename_or_allocate_to_successor"]
            and policy["cash_accrual_in_this_scenario"] == policy["cash_cost_in_this_scenario"] == "0"
            and policy["initial_weight"] == "1 / original eligible count for the separate period",
            "COUNTERFACTUAL_POLICY_DRIFT")
    inputs["frozen_label_files"] = wave10["inputs"]["frozen_label_files"]
    inputs["wave9_remaining"] = wave10["inputs"]["prior_moderator_replay"]
    prior = json_ref(inputs["wave9_remaining"])
    inherited = {key(row):row for row in prior["remaining"]}
    cash = {key(row):row for row in wave10["findings"] if row.get("reconstructed_original_entry_eligible") is False}
    require(len(cash) == 8 and cash.keys() <= inherited.keys()
            and Counter(k[0] for k in cash) == {"202104":2,"202105":3,"202106":3}
            and all(not row["frozen_label"]["forward_return"] and row["account_fill_at"] is None for row in cash.values()),
            "CASH_KEYS_MUST_BE_EIGHT_UNFILLED_ORIGINAL_SECURITIES")
    inputs["archives"] = {}
    values = {"ordinary":{},"spac":{}}
    for name,path,digest,list_field,period_field,value_field,group in ARCHIVES:
        reference = ref(path,digest)
        inputs["archives"][name] = reference
        doc = json_ref(reference)
        records = doc[list_field] if list_field is not None else [doc]
        for item in records:
            k = (item[period_field],item["security_id"])
            require(k not in values["ordinary"] and k not in values["spac"]
                    and k not in inherited, f"ARCHIVED_ROW_OVERLAP:{name}:{k}")
            amount = Fraction(item[value_field])
            require(amount >= -1, f"ILLEGAL_ARCHIVE_ECONOMIC_RETURN:{name}:{k}")
            values[group][k] = {"archive":name,"value":amount}
    require(len(values["ordinary"]) == 25 and len(values["spac"]) == 32, "EXPECTED_ARCHIVE_COVERAGE_CHANGED")

    per_period = {}
    all_gaps = set()
    normalized = Fraction(policy["normalized_starting_nav_usd"])
    for period, source in inputs["frozen_label_files"].items():
        reader = csv.DictReader(StringIO(checked_bytes(source).decode()))
        labels = [row for row in reader if row["horizon_id"] == "1m"]
        count = len(labels)
        require(count == DENOMINATORS[period] and count == len({r["security_id"] for r in labels})
                and all(r["period_id"] == period and r["return_unit"] == "decimal" for r in labels),
                "FROZEN_DENOMINATOR_OR_LABEL_KEYS_CHANGED")
        valid = [Fraction(row["forward_return"]) for row in labels if row["label_status"] == "valid"]
        gaps = {(period,row["security_id"]) for row in labels if row["label_status"] != "valid"}
        require(len(valid) == prior["coverage"]["frozen_valid_by_period"][period]
                and all(not row["forward_return"] for row in labels if row["label_status"] != "valid"),
                "ORIGINAL_LABEL_ISSUE")
        ordinary = {k for k in values["ordinary"] if k[0] == period}
        spac = {k for k in values["spac"] if k[0] == period}
        residual = {k for k in inherited if k[0] == period}
        require(gaps == ordinary | spac | residual, f"ARCHIVES_DO_NOT_PARTITION_FROZEN_GAPS:{period}")
        all_gaps.update(gaps)
        cash_period = {k for k in cash if k[0] == period}
        unknown = residual - cash_period
        frozen_contribution = sum(valid,Fraction(0))/count
        ordinary_contribution = sum((values["ordinary"][k]["value"] for k in ordinary),Fraction(0))/count
        spac_contribution = sum((values["spac"][k]["value"] for k in spac),Fraction(0))/count
        partial = frozen_contribution + ordinary_contribution + spac_contribution
        cash_weight = Fraction(len(cash_period),count)
        exact_start, = {row["expected_entry_at"] for row in labels}
        exact_end, = {row["expected_exit_at"] for row in labels}
        per_period[period] = {
            "eligible_denominator":count,"original_entry_at":exact_start,"original_horizon_at":exact_end,
            "frozen_valid_numeric_stock_labels":len(valid),"additional_archived_ordinary_economic_marks":len(ordinary),
            "additional_archived_spac_no_redemption_marks":len(spac),
            "market_derived_numeric_coverage_including_archived_scenarios":len(valid)+len(ordinary)+len(spac),
            "stock_label_and_ordinary_coverage_without_spac_assumption":len(valid)+len(ordinary),
            "counterfactual_cash_slots":len(cash_period),"unknown_after_cash_counterfactual":len(unknown),
            "after_cash_and_archived_spac_coverage":count-len(unknown),
            "after_cash_without_archived_spac_coverage":count-len(unknown)-len(spac),
            "original_slot_weight_exact":str(Fraction(1,count)),
            "cash_weight_exact":str(cash_weight),"cash_weight_basis_points":approx(cash_weight*10000),
            "unknown_weight_exact":str(Fraction(len(unknown),count)),
            "cash_principal_per_1000000_usd":approx(cash_weight*normalized),
            "unknown_budget_per_1000000_usd":approx(Fraction(len(unknown),count)*normalized),
            "frozen_valid_weighted_return_contribution_decimal":approx(frozen_contribution),
            "archived_ordinary_additional_contribution_decimal":approx(ordinary_contribution),
            "archived_spac_conditional_additional_contribution_decimal":approx(spac_contribution),
            "research_idle_cash_return_contribution_decimal":"0",
            "covered_contribution_to_original_pool_decimal":approx(partial),
            "full_period_return_only_under_named_scenario_decimal":approx(partial) if not unknown else None,
            "formal_same_pool_return":None,
            "cash_seats":[{"security_id":k[1],"original_symbol":cash[k]["historical_symbol"],
                           "unchanged_slot_weight_exact":str(Fraction(1,count)),
                           "no_purchase_or_fill":True,"formal_stock_label_return":None,
                           "candidate_cash_contribution":"0"} for k in sorted(cash_period)],
            "remaining_unknown_seats":[inherited[k] for k in sorted(unknown)],
        }
    require(len(all_gaps) == 81 and sum(r["unknown_after_cash_counterfactual"] for r in per_period.values()) == 16,
            "FORMAL_OR_COUNTERFACTUAL_GAP_COUNT_CHANGED")
    fields = ("eligible_denominator","frozen_valid_numeric_stock_labels","additional_archived_ordinary_economic_marks",
              "additional_archived_spac_no_redemption_marks","market_derived_numeric_coverage_including_archived_scenarios",
              "stock_label_and_ordinary_coverage_without_spac_assumption","counterfactual_cash_slots",
              "unknown_after_cash_counterfactual","after_cash_and_archived_spac_coverage",
              "after_cash_without_archived_spac_coverage")
    counts = {field:sum(row[field] for row in per_period.values()) for field in fields}
    return {
        "status":"UNADOPTED_CASH_COUNTERFACTUAL","cash_policy":policy,"inputs":inputs,
        "coverage_count_across_periods":counts,"periods":per_period,
        "legal_and_market_unknown_count_before_cash_policy":24,"formal_frozen_unlabeled_count":81,
        "observed_actual_account_fills_or_cash_settlements_added":0,
        "cumulative_counterfactual_return":None,"formal_same_pool_benchmark_return":None,
    }


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output",required=True,type=Path)
    output = parser.parse_args().output.resolve()
    require(output.parent == HERE and output.name != "RESULT.json","OUTPUT_MUST_BE_ISOLATED")
    doc = build()
    output.write_text(json.dumps(doc,ensure_ascii=False,indent=2)+"\n")
    print(json.dumps(doc["coverage_count_across_periods"],sort_keys=True))


if __name__ == "__main__":
    main()
