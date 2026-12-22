"""Verify the six-case local evidence review, with exact fraction checks."""
from fractions import Fraction
from hashlib import file_digest
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def check_links(value, digests):
    if not isinstance(value,dict):
        return
    if {"path","sha256"} <= value.keys():
        path = Path(value["path"])
        if path not in digests:
            with path.open("rb") as stream:
                digests[path] = file_digest(stream,"sha256").hexdigest()
        require(digests[path] == value["sha256"]
                and ("bytes" not in value or path.stat().st_size == value["bytes"]), f"input changed: {path}")
    for child in value.values():
        check_links(child,digests)


def equal(value, reference):
    require(abs(Fraction(value)-reference) < Fraction(1,10**34),"analytical value discrepancy")


def main():
    result = json.loads((HERE/"review.json").read_text())
    refs = {}
    check_links(result["inputs"],refs)
    cases = {row["original_symbol"]:row for row in result["case_findings"]}
    require(len(result["case_findings"]) == 6 and set(cases) == {"GNRS","WTRE","HCAP","HOLUU","HECCU","ACACU"},
            "six-case scope")
    require(all(row["label_status"] != "valid" and all(row[k] is None for k in
                ("formal_return","new_complete_research_valuation","new_formal_label")) for row in cases.values()),
            "an unknown was valued")
    require(cases["ACACU"]["exact_known_frozen_open_entry"]["volume"] == 0
            and cases["ACACU"]["existing_adapter_entry_gate"]["issue"] == "SOURCE_OPEN_UNAVAILABLE"
            and sum(row["existing_adapter_entry_gate"]["accepted_snapshot_open"] is not None for row in cases.values()) == 5,
            "opening admission gate")
    local = result["local_evidence"]
    require(all(not row["target_symbol_matches"] for row in local["kibot_catalog_and_dedup_index"].values()),
            "external target aliases remain unreviewed")
    for ticker,multiply,expected in (("BCIC",Fraction(1,10),Fraction("2.39")),
                                     ("MYPS",Fraction(1),Fraction("7.50"))):
        require(Fraction(local["kibot_companion_common_daily_records"][ticker]["open"])*multiply == expected,
                f"stock reference {ticker}")
    require(local["hcap_vendor_leg_interpretation"]["action_values"] ==
            {"acquisitionstock":"0.74","acquisitioncash":"7.43"}
            and local["hcap_vendor_leg_interpretation"]["exact_default_terms_from_local_data"] is None,
            "HCAP cash-elected terms substituted")
    gnrs = local["gnrs_existing_fixed_exit_probe"]
    require(gnrs["planned_exit_at"][:10] == "2021-07-01"
            and gnrs["missing_reason"] == gnrs["isolated_event_interpretation_check"]["diagnostic_missing_reason"]
            == "missing_exact_exit_quote_no_horizon_shortening"
            and gnrs["isolated_event_interpretation_check"]["observed_actual_business_combination_date"] == "2021-11-26",
            "changed GNRS horizon")
    require(local["issuer_form25"][cases["WTRE"]["security_id"]]["stated_rule"] == "17 CFR 240.12d2-2(a)(3)"
            and local["issuer_form25"][cases["WTRE"]["security_id"]]["intraday_effective_time_in_file"] is None,
            "WTRE SEC timing")
    illustration = result["bounded_research_illustrations"]
    for case,entry,common,warrant in (("HOLUU","10.85","12.30","1/3"),("HECCU","10.69","8.44","1/2")):
        row = illustration["unit_inequalities"][cases[case]["security_id"]]
        initial,last,fraction = map(Fraction,(entry,common,warrant))
        equal(row["gross_return_lower_bound_if_warrant_price_nonnegative"],last/initial-1)
        equal(row["original_pool_contribution_lower_bound_bps"],(last/initial-1)*10000/2913)
        require(Fraction(row["warrant_units_per_original_unit_exact"]) == fraction
                and row["warrant_open_used"] is None and row["unit_return_admitted"] is None,"warrant imputation")
        if initial > last:
            equal(row["nominal_warrant_open_needed_for_break_even"],(initial-last)/fraction)
        else:
            require(row["nominal_warrant_open_needed_for_break_even"] is None
                    and row["break_even_at_nonnegative_warrant_open_is_automatic"],"break-even logic")
    equal(illustration["wtre_conditional_difference"]["max_difference_in_weighted_202105_contribution_bps"],
          Fraction(".01")/Fraction("34.94")/2913*10000)
    state = result["remaining"]
    require(result["frozen_denominator"] == 2913 and state["formal_closed_in_wave14"] ==
            state["strict_research_closed_in_wave14"] == 0 and state["strict_202105"] == 6
            and state["formal_frozen_all_period_gaps"] == 81 and state["full_202105_benchmark"] is None
            and state["cash_policy_status"] == "PENDING_POLICY_DECISION_RESEARCH_COUNTERFACTUAL",
            "strict baseline or cash policy promoted")
    print(json.dumps({"status":"PASS","verified_distinct_input_hashes":len(refs),"six_case_scope":len(cases),
                      "admitted_economic_results":0,"independent_sensitivity_checks":3},sort_keys=True))


if __name__ == "__main__":
    main()
