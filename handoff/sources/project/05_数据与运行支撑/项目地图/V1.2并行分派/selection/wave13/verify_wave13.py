"""Independently recompute Wave 13 monetary sensitivities from exact rational inputs."""
from fractions import Fraction
from hashlib import file_digest
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent


def expect(ok, message):
    if not ok:
        raise ValueError(message)


def verify_input_hashes(value, checked):
    if not isinstance(value, dict):
        return
    if {"path","sha256"} <= value.keys():
        path = Path(value["path"])
        if path not in checked:
            with path.open("rb") as fh:
                checked[path] = file_digest(fh,"sha256").hexdigest()
        expect(checked[path] == value["sha256"]
               and ("bytes" not in value or path.stat().st_size == value["bytes"]), f"input {path.name}")
    for child in value.values():
        verify_input_hashes(child,checked)


def equal_decimal(value, expected):
    expect(abs(Fraction(value) - expected) < Fraction(1,10**44), f"roundtrip {value} {expected}")


def main():
    result = json.loads((HERE/"review.json").read_text())
    hashes = {}
    verify_input_hashes(result["inputs"], hashes)
    scenario = result["hcap"]["rounding_scenario"]
    receiver = result["hcap"]["receiver_horizon_quote"]
    prior = json.loads(Path(result["inputs"]["prior_cash"]["path"]).read_text())["periods"]["202105"]
    nominal = Fraction(str(receiver["open"])) * Fraction(str(receiver["closeunadj"]))/Fraction(str(receiver["close"]))
    expect(nominal == Fraction(239,100) == Fraction(result["hcap"]["receiver_nominal_horizon_open_usd"]),
           "receiver denomination")
    raw_entry = Fraction(str(result["hcap"]["frozen_entry_quote"]["open"]))
    expect(raw_entry == Fraction(232,25) and scenario["original_period_denominator"] == 2913,
           "frozen entry or denominator")
    expected_base = Fraction(prior["covered_contribution_to_original_pool_decimal"])
    for row, exact_r, exact_c in ((scenario["point_estimate"],"3.86",".36"),
                 (scenario["rounding_sensitivity"]["lower_inclusive"],"3.855",".355"),
                 (scenario["rounding_sensitivity"]["upper_exclusive"],"3.865",".365"),
                 (scenario["alternate_cash_calculation_if_earlier_count_were_unchanged"]["valuation"],
                  "3.86", Fraction(2150000,5968296))):
        wealth = nominal * Fraction(exact_r) + Fraction(exact_c)
        change = (wealth - raw_entry) / raw_entry
        equal_decimal(row["gross_wealth_usd_per_old"], wealth)
        equal_decimal(row["gross_security_return_decimal"],change)
        equal_decimal(row["additional_original_pool_contribution_bps"], change * 10000 / 2913)
        equal_decimal(row["known_contribution_after_candidate_decimal"], expected_base + change / 2913)
    calendar = result["hcap"]["contractual_vwap_expected_sessions"]
    expect(calendar == ["2021-05-24","2021-05-25","2021-05-26","2021-05-27","2021-05-28",
                        "2021-06-01","2021-06-02","2021-06-03","2021-06-04","2021-06-07"],
           "ten NASDAQ sessions ending on determination day")
    expect(result["hcap"]["ordinary_t_plus_two_settlement_day_under_assumption"] == "2021-06-03",
           "settlement sequence")
    examples = scenario["record_holder_fraction_examples"]
    expect(examples[0]["old_shares"] == 1 and examples[0]["whole_receivers_in_rounded_example"] == 3
           and Fraction(examples[0]["fraction_economic_interest"]) == Fraction(43,50)
           and examples[0]["cash_in_lieu_usd"] is None and examples[1]["old_shares"] == 100
           and examples[1]["whole_receivers_in_rounded_example"] == 386, "lot arithmetic")
    expect(scenario["new_coverage_if_scenario_specifically_adopted"] == 2908
           and scenario["unknown_if_scenario_specifically_adopted"] == 5
           and scenario["strict_research_unknown_retained"] == 6
           and scenario["full_202105_research_return"] is None, "isolated known subtotal only")
    wtre = result["wtre"]
    expect(wtre["formal_returns_by_period"] == {"202105":None,"202106":None}
           and wtre["evidence"]["actual_bda_certificate_timestamp"] is None
           and wtre["evidence"]["actual_nasdaq_halt_timestamp"] is None
           and wtre["evidence"]["approved_opening_message"] is None
           and wtre["evidence"]["finra_monthly_catalog"]["archives_bounded_get_http_status"] == 403,
           "WTRE unsupported promotion")
    strict = result["strict"]
    expect(strict["new_frozen_labels"] == strict["new_admitted_economic_marks"] == strict["actual_new_fills_or_receipts"] == 0
           and strict["remaining_frozen_label_gaps"] == 81 and strict["same_pool_benchmark_return"] is None,
           "official result changed")
    print(json.dumps({"status":"PASS","input_hashes":len(hashes),"rational_scenarios_verified":4,
                      "strict_residual_keys_reviewed":len(result["scope_reviewed_keys"]),
                      "new_official_values":0},sort_keys=True))


if __name__ == "__main__":
    main()
