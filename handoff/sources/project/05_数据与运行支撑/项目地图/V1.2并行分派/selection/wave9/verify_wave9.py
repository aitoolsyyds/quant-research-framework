"""Independent Fraction replay from explicit 2021 prices and frozen reference hashes."""

from collections import Counter
from fractions import Fraction as F
from hashlib import sha256
import json
from pathlib import Path
import sys


ORDINARY = {
    ("202104",119301): ("23.00", F("23.30") + F("0.10"), 1),
    ("202104",195622): ("13.96", F("14.00"), 1),
    ("202104",631628): ("255.49", F("160.41") + F(3247,2000) * F("41.12"), 1),
    ("202105",195622): ("14.00", F("14.00"), 1),
    ("202106",631631): ("10.30", F("8.25"), 1),
    ("202106",631787): ("12.30", F("8.35"), 15),
}
SPAC = {
    ("202104",110548): ("9.9", "9.9", 1),
    ("202105",110382): ("13.21", "10.9", 25),
    ("202105",631654): ("9.97", "8.26", 30),
    ("202105",631682): ("12.98", "12.69", 30),
    ("202105",631840): ("9.96", "10.395", 1),
    ("202105",632451): ("9.97", "7.5", 10),
    ("202105",632517): ("10.6", "12.74", 1),
    ("202105",633367): ("10.11", "12", 1),
    ("202106",110795): ("10.17", "8.86", 10),
    ("202106",631705): ("15.78", "12.10", 80 * 3 * 40 * 150),
    ("202106",631898): ("14.252", "11.45", 33),
    ("202106",632418): ("10.4", "6.8", 50),
    ("202106",632723): ("10", "9.42", 1),
}


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def k(row):
    return row["period"], int(row["security_id"].split(":")[1])


def verify_ref(reference):
    path = Path(reference["path"])
    with path.open("rb") as stream:
        check(path.stat().st_size == reference["bytes"]
              and sha256_stream(stream) == reference["sha256"], f"input drift {path.name}")


def sha256_stream(stream):
    from hashlib import file_digest
    return file_digest(stream,"sha256").hexdigest()


def read(path):
    return json.loads(Path(path).read_text())


def verify_price(row, expected):
    key = k(row)
    cost, gross_end, divisor = expected
    entry, end = F(cost), F(gross_end)
    error = abs(F(row["gross_economic_return_decimal"]) - ((end-entry)/entry))
    check(error < F(1, 10**38), f"{key} return")
    check(F(row["entry"]["historical_nominal_open_usd"]) == entry
          and F(row["entry"]["frozen_open_usd"]) == entry * divisor
          and F(row["entry"]["frozen_shares_per_historical_nominal_share"]) == F(1,divisor)
          and F(row["economic_end_per_historical_nominal_share_usd"]) == end
          and F(row["economic_end_per_original_frozen_unit_usd"]) == end * divisor,
          f"{key} original and frozen units")
    exit_quote = row["exit_quote"]
    if exit_quote and key != ("202104",631628):
        check(F(exit_quote["historical_nominal_open_usd"]) == end
              and F(exit_quote["frozen_open_usd"]) == end * divisor
              and exit_quote["opening_at_utc"] == row["horizon_open_at_utc"], f"{key} exact exit")
    check(row["original_label"]["forward_return"] == ""
          and row["original_label"]["label_status"] in ("missing_quote","action_unresolved")
          and all(row[field] is None for field in ("actual_broker_election","actual_broker_delivery_at",
                                                  "actual_fill_at","actual_cash_available_at")),
          f"{key} original label and account boundary")


def main():
    target = Path(sys.argv[1])
    doc = read(target)
    refs = doc["inputs"]
    for name, reference in refs.items():
        if name == "frozen_label_files":
            for label in reference.values():
                verify_ref(label)
        else:
            verify_ref(reference)
    trace = read(refs["gap_trace"]["path"])
    prior = read(refs["prior_moderator_result"]["path"])
    original_keys = {k(row) for row in trace["gaps"]}
    prior_remaining = {k(row) for row in prior["remaining_all"]}
    ordinary = {k(row): row for row in doc["ordinary_economic_marks"]}
    conditional = {k(row): row for row in doc["conditional_no_redemption_marks"]}
    residual = {k(row): row for row in doc["remaining"]}
    check(len(original_keys) == 81 and len(prior_remaining) == 43 and len(original_keys - prior_remaining) == 38
          and ordinary.keys() == ORDINARY.keys() and conditional.keys() == SPAC.keys()
          and not ordinary.keys() & conditional.keys()
          and prior_remaining - ordinary.keys() - conditional.keys() == residual.keys()
          and len(residual) == len(doc["remaining"]) == 24, "81 -> 43 -> 24 prior key partition")
    for chosen, formulas in ((ordinary,ORDINARY),(conditional,SPAC)):
        for key, row in chosen.items():
            verify_price(row, formulas[key])
    check(all(row["status"] == "CONDITIONAL_NO_REDEMPTION_ECONOMIC_OVERLAY"
              and row["nominal_parent_or_successor_shares"] == 1
              and F(row["cash_merger_receivable_usd_per_nominal_share"]) == 0
              for row in conditional.values()), "scenario separated and common is one for one")
    for key in (("202104",119301),("202105",195622)):
        check(ordinary[key]["exit_quote"] is None and ordinary[key]["method"] == "mandatory_cash",
              f"{key} legal cash endpoint")
    iac = ordinary[("202104",631628)]
    check(iac["exit_quote"]["historical_nominal_open_usd"] == "160.41"
          and iac["child_exact_exit_quote"]["historical_nominal_open_usd"] == "41.12"
          and iac["child_exact_exit_quote"]["opening_at_utc"] == iac["horizon_open_at_utc"]
          and iac["exact_whole_share_spinoff_lot"] == {"parent":2000,"child":3247},
          "IAC whole-share independent recomputation")
    for key in (("202106",631631),("202106",631787)):
        check(ordinary[key]["method"] == "fresh_successor_open", f"{key} first day purchase")
    check(ordinary[("202104",195622)]["terms"]["event"] == "2021-06-02"
          and ordinary[("202104",195622)]["exit_quote"]["opening_at_utc"].startswith("2021-06-01"),
          "WIFI legal close follows valid exit quote")
    check(Counter(row["remaining_evidence"].get("reason") for row in residual.values()
                  if row["route"] == "exact_open_needed") == {"retired_before_entry":7,"distinct_warrant_open":7}
          and all(row["remaining_evidence"]["sources"] and row["remaining_evidence"]["proof"]
                  and row["gross_economic_return_decimal"] is None for row in residual.values()),
          "specific residual evidence and no guessed values")
    c = doc["coverage"]
    check(c["frozen_eligible_by_period"] == {"202104":2848,"202105":2913,"202106":2957}
          and c["frozen_valid_by_period"] == {"202104":2833,"202105":2879,"202106":2925}
          and c["original_frozen_gap_count"] == 81 and c["total_non_spac_conditioned_economic_marks"] == 25
          and c["total_separate_conditional_spac_marks"] == 32
          and c["unpriced_without_apply_spac_scenario"] == 56
          and c["economic_coverage_including_scenario"] == 8694 and c["remaining_after_both_supplements"] == 24
          and c["remaining_by_period"] == {"202104":2,"202105":9,"202106":13}
          and c["remaining_by_route"] == {"bind_action_amount_units_entitlement_and_timing":5,
                                        "exact_open_needed":14,"public_share_vs_rights_and_redemption":5}
          and c["formal_same_pool_full_benchmark_return"] is None
          and c["additional_observed_actual_account_settlements"] == 0, "formal denominator or counts")
    print(f"PASS independent Fraction arithmetic: {len(ordinary)} ordinary, {len(conditional)} conditional, "
          f"{len(residual)} unpriced. Report SHA-256 {sha256(target.read_bytes()).hexdigest()}")


if __name__ == "__main__":
    main()
