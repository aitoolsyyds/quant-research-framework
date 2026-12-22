"""Check output against frozen labels, archived returns and a separate Decimal reconstruction."""
from argparse import ArgumentParser
from collections import Counter, defaultdict
from csv import DictReader
from decimal import Decimal, getcontext
from hashlib import file_digest
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
getcontext().prec = 72


def check(condition, message):
    if not condition:
        raise ValueError(message)


def read(path):
    return json.loads(Path(path).read_text())


def require_refs(value, verified):
    if not isinstance(value, dict):
        return
    if {"path", "sha256"} <= value.keys():
        path = Path(value["path"])
        if path not in verified:
            with path.open("rb") as stream:
                verified[path] = (path.stat().st_size, file_digest(stream, "sha256").hexdigest())
        size, digest = verified[path]
        check(size == value["bytes"] and digest == value["sha256"], str(path))
        return
    for child in value.values():
        require_refs(child, verified)


def number(text):
    left, slash, right = str(text).partition("/")
    return Decimal(left) / Decimal(right) if slash else Decimal(left)


def equal(left, right, reason):
    check(abs(number(left) - number(right)) < Decimal("1e-37"), reason)


def cash_check(cash):
    archive_fields = {
        "base_cash": ("overlays", "exact_return_fraction"),
        "wave5": ("cash_cases", "exact_gross_economic_return_fraction"),
        "wave6": ("overlays", "economic_return_decimal"),
        "wave9_ordinary": ("ordinary_economic_marks", "gross_economic_return_decimal"),
        "brpa": (None, "forward_return"),
        "maps_naut": ("label_overlays", "gross_forward_return_exact"),
        "wave7": ("overlays", "gross_economic_return_decimal"),
        "wave8": ("resolved_from_previous_51", "gross_economic_return_decimal"),
        "wave9_spac": ("conditional_no_redemption_marks", "gross_economic_return_decimal"),
    }
    cash_keys = {
        "202104": ("113547", "195704"),
        "202105": ("119301", "192866", "199918"),
        "202106": ("187458", "198280", "633448"),
    }
    mixes = defaultdict(dict)
    for archive, (container, value_field) in archive_fields.items():
        doc = read(cash["inputs"]["archives"][archive]["path"])
        for item in doc[container] if container else [doc]:
            period = item.get("period") or item["period_id"]
            sid = item["security_id"]
            check(sid not in mixes[period], f"archive duplicate {period} {sid}")
            mixes[period][sid] = (number(item[value_field]), archive in list(archive_fields)[:4])
    rows_expected = {"202104": (2848, 2833, 11, 2, 0), "202105": (2913, 2879, 7, 18, 6),
                     "202106": (2957, 2925, 7, 12, 10)}
    totals = Counter()
    for month, (denom, frozen_count, ordinary_count, spac_count, unknown_count) in rows_expected.items():
        result = cash["periods"][month]
        with Path(cash["inputs"]["frozen_label_files"][month]["path"]).open() as stream:
            labels = {row["security_id"]: row for row in DictReader(stream) if row["horizon_id"] == "1m"}
        known = {sid: number(row["forward_return"]) for sid, row in labels.items() if row["label_status"] == "valid"}
        held = {f"SHARADAR:{sid}" for sid in cash_keys[month]}
        remaining = set(labels) - known.keys() - mixes[month].keys() - held
        check(not (known.keys() & mixes[month].keys() or held & (known.keys() | mixes[month].keys())),
              f"overlap {month}")
        check(len(labels) == denom and len(known) == frozen_count
              and all(sid in labels for sid in held | mixes[month].keys()), f"frozen input {month}")
        check(remaining == {row["security_id"] for row in result["remaining_unknown_seats"]}
              and len(remaining) == unknown_count == result["unknown_after_cash_counterfactual"],
              f"remaining {month}")
        check(held == {row["security_id"] for row in result["cash_seats"]}, f"cash keys {month}")
        for row in result["cash_seats"]:
            check(row["no_purchase_or_fill"] and row["formal_stock_label_return"] is None
                  and row["candidate_cash_contribution"] == "0"
                  and labels[row["security_id"]]["forward_return"] == "",
                  f"cash cannot become stock label {month}")
            equal(row["unchanged_slot_weight_exact"], Decimal(1) / denom, f"slot weight {month}")
        plain = [value for value, is_ordinary in mixes[month].values() if is_ordinary]
        conditional = [value for value, is_ordinary in mixes[month].values() if not is_ordinary]
        check((len(plain), len(conditional)) == (ordinary_count, spac_count), f"archive count {month}")
        equal(result["cash_principal_per_1000000_usd"], Decimal(len(held) * 1000000) / denom, f"cash principal {month}")
        equal(result["frozen_valid_weighted_return_contribution_decimal"], sum(known.values()) / denom, f"frozen {month}")
        equal(result["archived_ordinary_additional_contribution_decimal"], sum(plain) / denom, f"ordinary {month}")
        equal(result["archived_spac_conditional_additional_contribution_decimal"], sum(conditional) / denom, f"SPAC {month}")
        covered = (sum(known.values()) + sum(plain) + sum(conditional)) / denom
        equal(result["covered_contribution_to_original_pool_decimal"], covered, f"research contribution {month}")
        conditional_return = result["full_period_return_only_under_named_scenario_decimal"]
        if remaining:
            check(conditional_return is None, f"incomplete period return {month}")
        else:
            equal(conditional_return, covered, f"complete scenario period {month}")
        check(result["formal_same_pool_return"] is None, f"formal {month}")
        totals.update(frozen=frozen_count, ordinary=ordinary_count, spac=spac_count, cash=len(held), unknown=unknown_count)
    check(totals == {"frozen": 8637, "ordinary": 25, "spac": 32, "cash": 8, "unknown": 16},
          "cross-period totals")
    check(cash["formal_frozen_unlabeled_count"] == 81 and cash["cumulative_counterfactual_return"] is None
          and cash["formal_same_pool_benchmark_return"] is None
          and cash["observed_actual_account_fills_or_cash_settlements_added"] == 0
          and cash["cash_policy"]["policy_status"] == "PENDING_POLICY_DECISION_RESEARCH_COUNTERFACTUAL",
          "formal returns, real account or unresolved cash policy")
    return totals


def warrant_check(doc):
    expected = {
        "HOLUU": ("ASTRW", "04634X111", "1/3", "2021-07-01", "12.30"),
        "HECCU": ("TALKW", "87427V111", "1/2", "2021-07-01", "8.44"),
        "ACACU": ("MYPSW", "72815G116", "1/3", "2021-07-01", "7.50"),
        "APXTU": ("AVPTW", "053604112", "1/2", "2021-08-02", "10.60"),
        "ROCCU": ("RSVRW", "76119X113", "1/2", "2021-08-02", "9.08"),
        "RSVAU": ("ENVXW", "293594115", "1/2", "2021-08-02", "16.70"),
        "SVACU": ("CYXTW", "23284C110", "1/6", "2021-08-02", "9.355"),
    }
    check(len(doc["findings"]) == 7 and {case["historical_unit"] for case in doc["findings"]} == expected.keys(),
          "unit identities")
    for case in doc["findings"]:
        unit = case["historical_unit"]
        symbol, cusip, warrant, day, common_open = expected[unit]
        terms = case["public_entitlement_evidence"]
        check((case["successor_warrant_symbol"], case["successor_warrant_cusip"],
               terms["nominal_attached_warrant_per_unit"], case["expected_exit_day"]) == (symbol, cusip, warrant, day)
              and case["expected_exit_at"] == f"{day} 13:30:00+00:00", f"terms {unit}")
        equal(case["successor_common_nominal_open_usd_exact"], common_open, f"nominal common opening {unit}")
        equal(number(case["successor_common_open_row"]["open"]) *
              number(case["successor_common_frozen_shares_per_nominal"]), common_open, f"unit conversion {unit}")
        check(all(case[field] is None for field in ("successor_warrant_exact_open", "accepted_new_economic_return",
                                                   "actual_delivery_or_sale_at", "frozen_label_return")),
              f"unpriced and unfilled {unit}")
        if unit in {"ACACU", "ROCCU"}:
            check(case["entry_open_row"]["volume"] == 0 and case["entry_open_row"]["zero_volume"]
                  and "ZERO_VOLUME" in case["entry_open_status"], f"untradeable entry {unit}")
        if unit == "APXTU":
            check(case["expected_entry_day"] == terms["legal_close_date"]
                  and "SAME_DAY" in case["entry_open_status"], "unknown APXTU legal boundary")
        if unit == "SVACU":
            x = case["cyxtera_aggregate_warrant_allocation"]
            surviving = 40423453 - 26176891
            check(x["aggregate_pool_minus_observed_issues"] == 6737242 - 4883141 - 1853813 == 288
                  and x["unredeemed_public_shares"] == surviving and x["actual_account_warrants_allocated"] is None,
                  "Cyxtera allocation aggregates only")
            ratio = Decimal(2)/6 + (Decimal(6737242) - Decimal(surviving)/6)/(surviving + 10526315)
            equal(x["before_whole_warrant_rounding"]["detachable_plus_distributable_per_unit_exact"], ratio,
                  "Cyxtera aggregate theoretical ratio")


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--cash", type=Path, default=HERE / "cash_counterfactual.json")
    parser.add_argument("--warrants", type=Path, default=HERE / "warrant_audit.json")
    args = parser.parse_args()
    cash, warrants = read(args.cash), read(args.warrants)
    checked = {}
    require_refs(cash["inputs"], checked)
    require_refs(warrants["inputs"], checked)
    totals = cash_check(cash)
    warrant_check(warrants)
    print(json.dumps({"status": "PASS", "distinct_input_hashes_verified": len(checked),
                      "independent_decimal_coverage": dict(totals), "warrant_cases_checked": 7}, sort_keys=True))


if __name__ == "__main__":
    main()
