"""Independently verify replay bytes, exact cash arithmetic and the gap set."""
from argparse import ArgumentParser
from collections import Counter
import csv
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
# Manual reference: issuer cash and dividend in USD, frozen normalized entry open.
EXPECTED = {
    ("202104", "SHARADAR:192866"): ("STND", "33", "0.221", "32.85", "371/32850"),
    ("202104", "SHARADAR:199918"): ("PTVCB", "23.30", "0.10", "23.01", "1/59"),
    ("202105", "SHARADAR:191386"): ("STAY", "18.75", "1.75", "19.86", "32/993"),
    ("202106", "SHARADAR:116190"): ("CNST", "34", "0", "33.89", "11/3389"),
    ("202106", "SHARADAR:196305"): ("ALSK", "3.40", "0", "3.33", "7/333"),
    ("202106", "SHARADAR:196898"): ("LMNX", "37", "0", "36.8", "1/184"),
}


def key(row):
    return row["period"], row["security_id"]


def verified_content(reference):
    data = Path(reference["path"]).read_bytes()
    assert len(data) == reference["bytes"] and sha256(data).hexdigest() == reference["sha256"]
    return data


def verify(original, rerun):
    data = original.read_bytes()
    assert data == rerun.read_bytes()
    result = json.loads(data)
    refs = result["input_references"]
    labels = {}
    for period, ref in refs["frozen_label_files"].items():
        data_rows = csv.DictReader(verified_content(ref).decode().splitlines())
        for row in data_rows:
            k = period, row["security_id"]
            if row["horizon_id"] == "1m" and k in EXPECTED:
                assert k not in labels
                labels[k] = row
    for name, ref in refs.items():
        if name != "frozen_label_files":
            verified_content(ref)
    cases = {key(row): row for row in result["cash_cases"]}
    assert len(cases) == len(result["cash_cases"]) == len(EXPECTED)
    assert cases.keys() == labels.keys() == EXPECTED.keys()
    for k, row in cases.items():
        symbol, cash, dividend, opening, exact = EXPECTED[k]
        label = labels[k]
        assert row["historical_ticker"] == symbol
        assert label["label_status"] == row["original_label_status"] == "action_unresolved"
        assert label["forward_return"] == "" and row["original_forward_return"] is None
        assert label["expected_entry_at"].replace(" ", "T") == row["entry_at"]
        assert label["expected_exit_at"].replace(" ", "T") == row["horizon_exit_at"]
        assert row["original_exit_open"] is None and row["cash_credited_to_account_at"] is None
        assert row["cash_reinvestment_at"] is None and row["nominal_close_to_normalized_close_ratio"] == "1"
        assert Decimal(row["nominal_merger_cash_per_traded_security"]) == Decimal(cash)
        assert Decimal(row["nominal_dividends_per_traded_security"]) == Decimal(dividend)
        assert Fraction(row["nominal_entry_open_from_bound_unit"]) == Fraction(row["frozen_entry_open"]) == Fraction(opening)
        value = Fraction(cash) + Fraction(dividend)
        assert value == Fraction(row["economic_value_per_frozen_unit_at_horizon"])
        quotient = value / Fraction(opening) - 1
        assert quotient == Fraction(row["exact_gross_economic_return_fraction"]) == Fraction(exact)
        assert abs(quotient - Fraction(row["gross_economic_return"])) < Fraction(1, 10**33)

    prior = json.loads(verified_content(refs["existing_cash_overlays"]))
    gap = json.loads(verified_content(refs["gap_trace"]))
    prior_keys = {key(row) for row in prior["overlays"]}
    frozen_gaps = {key(row) for row in gap["gaps"]}
    remaining = {key(row) for row in result["inventory"]["remaining_cases"]}
    assert not prior_keys & cases.keys()
    assert frozen_gaps - prior_keys - cases.keys() == remaining and len(remaining) == 70
    assert Counter(k[0] for k in remaining) == {"202104": 10, "202105": 31, "202106": 29}
    assert result["inventory"]["remaining_by_route"] == {
        "bind_action_amount_units_entitlement_and_timing": 16,
        "public_share_vs_rights_and_redemption": 39,
        "exact_open_needed": 15,
    }
    spac = result["prior_SPAC_kept_separate"]
    assert key(spac) in remaining
    stay = cases["202105", "SHARADAR:191386"]
    assert Fraction(stay["economic_value_per_frozen_unit_at_horizon"]) == Fraction("20.50")
    assert stay["dividend_components"][0]["record_date"] == "2021-06-15"
    protective = cases["202104", "SHARADAR:199918"]
    assert protective["horizon_exit_at"][:10] == protective["legal_effective_date"]
    assert protective["legal_effective_clock"] == "before_nasdaq_open_confirmed"
    assert protective["cash_credited_to_account_at"] is None
    return {
        "status": "PASS_INDEPENDENT_FRACTIONS_FROZEN_LABEL_AND_REPLAY_CHECK",
        "byte_identical_sha256": sha256(data).hexdigest(), "independent_cases": len(cases),
        "validated_remaining_seats": len(remaining), "same_day_preopen_cases": 1,
        "combined_cash_and_dividend_cases": 3, "separate_SPAC_not_counted": True,
        "broker_cash_availability_observed": 0,
    }


if __name__ == "__main__":
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("original", type=Path)
    cli.add_argument("reproduced", type=Path)
    cli.add_argument("receipt", type=Path)
    args = cli.parse_args()
    assert args.receipt.resolve().parent == HERE
    evidence = verify(args.original, args.reproduced)
    with args.receipt.open("x", encoding="utf-8") as handle:
        json.dump(evidence, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
