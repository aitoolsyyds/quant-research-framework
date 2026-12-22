"""Verify the ETF handoff and option sample alongside the existing 03 price reader."""
from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
from hashlib import file_digest, sha256
from pathlib import Path
from zipfile import ZipFile
import argparse
import csv
import io
import json
import sys

from build_inputs import check, checksum, HERE, PROJECT, BENCH_RECEIPT, ETFID, MEMBERS

sys.path.insert(0, str(PROJECT / "03_风控与交易执行/V1.2自有模拟"))
from historical_portfolio import prices_for, valuation


def cash_schedule(event, pre_ex_shares):
    """Project a gross receivable and a pay-date receipt without spending it early."""
    exact = Decimal(pre_ex_shares) * Decimal(event["cash_per_share_usd"])
    paid = exact.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return [
        {"event_key": event["event_id"] + ":accrue", "business_date": event["ex_date"],
         "basis_shares": pre_ex_shares, "receivable_delta_usd": str(exact),
         "cash_delta_usd": "0.00", "rounding_delta_usd": "0.00"},
        {"event_key": event["event_id"] + ":pay", "business_date": event["us_pay_date"],
         "basis_shares": pre_ex_shares, "receivable_delta_usd": str(-exact),
         "cash_delta_usd": str(paid), "rounding_delta_usd": str(paid - exact)},
    ]


def independent_nbbo(path):
    target = ("SPY", "2023-08-25", "SPY", "2023-09-15", "440.000", "C")
    decimal_columns = ("bid_1545", "ask_1545", "underlying_bid_1545", "underlying_ask_1545")
    with ZipFile(path) as z:
        reference = []
        reference_hashes = {}
        for member in MEMBERS:
            data = z.read(member)
            reference_hashes[member] = sha256(data).hexdigest()
            with io.StringIO(data.decode("utf-8-sig"), newline="") as text:
                reader = csv.reader(text)
                index = {name: i for i, name in enumerate(next(reader))}
                matches = [row for row in reader if tuple(row[:6]) == target]
            check(len(matches) == 1, "INDEPENDENT_CBOE_KEY_COUNT")
            record = matches[0]
            prices = tuple(Fraction(record[index[k]]) for k in decimal_columns)
            sizes = tuple(int(record[index[k]]) for k in ("bid_size_1545", "ask_size_1545"))
            reference.append((prices, sizes))
        check(reference[0] == reference[1], "ARCHIVE_VARIANTS_DIFFER")
    return reference[0], reference_hashes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    args = parser.parse_args()
    run = args.run.resolve()
    check(run.parent == HERE, "RUN_OUTSIDE_RESEARCH_WAVE2")
    etf_path, option_path = run / "etf_for_03.json", run / "option_market_sample.json"
    etf, option = (json.loads(path.read_bytes()) for path in (etf_path, option_path))
    checks = []

    def verify(name, condition):
        check(condition, name)
        checks.append(name)

    quotes = etf["opening_references"]
    lookup = {row["session_date"]: row for row in quotes}
    native_prices = {}
    for row in quotes:
        native = prices_for({row["instrument_id"]: row["observed_open_price"]}, {ETFID})
        native_prices[row["session_date"]] = native
        verify(f"03_native_price_acceptance_{row['session_date']}",
               valuation({ETFID: Decimal(1)}, native, Decimal(0)) == native[ETFID] > 0)
    verify("etf_identity_binds_stable_permaticker_and_us_share_class",
           etf["instrument"]["instrument_id"] == ETFID
           and etf["instrument"]["isin"] == "US78462F1030"
           and etf["instrument"]["listing_mic"] == "ARCX")
    verify("etf_quotes_are_unique_and_use_actual_sessions_with_dst_offset",
           len(lookup) == len(quotes) == 8 and all(
               row["session_open_at"] == row["session_date"] + "T13:30:00Z"
               and row["session_close_at"] == row["session_date"] + "T20:00:00Z"
               for row in quotes))
    prior = json.loads(BENCH_RECEIPT.read_bytes())
    verify("four_historical_opening_prices_match_prior_replay",
           len(prior["quotes"]) == 4 and all(
               Fraction(row["open"]) == Fraction(lookup[row["date"]]["observed_open_price"])
               for row in prior["quotes"]))
    verify("separate_price_meanings_and_unknown_opening_capacity",
           all(q["source_first_available_at"] is None and q["observed_at_exchange"] is None
               and q["opening_executable_size"] is None and q["price_basis"] == "vendor_split_normalized"
               and q["checked_close_factor"] == "1" and q["total_return_adjusted_close"] != q["raw_close_price"]
               for q in quotes))

    event, = etf["corporate_actions"]
    verify("distribution_matches_issuer_dates_and_exact_rate",
           (event["ex_date"], event["record_date"], event["us_pay_date"], event["cash_per_share_usd"]) ==
           ("2021-06-18", "2021-06-21", "2021-07-30", "1.375875"))
    verify("licensed_vendor_dividend_amount_preserved_separately",
           Fraction(event["cash_per_share_usd"]) - Fraction(event["provider_value_usd"]) ==
           Fraction(5, 10**6) == Fraction(event["issuer_minus_provider_usd"])
           and event["provider_value_usd"] == prior["actions"][0]["value"])
    projection = cash_schedule(event, 234)
    expected_gross = 234 * Fraction(1375875, 1000000)
    independently_paid = Fraction(int(expected_gross * 100 + Fraction(1, 2)), 100)
    verify("independent_exact_receivable_and_paid_cash",
           Fraction(projection[0]["receivable_delta_usd"]) == expected_gross
           and Fraction(projection[1]["cash_delta_usd"]) == independently_paid == Fraction("321.95"))
    verify("ex_date_separates_receivable_from_available_cash",
           Fraction(projection[0]["cash_delta_usd"]) == 0 < Fraction(projection[0]["receivable_delta_usd"])
           and projection[0]["business_date"] < projection[1]["business_date"])
    verify("pay_date_clears_receivable_without_double_counting_income",
           sum(Fraction(row["receivable_delta_usd"]) for row in projection) == 0
           and sum(Fraction(projection[1][key]) for key in ("cash_delta_usd", "receivable_delta_usd"))
           == Fraction(projection[1]["rounding_delta_usd"]))
    verify("opening_on_ex_date_with_no_prior_position_earns_zero_distribution",
           all(Fraction(row["cash_delta_usd"]) == Fraction(row["receivable_delta_usd"]) == 0
               for row in cash_schedule(event, 0)))
    pre_pay_close = native_prices[event["us_pay_date"]]
    hold_nav_excluding_entitlement = valuation({ETFID: Decimal(234)}, pre_pay_close, Decimal(0))
    guarantee = Decimal(projection[1]["cash_delta_usd"]) - Decimal(projection[1]["rounding_delta_usd"])
    verify("native_mark_and_ex_date_entitlement_remain_separate",
           Fraction(hold_nav_excluding_entitlement + guarantee) ==
           234 * Fraction(lookup[event["us_pay_date"]]["observed_open_price"]) + expected_gross)

    source = option["input_bindings"]["public_option_download"]
    (seen_prices, seen_sizes), reference_hashes = independent_nbbo(PROJECT / source["path"])
    inst, quote = option["instrument"], option["quote"]
    verify("option_calls_have_distinct_underlying_and_occ_style_series_identity",
           inst["underlying_instrument_id"] == ETFID and inst["instrument_id"] != ETFID
           and inst["osi_symbol"] == "SPY   230915C00440000" and len(inst["osi_symbol"]) == 21
           and inst["expiration_date"] == "2023-09-15" and Fraction(inst["strike_usd"]) == 440)
    verify("option_two_sample_variants_match_independent_members",
           reference_hashes == option["input_bindings"]["member_sha256"]
           and tuple(Fraction(quote[key]) for key in
                     ("bid", "ask", "underlying_bid_usd", "underlying_ask_usd")) == seen_prices
           and (quote["bid_size_contracts"], quote["ask_size_contracts"]) == seen_sizes
           and 0 < seen_prices[0] <= seen_prices[1] and min(seen_sizes) > 0)
    verify("option_snapshot_clock_uses_1545_et_as_1945_utc",
           quote["quoted_at"] == "2023-08-25T19:45:00Z"
           and quote["source_first_available_at"] is None
           and quote["quoted_at"][:10] < inst["expiration_date"])
    verify("option_premium_scales_by_standard_100_contract_multiplier",
           inst["contract_multiplier"] == inst["deliverable"]["units"] == 100
           and inst["settlement"] == "physical_etf_shares" and inst["exercise_style"] == "American"
           and tuple(Fraction(x) for x in quote["bid_ask_per_contract_usd"]) ==
           tuple(value * 100 for value in seen_prices[:2]))
    verify("no_execution_capability_present_in_market_evidence",
           not etf["can_create_execution_target"] and not option["can_create_execution_target"])
    known_sources = {**etf["input_bindings"], **{
        k: v for k, v in option["input_bindings"].items() if isinstance(v, dict) and "path" in v
    }}
    for kind, receipt in known_sources.items():
        if not isinstance(receipt, dict) or "path" not in receipt:
            continue
        path = Path(receipt["path"])
        verify(f"source_binding_{kind}",
               checksum(PROJECT / path) == receipt["sha256"])

    (run / "etf_cash_projection_for_03.json").write_text(json.dumps({
        "scope": "reference_projection_for_03_integration",
        "observed_account_fill_or_cash_posting": False,
        "assumed_pre_ex_shares": 234,
        "ex_date_sale_retains_pre_ex_entitlement": projection,
        "ex_date_purchase_without_prior_holdings": cash_schedule(event, 0),
        "assumptions": ["ordinary US distribution", "gross/no withholding",
                        "round only modeled paid cash to cents", "no reinvestment"],
        "native_03_price_reader": "03_风控与交易执行/V1.2自有模拟/historical_portfolio.py::prices_for",
        "public_independent_cash_comparison": "https://www.cwu.edu/about/offices/finance-administration/_documents/cwu-endowment-annual-stock-fy22.pdf#page=51",
    }, indent=2, ensure_ascii=False) + "\n")
    verify_path = run / "verification.json"
    with etf_path.open("rb") as source_file:
        input_digest = file_digest(source_file, "sha256").hexdigest()
    verify_path.write_text(json.dumps({
        "status": "PASS_LOCAL_ASSET_INPUTS", "checks": checks, "num_check_pass": len(checks),
        "verified_etf_input_sha256": input_digest, "verified_option_input_sha256": checksum(option_path),
        "native_price_code": str(Path(sys.modules["historical_portfolio"].__file__).relative_to(PROJECT)),
        "native_price_code_sha256": checksum(Path(sys.modules["historical_portfolio"].__file__)),
        "scope": "ETF 03 opening reference reader, modeled cash events and one Cboe sample series",
    }, indent=2, ensure_ascii=False) + "\n")
    print(f"{len(checks)} asset checks passed; native 03 price reader accepted {len(quotes)} ETF inputs")


if __name__ == "__main__":
    main()
