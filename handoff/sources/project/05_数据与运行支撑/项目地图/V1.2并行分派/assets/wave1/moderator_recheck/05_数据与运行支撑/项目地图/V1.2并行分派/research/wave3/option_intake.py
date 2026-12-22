"""Accept the Cboe demonstration quote and keep expiry references separate from clearing."""
import argparse
import csv
from datetime import date, datetime, time, timezone
from decimal import Decimal
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from io import TextIOWrapper
import json
from pathlib import Path
from zoneinfo import ZoneInfo
from zipfile import ZipFile

from etf_ledger import HERE, PROJECT, WAVE2, require

OPTION_INPUT = WAVE2 / "run/option_market_sample.json"
OPTION_SHA = "d75b332d5dce802427850a9a3f32e4bbc4367bff42aaefa32f4c27987f91b5bc"
BENCH = HERE.parents[2] / "V1.2中控联调/historical_market_benchmark.py"
NY = ZoneInfo("America/New_York")


def verified_quote(pack):
    metadata, quote = pack["instrument"], pack["quote"]
    require(pack["version"] == "V1.2.05.option_asset_context.v1"
            and pack["scope"] == "local_cboe_demonstration_sample"
            and pack["can_create_execution_target"] is False
            and quote["source_first_available_at"] is None
            and quote["premium_unit"] == "USD_per_underlying_share", "INVALID_OPTION_SCOPE")
    require(metadata["right"] == "call" and metadata["contract_multiplier"] == 100
            and metadata["settlement"] == "physical_etf_shares"
            and metadata["underlying_instrument_id"] == "SHARADAR:118691",
            "INVALID_OPTION_CONTRACT_SCOPE")
    expiry = date.fromisoformat(metadata["expiration_date"])
    session = date.fromisoformat(quote["session_date"])
    strike = Decimal(metadata["strike_usd"])
    osi = f"{metadata['root']:<6}{expiry:%y%m%d}C{int(strike*1000):08d}"
    quote_clock = datetime.combine(session, time(15, 45), tzinfo=NY).astimezone(timezone.utc)
    require(session < expiry and "OSI:" + osi == metadata["instrument_id"]
            and datetime.fromisoformat(quote["quoted_at"]) == quote_clock, "OPTION_SERIES_OR_CLOCK_MISMATCH")
    packet = pack["input_bindings"]
    archive = packet["public_option_download"]
    path = PROJECT / archive["path"]
    require(sha256(path.read_bytes()).hexdigest() == archive["sha256"], "CBOE_ARCHIVE_SHA_MISMATCH")
    with ZipFile(path) as bundle:
        for name, expected in packet["member_sha256"].items():
            require(sha256(bundle.read(name)).hexdigest() == expected, "CBOE_MEMBER_SHA_MISMATCH")
            with bundle.open(name) as raw:
                reader = csv.DictReader(TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
                rows = [row for row in reader if
                        (row["root"], row["expiration"], row["option_type"], row["quote_date"]) ==
                        (metadata["root"], str(expiry), "C", str(session))
                        and Decimal(row["strike"]) == strike]
            require(len(rows) == 1 and rows[0]["underlying_symbol"] == metadata["underlying_symbol"],
                    "CBOE_SERIES_ROW_NOT_UNIQUE")
            row = rows[0]
            require(all(Decimal(quote[name]) == Decimal(row[col]) for name, col in (
                ("bid", "bid_1545"), ("ask", "ask_1545"),
                ("underlying_bid_usd", "underlying_bid_1545"),
                ("underlying_ask_usd", "underlying_ask_1545"),
            )) and all(quote[name] == int(row[col]) for name, col in (
                ("bid_size_contracts", "bid_size_1545"), ("ask_size_contracts", "ask_size_1545"),
            )), "CBOE_ROW_VALUE_MISMATCH")
    require(0 < Decimal(quote["bid"]) <= Decimal(quote["ask"])
            and min(quote["bid_size_contracts"], quote["ask_size_contracts"]) > 0,
            "CBOE_BBO_NOT_USABLE_FOR_SAMPLE")
    return metadata, quote, archive


def underlying_expiry_reference(metadata, quote):
    spec = spec_from_file_location("prior_benchmark_reader", BENCH)
    loader = module_from_spec(spec)
    spec.loader.exec_module(loader)
    session = metadata["expiration_date"]
    symbol = metadata["underlying_symbol"]
    marks, binding = loader.read_table(
        "funds", [("ticker", "==", symbol), ("date", "==", session)],
        ["ticker", "date", "close", "closeunadj", "closeadj", "volume"],
    )
    require(len(marks) == 1 and marks[0]["date"] == session, "EXPIRY_UNDERLYING_NOT_UNIQUE")
    row = marks[0]
    raw = Decimal(row["closeunadj"])
    require(raw.is_finite() and raw > 0 and Decimal(row["volume"]) > 0
            and raw == Decimal(row["close"]) != Decimal(row["closeadj"]),
            "EXPIRY_RAW_CLOSE_VALIDATION_FAILED")
    require(date.fromisoformat(quote["session_date"]) < date.fromisoformat(row["date"]),
            "EXPIRY_LOOKAHEAD_CHECK_FAILED")
    close = datetime.combine(date.fromisoformat(session), time(16), tzinfo=NY)
    return {"date": session, "regular_close_at": close.astimezone(timezone.utc).isoformat(),
            "raw_underlying_close_usd": str(raw), "source_first_available_at": None,
            "reference_asof_policy": "at_or_after_expiry_underlying_close; unknown actual feed delay",
            "relation_of_underlying_close_to_strike": ("above" if raw > Decimal(metadata["strike_usd"])
                                                       else "at_or_below"),
            "source": binding, "occ_designated_expiration_exercise_price": None}


def accept(path):
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == OPTION_SHA, "OPTION_PACKET_SHA_MISMATCH")
    metadata, quote, archive = verified_quote(json.loads(raw))
    expiry = underlying_expiry_reference(metadata, quote)
    return {
        "state": "HISTORICAL_QUOTE_ACCEPTED", "source_scope": "public_specimen_local_evaluation_only",
        "option_input_sha256": OPTION_SHA, "sample_archive": archive, "instrument": metadata,
        "historical_quote": quote, "expiry_underlying_reference": expiry,
        "expiry_option_quote": None, "actual_option_orders": None, "actual_option_fills": None,
        "option_position_at_expiry": None, "exercise_or_contrary_instruction": None,
        "actual_exercise_or_assignment": None, "actual_clearance_and_settlement": None,
        "execution_eligible": False, "expiry_settlement_established": False,
        "published_rules": {
            "series_discovery": "https://www.theocc.com/specialpages/batch-processing-changes",
            "series_archive_terms": "https://www.theocc.com/market-data/market-data-reports/other-market-data-info/data-sales",
            "expiration_exercise": "https://www.optionseducation.org/referencelibrary/faq/options-exercise",
            "quote_snapshot": "https://datashop.cboe.com/documents/Option_EOD_Summary_Layout.pdf",
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=OPTION_INPUT)
    args = parser.parse_args()
    try:
        result = accept(args.input)
    except (ValueError, OSError, KeyError) as error:
        print(json.dumps({"state": "REJECTED", "reason": str(error)}))
        raise SystemExit(2) from error
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
