"""Freeze two historical option inputs, including an exchange-published SPX SET row."""
import argparse
import csv
from datetime import date, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from io import TextIOWrapper
import json
from pathlib import Path
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
ZIP = HERE.parent / "wave2/sources/cboe_eod_sample.download"
SPY = HERE.parent / "wave3/run/option_quote_intake.json"
PINS = {
    ZIP: "981be1aafe6970e798d5be42f049e6c5b6e507f01cb1509ab513e9bc2e08da24",
    SPY: "803a230a387754e4d48cffb7cb7d8cd339d5e99c9483a97ec98f9c23e074c38f",
    HERE / "sources/SET_History.csv": "935a42df5b199241d47d68f2f99ae84547b80f9976ed7d235890bd708b12a62d",
    HERE / "sources/Cboe2023OPTIONSCalendar.pdf": "fdfbe54a47b4a6a15e5527694be8de6465a42f5788dab0365c49c5e855594f3a",
    HERE / "sources/Cboe2023_product_comparison.pdf": "e637d8c66d9a29bf6bca694dbacaa8d87430e4bee13f508eb86310b1d3cd9206",
}
SOURCES = {
    ZIP: "https://datashop.cboe.com/option-eod-summary",
    HERE / "sources/SET_History.csv": "https://cdn.cboe.com/api/global/us_indices/daily_prices/SET_History.csv",
    HERE / "sources/Cboe2023OPTIONSCalendar.pdf": "https://cdn.cboe.com/resources/options/Cboe2023OPTIONSCalendar.pdf",
    HERE / "sources/Cboe2023_product_comparison.pdf":
        "https://cdn.cboe.com/resources/spx/Cboe2023-PropProductSuite-S%26P500Comparison-V4-WEB.pdf",
}
MEMBERS = ("UnderlyingOptionsEODCalcs_2023-08-25_cgi_or_historical.csv",
           "UnderlyingOptionsEODCalcs_2023-08-25_no_cgi_subscription.csv")
QUOTE_AT = "2023-08-25T19:45:00Z"
EXPIRY = "2023-09-15"
QUOTE_KEY = ("underlying_symbol", "quote_date", "root", "expiration", "strike", "option_type")
CBOE_SPX = "https://www.cboe.com/tradable-products/sp-500/spx-options/spx-specifications/"
CBOE_SPX_CASH = "https://cdn.cboe.com/resources/spx/spx-fact-sheet.pdf#page=2"
CBOE_SOQ = 'https://cdn.cboe.com/resources/spx/Settlement_of_Standard_AM_Settled_SP_500_Index_Options.pdf'


def require(ok, code):
    if not ok:
        raise ValueError(code)


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def bind(path):
    checksum = sha(path)
    require(checksum == PINS[path], f"INPUT_CHANGED {path.name}")
    return {"path": str(path.relative_to(PROJECT)), "sha256": checksum,
            "url": SOURCES.get(path)}


def normalize_quote(row):
    quote = {"observed_at_utc": QUOTE_AT, "source_first_available_at": None,
             "basis": "Cboe licensed-data public demonstration, 15:45 ET OPRA snapshot",
             "bid": row["bid_1545"], "ask": row["ask_1545"],
             "bid_size_contracts": int(row["bid_size_1545"]),
             "ask_size_contracts": int(row["ask_size_1545"])}
    bid, ask = map(Decimal, (quote["bid"], quote["ask"]))
    require(bid.is_finite() and ask.is_finite() and 0 < bid <= ask
            and min(quote["bid_size_contracts"], quote["ask_size_contracts"]) >= 1,
            "OPTION_QUOTE_DISQUALIFIED")
    return quote


def archive_quotes():
    keys = {"spy": ("SPY", QUOTE_AT[:10], "SPY", EXPIRY, "440.000", "C"),
            "spx": ("^SPX", QUOTE_AT[:10], "SPX", EXPIRY, "4490.000", "C")}
    variants = {}
    with ZipFile(ZIP) as archive:
        require(b"demonstration purposes only" in archive.read("OptionEOD_Sample_ReadMe.txt"),
                "CBOE_PUBLIC_SAMPLE_SCOPE_CHANGED")
        for member in MEMBERS:
            found = {}
            with TextIOWrapper(archive.open(member), encoding="utf-8-sig", newline="") as text:
                for row in csv.DictReader(text):
                    key = tuple(row[x] for x in QUOTE_KEY)
                    if key in keys.values():
                        require(key not in found, "DUPLICATE_SERIES_IN_SAMPLE")
                        found[key] = normalize_quote(row)
            require(set(found) == set(keys.values()), "OPTION_SERIES_NOT_FOUND")
            variants[member] = {case: found[key] for case, key in keys.items()}
    require(variants[MEMBERS[0]] == variants[MEMBERS[1]], "SAMPLE_VARIANTS_DISAGREE")
    return variants[MEMBERS[0]]


def settlement():
    expiry = date.fromisoformat(EXPIRY)
    require(expiry.weekday() == 4 and 15 <= expiry.day <= 21, "SPX_NOT_STANDARD_FRIDAY")
    with (HERE / "sources/SET_History.csv").open(newline="", encoding="utf-8-sig") as stream:
        values = [row["SET"] for row in csv.DictReader(stream)
                  if datetime.strptime(row["DATE"], "%m/%d/%Y").date() == expiry]
    require(len(values) == 1 and Decimal(values[0]) > 0, "CBOE_SET_MISSING_OR_DUPLICATE")
    # The 2023 exchange calendar shows no holiday on the Monday after this expiry.
    return {"symbol": "SET", "business_date": EXPIRY, "value": str(Decimal(values[0])),
            "price_type": "official_special_opening_quotation",
            "historical_publication_at_utc": None,
            "cash_value_date": str(expiry + timedelta(days=3)),
            "publication_url": SOURCES[HERE / "sources/SET_History.csv"],
            "term_url": CBOE_SPX_CASH, "methodology_url": CBOE_SOQ}


def build():
    bindings = {path.name: bind(path) for path in PINS}
    prior = json.loads(SPY.read_bytes())
    quotes = archive_quotes()
    prior_quote = prior["historical_quote"]
    require(prior["state"] == "HISTORICAL_QUOTE_ACCEPTED" and all(
        prior_quote[key] == quotes["spy"][key] for key in (
            "bid", "ask", "bid_size_contracts", "ask_size_contracts", "source_first_available_at")
    ) and prior_quote["quoted_at"] == QUOTE_AT, "PRIOR_SPY_QUOTE_BINDING_MISMATCH")
    spy = prior["instrument"]
    reference = prior["expiry_underlying_reference"]
    require(spy["osi_symbol"] == "SPY   230915C00440000"
            and spy["contract_multiplier"] == 100 and spy["settlement"] == "physical_etf_shares"
            and prior["actual_exercise_or_assignment"] is None
            and prior["actual_clearance_and_settlement"] is None
            and reference["date"] == EXPIRY
            and reference["occ_designated_expiration_exercise_price"] is None,
            "SPY_EXPIRY_SCOPE_MISMATCH")
    return {"version": "wave4-option-evidence-v1", "source_bindings": bindings, "sample_members": list(MEMBERS),
            "cases": {
                "spy": {"instrument_id": spy["instrument_id"], "osi": spy["osi_symbol"],
                        "root": "SPY", "underlying": "SPY ETF", "underlying_id": spy["underlying_instrument_id"],
                        "expiration": EXPIRY, "right": "call", "style": "American",
                        "settlement_type": "physical_etf_shares", "deliverable_shares_per_contract": 100,
                        "strike": "440.00", "premium_multiplier_usd": 100,
                        "quote": quotes["spy"], "cash_settlement_reference": None,
                        "expiry_underlier_reference": reference,
                        "term_url": "https://www.theocc.com/clearance-and-settlement/clearing/etf-options"},
                "spx": {"instrument_id": "OSI:SPX   230915C04490000", "osi": "SPX   230915C04490000",
                        "root": "SPX", "underlying": "S&P 500 index", "expiration": EXPIRY,
                        "right": "call", "style": "European",
                        "settlement_type": "cash_standard_am_set",
                        "strike": "4490.00", "premium_multiplier_usd": 100,
                        "quote": quotes["spx"], "cash_settlement_reference": settlement(),
                        "expiry_underlier_reference": None, "term_url": CBOE_SPX},
            }}


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    print(json.dumps(build(), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
