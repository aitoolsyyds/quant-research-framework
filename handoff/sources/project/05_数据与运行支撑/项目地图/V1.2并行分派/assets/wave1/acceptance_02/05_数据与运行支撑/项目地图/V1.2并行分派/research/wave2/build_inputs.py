"""Build local ETF and option market-data evidence for a 03 handoff."""
from datetime import date, datetime, time, timezone
from decimal import Decimal
from hashlib import file_digest, sha256
from importlib.util import module_from_spec, spec_from_file_location
from io import BytesIO, TextIOWrapper
from pathlib import Path
from subprocess import check_output
from zoneinfo import ZoneInfo
from zipfile import ZipFile
import argparse
import csv
import json
import re

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
MAP = HERE.parents[2]
BENCH = MAP / "V1.2中控联调/historical_market_benchmark.py"
BENCH_RECEIPT = BENCH.with_suffix(".json")
NY = ZoneInfo("America/New_York")
ETFID = "SHARADAR:118691"

PUBLIC = {
    "spy_distribution.pdf": (
        "https://announcements.asx.com.au/asxpdf/20210618/pdf/44xh2fqrmxgffv.pdf",
        "252f5f1de96badb7c9f9a5590258a02ca0ff895ff22286b4c34a0b518b60211f",
    ),
    "cboe_eod_sample.download": (
        "https://datashop.cboe.com/download/sample/217",
        "981be1aafe6970e798d5be42f049e6c5b6e507f01cb1509ab513e9bc2e08da24",
    ),
    "cboe_eod_layout.pdf": (
        "https://datashop.cboe.com/documents/Option_EOD_Summary_Layout.pdf",
        "8d39ee5dfcfdee0eb235e667543f92e2d6293dd4e1f6f055d907585f23f0f1be",
    ),
    "nyse_calendar.pdf": (
        "https://s2.q4cdn.com/154085107/files/doc_news/NYSE-Group-Announces-2021-2022-and-2023-Holiday-and-Early-Closings-Calendar-2020.pdf",
        "4419cb783586369dc58003e630d81095a23991eec1cb31308c7b2e6099ceeb49",
    ),
}
US_QUALIFICATION = "https://www.sec.gov/Archives/edgar/data/884394/000119312521009003/d100787d497.htm"
ISSUER_IDENTIFIERS = "https://www.ssga.com/us/en/institutional/etfs/state-street-spdr-sp-500-etf-trust-spy"
US_PAID_AMOUNT = "https://www.ssga.com/library-content/products/fund-docs/etfs/apac/jp/Securities_Report_SPY.pdf#page=47"
OCC = "https://www.theocc.com/clearance-and-settlement/clearing/etf-options"
CBOE_ETF = "https://www.cboe.com/tradable-products/product-comparison"
CBOE_FAQ = "https://datashop.cboe.com/faqs"
MEMBERS = ("UnderlyingOptionsEODCalcs_2023-08-25_cgi_or_historical.csv",
           "UnderlyingOptionsEODCalcs_2023-08-25_no_cgi_subscription.csv")
OPTION_KEY = ("SPY", "2023-08-25", "SPY", "2023-09-15", "440.000", "C")
INPUT_FIELDS = ("underlying_symbol", "quote_date", "root", "expiration", "strike", "option_type")
NBBO_FIELDS = ("bid_1545", "ask_1545", "bid_size_1545", "ask_size_1545",
               "underlying_bid_1545", "underlying_ask_1545", "delivery_code")


def check(condition, message):
    if not condition:
        raise ValueError(message)


def utc_stamp(day, clock):
    dt = datetime.combine(date.fromisoformat(day), time.fromisoformat(clock), tzinfo=NY)
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def checksum(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def source(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": checksum(path),
            "bytes": path.stat().st_size}


def public_sources():
    records = {}
    for filename, (url, expected) in PUBLIC.items():
        record = source(HERE / "sources" / filename)
        check(record["sha256"] == expected, f"PUBLIC_SOURCE_DRIFT {filename}")
        records[filename] = {**record, "url": url}
    return records


def release_fields(path):
    text = check_output(["pdftotext", "-layout", str(path), "-"], text=True)
    amount = re.search(r"distribution of USD\s+(\d+\.\d+)", text)[1]
    dates = {}
    for label, field in (("Ex-date", "ex_date"), ("Record Date", "record_date"),
                         ("US Pay Date", "us_pay_date")):
        value = re.search(r"^\s*" + label + r"\s+(\d+ \w+ \d{4})", text, re.MULTILINE)[1]
        dates[field] = datetime.strptime(value, "%d %B %Y").date().isoformat()
    return {"cash_per_share_usd": amount, **dates}


def load_benchmark():
    spec = spec_from_file_location("verified_spy_market", BENCH)
    benchmark = module_from_spec(spec)
    spec.loader.exec_module(benchmark)
    pinned = json.loads(BENCH.with_name("historical_market_benchmark_verification.json").read_text())
    check(checksum(BENCH_RECEIPT) == pinned["artifact_sha256"], "BENCHMARK_RECEIPT_DRIFT")
    return benchmark, json.loads(BENCH_RECEIPT.read_text())


def etf_packet(public):
    benchmark, previous = load_benchmark()
    event = release_fields(HERE / "sources/spy_distribution.pdf")
    dates = sorted({q["date"] for q in previous["quotes"]} | {
        "2021-06-17", event["ex_date"], event["record_date"], event["us_pay_date"]})
    read_table = benchmark.read_table
    identity, i_ref = read_table("tickers", [("ticker", "==", "SPY")],
                                 ["ticker", "permaticker", "table", "category", "currency",
                                  "cusips", "figi", "exchange"])
    expected = {"ticker": "SPY", "permaticker": "118691", "table": "funds", "category": "ETF",
                "currency": "USD", "cusips": "78462F103", "figi": "BBG000BDTBL9", "exchange": "NYSEARCA"}
    check(identity == [expected], "ETF_IDENTITY_MISMATCH")
    quotes, q_ref = read_table("funds", [("ticker", "==", "SPY"), ("date", "in", dates)],
                               ["date", "open", "high", "low", "close", "closeunadj", "closeadj", "volume"])
    actions, a_ref = read_table("actions", [("ticker", "==", "SPY"), ("date", ">=", dates[0])],
                                ["date", "action", "value"])
    contemporaneous = [row for row in actions if row["date"] <= dates[-1]]
    check(len(contemporaneous) == 1 and contemporaneous[0]["action"] == "dividend"
          and contemporaneous[0]["date"] == event["ex_date"], "UNEXPECTED_ETF_ACTION_IN_WINDOW")
    check(all("split" not in row["action"].lower() and "stockdividend" not in row["action"].lower()
              for row in actions), "SPLIT_OR_STOCK_DIVIDEND_NEEDS_EXPLICIT_ADJUSTMENT")
    quotes.sort(key=lambda row: row["date"])
    check([row["date"] for row in quotes] == dates, "ETF_QUOTE_GRID_OR_DUPLICATE")
    quote_evidence = []
    for row in quotes:
        o, h, l, c, u, adj, vol = (Decimal(row[k]) for k in
                                   ("open", "high", "low", "close", "closeunadj", "closeadj", "volume"))
        check(all(num.is_finite() and num > 0 for num in (o, h, l, c, u, adj, vol))
              and l <= min(o, c) <= max(o, c) <= h and c == u, "ETF_OHLC_OR_UNIT_MISMATCH")
        quote_evidence.append({
            "instrument_id": ETFID, "currency": "USD", "session_date": row["date"],
            "session_open_at": utc_stamp(row["date"], "09:30"),
            "session_close_at": utc_stamp(row["date"], "16:00"),
            "observed_open_price": row["open"], "raw_close_price": row["closeunadj"],
            "total_return_adjusted_close": row["closeadj"],
            "price_basis": "vendor_split_normalized",
            "checked_close_factor": "1",
            "full_session_volume": row["volume"],
            "opening_executable_size": None, "observed_at_exchange": None,
            "source_first_available_at": None,
            "use": "historical_opening_reference_only",
        })
    exact = Decimal(event["cash_per_share_usd"])
    provider = Decimal(contemporaneous[0]["value"])
    check(0 <= exact - provider < Decimal("0.00001"), "ETF_DISTRIBUTION_SOURCES_DISAGREE")
    event.update(event_id=f"{ETFID}:CASH_DISTRIBUTION:{event['ex_date']}",
                 instrument_id=ETFID, event_type="cash_distribution", cash_currency="USD",
                 provider_value_usd=str(provider), issuer_minus_provider_usd=str(exact - provider),
                 first_public_at=None, issuer_notice_date="2021-06-18",
                 recognition_basis="gross_receivable_on_ex_date; cash_on_us_pay_date",
                 eligibility_basis="holder_before_ex_date_for_this_ordinary_distribution",
                 actual_cash_posting_at=None)
    return {
        "version": "V1.2.05.etf_asset_context.v1", "scope": "historical_research_only",
        "instrument": {"instrument_id": ETFID, "symbol": "SPY", "asset_class": "ETF",
                       "currency": "USD", "listing_mic": "ARCX", "isin": "US78462F1030",
                       "cusip": expected["cusips"], "figi": expected["figi"],
                       "share_unit": "one_fund_share", "legal_identity_2021_url": US_QUALIFICATION,
                       "identifiers_url": ISSUER_IDENTIFIERS,
                       "verified_window": [dates[0], dates[-1]]},
        "opening_references": quote_evidence, "corporate_actions": [event],
        "input_bindings": {"normalized_identity": i_ref, "normalized_quotes": q_ref,
                           "normalized_actions": a_ref, "prior_reference": source(BENCH_RECEIPT),
                           "reader_code": source(BENCH),
                           "issuer_notice": public["spy_distribution.pdf"],
                           "issuer_historical_report": US_PAID_AMOUNT,
                           "exchange_calendar": public["nyse_calendar.pdf"]},
        "coverage": {"opening_rows": len(quote_evidence), "cash_events": 1,
                     "split_or_stock_dividend_found_from_first_quote": False,
                     "last_cash_action_date_in_source": max(row["date"] for row in actions),
                     "availability_precision": "historical date and session labels only"},
        "can_create_execution_target": False,
    }


def option_selected_row(zip_file, name):
    with zip_file.open(name) as raw:
        data = raw.read()
    with TextIOWrapper(BytesIO(data), encoding="utf-8-sig", newline="") as stream:
        rows = [row for row in csv.DictReader(stream)
                if tuple(row[key] for key in INPUT_FIELDS) == OPTION_KEY]
    check(len(rows) == 1, "OPTION_SERIES_OR_SOURCE_AMBIGUOUS")
    return rows[0], sha256(data).hexdigest()


def option_packet(public):
    with ZipFile(HERE / "sources/cboe_eod_sample.download") as archive:
        readme = archive.read("OptionEOD_Sample_ReadMe.txt")
        check(b"demonstration purposes only" in readme, "CBOE_SAMPLE_USE_NOTICE_CHANGED")
        observed, first_digest = option_selected_row(archive, MEMBERS[0])
        other, second_digest = option_selected_row(archive, MEMBERS[1])
    check(all(observed[k] == other[k] for k in NBBO_FIELDS), "OPTION_QUOTE_COPY_MISMATCH")
    underlier, session, root, expiry, strike, option_type = OPTION_KEY
    check(session < expiry and root == underlier and not observed["delivery_code"], "NONSTANDARD_SERIES")
    bid, ask, ubid, uask = (Decimal(observed[k]) for k in
                           ("bid_1545", "ask_1545", "underlying_bid_1545", "underlying_ask_1545"))
    bsize, asize = map(int, (observed["bid_size_1545"], observed["ask_size_1545"]))
    check(all(x.is_finite() for x in (bid, ask, ubid, uask))
          and 0 < bid <= ask and 0 < ubid <= uask and min(bsize, asize) > 0, "BAD_OPTION_NBBO")
    osi = f"{root:<6}{date.fromisoformat(expiry):%y%m%d}{option_type}{int(Decimal(strike)*1000):08d}"
    return {
        "version": "V1.2.05.option_asset_context.v1", "scope": "local_cboe_demonstration_sample",
        "instrument": {"instrument_id": "OSI:" + osi, "osi_symbol": osi, "root": root,
                       "underlying_instrument_id": ETFID, "underlying_symbol": underlier,
                       "expiration_date": expiry, "strike_usd": strike, "right": "call",
                       "currency": "USD", "contract_multiplier": 100,
                       "deliverable": {"units": 100, "instrument_id": ETFID},
                       "settlement": "physical_etf_shares", "exercise_style": "American",
                       "multiplier_source": OCC, "product_terms": CBOE_ETF,
                       "series_mapping_source": CBOE_FAQ},
        "quote": {"session_date": session, "quoted_at": utc_stamp(session, "15:45"),
                  "source_first_available_at": None, "bid": str(bid), "ask": str(ask),
                  "bid_size_contracts": bsize, "ask_size_contracts": asize,
                  "underlying_bid_usd": str(ubid), "underlying_ask_usd": str(uask),
                  "premium_unit": "USD_per_underlying_share",
                  "bid_ask_per_contract_usd": [str(bid * 100), str(ask * 100)]},
        "input_bindings": {"public_option_download": public["cboe_eod_sample.download"],
                           "source_layout": public["cboe_eod_layout.pdf"],
                           "exchange_calendar": public["nyse_calendar.pdf"],
                           "readme_sha256": sha256(readme).hexdigest(),
                           "member_sha256": dict(zip(MEMBERS, (first_digest, second_digest)))},
        "can_create_execution_target": False,
        "scope_limits": ["single historical demonstration snapshot", "no original delivery timestamp",
                         "no order, later quote, exercise, expiration or broker settlement receipts"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-name", default="run")
    args = parser.parse_args()
    check(re.fullmatch(r"[a-zA-Z0-9_-]+", args.run_name), "INVALID_RUN_NAME")
    out = HERE / args.run_name
    out.mkdir()
    public = public_sources()
    for filename, packet in (("etf_for_03.json", etf_packet(public)),
                             ("option_market_sample.json", option_packet(public))):
        (out / filename).write_text(json.dumps(packet, indent=2, ensure_ascii=False) + "\n")
    print(f"Built both local sample files in {out.relative_to(PROJECT)}")


if __name__ == "__main__":
    main()
