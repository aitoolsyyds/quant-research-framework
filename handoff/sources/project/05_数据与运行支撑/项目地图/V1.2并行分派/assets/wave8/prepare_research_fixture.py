"""Build the second SPX research fixture from the already archived exchange sources."""
from argparse import ArgumentParser
from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from hashlib import file_digest, sha256
from io import TextIOWrapper
import csv
import gzip
import json
from pathlib import Path
import subprocess
from zoneinfo import ZoneInfo
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parents[1]
RESEARCH = LANES / "research"
ARCHIVE = RESEARCH / "wave2/sources/cboe_eod_sample.download"
DATA = RESEARCH / "wave4/sources"
FROZEN_CALENDAR = PROJECT / "因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz"
MEMBERS = ("UnderlyingOptionsEODCalcs_2023-08-25_no_cgi_subscription.csv",
           "UnderlyingOptionsEODCalcs_2023-08-25_cgi_or_historical.csv")
DATE_KEY = "2023-08-25"
EXPIRY = "2023-10-20"
LK = ("^SPX", DATE_KEY, "SPX", EXPIRY, "4490.000", "P")
NY = ZoneInfo("America/New_York")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def sha(path):
    with path.open("rb") as raw:
        return file_digest(raw, "sha256").hexdigest()


def body_sha(data):
    return sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def read(path):
    return json.loads(path.read_bytes())


def stamp(value):
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def pin(path, expected):
    actual = sha(path)
    require(actual == expected, f"SOURCE_HASH_MISMATCH:{path.name}")
    return {"path": str(path.relative_to(PROJECT)), "sha256": actual, "bytes": path.stat().st_size}


def source_audit():
    sources = {
        "quotes": pin(ARCHIVE, "981be1aafe6970e798d5be42f049e6c5b6e507f01cb1509ab513e9bc2e08da24"),
        "set_history": pin(DATA / "SET_History.csv", "935a42df5b199241d47d68f2f99ae84547b80f9976ed7d235890bd708b12a62d"),
        "product_terms": pin(DATA / "Cboe2023_product_comparison.pdf", "e637d8c66d9a29bf6bca694dbacaa8d87430e4bee13f508eb86310b1d3cd9206"),
        "exchange_calendar": pin(DATA / "Cboe2023OPTIONSCalendar.pdf", "fdfbe54a47b4a6a15e5527694be8de6465a42f5788dab0365c49c5e855594f3a"),
        "session_crosscheck": pin(FROZEN_CALENDAR, "da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14"),
    }
    term_text = subprocess.run(["pdftotext", "-layout", str(DATA / "Cboe2023_product_comparison.pdf"), "-"],
                               text=True, capture_output=True, check=True, timeout=10).stdout
    cal_text = subprocess.run(["pdftotext", "-layout", str(DATA / "Cboe2023OPTIONSCalendar.pdf"), "-"],
                              text=True, capture_output=True, check=True, timeout=10).stdout
    require("European" in term_text and "cash" in term_text and "$100" in term_text
            and "October" in cal_text and "standard AM-settled" in cal_text, "CBOE_TERMS_DO_NOT_MATCH")
    supported = []
    found = []
    with ZipFile(ARCHIVE) as archive:
        terms = archive.read("OptionEOD_Sample_ReadMe.txt").decode()
        require("demonstration purposes only" in terms, "DEMO_PERMISSION_MISMATCH")
        for name in MEMBERS:
            count = Counter()
            matches = []
            with TextIOWrapper(archive.open(name), encoding="utf-8-sig", newline="") as text:
                for row in csv.DictReader(text):
                    if (row["underlying_symbol"], row["quote_date"], row["root"]) != LK[:3]:
                        continue
                    count[row["expiration"]] += 1
                    if (row["expiration"], row["strike"], row["option_type"]) == LK[3:]:
                        matches.append({key: row[key] for key in ("bid_1545", "ask_1545", "bid_size_1545", "ask_size_1545")})
            match, = matches
            found.append(match)
            supported.append(count)
    require(found[0] == found[1] and supported[0] == supported[1], "VENDOR_SAMPLE_VARIANTS_DIFFER")
    later = [day for day in sorted(supported[0]) if day > "2023-09-15"
             and datetime.fromisoformat(day).weekday() == 4 and 15 <= datetime.fromisoformat(day).day <= 21]
    require(later[0] == EXPIRY, "SECOND_STANDARD_EXPIRY_MISMATCH")
    row = found[0]
    observed = datetime(2023, 8, 25, 15, 45, tzinfo=NY)
    quote = {"observed_at_utc": stamp(observed), "source_first_available_at": None,
             "basis": "Cboe licensed-data public demonstration, 15:45 ET OPRA snapshot",
             "bid": row["bid_1545"], "ask": row["ask_1545"], "bid_size_contracts": int(row["bid_size_1545"]),
             "ask_size_contracts": int(row["ask_size_1545"])}
    require(0 < Decimal(quote["bid"]) <= Decimal(quote["ask"]) and
            min(quote["bid_size_contracts"], quote["ask_size_contracts"]) >= 1, "INVALID_QUOTE")
    with (DATA / "SET_History.csv").open(newline="", encoding="utf-8-sig") as source:
        value, = (row["SET"] for row in csv.DictReader(source) if row["DATE"] == "10/20/2023")
    require(Decimal(value) > 0, "SET_VALUE_INVALID")
    with gzip.open(FROZEN_CALENDAR, "rt", newline="") as source:
        days = [row["session_date"] for row in csv.DictReader(source) if "2023-10-19" <= row["session_date"] <= "2023-10-24"]
    require(days == ["2023-10-19", EXPIRY, "2023-10-23", "2023-10-24"], "VALUE_DATE_CALENDAR_MISMATCH")
    settle = {"symbol": "SET", "business_date": EXPIRY, "value": value,
              "price_type": "official_special_opening_quotation", "historical_publication_at_utc": None,
              "cash_value_date": days[2], "historical_project_ingested_at_utc": None}
    osi = "SPX   231020P04490000"
    terms = {"instrument_id": "OSI:" + osi, "osi": osi, "root": "SPX", "underlying": "S&P 500 index",
             "expiration": EXPIRY, "right": "put", "style": "European", "settlement_type": "cash_standard_am_set",
             "strike": "4490.00", "premium_multiplier_usd": 100, "quote": quote,
             "cash_settlement_reference": settle, "expiry_underlier_reference": None}
    return terms, observed, sources, {"sample_members": MEMBERS, "standard_root_rows_per_member": sum(supported[0].values()),
            "public_demo_scope": "exchange archived demonstration, local observation research only",
            "selection_rule": "next standard SPX expiry, same strike, put to exercise opposite-right cash calculation",
            "SET_source_time_verified": False, "quote_source_time_verified": False,
            "broker_cash_posting_verified": False, "strict_historical_admission": "HELD_HISTORICAL_DELIVERY_AND_PUBLICATION_UNKNOWN"}


def main():
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("name", nargs="?", default="fixture")
    args = cli.parse_args()
    import re
    require(re.fullmatch(r"[A-Za-z0-9_-]+", args.name), "INVALID_FIXTURE_OUTPUT")
    out = HERE / args.name
    out.mkdir(exist_ok=args.name == "fixture")
    terms, quote_at, sources, findings = source_audit()
    evidence = {"version": "wave8-option-research-evidence-v1", "cases": {"spx_oct_put": terms},
                "source_bindings": sources, **findings}
    write(out / "evidence.json", evidence)
    write(out / "source_audit.json", {"status": "PASS_ARCHIVED_OPTION_AND_EXCHANGE_SETTLEMENT_BINDING",
                                      "input_packet_sha256": sha(out / "evidence.json"), **findings})
    old_policy = read(LANES / "execution/wave16/policy.json")
    policy = {**old_policy, "policy_id": "wave8-spx-oct-put-research-candidate",
              "account_id": "wave8-local-spx-oct-put-model", "strategy_id": "spx-oct-put-local-research",
              "instrument_id": terms["instrument_id"], "max_entry_debit_cents": 1200000, "starting_cash_cents": 2000000,
              "evidence_packet_sha256": sha(out / "evidence.json"),
              "accepted_evidence_receipt_sha256": sha(out / "source_audit.json")}
    write(out / "policy.json", policy)
    target = {"schema_version": "V1.2.02.historical_option_fixture.v1", "publisher": "wave8_local_research_fixture",
              "asset_class": policy["asset_class"], "scope": policy["scope"], "mode": "local_historical_replay",
              "strategy_id": policy["strategy_id"], "instrument_id": terms["instrument_id"], "currency": "USD",
              "quantity": 1, "side": "buy_to_open", "quote_sha256": body_sha(terms["quote"]),
              "policy_sha256": body_sha(policy), "decision_at": stamp(quote_at - timedelta(seconds=1)),
              "earliest_execution_at": stamp(quote_at), "expires_at": stamp(quote_at + timedelta(minutes=1))}
    envelope = {"status": "TARGET", "target_id": body_sha(target), "target": target}
    write(out / "target.json", envelope)
    quote = terms["quote"]
    reference = terms["cash_settlement_reference"]
    for kind in ("open", "mark", "expiry"):
        options = {"option_points": str(Decimal(quote["ask"]) if kind == "open" else
                                        (Decimal(quote["bid"]) + Decimal(quote["ask"])) / 2)}
        key = quote
        at = quote_at
        if kind == "expiry":
            options = {"set_value": reference["value"]}
            key = reference
            at = datetime.fromisoformat(EXPIRY + "T16:00:00").replace(tzinfo=NY)
        write(out / (kind + ".json"), {"kind": kind, "instrument_id": terms["instrument_id"],
                     "target_id": envelope["target_id"], "mode": "local_historical_replay",
                     "modeled_at_utc": stamp(at), "reference_sha256": body_sha(key), **options})
    at = datetime.fromisoformat(reference["cash_value_date"] + "T16:00:00").replace(tzinfo=NY)
    write(out / "cash_delivery.json", {"kind": "cash_delivery", "instrument_id": terms["instrument_id"],
                     "target_id": envelope["target_id"], "mode": "local_historical_replay",
                     "modeled_at_utc": stamp(at), "reference_sha256": None})
    pay = (max(Decimal(terms["strike"]) - Decimal(reference["value"]), Decimal(0)) * 100).quantize(
        Decimal(".01"), rounding=ROUND_HALF_UP)
    print(json.dumps({"series": terms["instrument_id"], "set": reference["value"],
                      "modeled_settlement_usd": str(pay), "formal_admission": False}))


if __name__ == "__main__":
    main()
