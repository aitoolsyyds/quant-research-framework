"""Pin a local SPY research score to an observed receipt, with a read-only cutoff query."""
from argparse import ArgumentParser
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal, localcontext
from fractions import Fraction
import gzip
import json
from math import prod
from pathlib import Path
import re
import subprocess
import sys
from zipfile import ZipFile

import pandas as pd
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
WAVE4 = HERE.parent / "wave4"
sys.path.insert(0, str(WAVE4))
import score_spy as prior

PROJECT = prior.PROJECT
SOURCE_AREA = PROJECT / "因子研究与量化选股/研究数据"
FUND_DIR = SOURCE_AREA / "Sharadar全历史_2026-12-01"
FREE_MANIFEST = SOURCE_AREA / "免费获取试验_2026-11-30/download_manifest.json"
ID = "SHARADAR:118691"
SCHEMA = "V1.2.02.etf_snapshot_research_receipt.v1"


def now():
    return datetime.now(timezone.utc)


def utc(value):
    dt = datetime.fromisoformat(value)
    prior.require(dt.utcoffset() == timedelta(0), "UTC_TIME_REQUIRED")
    return dt


def survey(receipt):
    files = sorted({*SOURCE_AREA.rglob("funds.zip"), *SOURCE_AREA.rglob("funds.parquet")})
    matches = [{"path": str(path.relative_to(PROJECT)), "sha256": prior.sha(path)} for path in files]
    allowed = {receipt["funds"]["sha256"],
               prior.read(FUND_DIR / "clean/funds.audit.json")["parquet_sha256"]}
    prior.require(set(item["sha256"] for item in matches) == allowed, "ANOTHER_VENDOR_VINTAGE_NEEDS_REVIEW")
    free_sources = sorted({row["source"] for row in prior.read(FREE_MANIFEST)})
    prior.require(not any("sharadar" in name.lower() for name in free_sources), "REVIEW_EARLIER_TRIAL")
    return {"files_found_by_provider_fund_filename": matches, "different_vendor_snapshots": 1,
            "separate_free_manifest_provider_names": free_sources,
            "earlier_2021_version_or_project_receipt_found": False,
            "search_boundary": "local named funds archives, normalized or restored copies, existing provider manifests and saved field docs"}


def capture():
    collector = prior.read(FUND_DIR / "download_manifest.json")
    received = {}
    for name in ("funds", "tickers", "actions"):
        row, = (item for item in collector["tables"] if item["table"] == name)
        file = FUND_DIR / "raw" / f"{name}.zip"
        prior.require(row["status"] == "DOWNLOADED" and row["history"] == "full"
                      and file.stat().st_size == row["bytes"] and prior.sha(file) == row["sha256"],
                      f"COLLECTOR_RECEIPT_DOES_NOT_MATCH:{name}")
        prior.require(utc(row["requested_at"]) < utc(row["completed_at"]) <= now(), "COLLECTOR_CLOCK_INVALID")
        received[name] = {"sha256": row["sha256"], "completed_at": row["completed_at"], "requested_at": row["requested_at"],
                          "path": str(file.relative_to(PROJECT))}
    return received


def select_latest(paths, capture_at, config):
    received = pd.Timestamp(capture_at)
    receipt_month = received.tz_localize(None).to_period("M")
    start = (receipt_month - 14).start_time.date().isoformat()
    end = received.date().isoformat()
    later = (received + pd.Timedelta(days=8)).date().isoformat()
    process = subprocess.run([str(prior.CALENDAR_PYTHON), "-B", "-c", prior.CALENDAR_PROGRAM,
                              config["calendar"]["requested"], start, later], text=True, capture_output=True,
                             check=True, timeout=30)
    generated = json.loads(process.stdout)
    prior.require(generated["version"] == config["calendar"]["version"]
                  and generated["alias"] == config["calendar"]["expected_package_alias"], "CALENDAR_VERSION_CHANGED")
    schedule = pd.DataFrame(generated["sessions"])
    schedule["month"] = pd.to_datetime(schedule.session_date).dt.to_period("M")
    with gzip.open(paths["frozen_comparison_calendar"], "rt", newline="") as stream:
        frozen = {row["session_date"]: (pd.Timestamp(row["open"]), pd.Timestamp(row["close"]))
                  for row in csv.DictReader(stream) if start <= row["session_date"] <= later}
    prior.require(len(frozen) == len(schedule) and all(
        frozen.get(row.session_date) == (pd.Timestamp(row.open_at), pd.Timestamp(row.close_at))
        for row in schedule.itertuples()), "RECENT_CALENDAR_REFERENCE_MISMATCH")
    calendar = {"version": generated["version"], "alias": generated["alias"], "checked_sessions": len(schedule),
                "start": start, "end": later}
    pool = pq.read_table(paths["normalized_funds"],
                          filters=[("ticker", "=", "SPY"), ("date", ">=", start), ("date", "<=", end)],
                          columns=["ticker", "date", "closeadj", "lastupdated", "open", "close",
                                   "closeunadj", "volume"]).to_pandas()
    prior.require(not pool.duplicated(["ticker", "date"]).any(), "DUPLICATE_SPY_SOURCE_ROWS")
    expected = schedule.loc[pd.to_datetime(schedule.close_at, utc=True).le(received)]
    prior.require(set(expected.session_date) == set(pool.date), "SPY_SESSION_COVERAGE_MISMATCH")
    ends = schedule.groupby("month").session_date.max()
    by_date = {row.session_date: row for row in schedule.itertuples()}
    complete = [month for month, day in ends.items() if day in set(pool.date)
                and pd.Timestamp(by_date[day].close_at) <= received]
    month = max(complete)
    anchors = [ends[month - lag] for lag in range(12, -1, -1)]
    prior.require(all(day in set(pool.date) for day in anchors), "MISSING_EXACT_MONTH_ENDPOINT")
    prior.require(receipt_month not in complete, "UNEXPECTED_CAPTURE_MONTH_COMPLETE")
    return month, anchors, schedule, calendar, pool


def raw_exact_rows(path, dates, pool):
    wanted = set(dates)
    names = ["ticker", "date", "closeadj", "lastupdated", "open", "close", "closeunadj", "volume"]
    observed = {}
    with ZipFile(path) as archive, archive.open("funds.csv") as raw:
        header = next(csv.reader([raw.readline().decode("utf-8-sig")]))
        prior.require(header[0] == "ticker" and header[1] == "date", "RAW_FIELD_ORDER_CHANGED")
        for line in raw:
            if not line.startswith(b"SPY,"):
                continue
            day = line[4:14].decode("ascii")
            if day not in wanted:
                continue
            row = dict(zip(header, next(csv.reader([line.decode()])), strict=True))
            prior.require(day not in observed, "RAW_DUPLICATE_MONTH_ENDPOINT")
            observed[day] = {key: row[key] for key in names}
    expected = pool.loc[pool.date.isin(wanted), names].set_index("date", drop=False).to_dict("index")
    prior.require(observed == expected and observed.keys() == wanted, "RAW_AND_NORMALIZED_SPY_ROWS_DIFFER")
    return observed


def factor(paths, market, schedule, period, dates, receipt_clock):
    # Reuse the already version-bound original Mom12m kernel; pass lagged rows only.
    from importlib.util import module_from_spec, spec_from_file_location
    module = spec_from_file_location("current_snapshot_mom12m", paths["frozen_mom12m_kernel"])
    kernel = module_from_spec(module)
    module.loader.exec_module(kernel)
    begin = now()
    prior.require(begin > utc(receipt_clock), "CALCULATION_NOT_AFTER_SOURCE_RECEIPT")
    input_days = dates[:-1]
    input_rows = market.loc[market.date.isin(input_days), ["ticker", "date", "closeadj"]]
    result = kernel.mom12m(input_rows, pd.Timestamp(begin), str(period), schedule)
    prior.require(result["raw_value"] is not None and result["input_dates"] == input_days, "FROZEN_FACTOR_REJECTED")
    date_to_price = {row.date: Fraction(row.closeadj) for row in input_rows.itertuples()}
    series = [date_to_price[key] for key in input_days]
    exact = series[-1] / series[0] - 1
    prior.require(prod(b / a for a, b in zip(series, series[1:])) - 1 == exact
                  and abs(float(exact) - result["raw_value"]) < 1e-12, "EXACT_FACTOR_RECONCILIATION_FAILED")
    with localcontext() as ctx:
        ctx.prec = 28
        numeric = str(Decimal(exact.numerator) / Decimal(exact.denominator))
    return begin, numeric, exact


def research_case(paths, capture_by_table, config, scan):
    receive_clock = max((row["completed_at"] for row in capture_by_table.values()), key=utc)
    period, anchors, schedule, calendar, market = select_latest(paths, receive_clock, config)
    precise = raw_exact_rows(PROJECT / capture_by_table["funds"]["path"], anchors, market)
    master, = pq.read_table(paths["normalized_tickers"], filters=[("ticker", "=", "SPY")],
                            columns=["permaticker", "category", "exchange", "currency", "cusips", "figi"]).to_pylist()
    stock = config["universe"]
    prior.require((master["permaticker"], master["category"], master["exchange"], master["currency"],
                   master["cusips"], master["figi"]) ==
                  (stock["permaticker"], "ETF", "NYSEARCA", "USD", stock["cusip"], stock["figi"]),
                  "SNAPSHOT_SPY_IDENTITY_MISMATCH")
    actions = pq.read_table(paths["normalized_actions"], filters=[[("ticker", "=", "SPY")], [("contraticker", "=", "SPY")]],
                            columns=["date", "action", "value", "ticker"]).to_pylist()
    relevant = [item for item in actions if anchors[0] <= item["date"] <= market.date.max()]
    prior.require(relevant and all(item["action"] == "dividend" and item["ticker"] == "SPY" for item in relevant),
                  "UNRESOLVED_SPY_ACTION_IN_SOURCE")
    dividend = max(relevant, key=lambda row: row["date"])
    prior.require(Decimal(dividend["value"]) > 0, "INVALID_VENDOR_DIVIDEND")
    begin, numeric, exact = factor(paths, market, schedule, period, anchors, receive_clock)
    anchor = anchors[-1]
    later = schedule.loc[schedule.session_date.gt(anchor)].iloc[0]
    quote = market.loc[market.date.eq(later.session_date)].iloc[0]
    prior.require(Decimal(quote.open) > 0, "INVALID_MODEL_OPEN")
    result = {
        "schema": SCHEMA, "security_id": ID, "asset_class": "ETF",
        "score_period": str(period).replace("-", ""), "factor_id": "Mom12m",
        "definition_version": config["factor"]["definition_version"],
        "score_kind": "oriented_raw_read_only_research", "score": numeric,
        "exact_fraction": [exact.numerator, exact.denominator], "cross_sectional_percentile": None,
        "input_dates": anchors[:-1], "score_month_anchor_omitted": anchor,
        "raw_zip_endpoints_equal_to_normalized": len(precise),
        "source_snapshot_received_at": receive_clock, "calculated_at_utc": begin.isoformat(),
        "historical_signal_available_at": None, "formal_target": None, "formal_admission": False,
    }
    return result, {
        "known_vendor_receipts": capture_by_table, "local_vintage_survey": scan,
        "retained_outcome": "read_only_research_at_actual_recording_time",
        "covered_spy_market_rows": len(market), "latest_spy_date_in_snapshot": market.date.max(),
        "latest_full_calendar_month": str(period), "calendar": calendar, "recent_vendor_identity": master,
        "most_recent_distribution_in_snapshot": {"vendor_action_date": dividend["date"],
             "vendor_amount_usd_per_share": dividend["value"],
             "project_actions_file_received_at": capture_by_table["actions"]["completed_at"],
             "issuer_announcement_at": None, "first_vendor_available_at": None,
             "actual_cash_posting_at": None},
        "next_session_open_reference": {"session_date": later.session_date, "session_open_at": later.open_at,
             "vendor_open_usd": quote.open, "project_funds_file_received_at": capture_by_table["funds"]["completed_at"],
             "timestamp_received_by_at_open": None, "auction_order_cutoff": None, "executable_qty": None,
             "execution_eligible": False, "use": "isolated_retrospective_model_valuation_only"},
    }


def build(directory):
    config = prior.read(prior.CONFIG)
    paths, _, _ = prior.verify_sources(config)
    received = capture()
    scan = survey(received)
    score, evidence = research_case(paths, received, config, scan)
    directory.mkdir()
    score_file = directory / "score.json"
    prior.write(score_file, score)
    prior.require(prior.read(score_file) == score, "RESEARCH_SCORE_READBACK_CHANGED")
    prior.write(directory / "receipt.json", {"schema": SCHEMA, "scope": "local_read_only_etf_research",
                "recorded_at_utc": now().isoformat(), "score_sha256": prior.sha(score_file), "evidence": evidence,
                "funds_manifest_sha256": prior.sha(FUND_DIR / "download_manifest.json"),
                "row_correction_or_official_catalog_write": False})


def query(directory, expected_sha, timestamp):
    cutoff = utc(timestamp)
    prior.require(cutoff <= now(), "QUERY_CUTOFF_IN_FUTURE")
    receipt_path = directory / "receipt.json"
    prior.require(prior.sha(receipt_path) == expected_sha, "RESEARCH_RECEIPT_HASH_MISMATCH")
    receipt = prior.read(receipt_path)
    score_path = directory / "score.json"
    prior.require(prior.sha(score_path) == receipt["score_sha256"], "RESEARCH_SCORE_HASH_MISMATCH")
    score = prior.read(score_path)
    prior.require(score["schema"] == receipt["schema"] == SCHEMA and score["security_id"] == ID
                  and receipt["scope"] == "local_read_only_etf_research" and score["formal_target"] is None
                  and not score["formal_admission"], "RESEARCH_SCOPE_INVALID")
    received, computed, recorded = (utc(value) for value in
                  (score["source_snapshot_received_at"], score["calculated_at_utc"], receipt["recorded_at_utc"]))
    prior.require(received < computed <= recorded <= now(), "RESEARCH_CLOCK_ORDER_INVALID")
    prior.require(cutoff >= received, "SOURCE_SNAPSHOT_NOT_YET_RECEIVED")
    prior.require(cutoff >= recorded, "RESEARCH_RECEIPT_NOT_YET_AVAILABLE")
    return {"status": "RESEARCH_SCORE_AVAILABLE", "scope": receipt["scope"], "as_of": timestamp,
            "receipt_sha256": expected_sha, "research_available_at": receipt["recorded_at_utc"], "score": score}


def main():
    cli = ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="action", required=True)
    commands.add_parser("build").add_argument("directory")
    reader = commands.add_parser("query")
    reader.add_argument("directory")
    reader.add_argument("--receipt-sha256", required=True)
    reader.add_argument("--as-of", required=True)
    args = cli.parse_args()
    prior.require(re.fullmatch(r"[A-Za-z0-9_-]+", args.directory), "INVALID_OUTPUT_DIRECTORY")
    directory = HERE / args.directory
    if args.action == "build":
        build(directory)
        print(prior.sha(directory / "receipt.json"))
        return
    try:
        print(json.dumps(query(directory, args.receipt_sha256, args.as_of), ensure_ascii=False))
    except (ValueError, OSError, KeyError) as error:
        print(json.dumps({"status": "REJECTED", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(2)


if __name__ == "__main__":
    main()
