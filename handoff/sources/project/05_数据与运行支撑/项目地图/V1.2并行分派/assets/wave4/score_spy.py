"""Compute an isolated ETF factor from the licensed Sharadar snapshot."""
from argparse import ArgumentParser
import csv
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from fractions import Fraction
import gzip
from hashlib import file_digest
from importlib.util import module_from_spec, spec_from_file_location
import json
from math import prod
from pathlib import Path
import re
import subprocess
import sys
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
CONFIG = HERE / "etf_research_config.json"
CALENDAR_PYTHON = PROJECT / "因子研究与量化选股/.venv/bin/python"
CALENDAR_PROGRAM = """
import exchange_calendars as ec
import json
import sys
name, first, last = sys.argv[1:]
calendar = ec.get_calendar(name, start=first, end=last)
schedule = [{"session_date": date.date().isoformat(), "open_at": row.open.isoformat(),
             "close_at": row.close.isoformat()} for date, row in calendar.schedule.iterrows()]
print(json.dumps({"version": ec.__version__, "alias": calendar.name, "sessions": schedule}))
"""


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n")


def sha(path):
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def verify_sources(config):
    paths = {}
    for name, binding in config["sources"].items():
        path = PROJECT / binding["path"]
        require(path.is_file() and sha(path) == binding["sha256"], f"SOURCE_HASH_MISMATCH:{name}")
        paths[name] = path
    review = read(paths["existing_spy_data_scope"])
    require(review["scope"] == "historical_research_only" and review["can_create_execution_target"] is False,
            "PREVIOUS_DATA_SCOPE_CHANGED")
    for name in ("identity", "quotes", "actions"):
        cfg = config["sources"]["normalized_" + {"identity": "tickers", "quotes": "funds", "actions": "actions"}[name]]
        ref = review["input_bindings"]["normalized_" + name]
        require(ref["sha256"] == cfg["sha256"]
                and Path(ref["path"]) == PROJECT / cfg["path"], f"UNAPPROVED_SOURCE_CHANGE:{name}")
    spec = read(paths["frozen_factor_spec"])["factors"][config["factor"]["id"]]
    contract = read(paths["original_stock_contract"])
    ref = read(paths["frozen_score_input_bindings"])["D_factor_specs"]
    require(contract["factor_metadata"]["Mom12m"]["definition_version"] == spec["definition_version"]
            == config["factor"]["definition_version"] and Path(ref["path"]) == paths["frozen_factor_spec"]
            and ref["sha256"] == config["sources"]["frozen_factor_spec"]["sha256"]
            and spec["formula"] == "closeadj[M-1] / closeadj[M-12] - 1" and spec["direction"] == 1,
            "FROZEN_FACTOR_DEFINITION_MISMATCH")
    require(config["outputs"] == {"research_scores": True, "formal_02_target": False,
                                   "historical_official_admission": False, "broker_or_trade_authorization": False},
            "OUTPUT_SCOPE_CHANGED")
    return paths, review, spec


def schedules(config, path, periods):
    first = (min(periods) - 12).start_time.date().isoformat()
    last = ((max(periods) + 1).start_time + pd.Timedelta(days=8)).date().isoformat()
    command = [str(CALENDAR_PYTHON), "-B", "-c", CALENDAR_PROGRAM, config["calendar"]["requested"], first, last]
    process = subprocess.run(command, text=True, capture_output=True, check=True, timeout=30)
    calendar = json.loads(process.stdout)
    require((calendar["version"], calendar["alias"]) ==
            (config["calendar"]["version"], config["calendar"]["expected_package_alias"]), "CALENDAR_VERSION_MISMATCH")
    schedule = pd.DataFrame(calendar["sessions"])
    with gzip.open(path, "rt", newline="") as stream:
        frozen = {item["session_date"]: (pd.Timestamp(item["open"]), pd.Timestamp(item["close"]))
                  for item in csv.DictReader(stream) if first <= item["session_date"] <= last}
    matched = sum(frozen.get(row.session_date) == (pd.Timestamp(row.open_at), pd.Timestamp(row.close_at))
                  for row in schedule.itertuples())
    require(matched == len(schedule) == len(frozen), "SCHEDULE_COMPARISON_MISMATCH")
    schedule["month"] = pd.to_datetime(schedule.session_date).dt.to_period("M")
    for holiday in ("2021-05-31", "2021-07-05"):
        require(holiday not in set(schedule.session_date), f"NYSE_ARCA_CALENDAR_NOTICE_MISMATCH:{holiday}")
    return schedule, {"version": calendar["version"], "mapped_calendar": calendar["alias"],
                      "frozen_sessions_matched": matched, "start": first, "end": last,
                      "official_calendar_crosscheck": {"closed_2021_05_31": True, "closed_2021_07_05": True}}


def load_observations(config, paths, review, schedule, periods):
    identity = config["universe"]
    ticker = identity["symbol"]
    master, = pq.read_table(paths["normalized_tickers"], filters=[("ticker", "=", ticker)],
                  columns=["ticker", "table", "permaticker", "category", "exchange", "currency",
                           "cusips", "figi", "firstadded", "firstpricedate", "lastpricedate", "lastupdated"]).to_pylist()
    require(master["table"] == "funds" and master["permaticker"] == identity["permaticker"]
            and master["category"] == "ETF" and master["exchange"] == "NYSEARCA"
            and master["currency"] == identity["currency"] and master["cusips"] == identity["cusip"]
            and master["figi"] == identity["figi"], "INSTRUMENT_MISMATCH")
    require(review["instrument"]["instrument_id"] == identity["security_id"]
            and all(review["instrument"][key] == identity[key] for key in ("isin", "listing_mic", "figi")),
            "WAVE2_INSTRUMENT_EVIDENCE_MISMATCH")
    start = schedule.session_date.iloc[0]
    review_day = str((max(periods) + 1).start_time.date())
    last = next(day for day in schedule.session_date if day >= review_day)
    dates = set(schedule.loc[schedule.session_date.le(last), "session_date"])
    funds = paths["normalized_funds"]
    cols = ["ticker", "date", "open", "high", "low", "close", "volume", "closeunadj", "closeadj", "lastupdated"]
    market = pq.read_table(funds, columns=cols,
                           filters=[("ticker", "=", ticker), ("date", ">=", start), ("date", "<=", last)]).to_pandas()
    require(set(market.date) == dates and len(market) == len(dates), "MISSING_OR_DUPLICATE_DAILY_SESSION")
    for row in market.itertuples():
        high, low, opening, ending, raw, adj, volume = (
            Decimal(row.high), Decimal(row.low), Decimal(row.open), Decimal(row.close),
            Decimal(row.closeunadj), Decimal(row.closeadj), Decimal(row.volume))
        require(high >= max(opening, ending) and low <= min(opening, ending) and
                min(low, raw, adj, volume) > 0 and raw == ending, f"INVALID_QUOTE:{row.date}")
        require(row.date <= row.lastupdated, f"ROW_UPDATED_BEFORE_OBSERVATION:{row.date}")
    actions = pq.read_table(paths["normalized_actions"], filters=[[("ticker", "=", ticker)],
                               [("contraticker", "=", ticker)]], columns=["date", "action", "ticker", "value"]).to_pylist()
    scoped = sorted((r for r in actions if start <= r["date"] <= last), key=lambda row: row["date"])
    require(len({(r["date"], r["action"], r["ticker"]) for r in scoped}) == len(scoped)
            and all(r["ticker"] == ticker and r["action"] == "dividend" and Decimal(r["value"]) > 0 for r in scoped),
            "IDENTITY_OR_UNRESOLVED_ACTION_IN_WINDOW")
    require(any(r["ticker"] == ticker and r["action"] == "initiated" and r["date"] < start for r in actions),
            "NO_VENDOR_HISTORY_BEFORE_SAMPLE")
    issue = next(row for row in scoped if row["date"] == "2021-06-18")
    require(Decimal(issue["value"]) == Decimal(review["corporate_actions"][0]["provider_value_usd"]),
            "EXISTING_DIVIDEND_EVIDENCE_MISMATCH")
    pdf = subprocess.run(["pdftotext", "-layout", str(paths["issuer_20210618_notice"]), "-"],
                         capture_output=True, text=True, check=True, timeout=10).stdout
    require("S&P 500" in pdf and "ETF Trust (SPY)" in pdf and "1.375875" in pdf, "DATED_ISSUER_CORROBORATION_MISMATCH")
    for sample in review["opening_references"]:
        if not start <= sample["session_date"] <= last:
            continue
        row = market.loc[market.date.eq(sample["session_date"])]
        require(len(row) == 1 and Decimal(row.iloc[0]["open"]) == Decimal(sample["observed_open_price"])
                and sample["source_first_available_at"] is None, "WAVE2_OPEN_REFERENCE_CHANGED")
    return market, scoped, {
        "single_vendor_identity": master, "daily_window": [start, last],
        "daily_expected": len(dates), "daily_observed": len(market), "corporate_actions_in_window": len(scoped),
        "corporate_action_types_in_window": sorted({r["action"] for r in scoped}),
        "issuer_observation_2021_06_18": True, "previously_corroborated_window": review["instrument"]["verified_window"],
        "daily_source_listing_identity": "one ETF class in the snapshot, sustained SPY dates and no observed identity-changing action",
        "per_date_vendor_original_qualification_receipt": None,
    }


def vintage_probe(paths):
    funds = next(item for item in read(paths["download_manifest"])["tables"] if item["table"] == "funds")
    audit = read(paths["funds_normalization_audit"])
    require(funds["status"] == "DOWNLOADED" and funds["history"] == "full"
            and funds["sha256"] == audit["source_sha256"] and audit["parquet_sha256"] == sha(paths["normalized_funds"]),
            "BULK_SOURCE_NORMALIZATION_BINDING_MISMATCH")
    with paths["field_dictionary"].open(newline="") as stream:
        rows = [row for row in csv.reader(stream) if len(row) >= 6 and row[0] == "funds"]
    details = next(row[5] for row in rows if row[1] == "lastupdated")
    require("last date" in details.lower() and "updated" in details.lower(), "VENDOR_DATE_SEMANTICS_CHANGED")
    fields = pq.ParquetFile(paths["normalized_funds"]).schema_arrow.names
    historical_clock = {"available_at", "first_available_at", "received_at", "delivery_at", "published_at", "vintage_as_of"}
    relevant_docs = {}
    for key in ("supplier_funds_doc", "supplier_bulk_doc", "supplier_tickers_doc"):
        text = paths[key].read_text(errors="replace")
        relevant_docs[key] = {"snapshot_sha256": sha(paths[key]),
                              "explicit_vintage_or_asof_terms_found": bool(re.search(
                                  r"\bvintage\b|\bas[_ -]of\b|point.in.time|first available", text, re.I))}
    return {"bulk_snapshot_completed_at": funds["completed_at"], "raw_funds_sha256": funds["sha256"],
            "vendor_lastupdated_description": details, "funds_columns": fields,
            "historical_timestamp_columns": sorted(historical_clock & set(fields)),
            "saved_supplier_docs": relevant_docs, "vintages_in_track": 1,
            "historical_first_availability": None, "raw_snapshot_known_by": funds["completed_at"]}


def exact_quote(date, market):
    row = market.loc[market.date.eq(date)]
    require(len(row) == 1, f"EXACT_MONTH_END_ROW_MISSING:{date}")
    return row.iloc[0]


def score(config, kernel, schedule, market, actions, vintage, period):
    by_month = schedule.groupby("month").session_date.max()
    dates = [by_month[period - lag] for lag in range(12, 0, -1)]
    anchor = by_month[period]
    clock = pd.Timestamp(schedule.loc[schedule.session_date.eq(anchor), "close_at"].iloc[0]) + pd.Timedelta(seconds=1)
    model_available = kernel.available_after(pd.Series(dates), schedule)
    feature_rows = market.loc[market.date.lt(period.start_time.date().isoformat()), ["ticker", "date", "closeadj"]]
    delay_probes = {}
    for delay in (0, 1, 2):
        result = kernel.mom12m(feature_rows, clock, str(period), schedule, extra_sessions=delay)
        require(result["status"] == "computed_engineering" and result["input_dates"] == dates,
                f"FROZEN_KERNEL_REFUSED:{period}:{delay}")
        delay_probes[str(delay)] = {"latest_model_available_at": result["latest_available_at"], "status": result["status"],
                                    "raw_value": result["raw_value"]}
    trace = []
    for date, assumed in zip(dates, model_available, strict=True):
        row = exact_quote(date, market)
        trace.append({"date": date, "closeadj": row["closeadj"], "vendor_lastupdated": row["lastupdated"],
                      "original_first_delivery_at": None, "model_only_available_at": assumed.isoformat()})
    prices = [Fraction(row["closeadj"]) for row in trace]
    exact = prices[-1] / prices[0] - 1
    require(prod(b / a for a, b in zip(prices, prices[1:])) - 1 == exact
            and all(abs(point["raw_value"] - float(exact)) < 1e-12 for point in delay_probes.values()),
            "EXACT_ARITHMETIC_OR_KERNEL_DIFFERS")
    cutoff_is_after_vintage = all(row["vendor_lastupdated"] <= anchor for row in trace)
    capture_is_before_cutoff = pd.Timestamp(vintage["bulk_snapshot_completed_at"]) <= clock
    require(not vintage["historical_timestamp_columns"], "REVIEW_STRICT_AVAILABILITY_EVIDENCE")
    require(dates[-1] < anchor and len(dates) == 12, "NO_SCORE_MONTH_INPUT")
    with localcontext() as ctx:
        ctx.prec = 28
        oriented = str(Decimal(exact.numerator * config["factor"]["direction"]) / Decimal(exact.denominator))
    return {
        "period_id": str(period).replace("-", ""), "security_id": config["universe"]["security_id"],
        "factor_id": config["factor"]["id"], "definition_version": config["factor"]["definition_version"],
        "score_kind": "single_asset_oriented_raw_research_score", "score": oriented,
        "exact_numerator": exact.numerator, "exact_denominator": exact.denominator,
        "historical_signal_available_at": None, "cross_sectional_percentile": None,
        "historical_02_target": None, "historical_eligibility": "retrospective_identity_supported_as_of_status_unproved",
        "historical_status": "HELD_FIRST_DELIVERY_AND_VINTAGE_UNPROVED",
        "model_only_score_cutoff_at": clock.isoformat(), "model_delay_scenarios": delay_probes,
        "input_endpoint_count": len(trace), "compounded_return_count": len(trace) - 1,
        "input_endpoints": trace, "score_month_close_omitted": anchor,
        "raw_snapshot_captured_by": vintage["bulk_snapshot_completed_at"],
        "snapshot_captured_by_historical_cutoff": bool(capture_is_before_cutoff),
        "observed_revision_dates_by_historical_cutoff": bool(cutoff_is_after_vintage),
        "actions_in_window": [item for item in actions if dates[0] < item["date"] <= dates[-1]],
    }


def later_observations(schedule, market, review, row):
    anchor = row["score_month_close_omitted"]
    witness = exact_quote(anchor, market)
    following = schedule.loc[schedule.session_date.gt(anchor)].iloc[0]
    verified_start, verified_end = review["instrument"]["verified_window"]
    require(verified_start <= anchor <= following.session_date <= verified_end, "OUTSIDE_CORROBORATED_ETF_WINDOW")
    candidates = [ref for ref in review["opening_references"] if ref["session_date"] == following.session_date]
    require(len(candidates) == 1, "NEXT_OPEN_MODEL_REFERENCE_MISSING")
    next_open_ref = candidates[0]
    require(next_open_ref["session_open_at"] == pd.Timestamp(following.open_at).isoformat().replace("+00:00", "Z"),
            "NEXT_SESSION_REFERENCE_MISMATCH")
    return {"omitted_score_month_close": {"date": anchor, "closeadj": witness["closeadj"],
                                          "used_in_score": False},
            "next_open_model_valuation": {"observed_price_usd": next_open_ref["observed_open_price"],
                 "session_open_at": next_open_ref["session_open_at"], "source_first_available_at": None,
                 "execution_claim": False}}


def counterexamples(kernel, schedule, market, example):
    period = example["period_id"]
    anchor, end = example["score_month_close_omitted"], example["input_endpoints"][-1]["date"]
    cutoff = example["model_only_score_cutoff_at"]
    frame = market[["ticker", "date", "closeadj"]]
    base = kernel.mom12m(frame, cutoff, period, schedule)
    missing = kernel.mom12m(frame.loc[frame.date.ne(end)], cutoff, period, schedule)
    dubious = frame.copy()
    dubious.loc[dubious.date.eq(end), "closeadj"] = "0"
    invalid = kernel.mom12m(dubious, cutoff, period, schedule)
    altered = frame.copy()
    altered.loc[altered.date.eq(anchor), "closeadj"] = "999999999"
    unchanged = kernel.mom12m(altered, cutoff, period, schedule)
    premature = kernel.mom12m(frame, pd.Timestamp(base["latest_available_at"]) - pd.Timedelta(microseconds=1),
                             period, schedule)
    require(missing["raw_value"] is None and invalid["raw_value"] is None and premature["raw_value"] is None
            and base == unchanged, "BOUNDARY_PROBE_FAILED")
    duplicate = pd.concat([frame, frame.loc[frame.date.eq(end)]])
    try:
        kernel.mom12m(duplicate, cutoff, period, schedule)
    except ValueError as exc:
        require(str(exc) == "mixed classes or duplicate daily prices", "UNEXPECTED_DUPLICATE_REJECTION")
    else:
        raise ValueError("DUPLICATE_WAS_SCORED")
    return {"missing_exact_end_no_fallback": missing["status"], "invalid_endpoint": invalid["status"],
            "before_modeled_latest_input": premature["status"], "score_month_price_mutation_no_effect": True,
            "duplicate_endpoint_rejected": True}


def main():
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("run_name")
    cli.add_argument("--config", type=Path, default=CONFIG)
    args = cli.parse_args()
    require(re.fullmatch(r"[A-Za-z0-9_-]+", args.run_name), "INVALID_RUN_NAME")
    config = read(args.config)
    paths, prior, spec = verify_sources(config)
    period_ids = config["period_ids"]
    require(period_ids and all(re.fullmatch(r"[0-9]{4}(0[1-9]|1[0-2])", value) for value in period_ids)
            and period_ids == sorted(set(period_ids)), "INVALID_PERIOD_IDS")
    periods = list(pd.PeriodIndex(period_ids, freq="M"))
    schedule, calendar = schedules(config, paths["frozen_comparison_calendar"], periods)
    market, actions, identity = load_observations(config, paths, prior, schedule, periods)
    time_evidence = vintage_probe(paths)
    module = spec_from_file_location("bound_mom12m", paths["frozen_mom12m_kernel"])
    kernel = module_from_spec(module)
    module.loader.exec_module(kernel)
    output = [score(config, kernel, schedule, market, actions, time_evidence, period) for period in periods]
    later = {row["period_id"]: later_observations(schedule, market, prior, row) for row in output}
    test_result = counterexamples(kernel, schedule, market, output[len(output) // 2])
    require(all(sha(path) == config["sources"][key]["sha256"] for key, path in paths.items()),
            "SOURCE_CHANGED_DURING_REPLAY")
    out = HERE / args.run_name
    out.mkdir()
    write(out / "scores.json", {"schema": "V1.2.02.etf_momentum_research_scores.v1",
          "scope": config["scope"], "research_id": config["research_id"],
          "score_rows": output, "formal_targets_emitted": 0})
    write(out / "verification.json", {"status": "PASS_RESEARCH_SCORE_HISTORICAL_POINT_IN_TIME_HELD",
          "scored_at_utc": datetime.now(timezone.utc).isoformat(),
          "config_sha256": sha(args.config), "score_sha256": sha(out / "scores.json"), "calendar": calendar,
          "identity": identity, "historical_time_probe": time_evidence, "factor_definition": spec,
          "historical_first_availability_known": False, "verified_asset_count": 1,
          "scores_emitted": len(output), "checks": test_result, "non_signal_observations": later,
          "bindings": config["sources"]})
    print(f"Produced {len(output)} research scores. Historical execution admission remains held.")


if __name__ == "__main__":
    main()
