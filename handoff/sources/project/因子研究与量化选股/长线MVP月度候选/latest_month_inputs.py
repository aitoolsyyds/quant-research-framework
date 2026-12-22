"""Build a features-only panel for the latest month covered by the local feeds."""

import argparse
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta
from fractions import Fraction
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import pandas as pd
import pyarrow.parquet as pq

from eligibility_preflight import FIELD, REFERENCE, feature_dates_source, replay, verify
from fiscal_clock import NY
from history import HERE, inputs, month_offsets, schedule, sha, write_csv
from independent_inputs import CONTROL, cohort, control_check, load_prices, public_fiscal, require_external_output
from pilot_checks import RAW, sec_filings
from research import OUT, RULE_FILE, load_rule


def month_windows(calendar, months):
    sessions, positions, ends = schedule(calendar)
    windows = {}
    for month in months:
        last = ends[month]
        index = positions[last]
        windows[month] = {
            "snapshot_day": last, "cutoff": calendar[sessions[index + 1]][1],
            "liquidity_dates": sessions[index - 59:index + 1],
            "momentum_dates": month_offsets(month, ends),
            "signal_sessions": sessions[:index + 1],
        }
    return sessions, windows


def board_rows(fiscal, members, momentum_model_time):
    by_cik = {}
    with ZipFile(RAW / "submissions.zip") as book:
        for cik in sorted({row["issuer_cik_candidate"] for row in fiscal if row["fiscal_ratio"]}):
            by_cik[cik] = sec_filings(book, cik.zfill(10), "2024", "2026")
    output = []
    for row in fiscal:
        accessions = row["sec_accessions"].split("|") if row["fiscal_ratio"] else []
        filings = by_cik.get(row["issuer_cik_candidate"], {})
        bound = datetime.combine(date.fromisoformat(row["sec_filing_date_bound"]) + timedelta(days=1),
                                 time.min, NY) if accessions else None
        if bound and bound > datetime.fromisoformat(row["cutoff_utc"]):
            raise ValueError("Conservative SEC filing-date bound exceeds proposed cutoff")
        output.append({
            **row,
            "eligible": True, "historical_ticker": row["ticker"],
            "eligibility_model_utc": members[row["security_id"]]["eligibility_asof_utc"],
            "momentum_input_archive_utc": momentum_model_time.isoformat(),
            "gp_at_archive": float(Fraction(row["fiscal_ratio"])) if accessions else None,
            "gp_archive_assumed_utc": bound, "gp_actual_available_utc": None,
            "gp_clock_status": "SEC_FILING_DATE_BOUND_TRIAL" if accessions else row["fiscal_status"],
            "gp_report_periods": "|".join(f"{filings[a][0]}:{filings[a][1]}" for a in accessions),
            "gp_version": "|".join(accessions),
        })
    return output


def session_supplement(directory, expected_date, archive_last_date):
    require_external_output(directory)
    csv_path = directory / "stocks.csv"
    receipt_path = directory / "RECEIPT.json"
    receipt = json.loads(receipt_path.read_text())
    if (receipt["status"] != "ARCHIVED_FEATURE_SESSION"
            or receipt["historical_delivery_verified"] is not False
            or receipt["outcomes_read"] is not False
            or receipt["sha256"] != sha(csv_path)
            or receipt["bytes"] != csv_path.stat().st_size
            or expected_date <= archive_last_date):
        raise ValueError("The supplement does not bind to a new archived feature date")
    fields = ["ticker", "date", "high", "low", "close", "closeadj", "volume", "lastupdated"]
    quotes = pd.read_csv(csv_path, keep_default_na=False,
                         dtype={field: str for field in ("ticker", "date", "lastupdated")})
    if (list(quotes.columns) != fields or len(quotes) != receipt["rows"]
            or set(quotes["date"]) != {expected_date}
            or quotes["ticker"].eq("").any() or quotes["ticker"].duplicated().any()):
        raise ValueError("Bad supplemental session or ticker keys")
    price_columns = ["high", "low", "close", "closeadj"]
    values = quotes[price_columns + ["volume"]]
    if (not values.apply(lambda column: column.map(math.isfinite)).all().all()
            or (quotes[price_columns] <= 0).any().any()
            or (quotes["volume"] < 0).any()
            or not quotes["close"].between(quotes["low"], quotes["high"]).all()):
        raise ValueError("Invalid price or volume in the supplemental session")
    return quotes, {
        "session": expected_date,
        "quote_rows": len(quotes),
        "csv_sha256": receipt["sha256"],
        "receipt_sha256": sha(receipt_path),
        "actual_receipt_utc": receipt["response_received_utc"],
        "historical_delivery_verified": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session-supplement", type=Path)
    args = parser.parse_args()
    require_external_output(OUT)
    load_rule(require_frozen=True)
    stocks, last_quote = feature_dates_source()
    calendar = inputs.calendar()
    _, _, ends = schedule(calendar)
    requested = "2026-11"
    last_feature_date = last_quote
    extra = supplement_receipt = None
    if args.session_supplement is not None:
        last_feature_date = ends[requested].isoformat()
        extra, supplement_receipt = session_supplement(
            args.session_supplement, last_feature_date, last_quote
        )
    possible = [m for m in ends if "2026-01" <= m <= requested and ends[m].isoformat() <= last_feature_date]
    selected = max(possible)
    sessions, windows = month_windows(calendar, [CONTROL, selected])
    delivery = inputs.delivery_index(sessions, calendar)
    with TemporaryDirectory(prefix=".latest-month-", dir=OUT) as tmp:
        temporary = Path(tmp)
        memberships = replay(temporary)
        table = pq.read_table(memberships, columns=list(FIELD), filters=[
            ("score_month", "in", [int(m.replace("-", "")) for m in windows])
        ]).to_pylist()
        control = [r for r in table if r["score_month"] == 202512]
        verify(pq.read_table(REFERENCE, columns=list(FIELD), filters=[("score_month", "=", 202512)]).to_pylist(),
               control)
        groups = defaultdict(list)
        for row in table:
            if row["eligible"] and not row["eligibility_unknown"] and row["category_snapshot"] in inputs.CENSUS_CATEGORIES:
                month = str(row["score_month"])
                groups[f"{month[:4]}-{month[4:]}"].append(row)
        dates = {d for window in windows.values() for field in ("liquidity_dates", "momentum_dates") for d in window[field]}
        market = load_prices(stocks, {r["permaticker"] for m in groups for r in groups[m]},
                             dates, delivery, supplemental=extra)
        control_rows, _ = cohort(groups[CONTROL], windows[CONTROL], market)
        proof = control_check(control_rows)
        recent, liquid = cohort(groups[selected], windows[selected], market)
        panel = board_rows(public_fiscal([{"month": selected, **row} for row in recent]),
                           {r["security_id"]: r for r in groups[selected]}, delivery[windows[selected]["momentum_dates"][-1]])
        filename = f"{selected}-SEC逐股出榜输入.csv"
        staged_panel = temporary / filename
        write_csv(staged_panel, panel)
        listing = {
            "scope": "Feature-only trial. No forward prices or returns. Actual vendor arrival is unverified.",
            "requested_month": requested, "latest_locally_supported_signal_month": selected,
            "requested_month_required_session": str(ends[requested]), "last_archive_quote_date": last_quote,
            "latest_price_date_read": max(dates).isoformat(),
            "frozen_rule_sha256": sha(RULE_FILE), "sample_plan_sha256": sha(HERE / "样本划分.json"),
            "history_csv_sha256": sha(staged_panel), "price_snapshot": inputs.store_manifest()["snapshot_id"],
            "december_2025_control": proof, "months": {selected: {"席位": len(panel)}},
            "input_eligible": len(groups[selected]), "input_liquid": liquid,
            "input_momentum_finite": sum(r["momentum"] is not None for r in panel),
            "input_sec_ratio_and_momentum": sum(r["ready_both_with_sec"] for r in panel),
            "input_fiscal_statuses": Counter(r["fiscal_status"] for r in panel),
        }
        if supplement_receipt is not None:
            listing["feature_session_supplement"] = supplement_receipt
        manifest = staged_panel.with_suffix(".json")
        manifest.write_text(json.dumps(listing, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        staged_panel.replace(OUT / filename)
        manifest.replace(OUT / manifest.name)
    print(json.dumps(listing, ensure_ascii=False))


if __name__ == "__main__":
    main()
