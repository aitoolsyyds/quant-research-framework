"""Price-feature and public filing gate for an untouched 2026 verification window."""

from bisect import bisect_left
from collections import Counter, defaultdict
import csv
from datetime import date, datetime
import json
import math
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import pyarrow.parquet as pq

from eligibility_preflight import FIELD, REFERENCE, feature_dates_source, replay, verify
from fiscal_clock import anchor, facts_by_filing, latest_public_gp
from history import INPUTS, PILOT, PLAN, PROJECT, bound_file, inputs, month_offsets, schedule, sha, write_csv
from pilot_checks import RAW, sec_filings
from quant_pilot import pilot_core as core
from research import OUT, POLICY, RULE_FILE, load_rule

sys.path.insert(0, str(PROJECT / "tools"))
from quant_results_volume import require_external_output

CONTROL = "2025-12"


def calendar_windows(calendar, last_date):
    sessions, index, ends = schedule(calendar)
    horizon = PLAN["observation_sessions"]
    result = {}
    for month in [CONTROL, *(f"2026-{i:02d}" for i in range(1, 12))]:
        day = ends[month]
        position = index[day]
        if month != CONTROL and sessions[position + 2 + horizon].isoformat() > last_date:
            continue
        result[month] = {
            "snapshot_day": day, "cutoff": calendar[sessions[position + 1]][1],
            "liquidity_dates": sessions[position - 59:position + 1],
            "momentum_dates": month_offsets(month, ends),
            "signal_sessions": sessions[:position + 1],
        }
    return sessions, result


def load_prices(source, ids, dates, delivery, *, supplemental=None, projection=None):
    import pandas as pd

    if projection is None:
        projection = inputs.projection()
    ticker_ids = defaultdict(list)
    for pid, ticker in projection.items():
        ticker_ids[ticker].append(pid)
    requested = [projection[pid] for pid in sorted(ids)]
    if len(ids) != len(requested) or any(len(ticker_ids[ticker]) != 1 for ticker in requested):
        raise ValueError("Ambiguous archive price identity")
    columns = ["date", "ticker", "high", "low", "close", "closeadj", "volume"]
    rows = pq.read_table(source, columns=columns, filters=[
        ("date", ">=", min(dates).isoformat()), ("date", "<=", max(dates).isoformat()),
        ("ticker", "in", requested),
    ]).to_pandas()
    if supplemental is not None:
        extra = supplemental.loc[
            supplemental["ticker"].isin(requested)
            & supplemental["date"].isin({day.isoformat() for day in dates}), columns
        ]
        rows = pd.concat([rows, extra], ignore_index=True)
    rows["date"] = pd.to_datetime(rows["date"]).dt.date
    rows = rows[rows["date"].isin(dates)].copy()
    rows["permaticker"] = rows["ticker"].map({ticker: pids[0] for ticker, pids in ticker_ids.items()})
    if rows.duplicated(["permaticker", "date"]).any():
        raise ValueError("Duplicate security/date input")
    return inputs.market_panel(rows, delivery)


def cohort(members, window, market):
    selected = []
    cutoff = window["cutoff"]
    for row in members:
        listed = date.fromisoformat(row["life_start_date"])
        valuations = market.get(row["permaticker"], {})
        last60 = window["liquidity_dates"]
        if listed > last60[0]:
            continue
        liquidity = core.liquidity_rank(valuations, last60, cutoff)
        if liquidity.state == core.FINITE:
            selected.append((liquidity.raw, row))
    selected.sort(key=lambda item: (-item[0], item[1]["security_id"]))
    results = []
    for position, (liquidity, row) in enumerate(selected[:400], 1):
        listed = date.fromisoformat(row["life_start_date"])
        sessions = window["signal_sessions"]
        first = bisect_left(sessions, max(listed, core.TECHNICAL_SEED))
        value = core.momentum(market.get(row["permaticker"], {}), sessions[first:],
                              window["snapshot_day"], cutoff)
        results.append({"security_id": row["security_id"], "ticker": row["ticker_canonical"],
                        "position_by_liquidity": position, "median_dollar_volume": liquidity,
                        "momentum": value.raw, "momentum_state": value.state, "momentum_reason": value.reason,
                        "eligibility_basis": row["venue_evidence_basis"], "cutoff_utc": cutoff.isoformat(),
                        "month_end": window["snapshot_day"].isoformat()})
    return results, len(selected)


def control_check(rows):
    path, receipt, digest = bound_file(PILOT / "runs/pilot6-202512-delayed-v1", "raw_factors.csv", "values_sha256")
    with path.open(newline="") as stream:
        original = {r["security_id"]: r for r in csv.DictReader(stream) if r["factor"] == "mom12_1"}
    restored = {r["security_id"]: r for r in rows}
    if original.keys() != restored.keys() or len(restored) != 400:
        raise ValueError(f"Cohort did not reproduce December 2025 ({len(original.keys() & restored.keys())}/400)")
    for sid, old in original.items():
        new = restored[sid]
        if (old["state"] != new["momentum_state"] or old["cutoff"] != new["cutoff_utc"]
                or old["reason"] != new["momentum_reason"]):
            raise ValueError("Historical control clock or state differs")
        if old["state"] == "FINITE" and not math.isclose(float(old["raw"]), new["momentum"], abs_tol=1e-12, rel_tol=1e-11):
            raise ValueError("Historical control momentum differs")
    return {"month": CONTROL, "matches": 400, "momentum_and_states_match": True,
            "input_sha256": digest, "calendar_cutoff": receipt["cutoff"]}


def public_fiscal(rows):
    with open(INPUTS["datasets"]["security_master"], newline="") as stream:
        master = {r["security_id"]: r["current_company_cik_candidate"] for r in csv.DictReader(stream)}
    groups = defaultdict(list)
    for row in rows:
        groups[master.get(row["security_id"], "")].append(row)
    results = []
    with ZipFile(RAW / "submissions.zip") as transmissions, ZipFile(RAW / "companyfacts.zip") as companyfacts:
        for cik, group in groups.items():
            filings, facts = {}, {}
            if cik.isdigit() and 0 < int(cik) < 10**10:
                try:
                    filings = sec_filings(transmissions, cik.zfill(10), "2024", "2026")
                    facts = facts_by_filing(companyfacts, cik.zfill(10), filings)
                except KeyError:
                    pass
            for row in group:
                latest, same_day = anchor(filings, datetime.fromisoformat(row["cutoff_utc"]), row["month_end"])
                status, accessions, gp, assets = latest_public_gp(latest, same_day, filings, facts)
                complete = status == "PUBLIC_LATEST_RATIO_RECONSTRUCTED"
                results.append({**row, "issuer_cik_candidate": cik, "fiscal_status": status,
                                "fiscal_ratio": str(gp / assets) if complete else None,
                                "sec_accessions": "|".join(accessions),
                                "sec_actual_acceptance_latest_utc": max(
                                    (filings[a][3] for a in accessions), default=None),
                                "sec_filing_date_bound": max((filings[a][2] for a in accessions), default=None),
                                "ready_both_with_sec": complete and row["momentum"] is not None})
    return sorted(results, key=lambda r: (r["month"], r["position_by_liquidity"]))


def main():
    require_external_output(OUT)
    rule = load_rule(require_frozen=True)
    stocks, last = feature_dates_source()
    cal = inputs.calendar()
    sessions, windows = calendar_windows(cal, last)
    with TemporaryDirectory(prefix=".2026-inputs-", dir=OUT) as tmp:
        source = replay(Path(tmp))
        rows = pq.read_table(source, columns=list(FIELD), filters=[
            ("score_month", "in", [int(m.replace("-", "")) for m in windows])]).to_pylist()
        original = pq.read_table(REFERENCE, columns=list(FIELD), filters=[("score_month", "=", 202512)]).to_pylist()
        verify(original, [r for r in rows if r["score_month"] == 202512])
        groups = defaultdict(list)
        for row in rows:
            if row["eligible"] and not row["eligibility_unknown"] and row["category_snapshot"] in inputs.CENSUS_CATEGORIES:
                month = str(row["score_month"])
                groups[f"{month[:4]}-{month[4:]}"].append(row)
        dates = {d for w in windows.values() for k in ("liquidity_dates", "momentum_dates") for d in w[k]}
        market = load_prices(stocks, {r["permaticker"] for group in groups.values() for r in group},
                             dates, inputs.delivery_index(sessions, cal))
        pool, counts = [], {}
        for month, window in windows.items():
            selected, liquid = cohort(groups[month], window, market)
            if month == CONTROL:
                proof = control_check(selected)
                continue
            counts[month] = {"eligible": len(groups[month]), "liquid": liquid, "roster": len(selected)}
            pool.extend({"month": month, **row} for row in selected)
        evidence = public_fiscal(pool)
        for m, details in counts.items():
            batch = [r for r in evidence if r["month"] == m]
            details["mot_finite"] = sum(r["momentum"] is not None for r in batch)
            details["exact_sec_both"] = sum(r["ready_both_with_sec"] for r in batch)
            details["coverage"] = details["exact_sec_both"] / 400
            details["financial_reasons"] = dict(Counter(r["fiscal_status"] for r in batch))
        minimum = POLICY["minimum_scoreable_fraction"]
        passing = sum(r["roster"] == 400 and r["coverage"] >= minimum for r in counts.values())
        panel = Path(tmp) / "2026独立期逐股输入.csv"
        write_csv(panel, evidence)
        receipt = {
            "december_2025_control": proof, "rule_version": rule["version"], "rule_sha256": sha(RULE_FILE),
            "months": counts, "coverage_threshold": minimum, "passing_months": passing,
            "independent_months_required": rule["holdout_thresholds"]["minimum_months"],
            "archive_actual_delivery_certified": False, "vendor_historical_cik_certified": False,
            "no_forward_return_or_opening_price_read": True, "source_columns": ["date", "ticker", "high", "low", "close", "closeadj", "volume"],
            "source_last_date": last, "read_latest_feature_date": max(dates).isoformat(),
            "evidence_sha256": sha(panel),
            "scope": "Executable input coverage only. Existing rule and original 2025 results unchanged.",
        }
        result = Path(tmp) / "2026独立期输入验收.json"
        result.write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        panel.replace(OUT / panel.name)
        result.replace(OUT / result.name)
    summary = {"control": proof, "months": {m: {k: v for k, v in d.items() if k != "financial_reasons"}
                                             for m, d in counts.items()},
               "passing": passing, "required": rule["holdout_thresholds"]["minimum_months"]}
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
