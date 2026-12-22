"""Build local monthly research tables from the original read-only archives."""

import argparse
from collections import Counter, defaultdict
import csv
from datetime import date, datetime
from fractions import Fraction
import gzip
import hashlib
import json
import math
from pathlib import Path
import sys

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[1]
PILOT = PROJECT / "量化选股_月度试点_DeepSeek工作区"
sys.path.insert(0, str(PILOT))
from quant_pilot import pilot_inputs as inputs
from quant_pilot import real_pilot
from quant_pilot.pilot_run import schedule

PLAN = json.loads((HERE / "样本划分.json").read_text())
BATCH = real_pilot.DATA / "Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json"
INPUTS = json.loads(BATCH.read_text())
COMPLEX = {"ADVANCED_SOURCE_TERMS_REVIEW", "SPINOFF_COMPONENT_DONT_DOUBLE_COUNT_VALUE_AND_SHARES",
           "CONSIDERATION_COMPONENT_UNIT_AND_CVR_REVIEW", "ELECTION_ALTERNATIVE_DO_NOT_ADD_ROUTES",
           "INCOMPLETE_OR_ESTIMATED_RIGHTS_REVIEW"}
TERMINAL = {"delisted", "regulatorydelisting", "voluntarydelisting", "bankruptcyliquidation"}


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def bound_file(folder, name, hash_key):
    receipt = json.loads((folder / "receipt.json").read_text())
    path = folder / name
    digest = sha(path)
    if digest != receipt[hash_key]:
        raise ValueError(f"Archive digest mismatch {path}")
    return path, receipt, digest


def archive(month):
    period = month.replace("-", "")
    folder = PILOT / "runs" / f"pilot6-{period}-delayed-v1"
    roster_path, roster_receipt, roster_digest = bound_file(folder, "raw_factors.csv", "values_sha256")
    with roster_path.open(newline="") as stream:
        roster = {r["security_id"]: r for r in csv.DictReader(stream) if r["factor"] == "mom12_1"}
    if len(roster) != roster_receipt["seats"] or len(roster) != 400:
        raise ValueError(f"Incomplete roster {month}")
    folder = PILOT / "runs" / f"fiscal-162-complete-{period}"
    fiscal_path = folder / "raw.jsonl"
    fiscal_receipt = json.loads((folder / "receipt.json").read_text())
    if fiscal_path.exists():
        stream_file = fiscal_path.open("rb")
    else:
        fiscal_path = fiscal_path.with_suffix(".jsonl.gz")
        stream_file = gzip.open(fiscal_path, "rb")
    fiscal_digest = sha(fiscal_path)
    if fiscal_receipt["roster_sha256"] != roster_digest:
        raise ValueError(f"Fiscal archive and roster differ {month}")
    with stream_file as stream:
        fiscal = {}
        for line in stream:
            if b'"JKP153:gp_at"' not in line:
                continue
            row = json.loads(line)
            if row["source_id"] == "JKP153:gp_at" and row["component_id"] in {"raw", "raw_exact"}:
                if row["security_id"] in fiscal:
                    raise ValueError(f"Duplicate GP/AT archive key {month}")
                fiscal[row["security_id"]] = row
    if fiscal_digest != fiscal_receipt["raw_sha256"]:
        raise ValueError(f"Fiscal archive digest mismatch {month}")
    if roster.keys() != fiscal.keys():
        raise ValueError(f"Roster and GP/AT coverage differ {month}")
    return roster, fiscal, roster_receipt, {str(roster_path): roster_digest, str(fiscal_path): fiscal_digest}


def numeric(value):
    number = float(value) if value is not None and value != "" else None
    return number if number is not None and math.isfinite(number) else None


def adjusted_open(bar):
    if bar is None:
        return None, "OPEN_BAR_ABSENT"
    opening, low, high, close, adj, volume = (
        numeric(getattr(bar, name)) for name in ("open", "low", "high", "close", "closeadj", "volume")
    )
    if any(v is None or v <= 0 for v in (opening, low, high, close, adj, volume)):
        return None, "NONPOSITIVE_OR_INVALID_OPEN_BAR"
    if not (low <= opening <= high and low <= close <= high):
        return None, "OPEN_BAR_OHLC_INCONSISTENT"
    return opening * adj / close, ""


def qualified_ret(entry, exit_bar, actions, entry_date, exit_date):
    opening, entry_reason = adjusted_open(entry)
    ending, exit_reason = adjusted_open(exit_bar)
    for action in actions:
        when, name, role = action["date"], action["action"], action["economic_role"]
        if entry_date.isoformat() <= when <= exit_date.isoformat() and (name in TERMINAL or role in COMPLEX):
            return opening, ending, None, f"ECONOMIC_RIGHTS_UNRESOLVED:{name}:{when}"
    if entry_reason or exit_reason:
        return opening, ending, None, f"ENTRY:{entry_reason}" if entry_reason else f"EXIT:{exit_reason}"
    return opening, ending, ending / opening - 1, ""


def month_offsets(month, ends):
    year, number = map(int, month.split("-"))
    absolute = year * 12 + number - 1
    return [ends[f"{y:04d}-{m + 1:02d}"] for y, m in
            (divmod(absolute - offset, 12) for offset in range(12, 0, -1))]


def clocks(month, receipt, calendar, sessions, ends):
    as_of = ends[month]
    index = sessions.index(as_of)
    cutoff = calendar[sessions[index + 1]][1]
    if cutoff != datetime.fromisoformat(receipt["cutoff"]):
        raise ValueError(f"Archive clock changed {month}")
    entry = sessions[index + 2]
    exit_day = sessions[index + 2 + PLAN["observation_sessions"]]
    assert calendar[entry][0] > cutoff
    return as_of, cutoff, entry, exit_day


def markets(ids, dates):
    projection = inputs.projection()
    frame = inputs.read_projection_rows([projection[i] for i in sorted(ids)], min(dates), max(dates))
    rows = {}
    for bar in frame.itertuples(index=False):
        if bar.date in dates:
            key = (bar.permaticker, bar.date)
            if key in rows:
                raise ValueError("Duplicate archive price")
            rows[key] = bar
    return rows


def month_table(month, roster, fiscal, date_info, calendar, endpoints, bars, eligibility, actions, outcome):
    as_of, cutoff, entry_day, exit_day = date_info
    delivery = inputs.delivery_index(sorted(calendar), calendar)
    result = []
    for sid, archived in sorted(roster.items()):
        gp = fiscal[sid]
        member = eligibility[sid]
        pid = member["permaticker"]
        if (member["last_month_session"] != as_of.isoformat()
                or member["ticker_canonical"] != archived["ticker"]
                or not member["eligible"] or member["eligibility_unknown"]
                or member["exchange_reconstructed"] != "NASDAQ"
                or member["category_snapshot"] not in inputs.CENSUS_CATEGORIES
                or member["life_start_date"] > as_of.isoformat()
                or datetime.fromisoformat(member["eligibility_asof_utc"]) > cutoff):
            raise ValueError(f"Roster history identity, time, or eligibility mismatch for {month}")
        month_prices = [numeric(getattr(bars.get((pid, day)), "closeadj", None)) for day in endpoints]
        mom = numeric(archived["raw"])
        valid_prices = all(value is not None and value > 0 for value in month_prices)
        if mom is not None and (not valid_prices or not math.isclose(mom, month_prices[-1] / month_prices[0] - 1,
                                                                     abs_tol=1e-12, rel_tol=1e-11)):
            raise ValueError(f"Momentum archive cannot be independently recomputed for {month}")
        entry = bars.get((pid, entry_day)) if outcome else None
        exit_bar = bars.get((pid, exit_day)) if outcome else None
        opening, ending, gross, issue = qualified_ret(entry, exit_bar, actions[pid], entry_day, exit_day) if outcome else (
            None, None, None, "OUTCOME_NOT_REQUESTED"
        )
        reports = sorted({f"{v['dimension']}:{v['reportperiod']}" for v in gp["used"]})
        latest_gp = gp["latest_input_available_at"]
        if gp["state"] == "FINITE" and (latest_gp is None or datetime.fromisoformat(latest_gp) > cutoff):
            raise ValueError(f"GP/AT archive violates its modeled cutoff for {month}")
        result.append({
            "month": month, "month_end": as_of, "cutoff_utc": cutoff.isoformat(), "security_id": sid,
            "historical_ticker": member["ticker_canonical"], "eligible": True,
            "eligibility_model_utc": member["eligibility_asof_utc"],
            "venue_evidence": member["venue_evidence_basis"], "life_start": member["life_start_date"],
            "last_trade_exit_date": member["last_trade_exit_date"], "historical_sic": member["sic_reconstructed"],
            "momentum": mom, "momentum_state": archived["state"], "momentum_reason": archived["reason"],
            "momentum_version": archived["formula_version"], "momentum_start": endpoints[0],
            "momentum_end": endpoints[-1], "momentum_start_ri": month_prices[0],
            "momentum_end_ri": month_prices[-1], "momentum_input_archive_utc": delivery[endpoints[-1]].isoformat(),
            "momentum_gap_dates": "|".join(str(day) for day, v in zip(endpoints, month_prices)
                                           if v is None or v <= 0),
            "gp_at_archive": float(Fraction(gp["raw_value"])) if gp["state"] == "FINITE" else None,
            "gp_archive_state": gp["state"], "gp_archive_reason": gp["reason"],
            "gp_version": gp["project_version"], "gp_report_periods": "|".join(reports),
            "gp_archive_numerator": gp["raw_numerator"], "gp_archive_assets": gp["raw_denominator"],
            "gp_archive_assumed_utc": latest_gp,
            "gp_actual_publish_utc": gp["actual_published_at"], "gp_actual_available_utc": gp["actual_available_at"],
            "gp_clock_status": "VERIFIED_ARCHIVE" if gp["actual_available_at"] else "ACTUAL_UNVERIFIED",
            "entry_utc": calendar[entry_day][0].isoformat(), "exit_utc": calendar[exit_day][0].isoformat(),
            "entry_split_open": getattr(entry, "open", None), "exit_split_open": getattr(exit_bar, "open", None),
            "entry_adjusted_open": opening, "exit_adjusted_open": ending, "gross_return": gross,
            "outcome_reason": issue,
        })
    return result


def write_csv(path, rows, columns=None):
    with path.open("w", newline="", encoding="utf-8-sig") as stream:
        fields = list(rows[0]) if rows else columns
        writer = csv.DictWriter(stream, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("pilot", "development", "holdout", "features"))
    parser.add_argument("--month")
    args = parser.parse_args()
    calendar = inputs.calendar()
    sessions, _, ends = schedule(calendar)
    boundary = datetime.fromisoformat(PLAN["development_label_latest_exclusive"])
    outcome = args.mode != "features"
    if args.mode == "pilot":
        months = PLAN["pilot_months"]
    elif args.mode == "development":
        months = [m for m in ends if PLAN["development_start"] <= m < PLAN["holdout_start"]]
    elif args.mode == "holdout":
        from research import load_rule
        load_rule(require_frozen=True)
        months = [m for m in ends if PLAN["holdout_start"] <= m <= PLAN["holdout_end"]]
    else:
        if args.month not in ends:
            parser.error("--month must be a calendar month with a known next session")
        months = [args.month]

    dates, all_rows, summary, bindings = set(), [], {}, {}
    work = {}
    for month in months:
        roster, gp, receipt, pins = archive(month)
        info = clocks(month, receipt, calendar, sessions, ends)
        if outcome and args.mode in {"development", "pilot"} and calendar[info[3]][0] >= boundary:
            continue
        endpoints = month_offsets(month, ends)
        dates.update(endpoints)
        if outcome:
            dates.update(info[2:4])
        work[month] = (roster, gp, info, endpoints)
        bindings.update(pins)

    ids = {int(sid.split(":")[1]) for roster, _, _, _ in work.values() for sid in roster}
    all_bars = {}
    # Point filters keep development from reading later outcome data.
    for season in sorted({d.year for d in dates}):
        year_dates = {d for d in dates if d.year == season}
        all_bars.update(markets(ids, year_dates))
    eligible_path = Path(INPUTS["datasets"]["eligibility"])
    columns = ["score_month", "security_id", "permaticker", "last_month_session", "ticker_canonical", "eligible",
               "eligibility_unknown", "exchange_reconstructed", "category_snapshot", "life_start_date",
               "eligibility_asof_utc", "venue_evidence_basis", "last_trade_exit_date", "sic_reconstructed"]
    action_index = defaultdict(list)
    if outcome:
        action_rows = pq.read_table(INPUTS["datasets"]["actions"], columns=["date", "action", "economic_role", "permaticker"],
                                    filters=[("date", ">=", min(i[2] for _, _, i, _ in work.values()).isoformat()),
                                             ("date", "<=", max(i[3] for _, _, i, _ in work.values()).isoformat()),
                                             ("permaticker", "in", sorted(ids))])
        for item in action_rows.to_pylist():
            action_index[item["permaticker"]].append(item)
    for month, (roster, gp, info, endpoints) in work.items():
        membership = pq.read_table(eligible_path, columns=columns, filters=[
            ("score_month", "=", int(month.replace("-", ""))), ("security_id", "in", list(roster))]).to_pylist()
        member_map = {r["security_id"]: r for r in membership}
        if len(membership) != len(roster) or len(member_map) != len(roster):
            raise ValueError(f"Incomplete or duplicate historical membership for {month}")
        rows = month_table(month, roster, gp, info, calendar, endpoints, all_bars, member_map, action_index, outcome)
        all_rows.extend(rows)
        summary[month] = {
            "席位": len(rows), "动量": sum(r["momentum"] is not None for r in rows),
            "毛利归档": sum(r["gp_at_archive"] is not None for r in rows),
            "两项归档均有": sum(r["gp_at_archive"] is not None and r["momentum"] is not None for r in rows),
            "毛利实际可用已核": sum(r["gp_clock_status"] == "VERIFIED_ARCHIVE" for r in rows),
            "收益": sum(r["gross_return"] is not None for r in rows),
            "收益缺失": dict(Counter(r["outcome_reason"].split(":")[0] for r in rows if r["outcome_reason"])),
        }
    out = HERE / "产物"
    out.mkdir(exist_ok=True)
    name = f"{args.mode}-{args.month}" if args.month else args.mode
    write_csv(out / f"{name}.csv", all_rows)
    evidence = {"sample_plan_sha256": sha(HERE / "样本划分.json"), "rows": len(all_rows), "months": summary,
                "archives": bindings, "history_csv_sha256": sha(out / f"{name}.csv"),
                "price_snapshot": inputs.store_manifest()["snapshot_id"],
                "eligibility_sha256": sha(eligible_path),
                "calendar_sha256": sha(Path(INPUTS["calendar"]["path"])),
                "actions_sha256": sha(Path(INPUTS["datasets"]["actions"])) if outcome else None}
    (out / f"{name}.json").write_text(json.dumps(evidence, indent=2, ensure_ascii=False) + "\n")
    print(json.dumps({"rows": len(all_rows), "months": summary}, ensure_ascii=False))


if __name__ == "__main__":
    main()
