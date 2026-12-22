"""Real subprocess, SIGKILL, SQLite and independent close-arithmetic acceptance."""
from collections import Counter
import csv
from datetime import datetime
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
import json
import os
from pathlib import Path
import shlex
import signal
import sqlite3
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
RUNNER = HERE / "run_due_calendar.py"
DATA = PROJECT / "因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/raw/kibot"
NEW_YORK_WEEK_1 = "2021-11-01"
NEW_YORK_WEEK_2 = "2021-11-08"
HOLIDAY_WEEK = "2021-11-22"
FOLLOWING_WEEK = "2021-11-29"
HALF_DAY = "2021-11-26"
END = "2021-12-03T21:16:00Z"


def read_json(path):
    return json.loads(path.read_text())


def seal(path):
    return sha256(path.read_bytes()).hexdigest()


def row_for(state, day):
    return next(row for week in state["latest"].values() for row in week["sessions"] if row["key"] == day)


def percent(fraction):
    value = Decimal(fraction.numerator) / Decimal(fraction.denominator) * 100
    return format(value, ".8f")


def money(fraction):
    value = Decimal(fraction.numerator) / Decimal(fraction.denominator)
    return format(value, ".2f")


def kill_during_week(output, db, cutoff):
    from run_due_calendar import replay

    source, catalog = Path(output), Path(output) / "close_bundle.json"

    def commit_hook(state):
        if state["week"] == FOLLOWING_WEEK:
            print("STAGED_AFTER_INSERT_BEFORE_COMMIT " + FOLLOWING_WEEK, flush=True)
            os.kill(os.getpid(), signal.SIGKILL)

    replay(source, Path(db), cutoff, catalog, seal(catalog), before_commit=commit_hook)
    raise ValueError("EXPECTED_SIGKILL_NOT_REACHED")


def main(output):
    here_out = (HERE / output).resolve()
    assert here_out.parent == HERE
    here_out.mkdir()
    source, db = here_out / "input", here_out / "checkpoints.sqlite3"
    checks, commands = [], []

    def check(label, condition):
        assert condition, label
        checks.append(label)

    def run(label, args, *, exit_code=0, error=None):
        calls = [sys.executable, "-B", *map(str, args)]
        process = subprocess.run(calls, cwd=PROJECT, capture_output=True, text=True, timeout=20)
        (here_out / (label + ".log")).write_text(process.stdout + process.stderr)
        commands.append({"label": label, "command": shlex.join(calls), "exit": process.returncode,
                         "output": label + ".log"})
        check(label + " native exit", process.returncode == exit_code)
        if error is not None:
            check(label + " exact refusal reason", error in process.stderr)
        return json.loads(process.stdout) if exit_code == 0 else process

    def invoke(label, *args, **options):
        return run(label, [RUNNER, *args], **options)

    def due(label, cutoff, bundle=None, digest=None, **options):
        args = ["run-due", "--source", source, "--db", db, "--market-cutoff", cutoff]
        if bundle:
            args += ["--bundle", bundle, "--bundle-sha256", digest or seal(bundle)]
        return invoke(label, *args, **options)

    def journal(label):
        return invoke(label, "read", "--db", db)

    prepared = invoke("prepared_native_03_and_04", "prepare", "--out", source, "--withhold-early-close")
    calendar = invoke("official_calendar", "calendar")
    check("official calendar persisted unchanged", calendar == read_json(source / "calendar.json"))
    market = calendar["trading_with_anchors"]
    for day, close, kind in (
        ("2021-11-05", "2021-11-05T20:00:00Z", "regular"),
        ("2021-11-08", "2021-11-08T21:00:00Z", "regular"),
        ("2021-11-24", "2021-11-24T21:00:00Z", "regular"),
        (HALF_DAY, "2021-11-26T18:00:00Z", "early"),
        ("2021-11-29", "2021-11-29T21:00:00Z", "regular"),
    ):
        check(day + " independent fixed UTC session close", market[day]["close_at"] == close
              and market[day]["close_type"] == kind)
    check("winter hour and Melbourne next day match fixed timestamps",
          market["2021-11-05"]["close_new_york"] == "2021-11-05T16:00:00-04:00"
          and market["2021-11-08"]["close_new_york"] == "2021-11-08T16:00:00-05:00"
          and market[HALF_DAY]["close_melbourne"] == "2021-11-27T05:00:00+11:00")
    weeks = {week["key"]: week for week in calendar["weeks"]}
    check("five contiguous weeks use last traded close as next anchor",
          [len(week["sessions"]) for week in weeks.values()] == [5, 5, 5, 4, 5]
          and weeks[NEW_YORK_WEEK_2]["anchor"]["date"] == "2021-11-05"
          and weeks[FOLLOWING_WEEK]["anchor"]["date"] == HALF_DAY
          and weeks[HOLIDAY_WEEK]["holidays"] == [{"date": "2021-11-25", "reason": "Thanksgiving Day"}]
          and "2021-11-25" not in market)

    full, gap = source / "close_bundle.json", source / "withheld_early_close.json"
    due("before_coverage_refused", "2021-10-31T21:20:00Z", full,
        exit_code=1, error="MARKET_CUTOFF_OUTSIDE_VERIFIED_NYSE_COVERAGE")
    due("after_coverage_refused", "2021-12-06T21:20:00Z", full,
        exit_code=1, error="MARKET_CUTOFF_OUTSIDE_VERIFIED_NYSE_COVERAGE")
    due("tampered_bundle_seal_refused", "2021-11-26T18:00:00Z", full, "0" * 64,
        exit_code=1, error="QUOTE_BUNDLE_SEAL_CHANGED")
    check("refusals precede any SQLite creation", not db.exists())
    due("one_microsecond_before_regular_close", "2021-11-05T19:59:59.999999Z", full)
    ordinary_pre = journal("read_regular_pre")
    check("regular session metrics unavailable before scheduled close even with archived bundle",
          row_for(ordinary_pre, "2021-11-05")["status"] == "pending_close"
          and "closing_nav" not in row_for(ordinary_pre, "2021-11-05"))
    due("holiday_midday_no_session", "2021-11-25T19:00:00Z", full)
    holiday_state = journal("read_holiday")
    check("closed Thursday has no scheduled session and creates no notice",
          all(row["key"] != "2021-11-25" for row in holiday_state["latest"][HOLIDAY_WEEK]["sessions"])
          and all(row["period_key"] != "2021-11-25" for row in holiday_state["outbox"]))
    due("one_microsecond_before_early_close", "2021-11-26T17:59:59.999999Z", full)
    before = journal("read_before_early")
    check("half day and week pending before official close with full quotes already staged",
          row_for(before, HALF_DAY)["status"] == "pending_close"
          and "closing_nav" not in row_for(before, HALF_DAY)
          and before["latest"][HOLIDAY_WEEK]["weekly"]["status"] == "pending_close")
    due("at_early_close_no_quote", "2021-11-26T18:00:00Z", gap)
    awaited = journal("read_awaiting_early")
    half, week = row_for(awaited, HALF_DAY), awaited["latest"][HOLIDAY_WEEK]["weekly"]
    check("exact half close switches to waiting and closes weekly clock",
          half["status"] == week["status"] == "awaiting_receipt"
          and half["receipt_due_at"] == week["receipt_due_at"] == "2021-11-26T18:15:00Z"
          and "closing_nav" not in half and "closing_nav" not in week)
    due("microsecond_before_receipt_deadline", "2021-11-26T18:14:59.999999Z", gap)
    within = journal("read_before_deadline")
    check("grace period still awaiting", row_for(within, HALF_DAY)["status"] == "awaiting_receipt")
    due("half_day_deadline_without_price", "2021-11-26T18:15:00Z", gap)
    delayed = journal("read_early_delayed")
    check("receipt deadline yields only overdue notices",
          row_for(delayed, HALF_DAY)["status"] == "receipt_delayed"
          and delayed["latest"][HOLIDAY_WEEK]["weekly"]["status"] == "receipt_delayed"
          and {row["kind"] for row in delayed["outbox"] if (row["period"], row["period_key"]) in
               {("session", HALF_DAY), ("weekly", HOLIDAY_WEEK)}} == {"session_late", "weekly_late"})
    due("next_week_missing_prior_friday", END, gap)
    lagged = journal("read_next_week_delayed")
    check("Monday exact close alone cannot use wrong prior anchor or show metrics",
          row_for(lagged, "2021-11-29")["status"] == "receipt_delayed"
          and lagged["latest"][FOLLOWING_WEEK]["weekly"]["opening_anchor"] == HALF_DAY
          and lagged["latest"][FOLLOWING_WEEK]["weekly"]["missing_sessions"] == ["2021-11-29"]
          and "closing_nav" not in row_for(lagged, "2021-11-29"))
    halted = run("crash_during_second_changed_week", [__file__, "--kill", source, db, END], exit_code=-signal.SIGKILL)
    check("observed true precommit kill after inserts", "STAGED_AFTER_INSERT_BEFORE_COMMIT " + FOLLOWING_WEEK in halted.stdout)
    crashed = journal("read_db_after_sigkill")
    check("committed half-day in first week survives; next week state and staged notices rolled back",
          crashed["latest"][HOLIDAY_WEEK]["weekly"]["status"] == "ready"
          and crashed["latest"][FOLLOWING_WEEK] == lagged["latest"][FOLLOWING_WEEK]
          and [row["kind"] for row in crashed["outbox"] if row["period_key"] == "2021-11-29"]
          == ["session_late", "weekly_late"])
    due("recover_from_sigkill", END, full)
    final = journal("read_all_weeks_after_recovery")
    check("all five week reports and 24 daily close rows are ready",
          all(state["weekly"]["status"] == "ready" for state in final["latest"].values())
          and sum(row["status"] == "ready" for state in final["latest"].values() for row in state["sessions"]) == 24)
    now_sha = seal(db)
    due("exact_duplicate_after_reopen", END, full)
    due("older_market_cutoff_after_reopen", "2021-11-26T18:00:00Z", gap)
    check("repeat and older replay produce byte-identical SQLite", seal(db) == now_sha)
    check("all recovered versions carry real local receipt and no vendor historical arrival",
          all(state["vendor_historical_arrived_at_utc"] is None and
              all(row["receipt_timing"] == "historical_vendor_arrival_unknown"
                  and datetime.fromisoformat(row["source_ready_at_utc"]) > datetime.fromisoformat(row["valuation_as_of"])
                  for row in state["sessions"]) for state in final["latest"].values()))
    check("only one ready/late message of each type per period and no deliveries",
          final["delivered"] == 0 and len({alert["event_id"] for alert in final["outbox"]}) == len(final["outbox"])
          and Counter(alert["kind"] for alert in final["outbox"]) ==
          {"session_ready": 24, "weekly_ready": 5, "session_late": 2, "weekly_late": 2})

    with sqlite3.connect((source / "03.sqlite3").as_uri() + "?mode=ro", uri=True) as connection:
        native = [json.loads(row[0]) for row in connection.execute("SELECT snapshot FROM portfolio_events ORDER BY seq")]
    buy, sell = native[1]["fills"][0], native[-1]["fills"][0]
    held = Fraction(buy["quantity"])
    cash = Fraction("1000.00") - Fraction(buy["notional"]) - Fraction(buy["fee"])
    report = read_json(source / "04_report.json")
    check("actual 03 buy sell and original 04 USD conservation",
          [event["kind"] for event in native] == ["initial_cash", "rebalance", "settle", "liquidate"]
          and buy["side"] == "buy" and sell["side"] == "sell" and held == Fraction(sell["quantity"])
          and not native[-1]["positions"] and report["closing_nav"] == money(cash + Fraction(sell["notional"]) - Fraction(sell["fee"]))
          and report["fees"] == money(Fraction(buy["fee"]) + Fraction(sell["fee"]))
          and report["report_id"] == prepared["04_report_id"])
    with (DATA / "split/WMT.csv").open(newline="") as stream:
        close_marks = {datetime.strptime(raw[0], "%m/%d/%Y").date().isoformat(): Fraction(raw[4])
                       for raw in csv.reader(stream) if raw and raw[0].endswith("/2021")
                       and datetime.strptime(raw[0], "%m/%d/%Y").date().isoformat() in market}
    for key, state in final["latest"].items():
        anchor = weeks[key]["anchor"]["date"]
        prior = initial = cash + held * close_marks[anchor]
        for row in state["sessions"]:
            day = row["key"]
            value = cash + held * close_marks[day]
            check(day + " independent Fraction NAV, fee, same-day close and preceding-session return",
                  Fraction(row["nav_exact"]) == value and row["opening_nav"] == money(prior)
                  and row["closing_nav"] == money(value) and row["fees"] == "0.00"
                  and row["net_return_pct"] == percent(value / prior - 1)
                  and row["valuation_as_of"] == market[day]["close_at"])
            prior = value
        week = state["weekly"]
        check(key + " independent Fraction weekly return, opening anchor cash and closing NAV",
              week["closing_nav"] == money(prior) and week["opening_nav"] == money(initial)
              and week["net_return_pct"] == percent(prior / initial - 1) and week["fees"] == "0.00")
    check("cross-week Monday opens from official half-day close",
          row_for(final, "2021-11-29")["opening_nav"] == row_for(final, HALF_DAY)["closing_nav"])
    (here_out / "verification.json").write_text(json.dumps({
        "status": "PASS", "checks": checks, "commands": commands, "sqlite_sha256": now_sha,
        "notices": Counter(alert["kind"] for alert in final["outbox"]),
        "final_weekly": {key: state["weekly"] for key, state in final["latest"].items()},
        "half_day": row_for(final, HALF_DAY), "recovered_monday": row_for(final, "2021-11-29"),
    }, indent=2, ensure_ascii=False) + "\n")
    print(f"PASS {len(checks)} checks, {len(commands)} subprocesses, SHA-256 {now_sha}")


if __name__ == "__main__":
    if sys.argv[1] == "--kill":
        kill_during_week(*sys.argv[2:])
    else:
        main(sys.argv[1])
