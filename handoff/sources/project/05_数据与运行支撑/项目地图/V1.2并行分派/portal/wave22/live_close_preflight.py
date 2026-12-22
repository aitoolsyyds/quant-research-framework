"""Read-only NYSE preflight for the existing cash-equity review scope."""
import argparse
from datetime import date, datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parents[1]
EXEC = LANES / "execution/wave15"
AUTH = HERE.parent / "moderator_live_core_calendar_202612/XNYS_CORE_AUTHORITY_2026_12.json"
REVIEW = AUTH.with_name("CANONICAL_CALENDAR_READBACK.json")
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"

sys.path.insert(0, str(EXEC))
import calendar_adapter
from run_due import GRACE
sys.path.insert(0, str(PORTAL))
from domains.historical_performance.worker_status import view


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def instant(value):
    return datetime.fromisoformat(value)


def scoped_calendar():
    review = json.loads(REVIEW.read_bytes())
    references = (AUTH, EXEC / "calendar_adapter.py", calendar_adapter.ALT)
    selectors = ("source_authority", "original_date_parser", "independent_local_schedule")
    if any(str(path) != review[key]["path"] or digest(path) != review[key]["sha256"]
           for path, key in zip(references, selectors, strict=True)):
        raise ValueError("LIVE_CORE_CALENDAR_EVIDENCE_MISMATCH")
    original = calendar_adapter.CALENDAR
    try:
        calendar_adapter.CALENDAR = AUTH
        parsed = calendar_adapter.calendar()
    finally:
        calendar_adapter.CALENDAR = original
    rows = {}
    for week in parsed["weeks"]:
        for row in week["sessions"]:
            rows[row["date"]] = {**row, "week": week["key"],
                                 "weekly_last_session": row == week["sessions"][-1],
                                 "schedule_deadline_at_utc": (instant(row["close_at"]) + GRACE).isoformat()}
    if list(rows.values()) != review["cash_core_sessions"]:
        raise ValueError("LIVE_CORE_CALENDAR_REVIEW_DIFFERS")
    return parsed["authority"], rows


def preflight(day):
    authority, sessions = scoped_calendar()
    observed = datetime.now(timezone.utc)
    if not authority["start"] <= day <= authority["end"]:
        raise ValueError("SESSION_OUTSIDE_REVIEWED_NYSE_CALENDAR")
    session = sessions.get(day)
    if session is None:
        return {"state": "non_trading_day", "date": day, "wall_observed_at": observed.isoformat(),
                "reason": authority["holidays"].get(day, "weekend"), "financial_output": False,
                "notification_emitted": False}
    close_at, deadline = (instant(session[k]) for k in ("close_at", "schedule_deadline_at_utc"))
    if observed < close_at:
        phase = "before_close"
    elif observed < deadline:
        phase = "awaiting_receipt"
    else:
        phase = "past_deadline_sources_unbound"
    return {"state": phase, "wall_clock_basis": "system_utc", "wall_observed_at": observed.isoformat(),
            "session": session, "source_scope": "reviewed_calendar_only",
            "managed_03_input": "no_current_run_bound_to_this_preflight",
            "current_quote_receipt": "no_current_mark_bound_to_this_preflight",
            "actual_current_late_mark_observed": False,
            "financial_output": False, "notification_emitted": False}


def reject_historical_receipt_for_current_day(day):
    _, dates = scoped_calendar()
    if day not in dates:
        raise ValueError("CURRENT_SESSION_REQUIRED")
    now = datetime.now(timezone.utc)
    old = view(EXEC / "moderator_continuation_run_01/worker_state/worker.sqlite3", now.isoformat())
    early = next(event for event in old["events"] if event["key"] == "half-day-price-overdue")
    ready = next(event for event in old["events"] if event["key"] == "historical-archive-restored")
    early_week = next(row for row in early["checkpoint"]["weeks"] if row["week"] == "2021-11-22")
    ready_week = next(row for row in ready["checkpoint"]["weeks"] if row["week"] == "2021-11-22")
    if (old["worker"]["mode"] != "bounded_historical_replay"
            or early_week["status"] != "receipt_delayed" or ready_week["status"] != "ready"
            or ready["live_vendor_arrived_at_utc"] is not None
            or not (instant(ready["scheduled_market_at"]) < instant(ready["archive_prepared_at_utc"])
                    <= instant(ready["published_at_utc"]) <= now)
            or not (instant(dates[day]["close_at"]) < instant(ready["published_at_utc"]))):
        raise ValueError("HISTORICAL_LATE_RECEIPT_CONTROL_MISMATCH")
    return {"state": "wrong_scope_or_session_for_current_close", "date": day,
            "wall_observed_at": now.isoformat(), "historical_market_cutoff": ready["scheduled_market_at"],
            "historical_scope": old["worker"]["mode"], "historical_04_report_id": old["worker"]["04_report_id"],
            "historical_archive_prepared_at": ready["archive_prepared_at_utc"],
            "actual_historical_worker_publication": ready["published_at_utc"],
            "historical_vendor_arrived_at": ready["live_vendor_arrived_at_utc"],
            "current_receipt_classification": "unconfirmed", "notification_emitted": False,
            "financial_output": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session", type=lambda raw: date.fromisoformat(raw).isoformat(), required=True)
    parser.add_argument("--historical-late-control", action="store_true")
    args = parser.parse_args()
    try:
        result = (reject_historical_receipt_for_current_day(args.session) if args.historical_late_control else
                  preflight(args.session))
    except (OSError, ValueError, KeyError) as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}))
        raise SystemExit(2) from error
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
