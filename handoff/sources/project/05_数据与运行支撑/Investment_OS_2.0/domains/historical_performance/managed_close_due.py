"""Run one due pass over the approved current 03 ledger and its 04 reports."""
import argparse
from datetime import date
import json
from domains.t7_storage import STATE as PORTAL_STATE
from pathlib import Path
import sqlite3
from zoneinfo import ZoneInfo

from domains.data_support import close_batches
from domains.user_config import managed_close as native
from performance import instant, require, timestamp

from . import managed_batch_close as batch, managed_feedback, managed_local_notice
from .managed_close_once import run_once


SCHEMA = "04.managed-close-due.v1"
LOCAL_STATE = PORTAL_STATE


def reconcile_completed_weeks(sessions):
    """Refresh transient daily outcomes once the same pass has reconciled their week."""
    latest = {}
    for row in sessions:
        week = row.get("week")
        if week is None:
            continue
        key = row["source_run_id"], week["date"]
        previous = latest.get(key)
        if previous is None or instant(week["reported_at"]) > instant(previous["reported_at"]):
            latest[key] = week

    for row in sessions:
        if row.get("reason") != "MANAGED_WEEK_OPENING_NAV_CONTRACT_MISMATCH":
            continue
        previous = row["week"]
        latest_week = latest[row["source_run_id"], previous["date"]]
        if (latest_week.get("status") == "ready"
                and instant(latest_week["reported_at"]) > instant(previous["reported_at"])):
            row.update(status="completed", week=latest_week)
            del row["reason"]


def run_due(state, as_of, *, isolated=False):
    """Process scheduled closes in order using one fixed quote cutoff."""
    cutoff = timestamp(as_of)
    at = instant(cutoff)
    require(at <= native.replay.now(), "MANAGED_CLOSE_BATCH_CUTOFF_FUTURE")
    state = Path(state).absolute()
    require(state.resolve() == state and (
        batch.isolated_folder(state) if isolated else state == LOCAL_STATE
    ), "MANAGED_CLOSE_DUE_STATE_SCOPE_MISMATCH")

    binding, registry = native.registry_binding()
    origin = registry["calendar"]
    calendar = native.sessions(origin, include_previous=True)
    authority = native.reference(origin["authority"])
    local_date = at.astimezone(ZoneInfo(authority["timezone"])).date().isoformat()
    due = [day for day, close in calendar.items() if instant(close) <= at]
    scope = native.CONTROL if isolated else native.CURRENT
    runs = [(run, approval) for run, approval in sorted(registry["runs"].items())
            if approval["source_scope"] == scope]
    result = {"schema": SCHEMA, "scope": scope, "quote_cutoff": cutoff,
              "registry_sha256": binding["sha256"], "schedule_sha256": origin["schedule"]["sha256"],
              "calendar_covered": authority["start"] <= local_date <= authority["end"],
              "approved_run_count": len(runs), "sessions": [], "errors": []}
    if not runs:
        return {**result, "status": "no_approved_run"}

    source = close_batches.authority()["source_id"]
    for run, approval in runs:
        day = None
        try:
            opening = approval["opening_baseline"]["session_date"]
            require(opening in calendar, "MANAGED_CLOSE_DUE_OPENING_NOT_COVERED")
            for day in (day for day in due if day > opening):
                closed = run_once(state, run, date.fromisoformat(day), source, cutoff, isolated=isolated)
                result["sessions"].append(closed)
                if closed.get("daily_report"):
                    delivery = managed_feedback.deliver_daily(state, closed)
                    if delivery is not None:
                        result.setdefault("research_feedback", []).append(delivery)
                # A quote delay can leave earlier reports pending while 03 closes later days.
                # A missing 03 close must be repaired before proceeding within that run.
                if "native_close" not in closed:
                    break
        except (ValueError, OSError, TypeError, KeyError, sqlite3.Error) as error:
            result["errors"].append({"run_id": run, "session_date": day,
                                     "reason": getattr(error, "code", str(error))})

    reconcile_completed_weeks(result["sessions"])
    deliveries = managed_local_notice.deliver(state, result["sessions"], isolated=isolated, observed_at=cutoff)
    if deliveries:
        result["local_inbox_delivery"] = deliveries
    if result["errors"]:
        status = "rejected"
    elif not result["calendar_covered"]:
        status = "calendar_not_covered"
    elif not result["sessions"]:
        status = "not_due"
    elif (any(row["status"] != "completed" for row in result["sessions"])
          or any(row["status"] == "pending" for row in deliveries)):
        status = "awaiting_inputs"
    else:
        status = "completed"
    return {**result, "status": status}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, default=LOCAL_STATE)
    parser.add_argument("--as-of", help="Fixed valuation cutoff with time zone. Defaults to the actual start time.")
    parser.add_argument("--isolated-batch-control", action="store_true")
    args = parser.parse_args()
    try:
        result = run_due(args.state_dir, args.as_of or native.replay.now().isoformat(),
                         isolated=args.isolated_batch_control)
    except (ValueError, OSError, TypeError, KeyError, sqlite3.Error) as error:
        result = {"schema": SCHEMA, "status": "rejected", "reason": getattr(error, "code", str(error))}
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if result["status"] == "rejected":
        raise SystemExit(2)
    if result["status"] in {"awaiting_inputs", "calendar_not_covered"} or any(
            row["status"] == "pending" for row in result.get("research_feedback", ())):
        raise SystemExit(3)


if __name__ == "__main__":
    main()
