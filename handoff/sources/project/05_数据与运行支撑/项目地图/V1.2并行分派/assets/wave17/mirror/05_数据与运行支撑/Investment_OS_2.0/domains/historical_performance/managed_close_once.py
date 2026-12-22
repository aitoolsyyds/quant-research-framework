"""Close one approved 03 session and publish and read through the existing 04/05 stores."""
import argparse
from datetime import date, timedelta
import json
from pathlib import Path
import sqlite3

from domains.data_support import close_batches
from domains.user_config import managed_close as native
from performance import instant, require, timestamp

from . import admitted, managed_batch_close as batch, managed_week


WAITING = {
    "MANAGED_CLOSE_BATCH_TWO_NATIVE_RECEIPTS_REQUIRED": "awaiting_prior_native_close",
    "CLOSE_BATCH_NOT_VISIBLE": "awaiting_05_quote_receipt",
    "CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED": "awaiting_05_quote_receipt",
    "MANAGED_CLOSE_HELD_MARK_COVERAGE_MISMATCH": "awaiting_05_held_mark_coverage",
}
RETRY = 3
SCHEMA = "04.managed-close-once.v1"


def outcome(base, status, reason=None, **details):
    return {**base, "status": status, **({"reason": reason} if reason else {}), **details}


def run_once(state, run, day, source, quote_as_of, *, isolated=False):
    require(bool(admitted.RUN_ID.fullmatch(run)), "INVALID_03_RUN_ID")
    cutoff = timestamp(quote_as_of)
    require(instant(cutoff) <= native.replay.now(), "MANAGED_CLOSE_BATCH_CUTOFF_FUTURE")
    require(not isolated or batch.isolated_folder(state), "MANAGED_CLOSE_BATCH_ISOLATED_STATE_REQUIRED")
    registry = native.registry()
    approval = registry["runs"].get(run)
    require(approval is not None, "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN")
    require(approval["source_scope"] == (native.CONTROL if isolated else native.CURRENT),
            "MANAGED_CLOSE_BATCH_RUN_SCOPE_MISMATCH")
    origin = registry["calendar"]
    calendar = native.sessions(origin, include_previous=True)
    day_key = day.isoformat()
    scope = batch.CONTROL if isolated else native.CURRENT
    base = {"schema": SCHEMA, "scope": scope, "source_run_id": run, "session_date": day_key,
            "quote_cutoff_requested": cutoff, "quote_source_id": source}
    close = calendar.get(day_key)
    if close is None:
        authority = native.reference(origin["authority"])
        if not authority["start"] <= day_key <= authority["end"]:
            return outcome(base, "calendar_not_covered", "MANAGED_CLOSE_CALENDAR_NOT_COVERED")
        return outcome(base, "not_trading_session", "MANAGED_CLOSE_NOT_TRADING_SESSION")
    if origin["calendar_rows"] == "cash_core_sessions" and day_key == next(iter(calendar)):
        return outcome(base, "calendar_anchor_only", "MANAGED_CLOSE_NOT_TRADING_SESSION")
    require(source == close_batches.authority()["source_id"], "MANAGED_CLOSE_BATCH_SOURCE_MISMATCH")
    if instant(close) > instant(cutoff):
        return outcome(base, "not_due", "MANAGED_CLOSE_CUTOFF_BEFORE_SCHEDULED_CLOSE", scheduled_close_at=close)

    # Check the 04 state's path before committing any new 03 event.
    admitted.history_path(state)
    store = native.replay.shared_store(state / "policies.sqlite3")
    policy_id = approval["policy_id"]
    with store.transaction() as db:
        config, _, chain, closed = native.context(store, db, run, policy_id, approval, calendar)
        previous = closed.get(day_key)
        expected = chain[previous["event_upper_seq"]]["previous_ledger_id"] if previous else chain[-1]["ledger_id"]
    try:
        completed = native.finish(store, run, day_key, close, policy_id, expected, read_only=False)
    except native.replay.Rejected as error:
        if error.code == "MANAGED_CLOSE_PREVIOUS_TRADING_DAY_REQUIRED":
            return outcome(base, "awaiting_prior_native_close", error.code, expected_session=error.evidence["expected"])
        raise

    receipt = completed["receipt"]
    details = {**base, "scheduled_close_at": close, "strategy": config["strategy_id"],
               "account_id": config["account_id"], "policy_id": policy_id, "policy_sha256": approval["policy_sha256"],
               "native_close": {"status": completed["status"],
                                **{k: receipt[k] for k in ("ledger_snapshot_id", "event_upper_seq", "recorded_at",
                                                          "previous_session_date", "previous_close_ledger_id")}}}
    try:
        report = batch.publish(state, source, run, day_key, cutoff, isolated=isolated,
                               native_as_of=max(cutoff, receipt["recorded_at"], key=instant))
    except ValueError as error:
        code = str(error)
        if code not in WAITING:
            raise
        return outcome(details, WAITING[code], code, daily_report=None, week=None)

    details["daily_report"] = {k: report[k] for k in ("receipt_id", "quote_cutoff", "registered_at", "revision",
                               "supersedes", "ledger_snapshot_id", "event_upper_seq")}
    details["daily_report"]["report_id"] = report["report"]["report_id"]
    monday = day - timedelta(days=day.weekday())
    reported_at = report["registered_at"]
    try:
        summary = managed_week.read(state, run, report["strategy"], monday, reported_at)
    except (ValueError, OSError, KeyError, TypeError, sqlite3.Error) as error:
        reason = getattr(error, "code", str(error))
        return outcome(details, "day_ready_week_unavailable", reason,
                       week={"date": monday.isoformat(), "reported_at": reported_at})
    week = {k: summary.get(k) for k in ("date", "status", "reported_at", "missing_sessions",
                                       "period_version", "source_ready_at_utc")}
    return outcome(details, "completed", week=week)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--source", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--session", type=date.fromisoformat, required=True)
    parser.add_argument("--quote-as-of", required=True, help="Fixed 05 valuation cutoff with time zone.")
    parser.add_argument("--isolated-batch-control", action="store_true")
    args = parser.parse_args()
    try:
        result = run_once(args.state_dir, args.run_id, args.session, args.source, args.quote_as_of,
                          isolated=args.isolated_batch_control)
    except (ValueError, OSError, TypeError, KeyError, sqlite3.Error) as error:
        result = outcome({"schema": SCHEMA}, "rejected", getattr(error, "code", str(error)))
    print(json.dumps(result, ensure_ascii=False, indent=2))
    status = result["status"]
    if status == "completed":
        return
    if status == "not_due" or status.startswith("awaiting_"):
        raise SystemExit(RETRY)
    raise SystemExit(2)


if __name__ == "__main__":
    main()
