"""Commit local inbox delivery for each verified 04 managed day or week version."""
from datetime import date, datetime, timezone
from pathlib import Path
import sqlite3

from performance import document, instant, require

from . import admitted, managed_batch_close, managed_close, managed_week


CHANNEL = "portal_local_inbox"
KIND = "managed_close_notice"
STORE = "managed_close_inbox.sqlite3"
SCHEMA = "04.managed-close-local-notice.v1"
UNAVAILABLE = "MANAGED_LOCAL_INBOX_TEMPORARILY_UNAVAILABLE"
WEEK_RECONCILIATION = "MANAGED_WEEK_OPENING_NAV_CONTRACT_MISMATCH"
PERIODS = ("day", "week")
LOCAL = Path(__file__).resolve().parents[2] / "local"


def repository(state):
    return admitted.PortalHistory(admitted.managed_database(state, STORE))


def original(state, run, strategy, period, day, at):
    if period == "day":
        row = managed_close.read(state, run, strategy, day, at)
        if row is None or "report" not in row:
            return None
        report = row["report"]
        scope, version, available = row["scope"], row["receipt_id"], row["registered_at"]
        account, ledger, upper = row["account_id"], row["ledger_snapshot_id"], row["event_upper_seq"]
    else:
        require(period == "week", "MANAGED_NOTICE_PERIOD_INVALID")
        row = managed_week.read(state, run, strategy, date.fromisoformat(day), at)
        if row["phase"] != "ready":
            return None
        report, managed = row["original_report"], row["managed_week"]
        scope, account = managed["scope"], managed["account_id"]
        version, available = row["period_version"]["sha256"], row["source_ready_at_utc"]
        ledger, upper = row["ledger_snapshot_id"], row["ledger_event_upper_seq"]
    require(report["report_publisher"] == "04" and account == report["account_id"]
            and ledger == report["source_ledger_id"] and upper == report["event_upper_seq"]
            and instant(available) <= instant(at), "MANAGED_NOTICE_ORIGINAL_REPORT_BINDING")
    return {"schema": SCHEMA, "channel": CHANNEL, "source_run_id": run, "strategy": strategy,
            "period": period, "date": day, "scope": scope, "version": version,
            "report_id": report["report_id"], "report_sha256": document(report)[1],
            "report_available_at": available, "account_id": account,
            "ledger_snapshot_id": ledger, "ledger_event_upper_seq": upper}


def register(state, key, version, isolated):
    store = repository(state)
    with store.transaction(write=True) as db:
        at = store.now()
        notice = original(state, *key, at)
        if notice is None or notice["version"] != version:
            return {"status": "superseded", "period": key[2], "date": key[3]}
        scope = managed_batch_close.CONTROL if isolated else managed_close.CURRENT
        require(notice["scope"] == scope, "MANAGED_NOTICE_SOURCE_SCOPE_MISMATCH")
        event_id = document(notice)[1]
        old = store.read_record(db, KIND, event_id, required=False)
        if old is not None:
            require(old["notice"] == notice and old["event_id"] == event_id
                    and instant(notice["report_available_at"]) <= instant(old["delivered_at"]) <= instant(at),
                    "MANAGED_NOTICE_RECEIPT_BINDING")
            return {"status": "already_received", "receipt": old}
        delivered = store.now()
        require(instant(delivered) >= instant(at), "MANAGED_NOTICE_DELIVERY_CLOCK_REGRESSION")
        receipt = {"event_id": event_id, "notice": notice, "delivered_at": delivered}
        store.put(db, KIND, event_id, CHANNEL, receipt)
        return {"status": "received", "receipt": receipt}


def deliver(state, sessions, *, isolated):
    state = Path(state).absolute()
    require(state == state.resolve() and
            (managed_batch_close.isolated_folder(state) if isolated else state == LOCAL),
            "MANAGED_NOTICE_STATE_SCOPE_MISMATCH")
    versions = {}
    for session in sessions:
        report = session.get("daily_report")
        if not report:
            continue
        run, strategy = session["source_run_id"], session["strategy"]
        versions[run, strategy, "day", session["session_date"]] = report["receipt_id"], report["registered_at"]
        week = session.get("week")
        if week and week.get("status") == "ready":
            key = run, strategy, "week", week["date"]
            current = week["period_version"]
            previous = versions.get(key)
            if previous is None or instant(current["reported_at"]) > instant(previous[1]):
                versions[key] = current["sha256"], current["reported_at"]
    outcomes = []
    for key, (version, _) in versions.items():
        try:
            outcomes.append(register(state, key, version, isolated))
        except (OSError, sqlite3.OperationalError):
            reason = UNAVAILABLE
        except ValueError as error:
            if key[2] != "week" or getattr(error, "code", str(error)) != WEEK_RECONCILIATION:
                raise
            reason = WEEK_RECONCILIATION
        else:
            continue
        outcomes.append({"status": "pending", "source_run_id": key[0], "period": key[2],
                         "date": key[3], "version": version, "reason": reason})
    return outcomes


def inbox(state):
    store = repository(state)
    if not store.path.exists():
        return []
    with store.transaction() as db:
        rows = store.read_owner(db, KIND, CHANNEL)
    now = datetime.now(timezone.utc)
    for row in rows:
        item = row["notice"]
        require(row["event_id"] == document(item)[1] and item["channel"] == CHANNEL
                and instant(item["report_available_at"]) <= instant(row["delivered_at"]) <= now,
                "MANAGED_NOTICE_RECEIPT_BINDING")
        bound = original(state, item["source_run_id"], item["strategy"], item["period"], item["date"],
                         item["report_available_at"])
        require(item == bound, "MANAGED_NOTICE_ORIGINAL_REPORT_CHANGED")
    return sorted(rows, key=lambda item: (instant(item["delivered_at"]), item["event_id"]), reverse=True)
