"""Commit local inbox delivery for each verified 04 managed day or week version."""
from datetime import date, datetime, timedelta, timezone
from domains.t7_storage import STATE as PORTAL_STATE
from pathlib import Path
import sqlite3

from domains.user_config import managed_close as native
from performance import document, instant, require, timestamp

from . import admitted, managed_batch_close, managed_close, managed_week


CHANNEL = "portal_local_inbox"
KIND = "managed_close_notice"
STORE = "managed_close_inbox.sqlite3"
SCHEMA = "04.managed-close-local-notice.v1"
LATE_SCHEMA = "04.managed-close-local-late-notice.v1"
UNAVAILABLE = "MANAGED_LOCAL_INBOX_TEMPORARILY_UNAVAILABLE"
WEEK_RECONCILIATION = "MANAGED_WEEK_OPENING_NAV_CONTRACT_MISMATCH"
PERIODS = ("day", "week")
LOCAL = PORTAL_STATE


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
            return {"status": "pending", "source_run_id": key[0], "period": key[2], "date": key[3],
                    "version": version, "reason": "MANAGED_NOTICE_SOURCE_VERSION_CHANGED"}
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



def late_input(run, period, day):
    """Take the due clock from this approved run and its pinned exchange calendar."""
    registry = native.registry()
    approval = registry["runs"].get(run)
    if approval is None or "local_inbox_deadlines" not in approval:
        return None
    rule = approval["local_inbox_deadlines"]
    require(set(rule) == {"receipt_grace_minutes", "effective_at"}
            and type(rule["receipt_grace_minutes"]) is int and rule["receipt_grace_minutes"] >= 0,
            "MANAGED_NOTICE_DEADLINE_RULE_INVALID")
    authorized = approval.get("opening_admission", {}).get("authorized_at")
    require((approval["source_scope"] == native.CONTROL and authorized is None)
            or (authorized is not None and instant(authorized) <= instant(rule["effective_at"])),
            "MANAGED_NOTICE_DEADLINE_BEFORE_RUN_AUTHORITY")
    origin = registry["calendar"]
    baseline = approval["opening_baseline"]["session_date"]
    if period == "day":
        calendar = native.sessions(origin)
        if day <= baseline or day not in calendar:
            return None
        market_close = calendar[day]
    else:
        require(period == "week", "MANAGED_NOTICE_PERIOD_INVALID")
        monday = date.fromisoformat(day)
        authority = native.reference(origin["authority"])
        if not authority["start"] <= day <= (monday + timedelta(days=4)).isoformat() <= authority["end"]:
            return None
        _, _, sessions, _ = managed_week.covered_week(origin, monday)
        if sessions[-1]["date"] <= baseline:
            return None
        market_close = sessions[-1]["close_at"]
    due = timestamp((instant(market_close) + timedelta(minutes=rule["receipt_grace_minutes"])).isoformat())
    if instant(rule["effective_at"]) > instant(due):
        return None
    scope = managed_batch_close.CONTROL if approval["source_scope"] == native.CONTROL else managed_close.CURRENT
    return {"deadline_at": due, "session_close_at": market_close, "scope": scope,
            "deadline_policy_sha256": document([approval["policy_id"], approval["policy_sha256"], rule])[1]}


def observed_late(state, key, observed):
    run, strategy, period, day = key
    bounds = late_input(run, period, day)
    if bounds is None or instant(observed) < instant(bounds["deadline_at"]):
        return None
    if period == "day":
        try:
            existing = original(state, *key, observed)
        except ValueError as error:
            if str(error) != "MANAGED_CLOSE_NOT_REGISTERED":
                raise
            existing = None
        if existing is not None:
            return None
        row = managed_close.day_progress(state, run, strategy, day, observed)
        if row is None or row["reason"] not in {"managed_native_close_not_visible", "managed_daily_report_not_visible"}:
            return None
        missing = [day]
    else:
        row = managed_week.read(state, run, strategy, date.fromisoformat(day), observed)
        if row["status"] != "not_yet_reported":
            return None
        missing = row["missing_sessions"]
    identity = document([LATE_SCHEMA, list(key), bounds])[1]
    return {"schema": LATE_SCHEMA, "channel": CHANNEL, "source_run_id": run, "strategy": strategy,
            "period": period, "date": day, **bounds, "version": identity, "observed_at": observed,
            "reason": row["reason"], "missing_sessions": missing}


def register_late(state, key, observed, isolated):
    if late_input(key[0], key[2], key[3]) is None:
        return None
    store = repository(state)
    notice = observed_late(state, key, observed)
    if notice is None or observed_late(state, key, store.now()) is None:
        return None
    scope = managed_batch_close.CONTROL if isolated else managed_close.CURRENT
    require(notice["scope"] == scope and instant(observed) <= instant(store.now()),
            "MANAGED_NOTICE_LATE_SCOPE_OR_CLOCK")
    with store.transaction(write=True) as db:
        identity = notice["version"]
        previous = store.read_record(db, KIND, identity, required=False)
        if previous is not None:
            verify_receipt(state, previous, store.now())
            return {"status": "already_received", "receipt": previous}
        # A replay at an earlier cutoff cannot issue a new overdue alert after recovery.
        if observed_late(state, key, store.now()) is None:
            return None
        delivered = store.now()
        require(instant(observed) <= instant(delivered), "MANAGED_NOTICE_DELIVERY_CLOCK_REGRESSION")
        receipt = {"event_id": identity, "notice": notice, "delivered_at": delivered}
        store.put(db, KIND, identity, CHANNEL, receipt)
        return {"status": "received", "receipt": receipt}


def verify_receipt(state, row, now):
    item = row["notice"]
    key = (item["source_run_id"], item["strategy"], item["period"], item["date"])
    require(item["channel"] == CHANNEL, "MANAGED_NOTICE_RECEIPT_BINDING")
    if item["schema"] == LATE_SCHEMA:
        seen = item["observed_at"]
        require(row["event_id"] == item["version"], "MANAGED_NOTICE_RECEIPT_BINDING")
        bound = observed_late(state, key, seen)
    else:
        require(item["schema"] == SCHEMA and row["event_id"] == document(item)[1],
                "MANAGED_NOTICE_RECEIPT_BINDING")
        seen = item["report_available_at"]
        bound = original(state, *key, seen)
    require(instant(seen) <= instant(row["delivered_at"]) <= instant(now),
            "MANAGED_NOTICE_RECEIPT_BINDING")
    require(item == bound, "MANAGED_NOTICE_ORIGINAL_REPORT_CHANGED")


def deliver(state, sessions, *, isolated, observed_at=None):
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
    if observed_at is not None:
        observed = timestamp(observed_at)
        keys = set()
        for row in sessions:
            if not row.get("strategy"):
                continue
            day = date.fromisoformat(row["session_date"])
            run, strategy = row["source_run_id"], row["strategy"]
            if not row.get("daily_report"):
                keys.add((run, strategy, "day", day.isoformat()))
            monday = (day - timedelta(days=day.weekday())).isoformat()
            keys.add((run, strategy, "week", monday))
        for key in sorted(keys):
            if key in versions:
                continue
            try:
                receipt = register_late(state, key, observed, isolated)
                if receipt is not None:
                    outcomes.append(receipt)
            except (OSError, sqlite3.OperationalError):
                outcomes.append({"status": "pending", "source_run_id": key[0], "period": key[2],
                                 "date": key[3], "reason": UNAVAILABLE})
            except ValueError as error:
                if key[2] != "week" or getattr(error, "code", str(error)) != WEEK_RECONCILIATION:
                    raise
                outcomes.append({"status": "pending", "source_run_id": key[0], "period": key[2],
                                 "date": key[3], "reason": WEEK_RECONCILIATION})
    return outcomes


def inbox(state):
    store = repository(state)
    if not store.path.exists():
        return []
    with store.transaction() as db:
        rows = store.read_owner(db, KIND, CHANNEL)
    now = datetime.now(timezone.utc).isoformat()
    for row in rows:
        verify_receipt(state, row, now)
    return sorted(rows, key=lambda item: (instant(item["delivered_at"]), item["event_id"]), reverse=True)
