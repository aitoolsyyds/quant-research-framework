"""Read current managed close status and the separately archived market receipt."""
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
from zoneinfo import ZoneInfo

from .worker_status import clock


API = "/api/research-close-observation"
SESSION_DATE = "2026-12-07"
SESSION_LABEL = "行情接收与状态核查记录"
ROOT = Path(__file__).resolve().parents[2]
ARCHIVE = ROOT.parent / "项目地图/V1.2并行分派/portal/moderator_live_source_20261208"
RECEIPT_SHA = "e16bf3d07f9491b1eb68d15beb124ad7ae6a17f28bc47db2cb01d8146e866f81"
READBACK_SHA = "b951fcd1e26d91f9c6db6d9458458aa62f1ea2dd2b5e17ecdb7f9a0a9f5992cf"
REPORT_SOURCES = ROOT / "domains/historical_performance/managed_close_sources.json"


class ObservationError(ValueError):
    def __init__(self, status, code):
        self.status = status
        super().__init__(code)


def verified(path, digest):
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != digest:
        raise ObservationError(409, "CURRENT_CLOSE_OBSERVATION_BINDING_INVALID")
    return json.loads(raw)


def view(day, reported_at):
    if day != SESSION_DATE:
        raise ObservationError(404, "CURRENT_CLOSE_OBSERVATION_NOT_FOUND")
    at = clock(reported_at)
    if at > clock(datetime.now(timezone.utc).isoformat()):
        raise ObservationError(400, "CURRENT_CLOSE_OBSERVATION_FUTURE_CUTOFF")
    receipt = verified(ARCHIVE / "RECEIPT.json", RECEIPT_SHA)
    received = clock(receipt["response_received_at"])
    if at < received:
        raise ObservationError(404, "CURRENT_CLOSE_RECEIPT_NOT_YET_AVAILABLE")
    dates = [date.fromisoformat(row[1]).isoformat() for row in receipt["present_instruments_with_dates"]]
    if (receipt["status"] != "RECEIVED_FULL_PROBE" or receipt["orders"] != 0
            or receipt["rows_received"] != len(dates) or not dates.count(day)):
        raise ObservationError(409, "CURRENT_CLOSE_OBSERVATION_BINDING_INVALID")
    outcome = {
        "schema": "portal.current-close-observation.v1",
        "date": day, "reported_at": at,
        "quotes": {"status": "received", "received_at": received, "row_count": len(dates),
                   "session_row_count": dates.count(day), "session_count": len(set(dates)),
                   "provider_publication_known": receipt["provider_first_published_at"] is not None},
        "verified_close": None,
        "notifications": {"local_report_delivery": "unverified", "external_delivery": "disabled_in_portal"},
    }
    readback = verified(ARCHIVE / "readback/MANAGED_CLOSE_SOURCE_READBACK.json", READBACK_SHA)
    checked_at = clock(readback["at"])
    if at < checked_at:
        return outcome
    if (readback["source_receipt"]["sha256"] != RECEIPT_SHA
            or clock(readback["actual_local_response_at"]) != received
            or readback["trading_day_close_utc"][:10] != day
            or readback["native_current_close_refusal"]["reason"] != "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN"
            or readback["approved_current_run_count"] != 0 or readback["formal_reports"] != 0
            or readback["native_exit"] != 2):
        raise ObservationError(409, "CURRENT_CLOSE_OBSERVATION_BINDING_INVALID")
    from domains.user_config import managed_close as native

    try:
        registry_ref, registry = native.registry_binding()
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise ObservationError(409, "CURRENT_CLOSE_OBSERVATION_BINDING_INVALID") from error
    report_bytes = REPORT_SOURCES.read_bytes()
    if (registry_ref["sha256"] != readback["current_03_policy_registry"]["sha256"]
            or sha256(report_bytes).hexdigest() != readback["current_04_source_registry"]["sha256"]):
        outcome["verification_changed"] = True
        return outcome
    if registry["runs"] or json.loads(report_bytes)["current_sources"]:
        raise ObservationError(409, "CURRENT_CLOSE_OBSERVATION_BINDING_INVALID")
    outcome["verified_close"] = {
        "observed_at": checked_at, "market_close_at": clock(readback["trading_day_close_utc"]),
        "run_status": "no_approved_run", "report_status": "no_publishable_report",
    }
    outcome["notifications"]["local_report_delivery"] = "no_report_to_deliver"
    return outcome


def market_receipt(state, day, at, calendar, authority):
    from domains.data_support import close_batches
    from performance import instant

    if day not in calendar and not authority["start"] <= day <= authority["end"]:
        raise ObservationError(404, "CURRENT_CLOSE_OBSERVATION_NOT_FOUND")
    close = calendar.get(day)
    summary = {"date": day, "market_close_at": close}
    if close is None:
        return {**summary, "status": "non_trading_session"}
    if instant(at) < instant(close):
        return {**summary, "status": "awaiting_market_close"}

    status_for_missing = {**summary, "status": "awaiting_registered_05_receipt"}
    store = state / "data_support"
    if not store.exists():
        return status_for_missing
    try:
        received = close_batches.read(store, at, False, day=day)
    except ValueError as error:
        if str(error) == "CLOSE_BATCH_NOT_VISIBLE":
            return status_for_missing
        raise ObservationError(409, "CURRENT_CLOSE_OBSERVATION_BINDING_INVALID") from error
    rows = received["revisions"]
    return {**summary, "status": "received", "row_count": len(rows), "session_row_count": len(rows),
            "session_count": 1, "received_at": max((row["revision_source_received_at"] for row in rows), key=instant),
            "registered_at": max((row["registered_at"] for row in rows), key=instant),
            "provider_publication_known": False}


def session_receipt(state, day, reported_at):
    from domains.user_config import managed_close as native

    at = clock(reported_at)
    if at > clock(datetime.now(timezone.utc).isoformat()):
        raise ObservationError(400, "CURRENT_CLOSE_OBSERVATION_FUTURE_CUTOFF")
    origin = native.registry()["calendar"]
    calendar = native.sessions(origin, include_previous=True)
    authority = native.reference(origin["authority"])
    return {"schema": "portal.current-close-observation.v1", "date": day, "reported_at": at,
            "quotes": market_receipt(state, day, at, calendar, authority), "verified_close": None,
            "notifications": {"local_report_delivery": "unverified", "external_delivery": "disabled_in_portal"}}


def pending_run_setup(state, reported):
    from domains.user_config import opening_draft, replay

    try:
        store = replay.shared_store(state / "policies.sqlite3")
        with store.transaction() as db:
            replay.verify_namespace(store, db)
            drafts = {}
            for scope in opening_draft.SCOPES:
                versions = store.scope_records(db, scope)
                policy = store.state_for(versions, scope, reported)["effective"]
                if policy is not None and policy["currency"] == "USD":
                    drafts[scope] = opening_draft.binding_status(store, db, scope, reported, versions, policy)
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error):
        configuration_status = "unavailable"
        drafts = {}
    else:
        configuration_status = "effective" if drafts else "missing_effective_usd"
    return {"approval_status": "missing_current_run_approval",
            "configuration_status": configuration_status, "effective_usd_scopes": list(drafts),
            "opening_draft_status": drafts,
            "opening_input": "previous_session_settlement_of_same_run"}


def next_opening_window(origin, calendar, now):
    from domains.user_config.managed_open_sources import session_times
    from performance import instant

    if origin["calendar_rows"] != "cash_core_sessions":
        return None
    future = (session for session, close in calendar.items() if instant(close) > now)
    baseline, first = next(future, None), next(future, None)
    if first is None:
        return None
    try:
        opens_at, _ = session_times(origin, first)
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return {"baseline_session": baseline, "baseline_close_at": calendar[baseline],
            "first_session": first, "first_open_at": opens_at, "first_close_at": calendar[first]}


def current(state):
    from domains.user_config import managed_close as native
    from performance import instant
    from .close_reports import ReadError, managed_day

    now = datetime.now(timezone.utc)
    reported = clock(now.isoformat())
    registry = native.registry()
    origin = registry["calendar"]
    authority = native.reference(origin["authority"])
    ongoing_day = now.astimezone(ZoneInfo(authority["timezone"])).date().isoformat()
    result = {"reported_at": reported, "date": None, "market_close_at": None, "runs": []}
    if not authority["start"] <= ongoing_day <= authority["end"]:
        return {**result, "status": "calendar_not_covered"}
    calendar = native.sessions(origin)

    def market_summary(day):
        try:
            return market_receipt(state, day, reported, calendar, authority)
        except (ObservationError, OSError, sqlite3.Error):
            return {"date": day, "market_close_at": calendar.get(day), "status": "unavailable"}

    market = market_summary(ongoing_day)
    result["market_session"] = market
    approved = [(run, approval) for run, approval in sorted(registry["runs"].items())
                if approval["source_scope"] == native.CURRENT]
    setup = {} if approved else {"run_setup": pending_run_setup(state, reported),
                                 "next_opening_window": next_opening_window(origin, calendar, now)}
    last = next((day for day in reversed(calendar) if instant(calendar[day]) <= now), None)
    if last is None:
        return {**result, "status": "awaiting_market_close", **setup}
    day = date.fromisoformat(last)
    week = (day - timedelta(days=day.weekday())).isoformat()
    calendar_with_anchor = native.sessions(origin, include_previous=True)
    rows = []
    for run, approval in approved:
        if last <= approval["opening_baseline"]["session_date"]:
            continue
        strategy = None
        try:
            store = native.replay.shared_store(state / "policies.sqlite3")
            with store.transaction() as db:
                config, _, _, _ = native.context(store, db, run, approval["policy_id"], approval, calendar_with_anchor)
            strategy = config["strategy_id"]
            report = managed_day(state, run, strategy, day, reported)
            status = "ready" if report["phase"] == "ready" else report.get("reason", "managed_daily_report_not_visible")
        except (ReadError, OSError, ValueError, KeyError, TypeError, sqlite3.Error):
            status = "run_unavailable"
        rows.append({"run_id": run, "strategy": strategy, "status": status})
    last_quotes = market if last == ongoing_day else market_summary(last)
    result.update(date=last, week=week, market_close_at=calendar[last], runs=rows, last_closed_quotes=last_quotes)
    if rows:
        return {**result, "status": "runs_available"}
    if approved:
        return {**result, "status": "approved_awaiting_first_close"}
    return {**result, "status": "no_approved_run", **setup}


def get(handler, url):
    from domains.user_config.routes import parse_query

    if handler.headers.get_all("Host") != [f"127.0.0.1:{handler.server.server_port}"]:
        return handler.send_json(400, {"error": "INVALID_HOST"})
    try:
        fields = parse_query(url.query, {"date", "reported_at", "view"})
        live = fields == {"view": "current"}
        if not live:
            if set(fields) != {"date", "reported_at"} or date.fromisoformat(fields["date"]).isoformat() != fields["date"]:
                raise ValueError
            day, reported = fields["date"], clock(fields["reported_at"])
    except (ValueError, OverflowError):
        return handler.send_json(400, {"error": "INVALID_CURRENT_CLOSE_OBSERVATION_QUERY"})
    try:
        if live:
            result = current(handler.state_dir)
        else:
            result = view(day, reported) if day == SESSION_DATE else session_receipt(handler.state_dir, day, reported)
    except ObservationError as error:
        return handler.send_json(error.status, {"error": str(error)})
    except (ValueError, OSError, KeyError, TypeError, OverflowError, sqlite3.Error):
        return handler.send_json(503, {"error": "CURRENT_CLOSE_OBSERVATION_UNAVAILABLE"})
    return handler.send_json(200, result)
