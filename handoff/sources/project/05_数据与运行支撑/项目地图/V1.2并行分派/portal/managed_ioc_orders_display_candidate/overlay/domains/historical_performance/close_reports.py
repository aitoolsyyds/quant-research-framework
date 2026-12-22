"""Read as-of close checkpoints against the existing historical 04 report binding."""
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path
import json
import re
import sqlite3
from urllib.parse import parse_qs

from . import data as research
from performance import document, instant, require

API = "/api/research-close"
SCHEMA = "04.research-close-read.v1"
SECTION = "nyse_close_week_one_shot_v1"
PROJECT = research.MAP.resolve().parents[1]
METRICS = ("opening_nav", "closing_nav", "net_return_pct", "fees")
DIGEST = re.compile(r"[0-9a-f]{64}")
UTC_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")


class ReadError(ValueError):
    def __init__(self, code, status):
        super().__init__(code)
        self.code, self.status = code, status


def parse(raw):
    try:
        fields = parse_qs(raw, keep_blank_values=True, strict_parsing=True, max_num_fields=5,
                          encoding="utf-8", errors="strict")
        required = {"strategy", "period", "date", "reported_at"}
        if set(fields) not in (required, required | {"managed_run"}) or any(
                len(values) != 1 or not values[0] for values in fields.values()):
            raise ValueError
        values = {name: contents[0] for name, contents in fields.items()}
        if values["period"] not in ("day", "week") or not UTC_DATE.fullmatch(values["date"]):
            raise ValueError
        day = date.fromisoformat(values["date"])
        if values["period"] == "week" and day.weekday() != 0:
            raise ValueError
        if "T" not in values["reported_at"] or len(values["reported_at"]) > 48:
            raise ValueError
        result = values["strategy"], values["period"], day, research.timestamp(values["reported_at"])
        if "managed_run" not in values:
            return result
        if not DIGEST.fullmatch(values["managed_run"]):
            raise ValueError
        return (*result, values["managed_run"])
    except (ValueError, OverflowError, UnicodeError) as error:
        raise ReadError("INVALID_CLOSE_QUERY", 400) from error


def manifest(path):
    value = json.loads(Path(path).read_bytes())
    research.require(value["schema"] == SCHEMA and value["window"] == research.DEFAULT_WINDOW,
                     "CLOSE_MANIFEST_SCOPE_UNSUPPORTED")
    db = (PROJECT / value["checkpoint_db"]["path"]).resolve()
    research.require(db.is_relative_to(PROJECT) and db.suffix == ".sqlite3"
                     and DIGEST.fullmatch(value["checkpoint_db"]["sha256"]), "CLOSE_SOURCE_PATH_INVALID")
    return value, db


def seal(path, expected):
    research.require(not any(Path(str(path) + suffix).exists() for suffix in ("-wal", "-journal", "-shm"))
                     and research.file_sha256(path) == expected, "SEALED_CLOSE_CHECKPOINT_CHANGED")


def linked_report(entry, reported_at):
    entry.check_source()
    store = research.PortalHistory(entry.db)
    history = store.history(entry.run_id)
    entry.check_source()
    run, report, publish = (history[field] for field in ("run", "performance", "original_publication"))
    ledger = history["original_ledger"]
    research.require(run["run_id"] == entry.run_id and run["run_kind"] == "historical_replay"
                     and report["scope"] == "historical_research_only"
                     and publish["report_id"] == report["report_id"] and publish["availability_clock"] == "wall_clock_utc"
                     and report["source_ledger_sha256"] == document(ledger)[1]
                     and history["config"]["config_id"] == run["config_id"]
                     and document(history["config"])[1] == run["config_sha256"], "CLOSE_ORIGINAL_REPORT_BINDING")
    seen = research.instant(publish["feedback_available_at"]) <= research.instant(reported_at)
    view = ({
        "run_id": entry.run_id, "config_id": run["config_id"], "config_sha256": run["config_sha256"],
        "report_id": report["report_id"], "source_ledger_id": report["source_ledger_id"],
        "ledger_snapshot_sha256": report["ledger_snapshot_sha256"],
        "currency": report["currency"],
        "report_available_at": publish["feedback_available_at"], "valuation_basis": report["valuation_basis"],
        "valuation_as_of": report["valuation_as_of"],
    } if seen else None)
    return history, view


def selection(calendar, day, period):
    monday = (day - timedelta(days=day.weekday())).isoformat()
    if monday not in calendar:
        raise ReadError("CLOSE_PERIOD_NOT_COVERED", 404)
    row = calendar[monday]
    if period == "day" and day.isoformat() not in row["sessions"]:
        for closed in row["holidays"]:
            if closed["date"] == day.isoformat():
                return monday, closed["reason"]
        if day.isoformat() in row["weekend"]:
            return monday, "weekend"
        raise ReadError("CLOSE_PERIOD_NOT_COVERED", 404)
    return monday, None


def snapshots(db_path, expected, entry, selected_week, history, calendar, cutoff):
    seal(db_path, expected)
    visible = []
    original = history["performance"]
    run = history["run"]
    last_at = None
    with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        for seq, as_of, body, digest in db.execute(
                """SELECT sequence,as_of,body,digest FROM observations WHERE run_id=? AND week=?
                   ORDER BY sequence""", (entry.run_id, selected_week)):
            state = json.loads(body)
            at = research.instant(as_of)
            research.require(last_at is None or last_at < at, "CLOSE_CHECKPOINT_TIME_REGRESSION")
            last_at = at
            if at > cutoff:
                break
            research.require(document(state) == (body, digest) and state["as_of"] == state["last_verified_at"] == as_of
                             and research.instant(state["market_cutoff_utc"]) <= at
                             and research.instant(history["original_publication"]["feedback_available_at"]) <= at,
                             "CLOSE_CHECKPOINT_HASH_OR_CLOCK")
            research.require((state["run_id"], state["account_id"], state["strategy_id"], state["config_id"])
                             == (entry.run_id, run["account_id"], run["strategy_id"], run["config_id"])
                             and state["strategy"] == entry.key and state["scope"] == "historical_research_only"
                             and state["policy_id"] == SECTION and state["week"] == selected_week
                             and state["weekly"]["key"] == selected_week
                             and [row["key"] for row in state["sessions"]] == calendar["sessions"]
                             and state["weekly"]["holidays"] == calendar["holidays"]
                             and state["weekly"]["weekend"] == calendar["weekend"]
                             and all(row["report_id"] == original["report_id"] for row in
                                     [state["weekly"], *state["sessions"]]), "CLOSE_CHECKPOINT_ORIGINAL_REPORT_MISMATCH")
            source_events = history["original_ledger"]["events"]
            for session in state["sessions"]:
                if session["status"] != "ready":
                    continue
                source_seq = session["event_upper_seq"]
                research.require(type(source_seq) is int and 0 <= source_seq < len(source_events)
                                 and source_events[source_seq]["ledger_id"] == session["last_ledger_snapshot_id"]
                                 and research.instant(source_events[source_seq]["as_of"])
                                 <= research.instant(session["valuation_as_of"]) <= research.instant(state["market_cutoff_utc"])
                                 and research.instant(session["source_ready_at_utc"]) <= at, "CLOSE_SOURCE_EVENT_BINDING")
            if state["weekly"]["status"] == "ready":
                last_session = state["sessions"][-1]
                research.require(all(row["status"] == "ready" for row in state["sessions"])
                                 and all(state["weekly"][key] == last_session[key] for key in
                                         ("closing_nav", "event_upper_seq", "valuation_as_of")), "CLOSE_WEEK_BINDING")
            visible.append((seq, as_of, digest, state))
    seal(db_path, expected)
    return visible


def period_view(visible, period, day):
    timeline = []
    for seq, at, digest, state in visible:
        point = state["weekly"] if period == "week" else next(row for row in state["sessions"] if row["key"] == day)
        status = point["status"]
        research.require(status in {"pending_close", "awaiting_receipt", "receipt_delayed", "ready"},
                         "CLOSE_CHECKPOINT_STATUS_UNKNOWN")
        phase = {"pending_close": "pending", "awaiting_receipt": "pending",
                 "receipt_delayed": "overdue", "ready": "ready"}[status]
        if status == "ready" and any(old["phase"] in {"overdue", "backfilled"} for old in timeline):
            phase = "backfilled"
        version = {"sequence": seq, "reported_at": at, "sha256": digest, "market_cutoff_utc": state["market_cutoff_utc"]}
        visible_at = point.get("source_ready_at_utc")
        valuation = point.get("valuation_as_of")
        metric = {key: point[key] for key in METRICS} if status == "ready" else None
        closing_snapshot = point.get("last_ledger_snapshot_id")
        if period == "week" and metric is not None:
            closing_snapshot = state["sessions"][-1]["last_ledger_snapshot_id"]
        summary = {"status": status, "phase": phase, "receipt_due_at": point["receipt_due_at"], "metrics": metric,
                   "reason": point.get("reason"), "source_ready_at_utc": visible_at, "valuation_as_of": valuation,
                   "valuation_basis": "split_normalized_daily_close" if metric is not None else None,
                   "missing_sessions": point.get("missing_sessions", []), "missing_quote_keys": point.get("missing_quote_keys"),
                   "ledger_event_upper_seq": point.get("event_upper_seq"),
                   "ledger_snapshot_id": closing_snapshot}
        if not timeline or timeline[-1]["summary"] != summary:
            timeline.append({"phase": phase, "version": version, "summary": summary})
    if not timeline:
        return {"status": "not_yet_reported", "phase": "pending", "metrics": None, "checkpoint": None, "timeline": []}
    seq, at, digest, state = visible[-1]
    last_checkpoint = {"sequence": seq, "reported_at": at, "sha256": digest, "market_cutoff_utc": state["market_cutoff_utc"]}
    return {**timeline[-1]["summary"], "checkpoint": last_checkpoint, "period_version": timeline[-1]["version"],
            "timeline": timeline}


def view(source, strategy, period, day, reported):
    index, db = manifest(source)
    calendars = index["weeks"]
    monday, reason = selection(calendars, day, period)
    entries = research.sources()
    if strategy not in entries:
        raise ReadError("CLOSE_STRATEGY_NOT_COVERED", 404)
    entry = entries[strategy]
    history, original = linked_report(entry, reported)
    visible = snapshots(db, index["checkpoint_db"]["sha256"], entry, monday, history,
                        calendars[monday], research.instant(reported))
    reported_view = ({"status": "non_trading_day", "phase": "non_trading_day", "reason": reason, "metrics": None,
                      "checkpoint": None, "timeline": []} if reason else period_view(visible, period, day.isoformat()))
    return {"schema": SCHEMA, "window": research.DEFAULT_WINDOW, "strategy": strategy, "period": period,
            "date": day.isoformat(), "week": monday, "reported_at": reported, "original_report": original,
            "checkpoint_db_sha256": index["checkpoint_db"]["sha256"], **reported_view}


def opening_execution(state, run, row, reported):
    """Project 03 opening orders from the immutable interval of this published 04 revision."""
    close = row.get("native_close_receipt") or {}
    previous = close.get("previous_close_ledger_id")
    if not previous:
        return []
    from domains.user_config import managed_increment, replay

    report = row["report"]
    first = report["valuations"][0]["event_upper_seq"]
    last = row["event_upper_seq"]
    require(type(first) is int and type(last) is int and 0 <= first < last
            and close["run_id"] == run and close["event_upper_seq"] == last
            and close["ledger_snapshot_id"] == row["ledger_snapshot_id"], "CLOSE_OPENING_LEDGER_SCOPE")
    visible_at = min(map(instant, (reported, row["registered_at"], close["recorded_at"])))
    store = replay.shared_store(state / "policies.sqlite3")
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        events = db.execute("SELECT seq,snapshot FROM portfolio_events WHERE run_id=? AND seq>? AND seq<=? ORDER BY seq",
                            (run, first, last)).fetchall()
    require(len(events) == last - first, "CLOSE_OPENING_EVENT_INTERVAL")
    visible = []
    for expected, (seq, body) in enumerate(events, first + 1):
        event = json.loads(body)
        identity = event.pop("ledger_id")
        require(seq == expected == event["event_upper_seq"] and event["previous_ledger_id"] == previous
                and identity == replay.engine.hash_body(event), "CLOSE_OPENING_EVENT_BINDING")
        previous = identity
        if (event["kind"] == managed_increment.EVENT_KIND
                and event.get("open_execution_policy") == managed_increment.OPEN_IOC
                and event.get("opening_orders") and event["as_of"][:10] == row["session_date"]
                and instant(event["as_of"]) <= instant(event["recorded_at"]) <= visible_at):
            visible.append({"ledger_snapshot_id": identity, **{key: event[key] for key in (
                "event_upper_seq", "as_of", "recorded_at", "target_id", "open_execution_policy", "opening_orders",
            )}})
    require(previous == row["ledger_snapshot_id"], "CLOSE_OPENING_EVENT_UPPER_BINDING")
    return visible


def managed_day(state, run, strategy, day, reported):
    from . import managed_close

    date_text = day.isoformat()
    try:
        row = managed_close.read(state, run, strategy, date_text, reported)
    except ValueError as error:
        if str(error) != "MANAGED_CLOSE_NOT_REGISTERED":
            raise
        row = None
    common = {"strategy": strategy, "period": "day", "date": date_text, "reported_at": reported}
    if row is None or "report" not in row:
        progress = managed_close.day_progress(state, run, strategy, date_text, reported)
        if row is None and progress is None:
            raise ReadError("MANAGED_CLOSE_NOT_REGISTERED", 404)
        return {**common, **(progress or row)}
    report = row["report"]
    payload = {**common, "status": "ready", "phase": "ready", "metrics": {k: report[k] for k in METRICS},
               "original_report": report, "valuation_as_of": report["valuation_as_of"],
               "valuation_basis": report["valuation_basis"], "ledger_snapshot_id": row["ledger_snapshot_id"],
               "ledger_event_upper_seq": row["event_upper_seq"], "managed_close": row}
    execution = opening_execution(state, run, row, reported)
    if execution:
        payload["opening_execution"] = execution
    return payload


def get(handler, url, source):
    if source is None and "managed_run" not in parse_qs(url.query, keep_blank_values=True):
        return handler.send_json(404, {"error": "CLOSE_SOURCE_NOT_CONFIGURED"})
    try:
        if handler.headers.get_all("Host") != [f"127.0.0.1:{handler.server.server_port}"]:
            raise ReadError("INVALID_HOST", 400)
        args = parse(url.query)
        if len(args) == 5:
            strategy, period, day, reported, run = args
            if period == "week":
                from . import managed_week

                return handler.send_json(200, managed_week.read(handler.state_dir, run, strategy, day, reported))
            return handler.send_json(200, managed_day(handler.state_dir, run, strategy, day, reported))
        if source is None:
            return handler.send_json(404, {"error": "CLOSE_SOURCE_NOT_CONFIGURED"})
        return handler.send_json(200, view(source, *args))
    except ReadError as error:
        return handler.send_json(error.status, {"error": error.code})
    except ValueError as error:
        if str(error).startswith("MANAGED_WEEK_"):
            return handler.send_json(409, {"error": str(error)})
        return handler.send_json(409, {"error": "CLOSE_HISTORY_BINDING_INVALID"})
    except (OSError, KeyError, TypeError, sqlite3.Error):
        return handler.send_json(503, {"error": "CLOSE_HISTORY_UNAVAILABLE"})
