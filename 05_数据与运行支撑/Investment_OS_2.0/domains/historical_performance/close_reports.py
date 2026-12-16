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
        fields = parse_qs(raw, keep_blank_values=True, strict_parsing=True, max_num_fields=7,
                          encoding="utf-8", errors="strict")
        required = {"strategy", "period", "date", "reported_at"}
        optional = {"managed_run", "expected_ledger_id", "expected_report_id"}
        if not required <= fields.keys() <= required | optional or any(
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
        if any(not DIGEST.fullmatch(values[name]) for name in values.keys() & optional):
            raise ValueError
        return result, values.get("managed_run"), values.get("expected_ledger_id"), values.get("expected_report_id")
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


def opening_execution(state, run, row, reported, *, include_fills=False):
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
        orders = event.get("opening_orders") if event.get("open_execution_policy") == managed_increment.OPEN_IOC else None
        fills = event.get("fills") if include_fills else None
        if (event["kind"] == managed_increment.EVENT_KIND and (orders or fills)
                and event["as_of"][:10] == row["session_date"]
                and instant(event["as_of"]) <= instant(event["recorded_at"]) <= visible_at):
            record = {"ledger_snapshot_id": identity, **{key: event[key] for key in (
                "event_upper_seq", "as_of", "recorded_at", "target_id")}}
            if orders:
                record.update(open_execution_policy=event["open_execution_policy"], opening_orders=orders)
            if fills:
                record["fills"] = fills
            visible.append(record)
    require(previous == row["ledger_snapshot_id"], "CLOSE_OPENING_EVENT_UPPER_BINDING")
    return visible


def opening_rejection(state, run, row, reported):
    """Expose a replay-verified 03 refusal visible by the original report's cutoff."""
    close = row.get("native_close_receipt") or {}
    if not close.get("previous_close_ledger_id"):
        return None
    from domains.user_config import managed_close as native, managed_increment, replay
    from . import managed_feedback

    cutoff = min(map(instant, (reported, row["registered_at"], close["recorded_at"])))
    store = replay.shared_store(state / "policies.sqlite3")
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        records = store.read_owner(db, managed_increment.RECEIPT_KIND, f"{run}/{row['session_date']}")
        if not any(instant(item["recorded_at"]) <= cutoff and item["risk"]["status"] == "rejected" for item in records):
            return None
        registry = native.registry()
        approval = registry["runs"].get(run)
        require(approval and approval["source_scope"] in {native.CURRENT, native.CONTROL}, "CLOSE_OPENING_RUN_NOT_APPROVED")
        previous, opened = managed_feedback.ledger_interval(db, run, row)
        require(opened is None, "CLOSE_OPENING_REJECTION_HAS_EXECUTION")
        receipt = managed_feedback.opening_receipt(store, db, registry, approval, row, previous, opened)
        require(instant(receipt["opening_at"]) <= instant(receipt["recorded_at"]) <= cutoff, "CLOSE_OPENING_REJECTION_CLOCK")
    risk = receipt["risk"]
    return {"status": "risk_rejected", "reason": risk["reason"], "security_id": risk["evidence"].get("security_id"),
            "as_of": receipt["opening_at"], "recorded_at": receipt["recorded_at"], "target_id": receipt["target_id"],
            "previous_ledger_id": receipt["previous_ledger_id"], "policy_id": receipt["policy_id"],
            "receipt_sha256": document(receipt)[1]}


def closing_portfolio(row, valuation):
    report = row["report"]
    require(valuation["event_upper_seq"] == row["event_upper_seq"] == report["event_upper_seq"]
            and valuation["as_of"] == report["valuation_as_of"]
            and row["cash"] == valuation["cash"] and row["fees_to_date"] == valuation["fees_to_date"]
            and {leg["instrument_id"]: leg["quantity"] for leg in valuation["positions"]} == row["positions"]
            and row["ledger_snapshot_id"] == report["source_ledger_id"]
            and row["account_id"] == report["account_id"], "CLOSE_PORTFOLIO_REPORT_BINDING")
    return {"run_id": row["source_run_id"], "account_id": row["account_id"], "scope": row["scope"],
            "strategy_id": row["strategy_id"], "policy_id": row["policy_id"], "policy_sha256": row["policy_sha256"],
            "report_id": report["report_id"], "ledger_snapshot_id": row["ledger_snapshot_id"],
            "ledger_snapshot_sha256": report["ledger_snapshot_sha256"], "event_upper_seq": row["event_upper_seq"],
            "valuation_as_of": valuation["as_of"], "currency": report["currency"],
            "cash": valuation["cash"], "nav": report["closing_nav"], "fees_to_date": valuation["fees_to_date"],
            "positions": [{"instrument_id": leg["instrument_id"], "quantity": leg["quantity"],
                           "mark": leg["mark"]["price"], "mark_as_of": leg["mark"]["as_of"]}
                          for leg in valuation["positions"]]}


def managed_day(state, run, strategy, day, reported, *, include_fills=False):
    from . import feedback, managed_close, managed_feedback

    date_text = day.isoformat()
    try:
        row = managed_close.read(state, run, strategy, date_text, reported, include_ending_valuation=True)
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
    ending_valuation = row.pop("ending_valuation", None)
    report = row["report"]
    payload = {**common, "status": "ready", "phase": "ready", "metrics": {k: report[k] for k in METRICS},
               "original_report": report, "valuation_as_of": report["valuation_as_of"],
               "valuation_basis": report["valuation_basis"], "ledger_snapshot_id": row["ledger_snapshot_id"],
               "ledger_event_upper_seq": row["event_upper_seq"], "managed_close": row}
    if ending_valuation is not None:
        payload["closing_portfolio"] = closing_portfolio(row, ending_valuation)
    execution = opening_execution(state, run, row, reported, include_fills=include_fills)
    if execution:
        payload["opening_execution"] = execution
    rejection = opening_rejection(state, run, row, reported)
    if rejection:
        payload["opening_rejection"] = rejection
    store = managed_feedback.ManagedReceiptStore(feedback.receipt_path(state))
    receipts = store.published_receipts(row, reported)
    if receipts:
        payload["research_feedback_receipts"] = receipts
    return payload


def get(handler, url, source):
    if source is None and "managed_run" not in parse_qs(url.query, keep_blank_values=True):
        return handler.send_json(404, {"error": "CLOSE_SOURCE_NOT_CONFIGURED"})
    try:
        if handler.headers.get_all("Host") != [f"127.0.0.1:{handler.server.server_port}"]:
            raise ReadError("INVALID_HOST", 400)
        args, run, expected_ledger, expected_report = parse(url.query)
        if run:
            strategy, period, day, reported = args
            if period == "week":
                from . import managed_week

                payload = managed_week.read(handler.state_dir, run, strategy, day, reported)
            else:
                payload = managed_day(handler.state_dir, run, strategy, day, reported)
        elif source is None:
            return handler.send_json(404, {"error": "CLOSE_SOURCE_NOT_CONFIGURED"})
        else:
            payload = view(source, *args)
        if ((expected_ledger and expected_ledger != payload.get("ledger_snapshot_id"))
                or (expected_report and expected_report != (payload.get("original_report") or {}).get("report_id"))):
            raise ReadError("CLOSE_REPORT_VERSION_MISMATCH", 409)
        return handler.send_json(200, payload)
    except ReadError as error:
        return handler.send_json(error.status, {"error": error.code})
    except ValueError as error:
        if str(error).startswith("MANAGED_WEEK_"):
            return handler.send_json(409, {"error": str(error)})
        return handler.send_json(409, {"error": "CLOSE_HISTORY_BINDING_INVALID"})
    except (OSError, KeyError, TypeError, sqlite3.Error):
        return handler.send_json(503, {"error": "CLOSE_HISTORY_UNAVAILABLE"})
