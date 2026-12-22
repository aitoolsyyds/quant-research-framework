"""Watch the next authorized close using local official clocks and read-only original stores."""
import argparse
from datetime import date, datetime, timedelta, timezone
from hashlib import file_digest
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
PROJECT = LANES.parents[2]
ENGINE = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
LOCAL = ENGINE / "local"
STATE05 = LOCAL / "data_support"
SOURCE_ROOT = HERE.parent
sys.path[:0] = [str(ENGINE), str(SOURCE_ROOT)]
from domains.data_support import close_batches as quotes
from domains.historical_performance import managed_batch_close as official04
from domains.user_config import managed_close as official03


def need(condition, message):
    if not condition:
        raise ValueError(message)


def passively(event, args, allowed_status=None):
    if event == "sqlite3.connect":
        uri = urlsplit(str(args[0]))
        need(uri.scheme == "file" and parse_qs(uri.query).get("mode") == ["ro"], "REQUIRE_READ_ONLY_SQLITE_URI")
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        flags = args[2] or 0
        need(not (flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)),
             "WATCHER_REFUSED_WRITE")
    if event == "subprocess.Popen":
        need(allowed_status is not None and list(args[1]) == allowed_status and args[0] == allowed_status[0],
             "WATCHER_CAN_ONLY_SPAWN_FRESH_READ_ONLY_STATUS")
    if event in {"os.rename", "os.mkdir", "os.rmdir", "os.remove", "os.chmod", "os.link", "os.symlink",
                 "os.system", "socket.connect", "socket.bind"}:
        raise PermissionError("WATCHER_LOCAL_READ_ONLY:" + event)


def now():
    return datetime.now(timezone.utc)


def at(text):
    value = datetime.fromisoformat(text)
    need(value.tzinfo is not None and value.utcoffset() is not None, "REAL_TIMEZONE_REQUIRED")
    return value


def brief(path):
    with path.open("rb") as file:
        return {"path": str(path), "bytes": path.stat().st_size, "sha256": file_digest(file, "sha256").hexdigest()}


def query(func, *args, **kwargs):
    try:
        return {"status": "read", "result": func(*args, **kwargs)}
    except (ValueError, OSError, sqlite3.Error, KeyError) as error:
        return {"status": "rejected", "reason": getattr(error, "code", str(error))}


def pick(source, day, cutoff):
    result = {}
    for batch, row in source["batches"].items():
        if row["scope"] != quotes.ACTUAL or day not in row["dates"]:
            continue
        proof = query(quotes.source_payload, batch, cutoff)
        if proof["status"] == "read":
            obj = proof["result"]
            proof["result"] = {key: obj[key] for key in ("batch_id", "source_received_at",
                                                        "source_receipt_sha256", "response_sha256")}
            proof["result"]["session_rows"] = sorted(r["security_id"] for r in obj["rows"] if r["session_date"] == day)
        else:
            reason = proof["reason"]
            need(reason == "CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED", f"NATIVE_05_SOURCE_QUERY_FAILED: {reason}")
        result[batch] = proof
    return result


def visible_day(day, cutoff):
    result = query(quotes.valuation_marks, STATE05, day=day, as_of=cutoff)
    if result["status"] != "read":
        reason = result["reason"]
        need(reason == "CLOSE_BATCH_NOT_VISIBLE", f"NATIVE_05_VALUATION_QUERY_FAILED: {reason}")
        return result
    data = result["result"]
    fields = ("batch_id", "observed_at", "revision_source_received_at",
              "registered_at", "source_receipt_sha256", "mark_sha256")
    return {"status": "read", "rows": {key: {field: value[field] for field in fields}
                                      for key, value in sorted(data["provenance"].items())}}


def native03(registry, calendar, session, cutoff):
    approved = {run: row for run, row in registry["runs"].items() if row["source_scope"] == official03.CURRENT}
    snapshot = {}
    db_path = LOCAL / "policies.sqlite3"
    for run, row in approved.items():
        store = official03.replay.shared_store(db_path)
        def details():
            with store.transaction() as db:
                config, _, chain, settled = official03.context(store, db, run, row["policy_id"], row, calendar)
            index = list(calendar).index(session)
            previous_day = list(calendar)[index-1]
            previous = settled.get(previous_day)
            if previous is None and row["opening_baseline"]["session_date"] == previous_day:
                previous = chain[row["opening_baseline"]["event_upper_seq"]]
            todays = settled.get(session)
            lookup = query(official04.native_pair, LOCAL, run, session, cutoff, False)
            return {"policy_id": row["policy_id"], "same_book_run": run, "latest_ledger": chain[-1]["ledger_id"],
                    "previous_session": previous_day, "opening_previous_available": previous is not None,
                    "native_close_already_recorded": todays is not None,
                    "held_security_ids_before": sorted(previous["positions"]) if previous else None,
                    "held_security_ids_after": sorted(todays["positions"]) if todays else None,
                    "same_book_04_read_only_pair_gate": {key: value for key, value in lookup.items() if key != "result"}}
        snapshot[run] = query(details)
    return {"approved_count": len(approved), "read_back": snapshot,
            "status": "no_approved_run" if not approved else "actual_registry_rows_read_only",
            "canonical_registry": brief(official03.REGISTRY), "write_dispatch_attempted": False}


def check(session, required):
    observed = now()
    cutoff = observed.isoformat()
    registry = official03.registry()
    origin = registry["calendar"]
    calendar = official03.sessions(origin, include_previous=True)
    date_guard = official03.reference(origin["authority"])
    need(session in calendar and date_guard["start"] <= session <= date_guard["end"],
         "NO_CANONICAL_REGULAR_OR_EARLY_SESSION_FOR_REQUEST")
    schedule = official03.reference(origin["schedule"])
    row = next(r for r in schedule[origin["calendar_rows"]] if r["date"] == session)
    closing = at(calendar[session])
    opening = at(row["open_at"])
    ny = ZoneInfo(date_guard["timezone"])
    melbourne = ZoneInfo("Australia/Melbourne")
    source = quotes.authority()
    allowed = source["allowed_instruments"]
    required = set(required or allowed.values())
    need(required <= set(allowed.values()) and required, "REQUESTED_MARKS_OUTSIDE_CURRENT_LOCAL_LICENSE")
    proofs = pick(source, session, cutoff)
    current = visible_day(session, cutoff)
    available_ids = set(current.get("rows", {}))
    for key, val in current.get("rows", {}).items():
        need(at(val["observed_at"]) == closing <= at(val["revision_source_received_at"]) <= at(val["registered_at"]) <= observed,
             "ORIGINAL_MARK_PUBLISH_CLOCK_BAD:" + key)
    received_ids = {id_ for result in proofs.values() if result["status"] == "read"
                    for id_ in result["result"]["session_rows"]}
    if observed < closing:
        phase = "WAIT_OFFICIAL_MARKET_CLOSE"
    elif not proofs:
        phase = "WAIT_CANONICAL_05_AUTHORIZED_BATCH"
    elif not required <= received_ids:
        phase = "WAIT_ACTUAL_LICENSED_05_RECEIPT_OR_COVERAGE"
    elif not required <= available_ids:
        phase = "WAIT_NATIVE_05_REGISTRATION_OR_COVERAGE"
    else:
        phase = "ACTUAL_05_VALUATION_READY"
    latest_complete = max(day for day, close in calendar.items() if at(close) <= observed)
    last = visible_day(latest_complete, cutoff) if latest_complete != session else current
    return {
        "status": phase, "clock_source": "real UTC wall clock and original official cash calendar",
        "observed_at_utc": cutoff, "new_york_now": observed.astimezone(ny).isoformat(),
        "melbourne_now": observed.astimezone(melbourne).isoformat(),
        "session": {"date": session, "opening_utc": opening.isoformat(), "close_utc": closing.isoformat(),
                    "close_new_york": closing.astimezone(ny).isoformat(),
                    "close_melbourne": closing.astimezone(melbourne).isoformat(), "close_type": row["close_type"]},
        "05": {"local_source": source["source_id"], "authority": brief(quotes.AUTHORITY),
               "authority_expected_sha": quotes.AUTHORITY_SHA, "allowed_symbol_id": allowed,
               "price_basis": source["valuation_basis"], "actual_candidate_batch_proofs": proofs,
               "native_registered_session": current, "required_security_ids": sorted(required),
               "at_least_one_row_is_permitted_by_native_contract": True,
               "latest_already_closed_session": {"date": latest_complete, "native_05": last}},
        "03": native03(registry, calendar, session, cutoff), "04": {"publication_attempted": False},
        "broadcaster": {"broker_attempted": False, "notification_attempted": False, "external_fetch": False},
    }


def registered_boundaries():
    """Replay only timestamp boundaries that already occurred, with the actual supported receipt."""
    authority = quotes.authority()
    latest = max(day for spec in authority["batches"].values() if spec["scope"] == quotes.ACTUAL for day in spec["dates"])
    current = now().isoformat()
    visible = visible_day(latest, current)
    need(visible["status"] == "read" and visible["rows"], "NO_ACTUAL_PAST_RECEIPT_TO_PROBE")
    rows = visible["rows"]
    batches = {}
    for symbol, source in rows.items():
        received = at(source["revision_source_received_at"])
        closed, registered = at(source["observed_at"]), at(source["registered_at"])
        need(closed <= received <= registered <= now(), "ALL_BOUNDARIES_MUST_HAVE_ALREADY_HAPPENED")
        batch = source["batch_id"]
        if batch not in batches:
            minus_one = timedelta(microseconds=1)
            pre_receipt = query(quotes.source_payload, batch, (received-minus_one).isoformat())
            at_receipt = query(quotes.source_payload, batch, received.isoformat())
            pre_registration = query(quotes.read, STATE05, (registered-minus_one).isoformat(), False, batch=batch)
            at_registration = query(quotes.read, STATE05, registered.isoformat(), False, batch=batch)
            need(pre_receipt.get("reason") == "CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED"
                 and pre_registration.get("reason") == "CLOSE_BATCH_NOT_VISIBLE"
                 and at_receipt["status"] == at_registration["status"] == "read",
                 "REAL_RECEIPT_OR_REGISTRATION_BOUNDARY_NOT_REPRODUCED")
            at_close = query(quotes.read, STATE05, closed.isoformat(), False, batch=batch)
            batches[batch] = {"official_close_at": closed.isoformat(), "already_closed_clock_read": at_close.get("reason"),
                "before_actual_receipt": pre_receipt, "actual_source_receipt": received.isoformat(),
                "source_at_receipt": at_receipt["status"], "one_microsecond_before_actual_registration": pre_registration,
                "actual_registration": registered.isoformat(), "batch_at_registration": at_registration["status"]}
    quote_db = STATE05 / "quote_batches.sqlite3"
    with sqlite3.connect(quote_db.as_uri()+"?mode=ro", uri=True) as conn:
        check = conn.execute("PRAGMA quick_check").fetchall()
    need(check == [("ok",)], "EXISTING_05_SQLITE_INTEGRITY")
    return {"status": "ALREADY_OCCURRED_LOCAL_BOUNDARIES_CONFIRMED", "known_at": current,
            "session": latest, "batches": batches, "native_registered_rows": rows,
            "sqlite_read_only_path": str(quote_db), "no_future_query_time_used": True}


def watch(args):
    command = [sys.executable, "-I", "-B", str(Path(__file__).resolve()), "status", "--session", args.session]
    for security_id in args.required_security_id:
        command.extend(("--required-security-id", security_id))
    sys.addaudithook(lambda event, values: passively(event, values, allowed_status=command))
    while True:
        fresh = subprocess.run(command, capture_output=True, text=True, timeout=30)
        status = json.loads(fresh.stdout)
        waitable_catalog_update = status.get("reason") in {"CLOSE_BATCH_AUTHORITY_HASH_MISMATCH",
                                                           "MANAGED_CLOSE_AUTHORITY_HASH_MISMATCH"}
        if fresh.returncode not in (0, 75) and not waitable_catalog_update:
            print(json.dumps(status, indent=2, ensure_ascii=False))
            return fresh.returncode
        if fresh.returncode == 0 or now() >= args.until:
            if fresh.returncode != 0:
                status["watch_stopped_at_deadline"] = args.until.isoformat()
            print(json.dumps(status, indent=2, ensure_ascii=False))
            return fresh.returncode
        time.sleep(max(0, min(args.poll_seconds, (args.until-now()).total_seconds())))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    parser = cli.add_subparsers(dest="operation", required=True)
    for operation in ("status", "watch"):
        sub = parser.add_parser(operation)
        sub.add_argument("--session", required=True, type=lambda text: date.fromisoformat(text).isoformat())
        sub.add_argument("--required-security-id", action="append", default=[])
        if operation == "watch":
            sub.add_argument("--until", required=True, type=at)
            sub.add_argument("--poll-seconds", type=int, default=30, choices=range(1, 61), metavar="1-60")
    parser.add_parser("past-receipt-boundaries")
    args = cli.parse_args()
    if args.operation == "watch":
        return watch(args)
    sys.addaudithook(passively)
    if args.operation == "past-receipt-boundaries":
        print(json.dumps(registered_boundaries(), indent=2, ensure_ascii=False))
        return 0
    status = check(args.session, args.required_security_id)
    print(json.dumps(status, indent=2, ensure_ascii=False))
    return 0 if status["status"] == "ACTUAL_05_VALUATION_READY" else 75


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError, KeyError, sqlite3.Error, TypeError) as error:
        print(json.dumps({"status": "REJECTED", "reason": getattr(error, "code", str(error))}))
        sys.exit(2)
