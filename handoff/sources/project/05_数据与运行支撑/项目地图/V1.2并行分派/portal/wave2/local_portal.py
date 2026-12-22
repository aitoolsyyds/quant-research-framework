"""Persist cycle evaluations and deliver notifications to the project-local Portal inbox."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from functools import partial
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sqlite3
from urllib.parse import parse_qs, urlsplit

from close_cycle import CHANNEL, PortalHistory, build_state, document, instant, require, timestamp


SCHEMA = (
    """CREATE TABLE IF NOT EXISTS observations (
        sequence INTEGER PRIMARY KEY, run_id TEXT NOT NULL, week TEXT NOT NULL, as_of TEXT NOT NULL,
        body TEXT NOT NULL, digest TEXT NOT NULL, UNIQUE(run_id, week, as_of))""",
    """CREATE TABLE IF NOT EXISTS outbox (
        sequence INTEGER PRIMARY KEY, event_id TEXT UNIQUE NOT NULL, run_id TEXT NOT NULL,
        body TEXT NOT NULL, digest TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS inbox (
        event_id TEXT PRIMARY KEY REFERENCES outbox(event_id), delivered_at TEXT NOT NULL,
        body TEXT NOT NULL, digest TEXT NOT NULL)""",
)
METRICS = ("opening_nav", "closing_nav", "fees", "net_return_pct", "valuation_as_of", "event_upper_seq")


def current_time():
    return timestamp(datetime.now(timezone.utc).isoformat())


def pinned_bytes(path, digest):
    raw = Path(path).read_bytes()
    require(sha256(raw).hexdigest() == digest, "FILE_SHA256_MISMATCH")
    return raw


def checked(row):
    content = json.loads(row[0])
    require(document(content) == tuple(row), "LOCAL_JOURNAL_HASH_MISMATCH")
    return content


def periods(result):
    rows = {("session", row["key"]): row for row in result["sessions"]}
    rows[("weekly", result["weekly"]["key"])] = result["weekly"]
    return rows


def notices(state, previous, enabled):
    former = periods(previous) if previous else {}
    for (period, key), row in periods(state).items():
        previous_row = former.get((period, key), {})
        status = row["status"]
        if status == "ready" and previous_row.get("status") != "ready":
            change, event_version = f"{period}_ready", "once"
        elif status == "receipt_delayed":
            change, event_version = f"{period}_late", "once"
        elif status == "ready" and any(row[field] != previous_row[field] for field in METRICS):
            change, event_version = "correction", row["report_id"]
        else:
            continue
        if change not in enabled:
            continue
        event_id = document([state["scope"], state["account_id"], state["strategy_id"], state["run_id"],
                             period, key, change, event_version])[1]
        yield {"event_id": event_id, "run_id": state["run_id"], "scope": state["scope"],
               "configured_channel": CHANNEL, "kind": change, "period": period, "period_key": key,
               "evaluated_as_of": state["as_of"], "config_id": state["config_id"], "policy_id": state["policy_id"],
               "last_verified_at": state["last_verified_at"], "evidence": row}


class Journal:
    def __init__(self, path):
        self.path = Path(path).resolve()

    @contextmanager
    def connect(self, write=False):
        address = str(self.path) if write else self.path.as_uri() + "?mode=ro"
        with closing(sqlite3.connect(address, uri=not write)) as db, db:
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            if write:
                for ddl in SCHEMA:
                    db.execute(ddl)
            yield db

    @staticmethod
    def observations(db, run_id, week):
        return db.execute("SELECT body, digest FROM observations WHERE run_id=? AND week=? ORDER BY sequence DESC",
                          (run_id, week))

    def evaluate(self, state, enabled):
        if state["status"] != "evaluated":
            return {"status": state["status"], "state": state, "queued": []}
        with self.connect(write=True) as db:
            run_id, week = state["run_id"], state["week"]
            row = self.observations(db, run_id, week).fetchone()
            old = checked(row) if row else None
            if old and instant(state["as_of"]) <= instant(old["as_of"]):
                if state["as_of"] == old["as_of"]:
                    require(state == old, "EVALUATION_SAME_TIME_CONFLICT")
                    return {"status": "already_evaluated", "state": old, "queued": []}
                return {"status": "stale_evaluation", "queued": []}
            db.execute("INSERT INTO observations(run_id,week,as_of,body,digest) VALUES (?,?,?,?,?)",
                       (run_id, week, state["as_of"], *document(state)))
            queued = []
            for notice in notices(state, old, enabled):
                cursor = db.execute("INSERT INTO outbox(event_id,run_id,body,digest) VALUES (?,?,?,?) "
                                    "ON CONFLICT(event_id) DO NOTHING",
                                    (notice["event_id"], run_id, *document(notice)))
                if cursor.rowcount:
                    queued.append(notice["event_id"])
        return {"status": "evaluated", "state": state, "queued": queued}

    def state(self, run_id, week, at=None):
        with self.connect() as db:
            for row in self.observations(db, run_id, week):
                state = checked(row)
                if at is None or instant(state["as_of"]) <= instant(at):
                    return state
        return None

    def deliver(self, limit):
        require(limit > 0, "DELIVERY_LIMIT_INVALID")
        delivered = []
        with self.connect(write=True) as db:
            rows = db.execute("""SELECT o.body, o.digest FROM outbox o LEFT JOIN inbox i ON i.event_id=o.event_id
                                 WHERE i.event_id IS NULL ORDER BY o.sequence LIMIT ?""", (limit,)).fetchall()
            for row in rows:
                item = checked(row)
                require(item["configured_channel"] == CHANNEL, "LOCAL_DELIVERY_CHANNEL_REQUIRED")
                received_at = current_time()
                receipt = {"event_id": item["event_id"], "channel": CHANNEL, "status": "delivered_to_local_inbox",
                           "delivered_at": received_at, "notice_sha256": row[1]}
                db.execute("INSERT INTO inbox(event_id,delivered_at,body,digest) VALUES (?,?,?,?)",
                           (item["event_id"], received_at, *document(receipt)))
                delivered.append(receipt)
        return {"scope": CHANNEL, "delivered": delivered}

    def inbox(self, run_id):
        with self.connect() as db:
            rows = db.execute("""SELECT o.body, o.digest, i.body, i.digest
                                 FROM outbox o JOIN inbox i ON i.event_id=o.event_id
                                 WHERE o.run_id=? ORDER BY o.sequence""", (run_id,))
            messages = []
            for notice, notice_digest, receipt, receipt_digest in rows:
                contents, delivery = checked((notice, notice_digest)), checked((receipt, receipt_digest))
                require(contents["event_id"] == delivery["event_id"] and delivery["notice_sha256"] == notice_digest,
                        "LOCAL_DELIVERY_RECEIPT_MISMATCH")
                messages.append({"notice": contents, "receipt": delivery})
            pending, = db.execute("""SELECT COUNT(*) FROM outbox o LEFT JOIN inbox i ON i.event_id=o.event_id
                                     WHERE o.run_id=? AND i.event_id IS NULL""", (run_id,)).fetchone()
        return {"scope": CHANNEL, "pending": pending, "messages": messages}


def response(path, journal):
    url = urlsplit(path)
    query = parse_qs(url.query, strict_parsing=True)
    if url.path == "/api/wave2/state":
        state = journal.state(query["run_id"][0], query["week"][0], query.get("at", [None])[0])
        return (200, state) if state is not None else (404, {"error": "EVALUATION_NOT_FOUND"})
    if url.path == "/api/wave2/inbox":
        return 200, journal.inbox(query["run_id"][0])
    return 404, {"error": "UNKNOWN_ROUTE"}


class Handler(BaseHTTPRequestHandler):
    def __init__(self, *args, journal, **kwargs):
        self.journal = journal
        super().__init__(*args, **kwargs)

    def do_GET(self):
        try:
            status, body = response(self.path, self.journal)
        except (ValueError, KeyError) as error:
            integrity = str(error) in {"LOCAL_JOURNAL_HASH_MISMATCH", "LOCAL_DELIVERY_RECEIPT_MISMATCH"}
            status, body = (409, {"error": "JOURNAL_INTEGRITY_ERROR"}) if integrity else (400, {"error": "INVALID_QUERY"})
        except (OSError, sqlite3.Error):
            status, body = 503, {"error": "JOURNAL_UNAVAILABLE"}
        encoded = json.dumps(body, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--db", type=Path, required=True)
    commands = cli.add_subparsers(dest="command", required=True)
    evaluation = commands.add_parser("evaluate")
    evaluation.add_argument("--portal-db", type=Path, required=True)
    evaluation.add_argument("--portal-sha256", required=True)
    evaluation.add_argument("--policy", type=Path)
    evaluation.add_argument("--policy-sha256")
    evaluation.add_argument("--calendar", type=Path, required=True)
    evaluation.add_argument("--calendar-sha256", required=True)
    evaluation.add_argument("--week", required=True)
    evaluation.add_argument("--run-id", required=True)
    evaluation.add_argument("--as-of", required=True)
    delivery = commands.add_parser("deliver")
    delivery.add_argument("--limit", type=int, default=100)
    server = commands.add_parser("serve")
    server.add_argument("--port", type=int, default=0)
    args = cli.parse_args()
    journal = Journal(args.db)
    try:
        if args.command == "evaluate":
            src = args.portal_db.resolve()
            require(src != journal.path, "JOURNAL_MUST_BE_SEPARATE")
            require(not Path(str(src) + "-wal").exists() and not Path(str(src) + "-journal").exists(),
                    "PORTAL_SNAPSHOT_MUST_BE_SEALED")
            pinned_bytes(src, args.portal_sha256)
            require(bool(args.policy) == bool(args.policy_sha256), "POLICY_FILE_AND_HASH_REQUIRED_TOGETHER")
            policy = json.loads(pinned_bytes(args.policy, args.policy_sha256)) if args.policy else None
            calendar = json.loads(pinned_bytes(args.calendar, args.calendar_sha256))
            state = build_state(PortalHistory(src), args.run_id, policy, calendar, args.week, args.as_of)
            pinned_bytes(src, args.portal_sha256)
            result = journal.evaluate(state, policy["notices"] if policy and state["status"] == "evaluated" else [])
        elif args.command == "deliver":
            result = journal.deliver(args.limit)
        else:
            with ThreadingHTTPServer(("127.0.0.1", args.port), partial(Handler, journal=journal)) as http:
                print(f"http://127.0.0.1:{http.server_port}", flush=True)
                http.serve_forever()
            return
    except (ArithmeticError, KeyError, OSError, TypeError, ValueError, sqlite3.Error) as error:
        cli.exit(2, f"{error}\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
