"""One-shot relay and bounded loopback receiver for the accepted Wave 12 local outbox."""
import argparse
from contextlib import closing
from hashlib import sha256
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import re
import sqlite3
import sys
from time import monotonic

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
sys.path[:0] = [str(LANES / "portal/wave2"), str(LANES / "portal")]
from local_portal import CHANNEL, Journal, checked, current_time, document

SOURCE = HERE.parent / "wave12/canonical_state/close.sqlite3"
SOURCE_SHA = "feb8be21b706b63e1e175200b0d806229e7bd8d467e5d9490458bc1aeaf7c605"
RUN_ID = "65f8508ca5320638648948ecb629eb9aa8c59f70e7fb0dfadec8a2c04b57742b"
PATH = "/api/research-close-local-inbox"
HEX = re.compile(r"[0-9a-f]{64}")
FIELDS = {"event_id", "notice_sha256"}
KINDS = {"session_ready", "session_late", "weekly_ready", "weekly_late"}
HOST = "127.0.0.1"


class DeliveryError(ValueError):
    def __init__(self, code, status=409):
        super().__init__(code)
        self.status = status


def need(ok, code, status=409):
    if not ok:
        raise DeliveryError(code, status)


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def destination(path):
    path = path.absolute()
    resolved = path.resolve()
    need(resolved != HERE and resolved.is_relative_to(HERE) and not path.is_symlink(),
         "RECEIVER_DATABASE_MUST_BE_IN_WAVE13")
    for item in (resolved, *(resolved.with_name(resolved.name + suffix) for suffix in ("-journal", "-wal", "-shm"))):
        need(not item.is_symlink() and (not item.exists() or item.is_file() and item.stat().st_nlink == 1),
             "RECEIVER_DATABASE_MUST_HAVE_SINGLE_LOCAL_OWNER")
    return resolved


def approved_outbox():
    def verify_seal():
        need(digest(SOURCE) == SOURCE_SHA and not any(
            SOURCE.with_name(SOURCE.name + extension).exists() for extension in ("-journal", "-wal", "-shm")
        ), "WAVE12_SOURCE_SEAL_CHANGED")

    verify_seal()
    with closing(sqlite3.connect(SOURCE.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        rows = db.execute("SELECT sequence,event_id,run_id,body,digest FROM outbox ORDER BY sequence").fetchall()
        need(len(rows) == 33 and db.execute("SELECT COUNT(*) FROM inbox").fetchone()[0] == 0,
             "WAVE12_ORIGINAL_PENDING_CONTRACT_CHANGED")
        for sequence, key, run_id, body, seal in rows:
            item = checked((body, seal))
            need(run_id == item["run_id"] == RUN_ID and key == item["event_id"]
                 and item["kind"] in KINDS and item["configured_channel"] == CHANNEL
                 and item["scope"] == "historical_research_only", "WAVE12_NOTICE_BINDING_CHANGED")
    verify_seal()
    return rows


def bind(path, initialize=False):
    journal = Journal(destination(path))
    approved = approved_outbox()
    with journal.connect(write=initialize) as db:
        if initialize:
            db.execute("""CREATE TABLE IF NOT EXISTS relay_source
                        (singleton INTEGER PRIMARY KEY CHECK(singleton=1), source_sha256 TEXT NOT NULL)""")
        source = db.execute("SELECT source_sha256 FROM relay_source WHERE singleton=1").fetchone()
        if source is None and initialize:
            need(db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 0 and
                 db.execute("SELECT COUNT(*) FROM inbox").fetchone()[0] == 0, "UNBOUND_RECEIVER_NOT_EMPTY")
            db.executemany("INSERT INTO outbox(sequence,event_id,run_id,body,digest) VALUES (?,?,?,?,?)", approved)
            db.execute("INSERT INTO relay_source VALUES (1,?)", (SOURCE_SHA,))
            source = (SOURCE_SHA,)
        need(source == (SOURCE_SHA,), "RECEIVER_SOURCE_PIN_MISMATCH")
        need(db.execute("SELECT sequence,event_id,run_id,body,digest FROM outbox ORDER BY sequence").fetchall() == approved,
             "RECEIVER_OUTBOX_DIFFERS_FROM_APPROVED_SOURCE")
    return journal


def valid_receipt(receipt, key, seal):
    need(receipt["event_id"] == key and receipt["notice_sha256"] == seal
         and receipt["channel"] == CHANNEL and receipt["status"] == "delivered_to_local_inbox",
         "LOCAL_DELIVERY_RECEIPT_MISMATCH")
    return receipt


def receive(journal, key, expected, staged=None):
    with journal.connect(write=True) as db:
        row = db.execute("SELECT body,digest FROM outbox WHERE event_id=? AND run_id=?", (key, RUN_ID)).fetchone()
        need(row is not None, "NOTICE_EVENT_NOT_FOUND", 404)
        notice = checked(row)
        need(row[1] == expected and notice["configured_channel"] == CHANNEL and notice["event_id"] == key,
             "NOTICE_HASH_OR_CHANNEL_MISMATCH")
        old = db.execute("SELECT delivered_at,body,digest FROM inbox WHERE event_id=?", (key,)).fetchone()
        if old:
            receipt = valid_receipt(checked(old[1:]), key, expected)
            need(receipt["delivered_at"] == old[0], "LOCAL_DELIVERY_TIME_MISMATCH")
            return {"created": False, "receipt": receipt}
        receipt = {"event_id": key, "channel": CHANNEL, "status": "delivered_to_local_inbox",
                   "delivered_at": current_time(), "notice_sha256": expected}
        db.execute("INSERT INTO inbox(event_id,delivered_at,body,digest) VALUES (?,?,?,?)",
                   (key, receipt["delivered_at"], *document(receipt)))
        if staged:
            staged(key)
    return {"created": True, "receipt": receipt}


def inbox(journal):
    box = journal.inbox(RUN_ID)
    return {"scope": CHANNEL, "source_sha256": SOURCE_SHA, "pending": box["pending"],
            "messages": [{"kind": row["notice"]["kind"], "period": row["notice"]["period"],
                          "period_key": row["notice"]["period_key"],
                          "receipt": valid_receipt(row["receipt"], row["notice"]["event_id"],
                                                   document(row["notice"])[1])}
                         for row in box["messages"]]}


def strict_mapping(pairs):
    value = dict(pairs)
    need(len(value) == len(pairs), "DUPLICATE_RECEIVER_FIELD", 400)
    return value


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        self.request.settimeout(4)
        super().setup()

    def access(self):
        need(self.headers.get_all("Host") == [f"{HOST}:{self.server.server_port}"],
             "LOOPBACK_HOST_REQUIRED", 400)
        need(not self.headers.get("Origin"), "BROWSER_ORIGIN_DISABLED", 403)
        need(self.path == PATH, "LOCAL_INBOX_ROUTE_NOT_FOUND", 404)

    def reply(self, code, result):
        payload = json.dumps(result, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(payload)

    def do_GET(self):
        self.dispatch()
    do_HEAD = do_GET

    def do_POST(self):
        self.dispatch()

    def dispatch(self):
        try:
            self.access()
            if self.command in {"GET", "HEAD"}:
                code, result = 200, inbox(self.server.journal)
            else:
                need(self.headers.get_content_type() == "application/json", "JSON_CONTENT_TYPE_REQUIRED", 415)
                lengths = self.headers.get_all("Content-Length", [])
                need(len(lengths) == 1 and lengths[0].isascii() and lengths[0].isdigit()
                     and len(lengths[0]) <= 4 and 0 < int(lengths[0]) <= 1024, "DELIVERY_SIZE_INVALID", 400)
                need(self.headers.get("Transfer-Encoding") is None, "CHUNKED_REQUEST_DISABLED", 400)
                body = json.loads(self.rfile.read(int(lengths[0])), object_pairs_hook=strict_mapping)
                need(isinstance(body, dict) and set(body) == FIELDS
                     and all(isinstance(s, str) and HEX.fullmatch(s) for s in body.values()), "DELIVERY_FIELDS_INVALID", 400)
                result = receive(self.server.journal, body["event_id"], body["notice_sha256"], self.server.staged)
                if self.server.committed:
                    self.server.committed(body["event_id"])
                code = 201 if result["created"] else 200
        except DeliveryError as error:
            code, result = error.status, {"error": str(error)}
        except (json.JSONDecodeError, UnicodeError):
            code, result = 400, {"error": "DELIVERY_JSON_INVALID"}
        except (sqlite3.Error, OSError):
            code, result = 503, {"error": "LOCAL_RECEIVER_TEMPORARILY_UNAVAILABLE"}
        except (ValueError, KeyError):
            code, result = 409, {"error": "LOCAL_RECEIVER_INTEGRITY_ERROR"}
        self.reply(code, result)


def serve(db, port=0, seconds=30, max_requests=128, *, staged=None, committed=None):
    journal = bind(db)
    need(0 <= port <= 65535 and 1 <= seconds <= 120 and 1 <= max_requests <= 256, "RECEIVER_LIMIT_INVALID")
    with HTTPServer((HOST, port), Handler) as server:
        server.journal, server.staged, server.committed = journal, staged, committed
        print(f"LOCAL_INBOX http://{HOST}:{server.server_port}{PATH}", flush=True)
        expires = monotonic() + seconds
        for _ in range(max_requests):
            remaining = expires - monotonic()
            if remaining <= 0:
                break
            server.timeout = remaining
            server.handle_request()


def exchange(port, payload=None):
    cnn = HTTPConnection(HOST, port, timeout=8)
    try:
        args = ("POST", PATH, json.dumps(payload), {"Content-Type": "application/json"}) if payload else ("GET", PATH)
        cnn.request(*args)
        answer = cnn.getresponse()
        data = json.loads(answer.read())
        need(answer.status in {200, 201}, str(data.get("error", "LOCAL_RECEIVER_REFUSED")), answer.status)
        return data
    finally:
        cnn.close()


def relay(port, limit, only=None):
    need(1 <= port <= 65535 and 1 <= limit <= 33, "RELAY_PORT_OR_LIMIT_INVALID")
    rows = approved_outbox()
    known = {key: seal for _, key, _, _, seal in rows}
    if only:
        need(only in known, "NOTICE_NOT_IN_APPROVED_SOURCE", 404)
        keys = [only]
    else:
        existing = exchange(port)
        need(existing["scope"] == CHANNEL and existing["source_sha256"] == SOURCE_SHA,
             "RECEIVER_SOURCE_PIN_MISMATCH")
        delivered = set()
        for row in existing["messages"]:
            receipt = row["receipt"]
            key = receipt["event_id"]
            need(key in known and key not in delivered, "RECEIVER_EVENT_SET_INVALID")
            valid_receipt(receipt, key, known[key])
            delivered.add(key)
        need(existing["pending"] == len(known) - len(delivered), "RECEIVER_PENDING_COUNT_INVALID")
        keys = [key for key in known if key not in delivered][:limit]
    results = []
    for key in keys:
        result = exchange(port, {"event_id": key, "notice_sha256": known[key]})
        valid_receipt(result["receipt"], key, known[key])
        results.append(result)
    return {"channel": CHANNEL, "explicit_event": only, "acknowledged": len(results),
            "new_persisted": sum(result["created"] for result in results), "results": results}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="command", required=True)
    for verb in ("init", "read", "serve"):
        child = commands.add_parser(verb)
        child.add_argument("--db", type=Path, required=True)
        if verb == "serve":
            child.add_argument("--port", type=int, default=0)
            child.add_argument("--seconds", type=int, default=30)
            child.add_argument("--max-requests", type=int, default=128)
    sender = commands.add_parser("relay")
    sender.add_argument("--port", type=int, required=True)
    sender.add_argument("--limit", type=int, required=True)
    sender.add_argument("--event-id")
    options = cli.parse_args()
    if options.command == "serve":
        serve(options.db, options.port, options.seconds, options.max_requests)
        return
    if options.command in {"init", "read"}:
        result = inbox(bind(options.db, initialize=options.command == "init"))
    else:
        result = relay(options.port, options.limit, options.event_id)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
