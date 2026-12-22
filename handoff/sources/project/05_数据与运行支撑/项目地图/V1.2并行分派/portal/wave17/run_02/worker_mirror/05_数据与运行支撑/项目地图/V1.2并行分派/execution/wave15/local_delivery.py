"""One-shot relay and bounded loopback receiver for verified worker outbox batches."""
import argparse
from contextlib import closing
from http.client import HTTPConnection, HTTPException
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
from worker_outbox import DeliveryError, need, read_worker, staged as stored_batch, sync, verify_staged

PATH = "/api/research-close-local-inbox"
HEX = re.compile(r"[0-9a-f]{64}")
FIELDS = {"event_id", "notice_sha256"}
HOST = "127.0.0.1"


def destination(path):
    path = path.absolute()
    resolved = path.resolve()
    need(resolved != HERE and resolved.is_relative_to(HERE) and not path.is_symlink(),
         "RECEIVER_DATABASE_MUST_BE_IN_WAVE13")
    for item in (resolved, *(resolved.with_name(resolved.name + suffix) for suffix in ("-journal", "-wal", "-shm"))):
        need(not item.is_symlink() and (not item.exists() or item.is_file() and item.stat().st_nlink == 1),
             "RECEIVER_DATABASE_MUST_HAVE_SINGLE_LOCAL_OWNER")
    return resolved


def bind(path):
    journal = Journal(destination(path))
    with journal.connect() as db:
        verify_staged(db, stored_batch(db))
    return journal


def valid_receipt(receipt, key, seal):
    need(receipt["event_id"] == key and receipt["notice_sha256"] == seal
         and receipt["channel"] == CHANNEL and receipt["status"] == "delivered_to_local_inbox",
         "LOCAL_DELIVERY_RECEIPT_MISMATCH")
    return receipt


def receive(journal, key, expected, staged=None):
    with journal.connect(write=True) as db:
        batch = stored_batch(db)
        row = db.execute("SELECT body,digest FROM outbox WHERE event_id=? AND run_id=?",
                         (key, batch["stream"]["run_id"])).fetchone()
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
    with journal.connect() as db:
        batch = stored_batch(db)
        rows = db.execute("""SELECT o.body,o.digest,i.delivered_at,i.body,i.digest
                             FROM inbox i JOIN outbox o ON o.event_id=i.event_id
                             ORDER BY o.sequence""")
        messages = []
        for notice, notice_sha, delivered_at, body, digest in rows:
            item = checked((notice, notice_sha))
            receipt = valid_receipt(checked((body, digest)), item["event_id"], notice_sha)
            need(receipt["delivered_at"] == delivered_at and item["run_id"] == batch["stream"]["run_id"],
                 "LOCAL_DELIVERY_RECEIPT_MISMATCH")
            messages.append({"kind": item["kind"], "period": item["period"],
                             "period_key": item["period_key"], "receipt": receipt})
    return {"scope": CHANNEL, "source_sha256": batch["checkpoint_sha256"], "batch": batch,
            "pending": batch["outbox_count"] - len(messages), "messages": messages}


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
        need(answer.status != 503, "LOCAL_RECEIVER_TEMPORARILY_UNAVAILABLE", 503)
        data = json.loads(answer.read())
        need(answer.status in {200, 201}, str(data.get("error", "LOCAL_RECEIVER_REFUSED")), answer.status)
        return data
    except (OSError, HTTPException) as error:
        raise DeliveryError("LOCAL_RECEIVER_UNAVAILABLE_RETRY_SAME_EVENT", 503) from error
    finally:
        cnn.close()


def relay(state, port, limit, only=None):
    need(1 <= port <= 65535 and 1 <= limit <= 256, "RELAY_PORT_OR_LIMIT_INVALID")
    marker, rows = read_worker(state)
    known = {key: seal for _, key, _, _, seal in rows}
    existing = exchange(port)
    need(existing["scope"] == CHANNEL and existing["batch"] == marker, "RECEIVER_NEEDS_SYNC")
    delivered = set()
    for row in existing["messages"]:
        receipt = row["receipt"]
        key = receipt["event_id"]
        need(key in known and key not in delivered, "RECEIVER_EVENT_SET_INVALID")
        valid_receipt(receipt, key, known[key])
        delivered.add(key)
    need(existing["pending"] == len(known) - len(delivered), "RECEIVER_PENDING_COUNT_INVALID")
    if only:
        need(only in known, "NOTICE_NOT_IN_APPROVED_SOURCE", 404)
        keys = [only]
    else:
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
    for verb in ("sync", "read", "serve"):
        child = commands.add_parser(verb)
        child.add_argument("--db", type=Path, required=True)
        if verb == "sync":
            child.add_argument("--worker-state", type=Path, required=True)
        if verb == "serve":
            child.add_argument("--port", type=int, default=0)
            child.add_argument("--seconds", type=int, default=30)
            child.add_argument("--max-requests", type=int, default=128)
    sender = commands.add_parser("relay")
    sender.add_argument("--worker-state", type=Path, required=True)
    sender.add_argument("--port", type=int, required=True)
    sender.add_argument("--limit", type=int, required=True)
    sender.add_argument("--event-id")
    options = cli.parse_args()
    if options.command == "serve":
        serve(options.db, options.port, options.seconds, options.max_requests)
        return
    if options.command == "sync":
        result = sync(Journal(destination(options.db)), options.worker_state)
    elif options.command == "read":
        result = inbox(bind(options.db))
    else:
        result = relay(options.worker_state, options.port, options.limit, options.event_id)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    try:
        main()
    except DeliveryError as error:
        print(json.dumps({"error": str(error), "retryable": error.status == 503}), file=sys.stderr)
        raise SystemExit(2 if error.status == 503 else 1) from error
