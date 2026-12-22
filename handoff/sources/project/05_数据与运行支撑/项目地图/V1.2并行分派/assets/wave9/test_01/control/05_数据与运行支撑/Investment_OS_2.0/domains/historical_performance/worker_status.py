"""Read-only Portal contract for the bounded daily-close worker."""
from contextlib import closing
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
from urllib.parse import parse_qs

SCHEMA = "05.research-close-worker-read.v1"
PATH = "/api/research-close-worker"


def clock(value):
    if len(value) > 48 or "T" not in value:
        raise ValueError("EXPECTED_OFFSET_TIMESTAMP")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise ValueError("EXPECTED_OFFSET_TIMESTAMP")
    return parsed.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def serialized(value):
    body = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return body, sha256(body.encode()).hexdigest()


def checked(body, digest):
    value = json.loads(body)
    if serialized(value) != (body, digest):
        raise ValueError("WORKER_RECEIPT_DIGEST_MISMATCH")
    return value


def view(path, reported_at):
    at = clock(reported_at)
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
        db.execute("BEGIN")
        manifest = checked(*db.execute("SELECT body,digest FROM worker_manifest WHERE singleton=1").fetchone())
        rows = db.execute(
            "SELECT ordinal,event_key,published_at,body,digest FROM worker_receipts WHERE published_at<=? ORDER BY ordinal",
            (at,),
        )
        events = []
        for index, label, published_at, body, digest in rows:
            event = checked(body, digest)
            if (event["ordinal"], event["key"], event["published_at_utc"], event["plan_sha256"]) != (
                index, label, published_at, manifest["plan_sha256"],
            ) or index != len(events) + 1:
                raise ValueError("WORKER_RECEIPT_SCOPE_MISMATCH")
            events.append(event)
        attempts = db.execute(
            "SELECT COUNT(*) FROM worker_attempts WHERE started_at<=?", (at,)
        ).fetchone()[0]
    return {"schema": SCHEMA, "reported_at": at, "worker": manifest, "completed": len(events),
            "observed_attempts": attempts, "events": events}


def get(handler, url, db):
    if handler.headers.get_all("Host") != [f"127.0.0.1:{handler.server.server_port}"]:
        return handler.send_json(400, {"error": "INVALID_HOST"})
    if db is None:
        return handler.send_json(404, {"error": "CLOSE_WORKER_NOT_CONFIGURED"})
    try:
        fields = parse_qs(url.query, strict_parsing=True, keep_blank_values=True,
                          max_num_fields=1, encoding="utf-8", errors="strict")
        if set(fields) != {"reported_at"}:
            raise ValueError
        reported = clock(fields["reported_at"][0])
    except (ValueError, OverflowError):
        return handler.send_json(400, {"error": "INVALID_CLOSE_WORKER_QUERY"})
    try:
        return handler.send_json(200, view(db, reported))
    except (OSError, sqlite3.Error):
        return handler.send_json(503, {"error": "CLOSE_WORKER_UNAVAILABLE"})
    except (ValueError, TypeError, KeyError, OverflowError):
        return handler.send_json(409, {"error": "CLOSE_WORKER_BINDING_INVALID"})
