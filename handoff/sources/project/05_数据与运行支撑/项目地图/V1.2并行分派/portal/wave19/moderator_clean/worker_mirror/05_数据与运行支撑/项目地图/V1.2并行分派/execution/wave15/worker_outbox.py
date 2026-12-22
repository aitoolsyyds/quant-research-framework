"""Read a committed worker prefix and append it to an isolated local inbox spool."""
from contextlib import closing
import fcntl
from hashlib import sha256
from pathlib import Path
import re
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
WAVE12 = HERE.parent / "wave12"
CANONICAL_STATE = WAVE12 / "canonical_state"
sys.path[:0] = [str(WAVE12), str(HERE.parents[1] / "portal/wave2"), str(HERE.parents[1] / "portal")]
from local_portal import CHANNEL, checked, current_time, document
from worker_status import view

HEX = re.compile(r"[0-9a-f]{64}")
KINDS = {"session_ready", "session_late", "weekly_ready", "weekly_late"}
ROWS = "SELECT sequence,event_id,run_id,body,digest FROM outbox ORDER BY sequence"


class DeliveryError(ValueError):
    def __init__(self, code, status=409):
        super().__init__(code)
        self.status = status


def need(ok, code, status=409):
    if not ok:
        raise DeliveryError(code, status)


def sealed(path):
    return path.is_file() and not any(path.with_name(path.name + suffix).exists() for suffix in ("-journal", "-wal", "-shm"))


def read_worker(state):
    state = state.resolve()
    need(state == CANONICAL_STATE.resolve() or state.is_relative_to(HERE), "WORKER_SOURCE_OUTSIDE_ACCEPTED_SCOPE")
    lock, worker, close = (state / name for name in ("worker.lock", "worker.sqlite3", "close.sqlite3"))
    need(all(path.is_file() and not path.is_symlink() for path in (lock, worker, close)), "WORKER_STATE_NOT_AVAILABLE", 503)
    with lock.open("rb") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            raise DeliveryError("WORKER_CHECKPOINT_IN_PROGRESS", 503) from None
        need(sealed(worker) and sealed(close), "WORKER_STATE_UNSEALED_RETRY", 503)
        try:
            public = view(worker, current_time())
        except (KeyError, TypeError, ValueError) as error:
            raise DeliveryError("WORKER_RECEIPT_BINDING_INVALID") from error
        need(public["events"], "WORKER_HAS_NO_PUBLISHED_CHECKPOINT", 503)
        need(public["worker"]["mode"] == "bounded_historical_replay", "WORKER_MODE_OUTSIDE_ACCEPTED_SCOPE")
        tail = public["events"][-1]
        digest = sha256(close.read_bytes()).hexdigest()
        need(digest == tail["checkpoint"]["checkpoint_sha256"], "WORKER_CHECKPOINT_AWAITS_PUBLISHED_RECEIPT", 503)
        with closing(sqlite3.connect(close.as_uri() + "?mode=ro", uri=True)) as source:
            source.execute("BEGIN")
            rows = source.execute(ROWS).fetchall()
        need(len(rows) == tail["checkpoint"]["local_pending"], "WORKER_OUTBOX_COUNT_MISMATCH")
        need(rows, "WORKER_HAS_NO_LOCAL_NOTICES", 503)
        run_id = rows[0][2]
        for _, key, run, body, seal in rows:
            item = checked((body, seal))
            need(run == run_id == item["run_id"] and key == item["event_id"] and HEX.fullmatch(key)
                 and item["scope"] == "historical_research_only" and item["configured_channel"] == CHANNEL
                 and item["kind"] in KINDS, "WORKER_OUTBOX_NOTICE_MISMATCH")
        marker = {"stream": {"run_id": run_id, "plan_sha256": public["worker"]["plan_sha256"],
                             "04_report_id": public["worker"]["04_report_id"]},
                  "ordinal": tail["ordinal"], "market_cutoff_utc": tail["scheduled_market_at"],
                  "published_at_utc": tail["published_at_utc"], "checkpoint_sha256": digest,
                  "outbox_count": len(rows), "outbox_sha256": document(rows)[1]}
    return marker, rows


def staged(db):
    row = db.execute("SELECT ordinal,body,digest FROM relay_batches ORDER BY ordinal DESC LIMIT 1").fetchone()
    if row is None:
        return None
    marker = checked(row[1:])
    need(marker["ordinal"] == row[0], "RECEIVER_BATCH_BINDING_MISMATCH")
    return marker


def verify_staged(db, marker):
    rows = db.execute(ROWS).fetchall()
    need(marker is not None and len(rows) == marker["outbox_count"]
         and document(rows)[1] == marker["outbox_sha256"], "RECEIVER_SPOOL_BINDING_MISMATCH")
    return rows


def sync(journal, state):
    marker, rows = read_worker(state)
    with journal.connect(write=True) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS relay_batches (
                   ordinal INTEGER PRIMARY KEY, body TEXT NOT NULL, digest TEXT NOT NULL)""")
        old = staged(db)
        if old is None:
            need(db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 0 and
                 db.execute("SELECT COUNT(*) FROM inbox").fetchone()[0] == 0, "UNBOUND_RECEIVER_NOT_EMPTY")
            old_rows = []
        else:
            old_rows = verify_staged(db, old)
            need(marker["stream"] == old["stream"], "RECEIVER_ALREADY_BOUND_TO_OTHER_WORKER_STREAM")
            need(marker["ordinal"] >= old["ordinal"], "WORKER_SNAPSHOT_OLDER_THAN_RECEIVER")
            need(rows[:len(old_rows)] == old_rows, "WORKER_OUTBOX_PREFIX_CHANGED")
            if marker["ordinal"] == old["ordinal"]:
                need(marker == old, "WORKER_PUBLISHED_BATCH_CONTENT_CHANGED")
                return {"batch": old, "new_staged": 0, "already_staged": True}
            need(marker["published_at_utc"] > old["published_at_utc"], "WORKER_PUBLISHED_CLOCK_REGRESSION")
        additions = rows[len(old_rows):]
        db.executemany("INSERT INTO outbox(sequence,event_id,run_id,body,digest) VALUES (?,?,?,?,?)", additions)
        db.execute("INSERT INTO relay_batches VALUES (?,?,?)", (marker["ordinal"], *document(marker)))
        return {"batch": marker, "new_staged": len(additions), "already_staged": False}
