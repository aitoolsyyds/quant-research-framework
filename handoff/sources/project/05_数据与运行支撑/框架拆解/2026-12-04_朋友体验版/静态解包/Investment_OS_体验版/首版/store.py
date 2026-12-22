"""Operations state. The Vibe paper account owns cash, positions and history."""
import json
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path

from common import canonical, now


@contextmanager
def connect(root, write=False):
    db = sqlite3.connect(Path(root) / "jobs.sqlite", timeout=20)
    db.row_factory = sqlite3.Row
    try:
        if write:
            db.execute("BEGIN IMMEDIATE")
        with db:
            yield db
    finally:
        db.close()


def init(root):
    root.mkdir(parents=True, exist_ok=True)
    with connect(root) as db:
        db.executescript("""
        PRAGMA journal_mode = WAL;
        CREATE TABLE IF NOT EXISTS snapshots (
            id TEXT PRIMARY KEY, event_key TEXT NOT NULL, version TEXT NOT NULL,
            previous_id TEXT REFERENCES snapshots(id), doc TEXT NOT NULL,
            UNIQUE(event_key,version)
        );
        CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY, business_key TEXT NOT NULL UNIQUE, dependency TEXT,
            kind TEXT NOT NULL, stage TEXT NOT NULL, state TEXT NOT NULL,
            inputs TEXT NOT NULL, outputs TEXT, error TEXT, attempts INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL, lease_until TEXT, token TEXT
        );
        CREATE TABLE IF NOT EXISTS approvals (
            id TEXT PRIMARY KEY, subject TEXT NOT NULL, version TEXT NOT NULL,
            approval_class TEXT NOT NULL, reviewer TEXT NOT NULL, approved_at TEXT NOT NULL,
            evidence TEXT NOT NULL, UNIQUE(subject,version,approval_class)
        );
        CREATE TABLE IF NOT EXISTS active_runs (
            id TEXT PRIMARY KEY, until TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS paper_intents (
            id TEXT PRIMARY KEY, account_id TEXT NOT NULL, account_version INTEGER NOT NULL,
            status TEXT NOT NULL, intent TEXT NOT NULL, outcome TEXT, error TEXT,
            updated_at TEXT NOT NULL
        );
        """)


def enqueue(root, kind, key, inputs, dependency=None, snapshot=None):
    with connect(root, write=True) as db:
        if dependency and not db.execute("SELECT id FROM jobs WHERE id=?", (dependency,)).fetchone():
            raise ValueError("task dependency does not exist")
        if snapshot:
            found = db.execute("SELECT id FROM snapshots WHERE event_key=? AND version=?",
                               (snapshot["event_key"], snapshot["version"])).fetchone()
            if found and found["id"] != snapshot["id"]:
                raise ValueError("same event/version changed bytes or provenance")
            previous = snapshot.get("previous_snapshot_id")
            if previous:
                prior = db.execute("SELECT event_key, doc FROM snapshots WHERE id=?", (previous,)).fetchone()
                if not prior or prior["event_key"] != snapshot["event_key"]:
                    raise ValueError("revision must reference an earlier snapshot of the same event")
                from common import instant
                if instant(json.loads(prior["doc"])["available_at"]) >= instant(snapshot["available_at"]):
                    raise ValueError("a revision must follow the original availability time")
            db.execute("INSERT OR IGNORE INTO snapshots VALUES (?,?,?,?,?)",
                       (snapshot["id"], snapshot["event_key"], snapshot["version"], previous, canonical(snapshot)))
        job_id = uuid.uuid4().hex
        db.execute("""INSERT OR IGNORE INTO jobs
                      (id,business_key,dependency,kind,stage,state,inputs,updated_at) VALUES (?,?,?,?,'queued','queued',?,?)""",
                   (job_id, key, dependency, kind, canonical(inputs), now().isoformat()))
        return dict(db.execute("SELECT * FROM jobs WHERE business_key=?", (key,)).fetchone())


def claim(root, job_id=None):
    with connect(root, write=True) as db:
        start = now()
        ts = start.isoformat()
        job = db.execute("""SELECT j.* FROM jobs j
                    WHERE (j.state='queued' OR (j.state='running' AND j.lease_until<?)
                    OR (j.state='waiting' AND j.lease_until<?))
                    AND (j.dependency IS NULL OR EXISTS(SELECT 1 FROM jobs p WHERE p.id=j.dependency AND p.state='complete'))
                    AND (? IS NULL OR j.id=?)
                    ORDER BY j.rowid LIMIT 1""", (ts, ts, job_id, job_id)).fetchone()
        if job is None:
            return None
        token = uuid.uuid4().hex
        db.execute("""UPDATE jobs SET state='running',updated_at=?,lease_until=?,token=?,attempts=attempts+1 WHERE id=?""",
                   (ts, (start + timedelta(minutes=15)).isoformat(), token, job["id"]))
        return {**dict(job), "token": token}


def finish(root, job, stage, state, outputs=None, error=None, *, retry_seconds=900):
    with connect(root, write=True) as db:
        retry = (now() + timedelta(seconds=retry_seconds)).isoformat() if state == "waiting" else None
        changed = db.execute("""UPDATE jobs SET stage=?,state=?,outputs=?,error=?,updated_at=?,lease_until=?,token=NULL
                               WHERE id=? AND token=? AND state='running'""",
                             (stage, state, canonical(outputs) if outputs else job["outputs"], error, now().isoformat(),
                              retry, job["id"], job["token"])).rowcount
        if changed != 1:
            raise RuntimeError("job lease lost; discarded stale checkpoint")


def checkpoint(root, job, stage, outputs):
    with connect(root, write=True) as db:
        changed = db.execute("""UPDATE jobs SET stage=?,outputs=?,updated_at=?
                               WHERE id=? AND token=? AND state='running'""",
                             (stage, canonical(outputs), now().isoformat(), job["id"], job["token"])).rowcount
        if changed != 1:
            raise RuntimeError("job lease lost; discarded stale checkpoint")


def job_by_id(root, job_id):
    with connect(root) as db:
        row = db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
    return dict(row) if row else None


def retry(root, job_id):
    with connect(root, write=True) as db:
        return db.execute("""UPDATE jobs SET state='queued',updated_at=?,error=NULL
                             WHERE id=? AND state IN ('failed','waiting')""", (now().isoformat(), job_id)).rowcount


def approve(root, job_id, reviewer):
    if not reviewer.strip():
        raise ValueError("reviewer is required")
    with connect(root, write=True) as db:
        job = db.execute("SELECT * FROM jobs WHERE id=? AND state='review' AND kind='research'", (job_id,)).fetchone()
        if not job:
            raise ValueError("research card is not awaiting review")
        card = json.loads(job["outputs"])["card"]
        approval_id = uuid.uuid4().hex
        db.execute("INSERT INTO approvals VALUES (?,?,?,?,?,?,?)",
                   (approval_id, card["id"], card["version"], "research", reviewer,
                    now().isoformat(), canonical({"source": card["snapshot"]["id"], "job": job_id})))
        card.update(approval=approval_id, status="reviewed")
        db.execute("UPDATE jobs SET state='complete',stage='reviewed',outputs=?,updated_at=? WHERE id=?",
                   (canonical({"card": card}), now().isoformat(), job_id))
        return approval_id


def status(root):
    with connect(root) as db:
        return {table: [dict(row) for row in db.execute(f"SELECT * FROM {table} ORDER BY rowid")]
                for table in ("jobs", "snapshots", "approvals", "paper_intents")}


@contextmanager
def operation(root, run_id):
    with connect(root, write=True) as db:
        ts = now()
        db.execute("DELETE FROM active_runs WHERE until<?", (ts.isoformat(),))
        db.execute("INSERT INTO active_runs VALUES (?,?)", (run_id, (ts + timedelta(minutes=20)).isoformat()))
    try:
        yield
    finally:
        with connect(root, write=True) as db:
            db.execute("DELETE FROM active_runs WHERE id=?", (run_id,))
