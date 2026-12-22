"""SQLite ledger and its atomic, read-only progress projection."""

from collections import Counter
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from secrets import token_hex

from contracts import STAGE, ContractError, encoded, overlaps, require


STATES = ("pending", "running", "checking", "passed", "failed", "blocked", "paused", "interrupted", "reused")
SUCCESS = {"passed", "reused"}


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@contextmanager
def lock(root, filename, busy):
    with (root / filename).open("a+b") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ContractError(busy) from exc
        yield stream.fileno()


def owner(root):
    return lock(root, "scheduler.lock", "SCHEDULER_OR_OWNED_WORKER_ALREADY_HOLDS_LOCK")


def conductor(root):
    return lock(root, "reconcile.lock", "STARTUP_OR_RECOVERY_IN_PROGRESS")


def require_v2_if_present(root):
    path = root/"pipeline.sqlite3"
    if path.is_file():
        with closing(sqlite3.connect(path.absolute().as_uri()+"?mode=ro", uri=True, timeout=10)) as db:
            require(db.execute("PRAGMA user_version").fetchone()[0] == 2,
                    "V2_REQUIRES_SEPARATE_STATE_DIRECTORY")


def connect(root, *, create=False):
    path = root / "pipeline.sqlite3"
    exists = path.is_file()
    require(create or exists, "PIPELINE_STATE_NOT_INITIALIZED")
    if not exists:
        db = sqlite3.connect(path, timeout=10)
    else:
        db = sqlite3.connect(path.absolute().as_uri() + "?mode=rw", uri=True, timeout=10)
    db.row_factory = sqlite3.Row
    if exists and db.execute("PRAGMA user_version").fetchone()[0] != 2:
        db.close()
        raise ContractError("V2_REQUIRES_SEPARATE_STATE_DIRECTORY")
    if not exists:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript("""
            PRAGMA user_version=2;
            CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            INSERT OR IGNORE INTO settings VALUES ('paused', '0');
            INSERT OR IGNORE INTO settings VALUES ('pause_generation', '0');
            CREATE TABLE IF NOT EXISTS tasks (
                id TEXT PRIMARY KEY, family TEXT NOT NULL, identity TEXT NOT NULL, outputs TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'pending', phase TEXT NOT NULL,
                reason TEXT, pid INTEGER, pgid INTEGER, start_identity TEXT,
                compute_attempts INTEGER NOT NULL DEFAULT 0, check_attempts INTEGER NOT NULL DEFAULT 0,
                compute_failures INTEGER NOT NULL DEFAULT 0, check_failures INTEGER NOT NULL DEFAULT 0,
                claim_token TEXT, claim_argv_sha256 TEXT, held_state TEXT,
                mode TEXT, calculated INTEGER NOT NULL DEFAULT 0, receipt TEXT, result_identity TEXT
            );
            CREATE TABLE IF NOT EXISTS transitions (
                seq INTEGER PRIMARY KEY, at TEXT NOT NULL, id TEXT NOT NULL, state TEXT NOT NULL,
                phase TEXT NOT NULL, reason TEXT
            );
        """)
        db.commit()
    return db


def records(db):
    return {row["id"]: dict(row) for row in db.execute("SELECT * FROM tasks ORDER BY id")}


def update(db, task_id, state, reason=None, *, previous=None, **fields):
    fields = fields | {"state": state, "reason": reason}
    require(set(fields) <= {"state", "reason", "phase", "pid", "pgid", "start_identity",
                            "calculated", "mode", "receipt", "result_identity", "compute_failures",
                            "check_failures", "held_state"},
            "INTERNAL_STATE_FIELDS")
    with db:
        assignments = ", ".join(f"{key}=?" for key in fields)
        suffix = " AND state=?" if previous is not None else ""
        args = (*fields.values(), task_id, *((previous,) if previous is not None else ()))
        cursor = db.execute(f"UPDATE tasks SET {assignments} WHERE id=?{suffix}", args)
        require(cursor.rowcount == 1, f"INVALID_STATE_TRANSITION {task_id}")
        phase = db.execute("SELECT phase FROM tasks WHERE id=?", (task_id,)).fetchone()[0]
        db.execute("INSERT INTO transitions(at,id,state,phase,reason) VALUES (?,?,?,?,?)",
                   (now(), task_id, state, phase, reason))


def claim(db, task_id, phase, mode, argv_sha256):
    count = {"compute": "compute_attempts", "check": "check_attempts"}[phase]
    state = "running" if phase == "compute" else "checking"
    with db:
        token = token_hex(16)
        cursor = db.execute(f"""UPDATE tasks SET state=?,mode=?,reason=NULL,claim_token=?,claim_argv_sha256=?,{count}={count}+1
                                WHERE id=? AND state='pending' AND phase=?
                                AND (SELECT value FROM settings WHERE key='paused')='0'""",
                            (state, mode, token, argv_sha256, task_id, phase))
        if cursor.rowcount == 0:
            return None
        db.execute("INSERT INTO transitions(at,id,state,phase,reason) VALUES (?,?,?,?,NULL)",
                   (now(), task_id, state, phase))
        attempt, = db.execute(f"SELECT {count} FROM tasks WHERE id=?", (task_id,)).fetchone()
        return attempt, token


def attach(db, task_id, pid, pgid, start_identity):
    with db:
        require(db.execute("""UPDATE tasks SET pid=?,pgid=?,start_identity=? WHERE id=?
                              AND state IN ('running','checking')""", (pid, pgid, start_identity, task_id)).rowcount == 1,
                "ATTACH_UNCLAIMED_PROCESS")


def register(db, plan):
    prior = records(db)
    require(set(prior) <= set(plan), "PLAN_REMOVES_PREVIOUS_TASK_USE_NEW_STATE")
    for new_id, node in plan.items():
        if new_id in prior:
            continue
        for other_id, record in prior.items():
            for old in json.loads(record["outputs"]):
                for new in node["task"]["outputs"]:
                    require(not overlaps(Path(old), Path(new)), f"PRIOR_OUTPUT_OWNERSHIP_OVERLAP {other_id} {new_id}")
    with db:
        for task_id, node in plan.items():
            if task_id not in prior:
                task = node["task"]
                phase = "check" if task["resume_policy"] == "reuse_only" else "compute"
                db.execute("INSERT INTO tasks(id,family,identity,outputs,phase) VALUES (?,?,?,?,?)",
                           (task_id, task["family"], node["identity"], encoded(task["outputs"]).decode(), phase))
    for task_id, record in prior.items():
        if record["identity"] != plan[task_id]["identity"]:
            update(db, task_id, "blocked", "TASK_IDENTITY_DRIFT_USE_ISOLATED_OUTPUT_AND_STATE",
                   calculated=0, receipt=None, result_identity=None)


def is_paused(db):
    return db.execute("SELECT value FROM settings WHERE key='paused'").fetchone()[0] == "1"


def set_pause(db, flag):
    with db:
        if flag:
            db.execute("UPDATE settings SET value=CAST(value AS INTEGER)+1 WHERE key='pause_generation'")
        db.execute("UPDATE settings SET value=? WHERE key='paused'", ("1" if flag else "0",))


def pause_generation(db):
    return int(db.execute("SELECT value FROM settings WHERE key='pause_generation'").fetchone()[0])


def request_resume(db, generation):
    with db:
        return db.execute("""UPDATE settings SET value='0' WHERE key='paused'
            AND (SELECT value FROM settings WHERE key='pause_generation')=?""", (str(generation),)).rowcount == 1


def publish_owner(db, process):
    with db:
        db.execute("INSERT OR REPLACE INTO settings VALUES ('owner',?)", (encoded(process).decode(),))


def read_owner(db):
    row = db.execute("SELECT value FROM settings WHERE key='owner'").fetchone()
    return json.loads(row[0]) if row else None


def atomic_json(path, body):
    fd, temp = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(encoded(body))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
    finally:
        if os.path.exists(temp):
            os.unlink(temp)


def snapshot(db, root, *, versions=None, resources=None):
    groups = {}
    rows = records(db)
    active, issues = [], []
    for row in rows.values():
        counts = groups.setdefault(row["family"], Counter())
        counts[row["state"]] += 1
        counts["calculated"] += row["calculated"]
        counts["check_passed"] += row["state"] == "passed"
        counts["total"] += 1
        if row["state"] in {"running", "checking"}:
            active.append({k: row[k] for k in ("id", "family", "state", "phase", "pid", "pgid", "start_identity")}
                          | {"attempt": row[f'{row["phase"]}_attempts']})
        if row["reason"]:
            issues.append({k: row[k] for k in ("id", "family", "state", "reason")})
    total = Counter()
    for counts in groups.values():
        total.update(counts)
    fields = (*STATES, "calculated", "check_passed", "total")
    path = root / "status.json"
    old = json.loads(path.read_bytes()) if path.exists() else {}
    pending = [r["id"] for r in rows.values() if r["state"] == "pending"]
    report = {"schema_version": 1, "stage": STAGE, "paused": is_paused(db),
              "counts": {k: total[k] for k in fields},
              "families": {family: {"counts": {k: counts[k] for k in fields}} for family, counts in groups.items()},
              "active_tasks": active, "issues": issues[:200], "issues_total": len(issues),
              "pending_queue": pending[:50], "pending_queue_total": len(pending),
              "versions": versions if versions is not None else old.get("versions", {}),
              "resources": resources if resources is not None else old.get("resources", {})}
    if {k: v for k, v in old.items() if k != "updated_at"} == report:
        return old
    report["updated_at"] = now()
    atomic_json(path, report)
    return report
