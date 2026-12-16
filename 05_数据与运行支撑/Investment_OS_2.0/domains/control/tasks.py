"""Durable task control. The trusted caller owns authorization, clock and transactions."""

from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import re
import sqlite3


SCHEMA = (
    """CREATE TABLE IF NOT EXISTS control_tasks (
        task_id TEXT PRIMARY KEY, category TEXT NOT NULL, business_key TEXT NOT NULL,
        definition TEXT NOT NULL, definition_sha256 TEXT NOT NULL,
        state TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
        reason TEXT, worker_id TEXT, fence INTEGER NOT NULL DEFAULT 0,
        claimed_at TEXT, lease_until TEXT, interrupted_at TEXT,
        checkpoint TEXT, checkpoint_sha256 TEXT, checkpoint_at TEXT, recovery_ref TEXT,
        UNIQUE(category, business_key)
    )""",
    """CREATE TABLE IF NOT EXISTS control_task_submissions (
        submitted_id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES control_tasks(task_id)
    )""",
    """CREATE TABLE IF NOT EXISTS control_task_dependencies (
        task_id TEXT NOT NULL REFERENCES control_tasks(task_id),
        prerequisite_id TEXT NOT NULL REFERENCES control_tasks(task_id),
        PRIMARY KEY(task_id, prerequisite_id),
        CHECK(task_id <> prerequisite_id)
    )""",
    """CREATE TABLE IF NOT EXISTS control_task_actions (
        task_id TEXT NOT NULL REFERENCES control_tasks(task_id), action_key TEXT NOT NULL,
        fence INTEGER NOT NULL, action_sha256 TEXT NOT NULL, outcome TEXT NOT NULL,
        started_at TEXT NOT NULL, resolved_at TEXT, source TEXT, evidence_ref TEXT,
        PRIMARY KEY(task_id, action_key, fence)
    )""",
    """CREATE UNIQUE INDEX IF NOT EXISTS control_task_one_pending_action
        ON control_task_actions(task_id) WHERE outcome = 'pending'""",
    """CREATE TABLE IF NOT EXISTS control_task_health (
        task_id TEXT NOT NULL REFERENCES control_tasks(task_id), kind TEXT NOT NULL,
        event_id TEXT NOT NULL, cycle_id TEXT, result TEXT NOT NULL,
        source TEXT NOT NULL, evidence_ref TEXT NOT NULL, observed_at TEXT,
        recorded_at TEXT NOT NULL, valid_until TEXT, due_at TEXT, earliest_at TEXT,
        PRIMARY KEY(task_id, kind, event_id)
    )""",
    """CREATE INDEX IF NOT EXISTS control_task_health_time
        ON control_task_health(task_id, observed_at DESC)""",
    """CREATE INDEX IF NOT EXISTS control_task_health_recorded
        ON control_task_health(task_id, recorded_at DESC)""",
    """CREATE INDEX IF NOT EXISTS control_task_health_due
        ON control_task_health(task_id, due_at DESC) WHERE kind = 'expectation'""",
)

ISO_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
                      r"(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])")
SHA256 = re.compile(r"[0-9a-f]{64}")
TASK_BINDING = "task_id config_version input_sha256"
LEASE_BINDING = "task_id worker_id fence"
RECEIPTS = ("receipt", "execution_receipt")


def install(db: sqlite3.Connection) -> None:
    for statement in SCHEMA:
        db.execute(statement)


def _fields(payload, required, optional=""):
    fields = set(required.split())
    if type(payload) is not dict or not fields <= payload.keys() <= fields | set(optional.split()):
        raise ValueError("invalid task payload fields")


def _text(value, field, limit=512):
    if (type(value) is not str or not value or value != value.strip()
            or len(value) > limit or not value.isprintable()):
        raise ValueError(f"invalid {field}")
    return value


def _integer(value, field, maximum=2**63 - 1):
    if type(value) is not int or not 1 <= value <= maximum:
        raise ValueError(f"invalid {field}")
    return value


def _choice(value, field, choices):
    if type(value) is not str or value not in choices:
        raise ValueError(f"invalid {field}")
    return value


def _hash(value, field):
    if type(value) is not str or not SHA256.fullmatch(value):
        raise ValueError(f"invalid {field}")
    return value


def _stamp(value, *, utc_only=False):
    if type(value) is not str or not ISO_TIME.fullmatch(value):
        raise ValueError("expected an offset ISO timestamp")
    try:
        timestamp = datetime.fromisoformat(value)
        if utc_only and timestamp.utcoffset() != timedelta(0):
            raise ValueError("expected UTC clock")
        return timestamp.astimezone(timezone.utc).isoformat(timespec="microseconds")
    except OverflowError as exc:
        raise ValueError("timestamp out of range") from exc


def _after(stamp, seconds):
    try:
        return (datetime.fromisoformat(stamp) + timedelta(seconds=seconds)).isoformat(timespec="microseconds")
    except OverflowError as exc:
        raise ValueError("timestamp out of range") from exc


def _json(value):
    def validate(item, depth):
        if depth > 32:
            raise ValueError("task JSON nesting is too deep")
        if type(item) is dict:
            for key, member in item.items():
                _text(key, "JSON key")
                validate(member, depth + 1)
        elif type(item) is list:
            for member in item:
                validate(member, depth + 1)
        elif item is not None and type(item) not in (str, bool, int, float):
            raise ValueError("invalid task JSON value")

    validate(value, 0)
    body = json.dumps(value, sort_keys=True, ensure_ascii=True, allow_nan=False, separators=(",", ":"))
    if len(body) > 65_536:
        raise ValueError("task JSON is too large")
    return body


def _digest(body):
    return sha256(body.encode("ascii")).hexdigest()


def _checked(body, digest):
    if _digest(body) != digest:
        raise ValueError("stored task digest mismatch")
    return json.loads(body)


def _strings(value, field):
    if type(value) is not list:
        raise ValueError(f"invalid {field}")
    result = [_text(member, field) for member in value]
    if len(result) != len(set(result)):
        raise ValueError(f"duplicate {field}")
    return result


def _task(db, task_id):
    row = db.execute(
        """SELECT t.*, (SELECT max(recorded_at) FROM control_task_health h
                        WHERE h.task_id = t.task_id) AS last_recorded_at
           FROM control_tasks t WHERE t.task_id = ?""", (_text(task_id, "task_id"),)
    ).fetchone()
    if row is None:
        raise ValueError("unknown task_id")
    return dict(row)


def _definition(row):
    return _checked(row["definition"], row["definition_sha256"])


def _checkpoint_value(row):
    if row["checkpoint"] is None:
        if row["checkpoint_sha256"] is not None:
            raise ValueError("stored task checkpoint missing")
        return None
    return _checked(row["checkpoint"], row["checkpoint_sha256"])


def _state(db, row, definition, now):
    if row["state"] == "running" and now >= row["lease_until"]:
        return "interrupted", "lease_expired"
    if row["state"] != "queued":
        return row["state"], row["reason"]
    waiting = False
    for prerequisite in db.execute(
        """SELECT t.state FROM control_task_dependencies d
           JOIN control_tasks t ON t.task_id = d.prerequisite_id
           WHERE d.task_id = ? AND t.state <> 'succeeded'""", (row["task_id"],)
    ):
        if prerequisite["state"] == "failed":
            return "waiting_condition", "dependency_failed"
        # Keep looking so a failed dependency takes precedence.
        waiting = True
    if waiting:
        return "waiting_condition", "dependency_incomplete"
    if definition["not_before"] is not None and now < definition["not_before"]:
        return "waiting_condition", "not_before"
    return "queued", None


def _reply(db, row, now):
    definition = _definition(row)
    state, reason = _state(db, row, definition, now)
    reply = {"task_id": row["task_id"], "status": state, "reason": reason}
    if state in ("paused", "interrupted"):
        # A second hold can have the same clock, fence and checkpoint as the first.
        generation = db.execute(
            "SELECT count(*) FROM control_task_health WHERE task_id = ? AND kind = 'recovery'",
            (row["task_id"],),
        ).fetchone()[0]
        reply["recovery_token"] = _digest(_json([
            row["task_id"], row["definition_sha256"], row["fence"], state, reason,
            row["updated_at"], row["checkpoint_sha256"], generation,
        ]))
    return reply


def _submission(db, row, now, *, replayed):
    _monotonic(row, now)
    return {**_reply(db, row, now), "replayed": replayed,
            "receipt": {"task_id": row["task_id"], "accepted_at": row["created_at"],
                        "definition_sha256": row["definition_sha256"]}}


def _submit(db, payload, now):
    _fields(payload, TASK_BINDING + " category business_key goal scope input_refs",
            "params dependencies paused not_before approval_ref config_sha256")
    submitted_id = _text(payload["task_id"], "task_id")
    definition = {field: _text(payload[field], field) for field in (
        "category", "business_key", "goal", "scope", "config_version"
    )}
    definition["input_sha256"] = _hash(payload["input_sha256"], "input_sha256")
    if "config_sha256" in payload:
        definition["config_sha256"] = _hash(payload["config_sha256"], "config_sha256")
    definition["input_refs"] = _strings(payload["input_refs"], "input_refs")
    definition["dependencies"] = sorted(_strings(payload.get("dependencies", []), "dependencies"))
    definition["params"] = payload.get("params", {})
    definition["paused"] = payload.get("paused", False)
    if type(definition["params"]) is not dict or type(definition["paused"]) is not bool:
        raise ValueError("invalid params or paused")
    definition["not_before"] = _stamp(payload["not_before"]) if "not_before" in payload else None
    definition["approval_ref"] = _text(payload["approval_ref"], "approval_ref") if "approval_ref" in payload else None
    body = _json(definition)
    category, business_key = definition["category"], definition["business_key"]
    by_id = db.execute(
        "SELECT task_id FROM control_task_submissions WHERE submitted_id = ?", (submitted_id,)
    ).fetchone()
    existing = db.execute(
        "SELECT * FROM control_tasks WHERE category = ? AND business_key = ?", (category, business_key)
    ).fetchone()
    if by_id is not None or existing is not None:
        if (existing is None or (by_id is not None and by_id["task_id"] != existing["task_id"])
                or existing["definition"] != body):
            return {"task_id": by_id["task_id"] if by_id else existing["task_id"],
                    "status": "conflict", "reason": "task_definition_changed"}
        if by_id is None:
            db.execute("INSERT INTO control_task_submissions VALUES (?, ?)", (submitted_id, existing["task_id"]))
        return _submission(db, _task(db, existing["task_id"]), now, replayed=True)
    # Edges only point to already registered tasks. Existing definitions and edges are immutable.
    for prerequisite in definition["dependencies"]:
        if prerequisite == submitted_id:
            raise ValueError("cyclic task dependency")
        _task(db, prerequisite)
    state = "paused" if definition["paused"] else "queued"
    db.execute(
        """INSERT INTO control_tasks
           (task_id, category, business_key, definition, definition_sha256, state, created_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        (submitted_id, category, business_key, body, _digest(body), state, now, now),
    )
    db.execute("INSERT INTO control_task_submissions VALUES (?, ?)", (submitted_id, submitted_id))
    db.executemany("INSERT INTO control_task_dependencies VALUES (?, ?)",
                   ((submitted_id, prerequisite) for prerequisite in definition["dependencies"]))
    return _submission(db, _task(db, submitted_id), now, replayed=False)


def _pending(db, row):
    pending = db.execute(
        "SELECT * FROM control_task_actions WHERE task_id = ? AND outcome = 'pending'", (row["task_id"],)
    ).fetchone()
    return dict(pending) if pending else None


def _transition(db, row, state, now, reason=None, *, interrupted=False, recovery_ref=None):
    interrupted_at = row["interrupted_at"]
    if interrupted:
        interrupted_at = min(now, row["lease_until"])
    db.execute(
        """UPDATE control_tasks SET state = ?, updated_at = ?, reason = ?,
             interrupted_at = ?, recovery_ref = ? WHERE task_id = ?""",
        (state, now, reason, interrupted_at,
         recovery_ref if recovery_ref is not None else row["recovery_ref"], row["task_id"]),
    )
    return _reply(db, _task(db, row["task_id"]), now)


def _monotonic(row, now):
    # Use receipt ingestion time, never the (possibly delayed) observation time.
    if now < max(row["updated_at"], row["last_recorded_at"] or ""):
        raise ValueError("task clock precedes last write")


def _verify_binding(row, payload):
    definition = _definition(row)
    version = _text(payload["config_version"], "config_version")
    input_hash = _hash(payload["input_sha256"], "input_sha256")
    if (version, input_hash) != (definition["config_version"], definition["input_sha256"]):
        raise PermissionError("task input binding changed")


def _claim(db, payload, now):
    _fields(payload, TASK_BINDING + " worker_id lease_seconds")
    row = _task(db, payload["task_id"])
    worker = _text(payload["worker_id"], "worker_id")
    end = _after(now, _integer(payload["lease_seconds"], "lease_seconds", 86_400))
    _verify_binding(row, payload)
    _monotonic(row, now)
    view = _reply(db, row, now)
    if view["reason"] == "lease_expired" and row["state"] == "running":
        return {**_transition(db, row, "interrupted", now, "lease_expired", interrupted=True), "claimed": False}
    if view["status"] != "queued":
        return {**view, "claimed": False}
    if pending := _pending(db, row):
        return {"task_id": row["task_id"], "status": "needs_reconciliation",
                "claimed": False, "pending_action": pending}
    checkpoint = _checkpoint_value(row)
    fence = row["fence"] + 1
    db.execute(
        """UPDATE control_tasks SET state = 'running', worker_id = ?, fence = ?, claimed_at = ?,
               lease_until = ?, reason = NULL, updated_at = ? WHERE task_id = ?""",
        (worker, fence, now, end, now, row["task_id"]),
    )
    return {"task_id": row["task_id"], "status": "running", "claimed": True,
            "lease": {"worker_id": worker, "fence": fence, "claimed_at": now, "expires_at": end},
            "checkpoint": checkpoint, "checkpoint_sha256": row["checkpoint_sha256"]}


def _owner(db, payload, now):
    row = _task(db, payload["task_id"])
    worker = _text(payload["worker_id"], "worker_id")
    fence = _integer(payload["fence"], "fence")
    if (row["state"] != "running" or row["worker_id"] != worker or row["fence"] != fence
            or now >= row["lease_until"] or now < row["claimed_at"]):
        raise PermissionError("task lease is invalid or expired")
    _monotonic(row, now)
    return row


def _renew(db, payload, now):
    _fields(payload, LEASE_BINDING + " lease_seconds")
    end = _after(now, _integer(payload["lease_seconds"], "lease_seconds", 86_400))
    row = _owner(db, payload, now)
    end = max(end, row["lease_until"])
    db.execute("UPDATE control_tasks SET lease_until = ?, updated_at = ? WHERE task_id = ?",
               (end, now, row["task_id"]))
    return {"task_id": row["task_id"], "status": "running",
            "lease": {"worker_id": row["worker_id"], "fence": row["fence"],
                      "claimed_at": row["claimed_at"], "expires_at": end}}


def _pause(db, payload, now):
    _fields(payload, "task_id reason")
    row = _task(db, payload["task_id"])
    reason = _text(payload["reason"], "reason")
    _monotonic(row, now)
    if row["state"] in ("succeeded", "failed", "paused"):
        return _reply(db, row, now)
    return _transition(db, row, "paused", now, reason, interrupted=row["state"] == "running")


def _interrupt(db, payload, now):
    _fields(payload, LEASE_BINDING + " reason")
    row = _owner(db, payload, now)
    return _transition(db, row, "interrupted", now, _text(payload["reason"], "reason"), interrupted=True)


def _resume(db, payload, now):
    _fields(payload, TASK_BINDING, "checkpoint_sha256 recovery_ref recovery_token")
    row = _task(db, payload["task_id"])
    _verify_binding(row, payload)
    _monotonic(row, now)
    proof = _hash(payload["checkpoint_sha256"], "checkpoint_sha256") if "checkpoint_sha256" in payload else None
    recovery = _text(payload["recovery_ref"], "recovery_ref") if "recovery_ref" in payload else None
    view = _reply(db, row, now)
    if view["status"] not in ("paused", "interrupted"):
        return view
    pending = _pending(db, row)
    if pending:
        return {"task_id": row["task_id"], "status": "needs_reconciliation", "pending_action": pending}
    _checkpoint_value(row)
    if proof != row["checkpoint_sha256"] or (row["fence"] and recovery is None):
        raise PermissionError("missing or mismatched recovery evidence")
    token = view["recovery_token"]
    if payload.get("recovery_token") != token:
        raise PermissionError("missing or stale recovery token")
    if recovery is not None and (recovery == row["recovery_ref"] or db.execute(
        """SELECT 1 FROM control_task_health
           WHERE task_id = ? AND kind = 'recovery' AND evidence_ref = ?""",
        (row["task_id"], recovery),
    ).fetchone()):
        raise PermissionError("recovery evidence already used")
    # Consume the token and its proof atomically with the state change.
    evidence = {"source": "tasks.resume", "evidence_ref": recovery or token}
    _record_health(db, _health_record(row, "recovery", token, evidence, now, now, "resumed"))
    return _transition(db, row, "queued", now,
                       interrupted=row["state"] == "running", recovery_ref=recovery)


def _checkpoint(db, payload, now):
    _fields(payload, LEASE_BINDING + " cursor source evidence_ref artifact_sha256",
            "previous_checkpoint_sha256")
    row = _owner(db, payload, now)
    if type(payload["cursor"]) is not dict:
        raise ValueError("invalid checkpoint cursor")
    prior = (_hash(payload["previous_checkpoint_sha256"], "previous_checkpoint_sha256")
             if "previous_checkpoint_sha256" in payload else None)
    _checkpoint_value(row)
    pending = _pending(db, row)
    definition = _definition(row)
    checkpoint = {"cursor": payload["cursor"], "source": _text(payload["source"], "source"),
                  "evidence_ref": _text(payload["evidence_ref"], "evidence_ref"),
                  "artifact_sha256": _hash(payload["artifact_sha256"], "artifact_sha256"),
                  "fence": row["fence"], "input_sha256": definition["input_sha256"],
                  "config_version": definition["config_version"]}
    body = _json(checkpoint)
    digest = _digest(body)
    if pending:
        return {"task_id": row["task_id"], "status": "needs_reconciliation", "pending_action": pending}
    if digest != row["checkpoint_sha256"]:
        if prior != row["checkpoint_sha256"]:
            return {"task_id": row["task_id"], "status": "conflict", "reason": "checkpoint_changed"}
        db.execute(
            """UPDATE control_tasks SET checkpoint = ?, checkpoint_sha256 = ?, checkpoint_at = ?, updated_at = ?
               WHERE task_id = ?""", (body, digest, now, now, row["task_id"]),
        )
    return {"task_id": row["task_id"], "status": "running",
            "checkpoint": checkpoint, "checkpoint_sha256": digest}


def _begin_action(db, payload, now):
    _fields(payload, LEASE_BINDING + " action_key action_sha256")
    row = _owner(db, payload, now)
    key = _text(payload["action_key"], "action_key")
    digest = _hash(payload["action_sha256"], "action_sha256")
    last = db.execute(
        """SELECT * FROM control_task_actions
           WHERE task_id = ? AND action_key = ? ORDER BY fence DESC LIMIT 1""", (row["task_id"], key),
    ).fetchone()
    if last is not None and digest != last["action_sha256"]:
        return {"task_id": row["task_id"], "status": "conflict", "reason": "action_definition_changed"}
    if last is not None and last["outcome"] == "applied":
        return {"task_id": row["task_id"], "status": "already_applied", "action": dict(last)}
    pending = _pending(db, row)
    if pending:
        return {"task_id": row["task_id"], "status": "needs_reconciliation", "pending_action": pending}
    db.execute(
        """INSERT INTO control_task_actions (task_id, action_key, fence, action_sha256, outcome, started_at)
           VALUES (?, ?, ?, ?, 'pending', ?)""", (row["task_id"], key, row["fence"], digest, now),
    )
    db.execute("UPDATE control_tasks SET updated_at = ? WHERE task_id = ?", (now, row["task_id"]))
    return {"task_id": row["task_id"], "status": "authorized", "action": _pending(db, row)}


def _resolve_action(db, payload, now, *, reconcile=False):
    required = "task_id fence action_key source evidence_ref"
    _fields(payload, required + (" outcome" if reconcile else " worker_id"))
    row = _task(db, payload["task_id"]) if reconcile else _owner(db, payload, now)
    key = _text(payload["action_key"], "action_key")
    source = _text(payload["source"], "source")
    evidence = _text(payload["evidence_ref"], "evidence_ref")
    fence = _integer(payload["fence"], "fence")
    outcome = _choice(payload["outcome"], "outcome", ("applied", "not_applied")) if reconcile else "applied"
    _monotonic(row, now)
    action = db.execute(
        "SELECT * FROM control_task_actions WHERE task_id = ? AND action_key = ? AND fence = ?",
        (row["task_id"], key, fence),
    ).fetchone()
    if action is None:
        raise ValueError("unknown action attempt")
    if action["outcome"] != "pending":
        if (action["outcome"], action["source"], action["evidence_ref"]) != (outcome, source, evidence):
            return {"task_id": row["task_id"], "status": "conflict", "reason": "action_already_resolved"}
        return {"task_id": row["task_id"], "status": outcome, "action": dict(action)}
    if reconcile:
        view = _reply(db, row, now)
        if view["status"] not in ("paused", "interrupted"):
            raise PermissionError("task must be inactive to reconcile an action")
        if row["state"] == "running":
            _transition(db, row, "interrupted", now, "lease_expired", interrupted=True)
    db.execute(
        """UPDATE control_task_actions SET outcome = ?, resolved_at = ?, source = ?, evidence_ref = ?
           WHERE task_id = ? AND action_key = ? AND fence = ?""",
        (outcome, now, source, evidence, row["task_id"], key, fence),
    )
    db.execute("UPDATE control_tasks SET updated_at = ? WHERE task_id = ?", (now, row["task_id"]))
    return {"task_id": row["task_id"], "status": outcome, "action": {
        **dict(action), "outcome": outcome, "resolved_at": now, "source": source, "evidence_ref": evidence,
    }}


def _complete_action(db, payload, now):
    return _resolve_action(db, payload, now)


def _reconcile(db, payload, now):
    return _resolve_action(db, payload, now, reconcile=True)


def _record_health(db, record):
    previous = db.execute(
        """SELECT * FROM control_task_health WHERE task_id = ? AND kind = ? AND event_id = ?""",
        (record["task_id"], record["kind"], record["event_id"]),
    ).fetchone()
    identity = {key: value for key, value in record.items() if key != "recorded_at"}
    if previous is not None:
        if any(previous[key] != value for key, value in identity.items()):
            return {"task_id": record["task_id"], "status": "conflict", "reason": "health_event_changed"}
        record = dict(previous)
    else:
        db.execute(
            """INSERT INTO control_task_health
               (task_id, kind, event_id, cycle_id, result, source, evidence_ref,
                observed_at, recorded_at, valid_until, due_at, earliest_at)
               VALUES (:task_id, :kind, :event_id, :cycle_id, :result, :source, :evidence_ref,
                       :observed_at, :recorded_at, :valid_until, :due_at, :earliest_at)""", record,
        )
    return {"task_id": record["task_id"], "status": "recorded", "evidence": record}


def _health_record(row, kind, event_id, payload, now, at, result, *, cycle=None, until=None):
    return {"task_id": row["task_id"], "kind": kind, "event_id": event_id, "cycle_id": cycle,
            "result": result, "source": _text(payload["source"], "source"),
            "evidence_ref": _text(payload["evidence_ref"], "evidence_ref"),
            "observed_at": at, "recorded_at": now, "valid_until": until, "due_at": None, "earliest_at": None}


def _cycle(db, row, payload, observed_at):
    if "cycle_id" not in payload:
        return None
    cycle = _text(payload["cycle_id"], "cycle_id")
    expectation = db.execute(
        """SELECT COALESCE(earliest_at, recorded_at) AS earliest
           FROM control_task_health WHERE task_id = ? AND kind = 'expectation' AND event_id = ?""",
        (row["task_id"], cycle),
    ).fetchone()
    if expectation is None:
        raise ValueError("unknown expected cycle")
    if observed_at < expectation["earliest"]:
        raise ValueError("observation precedes the cycle window")
    return cycle


def _expect(db, payload, now):
    _fields(payload, "task_id cycle_id due_at trigger source evidence_ref", "earliest_at")
    row = _task(db, payload["task_id"])
    _monotonic(row, now)
    trigger = _choice(payload["trigger"], "trigger", ("close_data_ready", "weekend", "material_event"))
    cycle = _text(payload["cycle_id"], "cycle_id")
    due = _stamp(payload["due_at"])
    earliest = _stamp(payload["earliest_at"]) if "earliest_at" in payload else None
    if earliest is not None and earliest > due:
        raise ValueError("cycle window starts after its deadline")
    record = _health_record(row, "expectation", cycle, payload, now, None, trigger, cycle=cycle)
    return _record_health(db, {**record, "due_at": due, "earliest_at": earliest})


def _observe(db, payload, now):
    _fields(payload, "task_id event_id kind result source evidence_ref observed_at", "cycle_id valid_for_seconds")
    row = _task(db, payload["task_id"])
    _monotonic(row, now)
    kind = _choice(payload["kind"], "kind", ("receipt", "heartbeat", "query", "notification", "refresh"))
    at = _stamp(payload["observed_at"])
    if at > now:
        raise ValueError("observation is in the future")
    live = kind in ("heartbeat", "query")
    result = _choice(payload["result"], "result", ("healthy" if live else "succeeded", "failed"))
    if ("valid_for_seconds" in payload) != live or ("cycle_id" in payload and kind != "receipt"):
        raise ValueError("invalid evidence validity or cycle")
    until = _after(at, _integer(payload["valid_for_seconds"], "valid_for_seconds")) if live else None
    event_id = _text(payload["event_id"], "event_id")
    return _record_health(db, _health_record(
        row, kind, event_id, payload, now, at, result, cycle=_cycle(db, row, payload, at), until=until,
    ))


def _finish(db, payload, now):
    _fields(payload, LEASE_BINDING + " outcome source evidence_ref", "cycle_id")
    row = _owner(db, payload, now)
    outcome = _choice(payload["outcome"], "outcome", ("succeeded", "failed"))
    receipt = _health_record(row, "execution_receipt", str(row["fence"]), payload, now, now, outcome,
                             cycle=_cycle(db, row, payload, now))
    pending = _pending(db, row)
    if pending:
        return {"task_id": row["task_id"], "status": "needs_reconciliation", "pending_action": pending}
    recorded = _record_health(db, receipt)
    if recorded["status"] == "conflict":
        return recorded
    return {**_transition(db, row, outcome, now), "receipt": receipt}


def _health(db, task_id, now):
    def latest(condition, values=(), *, order="observed_at DESC"):
        # Conditions and order below are fixed SQL. Evidence values use bound parameters.
        event = db.execute(
            f"""SELECT * FROM control_task_health WHERE task_id = ? AND recorded_at <= ? AND {condition}
                ORDER BY {order}, recorded_at DESC, rowid DESC LIMIT 1""", (task_id, now, *values),
        ).fetchone()
        return dict(event) if event else None

    due = latest("kind = 'expectation' AND due_at <= ?", (now,), order="due_at DESC")
    upcoming = latest("kind = 'expectation' AND due_at > ?", (now,), order="due_at ASC")
    last_success = latest("kind IN (?, ?) AND result = 'succeeded' AND observed_at <= ?", (*RECEIPTS, now))
    liveness = latest("kind IN ('heartbeat', 'query') AND observed_at <= ?", (now,))
    cycle_receipt = None
    if due is not None:
        cycle_receipt = latest("kind IN (?, ?) AND cycle_id = ? AND observed_at <= ?",
                               (*RECEIPTS, due["cycle_id"], now))
        evidence = cycle_receipt
        if cycle_receipt is None:
            status = "stale" if last_success else "needs_check"
        else:
            status = cycle_receipt["result"]
    else:
        evidence = latest("kind IN (?, ?, 'heartbeat', 'query') AND observed_at <= ?", (*RECEIPTS, now))
        if evidence is None:
            status = "waiting" if upcoming else "unknown"
        elif evidence["valid_until"] is not None and now >= evidence["valid_until"]:
            status = "stale"
        else:
            status = evidence["result"]
    return {"status": status, "last_success": last_success, "evidence": evidence,
            "due": due, "next_expected": upcoming, "cycle_receipt": cycle_receipt, "liveness": liveness,
            "notification": latest("kind = 'notification' AND observed_at <= ?", (now,)),
            "refresh": latest("kind = 'refresh' AND observed_at <= ?", (now,))}


def _status(db, payload, now):
    _fields(payload, "task_id")
    row = _task(db, payload["task_id"])
    _monotonic(row, now)
    view = _reply(db, row, now)
    execution = None
    if row["fence"]:
        execution = {"worker_id": row["worker_id"], "fence": row["fence"], "claimed_at": row["claimed_at"],
                     "expires_at": row["lease_until"]}
    interrupted_at = row["interrupted_at"]
    if row["state"] == "running" and view["status"] == "interrupted":
        interrupted_at = row["lease_until"]
    return {**view, "created_at": row["created_at"], "updated_at": row["updated_at"], "reported_at": now,
            "definition": _definition(row), "definition_sha256": row["definition_sha256"],
            "last_execution": execution, "lease": execution if view["status"] == "running" else None,
            "last_interrupted_at": interrupted_at, "checkpoint_at": row["checkpoint_at"],
            "pending_action": _pending(db, row), "recovery_ref": row["recovery_ref"],
            "checkpoint": _checkpoint_value(row), "checkpoint_sha256": row["checkpoint_sha256"],
            "health": _health(db, row["task_id"], now)}


_READ = {"status": _status}
_WRITE = {"submit": _submit, "claim": _claim, "renew": _renew, "pause": _pause,
          "interrupt": _interrupt, "resume": _resume, "checkpoint": _checkpoint,
          "begin_action": _begin_action, "complete_action": _complete_action, "reconcile": _reconcile,
          "finish": _finish, "expect": _expect, "observe": _observe}
READ_ACTIONS = frozenset(_READ)
WRITE_ACTIONS = frozenset(_WRITE)


def handle(db: sqlite3.Connection, action: str, payload: dict, *, now: str) -> dict:
    """Use caller-verified identities and evidence. Commit before using an action grant."""
    _choice(action, "action", READ_ACTIONS | WRITE_ACTIONS)
    stamp = _stamp(now, utc_only=True)
    if action in _WRITE:
        if not db.in_transaction:
            raise ValueError("task writes require a caller-owned transaction")
        return _WRITE[action](db, payload, stamp)
    return _READ[action](db, payload, stamp)
