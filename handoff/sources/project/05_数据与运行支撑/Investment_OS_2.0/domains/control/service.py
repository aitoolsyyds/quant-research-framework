"""Single local transaction boundary. No job runner or network dispatch."""
from collections import Counter
from contextlib import closing, contextmanager
from datetime import datetime, UTC
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from . import authority, batch_registry, contracts, tasks
from .storage import STATE, verify_state, check_database

MODULES = {m.__name__.split(".")[-1]: m for m in (tasks, authority, contracts, batch_registry)}
APPLICATION = 0x51303031
VERSION = 1


def _fingerprint(value):
    return sha256(json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False,
                             separators=(",", ":")).encode()).hexdigest()


_CONTROL_COLUMNS = {
    "control_tasks": ("task_id category business_key definition definition_sha256 state created_at updated_at "
                      "reason worker_id fence claimed_at lease_until interrupted_at checkpoint checkpoint_sha256 "
                      "checkpoint_at recovery_ref"),
    "control_task_submissions": "submitted_id task_id",
    "control_task_dependencies": "task_id prerequisite_id",
    "control_task_actions": ("task_id action_key fence action_sha256 outcome started_at resolved_at "
                             "source evidence_ref"),
    "control_task_health": ("task_id kind event_id cycle_id result source evidence_ref observed_at "
                            "recorded_at valid_until due_at earliest_at"),
    "control_authority_event": "seq kind object_key event_id recorded_at body",
    "control_contracts": "seq kind identifier transfer_id request_sha256 body body_sha256",
    "control_batch_registry": "id batch_id fingerprint status registered_at result",
    "control_events": "seq operation request_sha256 result_sha256 recorded_at",
}
_COMPOSITE_KEYS = {
    "control_task_dependencies": ("task_id", "prerequisite_id"),
    "control_task_actions": ("task_id", "action_key", "fence"),
    "control_task_health": ("task_id", "kind", "event_id"),
}


def validate_schema(db):
    """Check the schema in the same snapshot as the operation, without repairing it."""
    version = (db.execute("PRAGMA application_id").fetchone()[0],
               db.execute("PRAGMA user_version").fetchone()[0])
    if version != (APPLICATION, VERSION):
        raise ValueError("Unknown control database or version")
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    for table, fields in _CONTROL_COLUMNS.items():
        columns = db.execute(f"PRAGMA table_xinfo({table})").fetchall()
        names = fields.split()
        key = tuple(c[1] for c in sorted(columns, key=lambda c: c[5]) if c[5])
        if (table not in tables or [c[1] for c in columns] != names
                or key != _COMPOSITE_KEYS.get(table, (names[0],))):
            raise ValueError(f"Unexpected control schema: {table}")
    index = db.execute("SELECT sql FROM sqlite_master WHERE type='index' "
                       "AND name='control_task_one_pending_action'").fetchone()
    required = next(sql for sql in tasks.SCHEMA if "control_task_one_pending_action" in sql)
    if not index or index[0].split() != required.replace("IF NOT EXISTS ", "").split():
        raise ValueError("Missing or invalid pending action index")


def _schema(db):
    for module in MODULES.values():
        module.install(db)
    db.execute("""CREATE TABLE IF NOT EXISTS control_events(
        seq INTEGER PRIMARY KEY, operation TEXT NOT NULL, request_sha256 TEXT NOT NULL,
        result_sha256 TEXT NOT NULL, recorded_at TEXT NOT NULL)""")
    db.execute(f"PRAGMA application_id={APPLICATION}")
    db.execute(f"PRAGMA user_version={VERSION}")


@contextmanager
def _transaction(state, *, write=False, create=False):
    state = verify_state(Path(state))
    path = state / "control.sqlite3"
    check_database(path, create=create)
    mode = "rwc" if create else "rw" if write else "ro"
    with closing(sqlite3.connect(path.as_uri() + "?mode=" + mode, uri=True,
                                 isolation_level=None, timeout=10)) as db:
        identity = path.stat()
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA temp_store=MEMORY")
        if not write:
            db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        try:
            if create and not db.execute("SELECT 1 FROM sqlite_master").fetchone():
                if not db.execute("PRAGMA application_id").fetchone()[0] and not db.execute("PRAGMA user_version").fetchone()[0]:
                    _schema(db)
            validate_schema(db)
            yield db
            if write:
                verify_state(state)
                check_database(path)
                current = path.stat()
                if (identity.st_dev, identity.st_ino) != (current.st_dev, current.st_ino):
                    raise RuntimeError("Control database replaced")
            db.commit()
        except BaseException:
            db.rollback()
            raise


def initialize_control(state=STATE):
    with _transaction(state, write=True, create=True):
        pass


def overview(state=STATE):
    path = verify_state(state) / "control.sqlite3"
    if not path.is_file():
        return {"initialized": False}
    with _transaction(state) as db:
        now = datetime.now(UTC).isoformat(timespec="microseconds")
        counts = Counter(tasks.handle(db, "status", {"task_id": row[0]}, now=now)["status"]
                         for row in db.execute("SELECT task_id FROM control_tasks"))
        return {"initialized": True, "schema": VERSION, "task_states": counts,
                "last_event": db.execute("SELECT max(seq) FROM control_events").fetchone()[0]}


def _log(db, operation, request, result, now):
    db.execute("""INSERT INTO control_events(operation,request_sha256,result_sha256,recorded_at)
                  VALUES (?,?,?,?)""", (operation, _fingerprint(request), _fingerprint(result), now))


def import_decision(source_ref, *, verifier, state=STATE):
    """Only a trusted in-process adapter can resolve a native decision."""
    with _transaction(state, write=True) as db:
        now = datetime.now(UTC).isoformat(timespec="microseconds")
        before = db.total_changes
        result = authority.import_verified_decision(db, source_ref, now=now, verifier=verifier)
        if db.total_changes > before:
            _log(db, "authority.import_verified_decision", source_ref, result, now)
        return result


def _check_run(definition, payload):
    config, inputs = payload.get("config"), payload.get("inputs")
    if (type(config) is not dict or config.get("version") != definition["config_version"]
            or ("config_sha256" in definition and config.get("digest") != definition["config_sha256"])
            or payload.get("scope") != definition["scope"]):
        raise ValueError("Run configuration or scope mismatch")
    if inputs:
        if type(inputs) is not dict or set(inputs) != set(definition["input_refs"]):
            raise ValueError("Run input references changed")
        digest = next(iter(inputs.values())) if len(inputs) == 1 else _fingerprint(inputs)
        if digest != definition["input_sha256"]:
            raise ValueError("Run input digest mismatch")


def _check_resources(db, task, worker, now):
    definition = task["definition"]
    params = definition["params"]
    approval = definition["approval_ref"]
    if approval is not None:
        decision = params.get("decision")
        if (type(decision) is not dict or decision.get("decision_id") != approval
                or decision.get("scope") != definition["scope"] or decision.get("subject") != worker
                or decision.get("object_id") != task["task_id"]
                or decision.get("object_version") != definition["config_version"]):
            raise PermissionError("Task decision binding missing or changed")
        checked = authority.handle(db, "check_decision", decision, now=now)
        if checked["status"] != "applicable":
            raise PermissionError("Decision " + checked["status"])
    elif "decision" in params:
        raise PermissionError("An approval reference is required")
    # A lease confers no permission to spend money or execute an external operation.
    # Restrictions follow the event across duplicate submissions. A grant
    # still needs to name the canonical task and the exact worker below.
    ids = {task["task_id"]}
    ids.update(row[0] for row in db.execute(
        "SELECT submitted_id FROM control_task_submissions WHERE task_id=?", (task["task_id"],)))
    budgets = {resource for key in ids for resource in authority.resources_for_task(db, key)}
    if "resource_id" in params:
        if type(params["resource_id"]) is not str:
            raise ValueError("Invalid resource id")
        budgets.add(params["resource_id"])
    for resource in sorted(budgets):
        result = authority.handle(db, "budget", {"resource_id": resource}, now=now)
        if resource != params.get("resource_id") and ids.isdisjoint(result["bound_tasks"]):
            continue
        if result["status"] != "within_budget":
            raise PermissionError("Budget " + result["status"])
        terms = result["history"][-1]
        if task["task_id"] not in terms["tasks"] or terms["account"] != worker:
            raise PermissionError("Resource outside approved account or task set")


def dispatch(operation, payload, *, state=STATE, write=False, issue_verifier=None):
    """Trusted local maintenance only. No public route for mutations or decisions."""
    if type(operation) is not str or type(payload) is not dict or type(write) is not bool:
        raise ValueError("Expected a control operation and a JSON object")
    name, _, action = operation.partition(".")
    module = MODULES.get(name)
    if not module or action not in module.READ_ACTIONS | module.WRITE_ACTIONS:
        raise ValueError("Unknown control operation")
    mutate = action in module.WRITE_ACTIONS
    if mutate != write:
        raise PermissionError("Use explicit write mode only for mutations")
    _fingerprint(payload)
    with _transaction(state, write=mutate) as db:
        now = datetime.now(UTC).isoformat(timespec="microseconds")
        before = db.total_changes
        if operation in ("tasks.claim", "tasks.renew", "tasks.begin_action", "contracts.record_run"):
            task = tasks.handle(db, "status", {"task_id": payload.get("task_id")}, now=now)
            if operation == "contracts.record_run":
                _check_run(task["definition"], payload)
            else:
                _check_resources(db, task, payload.get("worker_id"), now)
        if operation == "authority.close_issue":
            result = authority.handle(db, action, payload, now=now, issue_verifier=issue_verifier)
        else:
            result = module.handle(db, action, payload, now=now)
        if operation == "authority.budget" and result.get("affected_tasks"):
            # Keep signed terms and their original IDs intact. Count affected tasks once.
            linked = db.execute("""SELECT COALESCE(s.task_id, item.value)
                FROM json_each(?) AS item LEFT JOIN control_task_submissions AS s
                ON s.submitted_id = item.value""", (json.dumps(result["affected_tasks"]),))
            result["affected_tasks"] = sorted({row[0] for row in linked})
        if operation == "tasks.begin_action" and result["status"] == "authorized":
            result = {**result, "status": "reserved", "external_authorization": False}
        if mutate and db.total_changes > before:
            _log(db, operation, payload, result, now)
        return result
