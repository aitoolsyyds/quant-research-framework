"""Index historical factor evidence without opening files or running producers.

The caller owns the transaction and the artifact reads. Keyed evidence carries
the decoded rows and a separate binding frozen by the reader at decode time.
Logical row hashes do not replace or independently verify physical file hashes.
The old momentum receipt adapter checks counts and file identities from its
arguments. Independent numeric review and business acceptance belong downstream.
"""

import csv
import io
import json
import re
import sqlite3
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from operator import itemgetter


READ_ACTIONS = frozenset({"validate", "get", "history", "list"})
WRITE_ACTIONS = frozenset({"register"})
KEY = ("security_id", "observation_date", "source_id", "component", "formula_version")
FINITE = frozenset({"FINITE", "REUSED_FINITE"})
HELD = frozenset({"HELD_SOURCE", "HELD_CLOCK", "HELD_VERSION"})
STATES = FINITE | HELD | {"RULE_NULL"}
RANK = {"plan": 0, "modeled_receipt": 1, "keyed": 2}
MOMENTUM_STATES = {
    "VALID": "FINITE",
    "INSUFFICIENT_MONTH_COUNT": "RULE_NULL",
    "MISSING_REQUIRED_MONTHLY_RETURN": "HELD_SOURCE",
}
MOMENTUM_ROUTE = ("JKP153:ret_12_1", "raw", "PROJECT_FIXEDSNAP_CLOSEADJ_COMPLETE_MONTH_ENDPOINTS_JKP_WINDOWS_v1")


def install(db: sqlite3.Connection):
    db.execute("""
        CREATE TABLE IF NOT EXISTS main.control_batch_registry (
            id INTEGER PRIMARY KEY,
            batch_id TEXT NOT NULL,
            fingerprint TEXT NOT NULL,
            status TEXT NOT NULL,
            registered_at TEXT NOT NULL,
            result TEXT NOT NULL,
            UNIQUE (batch_id, fingerprint)
        )
    """)


def _object(value, required, optional=()):
    if (type(value) is not dict or not set(required) <= value.keys()
            or value.keys() - set(required) - set(optional)):
        raise ValueError(f"Expected fields {', '.join(sorted(required))}")
    return value


def _text(value):
    if type(value) is not str or not value or value != value.strip() or "\x00" in value:
        raise ValueError("Expected nonempty text")
    return value


def _sha(value):
    if not re.fullmatch(r"[a-f0-9]{64}", _text(value)):
        raise ValueError("Expected a lowercase SHA-256")
    return value


def _pin(value):
    _object(value, ("path", "sha256"))
    _text(value["path"])
    _sha(value["sha256"])
    return value


def _count(value, minimum=0):
    if type(value) is not int or value < minimum:
        raise ValueError(f"Expected an integer count >= {minimum}")
    return value


def _day(value):
    parsed = date.fromisoformat(_text(value))
    if parsed.isoformat() != value:
        raise ValueError("Expected YYYY-MM-DD")
    return value


def _clock(value, *, utc_only=False):
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:[0-5]\d)",
                        _text(value)):
        raise ValueError("Expected ISO timestamp with explicit offset")
    parsed = datetime.fromisoformat(value)
    if utc_only and parsed.utcoffset() != timedelta(0):
        raise ValueError("Expected UTC")
    return parsed


def _json(value):
    try:
        return json.dumps(value, sort_keys=True, ensure_ascii=True, allow_nan=False, separators=(",", ":"))
    except (TypeError, ValueError) as error:
        raise ValueError("Expected JSON-safe batch evidence") from error


def _unique_object(pairs):
    result = {}
    for name, value in pairs:
        if name in result:
            raise ValueError(f"Duplicate JSON field: {name}")
        result[name] = value
    return result


def _csv(data, digest):
    if type(data) is not bytes or sha256(data).hexdigest() != _sha(digest):
        raise ValueError("Frozen CSV SHA-256 mismatch")
    reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
    try:
        if not reader.fieldnames or len(set(reader.fieldnames)) != len(reader.fieldnames):
            raise ValueError("Invalid frozen CSV header")
        for row in reader:
            if None in row or None in row.values():
                raise ValueError("Invalid frozen CSV row length")
            yield row
    except csv.Error as error:
        raise ValueError("Invalid frozen CSV") from error


def _routes(components):
    if type(components) is not list or not components:
        raise ValueError("Expected component routes")
    routes = set()
    for part in components:
        _object(part, KEY[2:])
        routes.add(tuple(_text(part[name]) for name in KEY[2:]))
    if len({route[:2] for route in routes}) != len(components):
        raise ValueError("Duplicate or conflicting component route")
    return routes


def _plan(plan):
    _object(plan, ("batch_id", "task_table_sha256", "first_observation", "last_observation",
                   "observation_count", "components", "required_inputs", "legacy_status"),
            ("component_table_sha256",))
    batch = _text(plan["batch_id"])
    first, last = (_day(plan[k]) for k in ("first_observation", "last_observation"))
    if (not re.fullmatch(rf"{first[:7]}-[a-z][a-z0-9]*(-mvp)?", batch)
            or not first <= last or last[:7] != first[:7]):
        raise ValueError("Batch and observation dates must describe the same month")
    span = (date.fromisoformat(last) - date.fromisoformat(first)).days + 1
    count = _count(plan["observation_count"], 1)
    if not (count <= span and (count == 1) == (span == 1)):
        raise ValueError("Invalid observation count")
    _sha(plan["task_table_sha256"])
    if "component_table_sha256" in plan:
        _sha(plan["component_table_sha256"])
    _text(plan["legacy_status"])
    roles = plan["required_inputs"]
    if type(roles) is not list or not roles or len({_text(role) for role in roles}) != len(roles):
        raise ValueError("Expected distinct input roles")
    routes = _routes(plan["components"])
    if batch.endswith("-mvp") and len(routes) != 1:
        raise ValueError("An MVP child has one route")
    return routes


def read_plan(task_table: bytes, *, task_table_sha256: str, batch_id: str,
              component_table: bytes | None = None, component_table_sha256: str | None = None) -> dict:
    """Adapt a frozen UTF-8 BOM task row. A parent needs its frozen component table."""
    _text(batch_id)
    matches = [r for r in _csv(task_table, task_table_sha256) if r.get("batch_id") == batch_id]
    if len(matches) != 1:
        raise ValueError("Expected one matching frozen task")
    task = matches[0]
    try:
        if task["lane"] != batch_id[8:].removesuffix("-mvp"):
            raise ValueError("Frozen task lane mismatch")
        if batch_id.endswith("-mvp"):
            if task["parent_batch_id"] != batch_id.removesuffix("-mvp"):
                raise ValueError("Invalid MVP parent")
            components = [{**{k: task[k] for k in KEY[3:]}, "source_id": task["mvp_source_id"]}]
        else:
            components = [
                {key: row[key] for key in KEY[2:]}
                for row in _csv(component_table, component_table_sha256) if row["lane"] == task["lane"]
            ]
        if (len(components) != int(task["component_count"])
                or len({c["source_id"] for c in components}) != int(task["indicator_count"])
                or task["month"] != batch_id[:7]
                or task["frequency"] not in {"daily", "monthly"}
                or (task["frequency"] == "monthly" and int(task["observation_count"]) != 1)):
            raise ValueError("Frozen task scope mismatch")
        plan = {
            "batch_id": batch_id, "task_table_sha256": task_table_sha256,
            "first_observation": task["first_observation"], "last_observation": task["last_observation"],
            "observation_count": int(task["observation_count"]), "components": components,
            "required_inputs": task["input_ids"].split(","), "legacy_status": task["status"],
        }
        if not batch_id.endswith("-mvp"):
            plan["component_table_sha256"] = component_table_sha256
    except KeyError as error:
        raise ValueError(f"Missing frozen CSV field: {error.args[0]}") from error
    _plan(plan)
    return plan


def adapt_momentum_receipt(plan: dict, *, evidence_at: str, input_manifest: bytes,
                           scope_manifest: bytes, receipt: bytes, receipt_path: str,
                           checked_result_sha256: str, checked_keys_sha256: str) -> dict:
    """Adapt an existing 月末v1 JSON receipt. Caller streams hashes of the two Parquet files."""
    routes = _plan(plan)
    _clock(evidence_at)
    _text(receipt_path)
    _sha(checked_result_sha256)
    _sha(checked_keys_sha256)
    try:
        inputs, scope_index, report = [
            json.loads(blob, object_pairs_hook=_unique_object)
            for blob in (input_manifest, scope_manifest, receipt)
        ]
        scope = scope_index[plan["batch_id"]]
        contract = inputs["contract"]
        input_hash = sha256(input_manifest).hexdigest()
        if (
            routes != {tuple(contract[name] for name in KEY[2:])}
            or contract["source_id"] != "JKP153:ret_12_1"
            or contract["lane"] != "month56"
            or not plan["batch_id"].endswith("-month56-mvp")
            or inputs["strict_known_at_proven"] is not False
            or inputs["task_sha256"] != plan["task_table_sha256"]
            or inputs["scope"] != sha256(scope_manifest).hexdigest()
            or report["binding"] != input_hash
            or report["month"] != plan["batch_id"][:7]
            or scope["status"] != "MODELED_SCOPE_ONLY"
            or report["sha256"] != checked_result_sha256
            or scope["sha256"] != checked_keys_sha256
            or _count(report["rows"]) != sum(_count(v) for v in report["counts"].values())
        ):
            raise ValueError("Model receipt scope, binding or artifact hash mismatch")
        return {
            "plan": plan, "evidence_at": evidence_at,
            "evidence": {
                "kind": "modeled_receipt", "input_binding_sha256": input_hash,
                "source_model": "month_end_model", "expected_rows": scope["rows"],
                "outside_unknown": scope["unknown"], "counts": report["counts"],
                "report": {"path": receipt_path, "sha256": sha256(receipt).hexdigest()},
                "expected_keys": {"path": scope["path"], "sha256": checked_keys_sha256},
                "result": {"path": report["path"], "sha256": checked_result_sha256},
            },
        }
    except (KeyError, TypeError, AttributeError) as error:
        raise ValueError("Malformed monthly momentum manifest") from error


def _row_key(row, plan):
    key = tuple(_text(row[k]) for k in KEY)
    if not plan["first_observation"] <= _day(key[1]) <= plan["last_observation"]:
        raise ValueError("Observation outside the batch")
    return key


def _digest(value):
    return sha256(_json(value).encode()).hexdigest()


def decoded_binding(plan, evidence):
    """Freeze at the trusted decoder, before transporting the ordered JSON rows."""
    rows = {field: _digest(evidence[field]) for field in ("expected_rows", "result_rows")}
    pins = {k: evidence[k] for k in ("run_id", "input_binding_sha256", "sources",
                                     "expected_keys", "results", "report")}
    return {**rows, "binding_sha256": _digest({
        "format": "keyed-rows-v1", "plan": _plan_identity(plan), "pins": pins, "rows": rows,
    })}


def _index_rows(rows, plan, routes, evidence_at):
    _object(rows, ("kind", "run_id", "input_binding_sha256", "sources", "report",
                   "expected_keys", "results", "expected_rows", "result_rows", "decoded"))
    _text(rows["run_id"])
    _sha(rows["input_binding_sha256"])
    _pin(rows["report"])
    _pin(rows["expected_keys"])
    sources = _object(rows["sources"], set(plan["required_inputs"]) - {"interface"}, {"interface"})
    for source in sources.values():
        _object(source, ("version", "clock_evidence", "files"))
        _text(source["version"])
        _text(source["clock_evidence"])
        if type(source["files"]) is not list or not source["files"]:
            raise ValueError("Source needs pinned files")
        for pin in source["files"]:
            _pin(pin)
    if type(rows["results"]) is not list or (rows["result_rows"] and not rows["results"]):
        raise ValueError("Results need pinned shards")
    for pin in rows["results"]:
        _pin(pin)
    if type(rows["expected_rows"]) is not list or type(rows["result_rows"]) is not list:
        raise ValueError("Expected key and result lists")
    if rows["decoded"] != decoded_binding(plan, rows):
        raise ValueError("Decoded row or evidence binding mismatch")
    expected = {}
    for row in rows["expected_rows"]:
        _object(row, (*KEY, "cutoff_utc"))
        key = _row_key(row, plan)
        if key in expected or key[2:] not in routes:
            raise ValueError("Duplicate or unplanned expected key")
        expected[key] = _clock(row["cutoff_utc"], utc_only=True)
    days = {key[1] for key in expected}
    if (len(days) != plan["observation_count"]
            or min(days) != plan["first_observation"] or max(days) != plan["last_observation"]
            or {key[2:] for key in expected} != routes):
        raise ValueError("Expected-key manifest lacks planned dates or component routes")
    states, seen, problems, held = Counter(), set(), [], []
    component_ids = {route[:2] for route in routes}
    for row in rows["result_rows"]:
        _object(row, (*KEY, "cutoff_utc", "state", "raw_value"),
                ("available_utc", "reason", "provenance_id"))
        key = _row_key(row, plan)
        state = _text(row["state"])
        if state not in STATES:
            raise ValueError("Unknown factor output state")
        cutoff = _clock(row["cutoff_utc"], utc_only=True)
        if state in FINITE:
            raw = row["raw_value"]
            if type(raw) not in (int, float, str):
                raise ValueError("Expected a finite raw factor value")
            try:
                if not Decimal(str(raw)).is_finite():
                    raise ValueError("Expected a finite raw factor value")
            except InvalidOperation as error:
                raise ValueError("Expected a finite raw factor value") from error
            _text(row.get("provenance_id"))
            available = _clock(row.get("available_utc"), utc_only=True)
        else:
            _text(row.get("reason"))
            if row["raw_value"] not in (None, "") or row.get("available_utc") not in (None, ""):
                raise ValueError("A null or held result cannot contain a value or availability")
            available = None
        if row.get("reason") is not None:
            _text(row["reason"])
        reason_state = MOMENTUM_STATES.get(row.get("reason")) if key[2:] == MOMENTUM_ROUTE else None
        if key[2:] not in routes and key[2:4] in component_ids:
            issue = "version_conflict"
        elif key not in expected:
            issue = "unexpected_key"
        elif key in seen:
            issue = "duplicate_result"
        elif cutoff != expected[key]:
            issue = "cutoff_mismatch"
        elif available is not None and available > cutoff:
            issue = "late_result"
        elif available is not None and available > evidence_at:
            issue = "availability_after_evidence"
        elif state == "RULE_NULL" and reason_state != "RULE_NULL":
            issue = "unverified_rule_null"
            if reason_state in HELD:
                seen.add(key)
                states[reason_state] += 1
                held.append({"key": key, "state": reason_state, "reason": row["reason"]})
                issue = "state_reason_mismatch"
        elif reason_state and reason_state != state and not (state in FINITE and reason_state in FINITE):
            issue = "state_reason_mismatch"
        else:
            seen.add(key)
            states[state] += 1
            if state in HELD:
                held.append({"key": key, "state": state, "reason": row["reason"]})
            continue
        problems.append({"key": key, "issue": issue})
    missing = sorted(expected.keys() - seen)
    return (
        _coverage(len(expected), states, 0),
        {"missing_keys": missing, "held_keys": held, "anomalies": problems},
    )


def _coverage(expected, states, outside_unknown):
    observed = sum(states.values())
    if observed > expected:
        raise ValueError("Batch counts exceed independently enumerated keys")
    held = sum(states.get(key, 0) for key in HELD)
    missing = expected - observed
    return {
        "status": "partial" if missing or held or outside_unknown else "complete_for_manifest",
        "expected": expected, "observed": observed, "missing_outputs": missing,
        "finite": sum(states.get(key, 0) for key in FINITE),
        "rule_null": states.get("RULE_NULL", 0), "held": held, "outside_unknown": outside_unknown,
        "states": dict(states),
    }


def _validate(payload, now):
    _object(payload, ("plan", "evidence_at", "evidence"))
    plan, evidence = payload["plan"], payload["evidence"]
    routes = _plan(plan)
    stamp = _clock(payload["evidence_at"])
    if stamp > now:
        raise ValueError("Batch evidence cannot be in the future")
    if type(evidence) is not dict or _text(evidence.get("kind")) not in RANK:
        raise ValueError("Unknown evidence kind")
    kind = evidence["kind"]
    status, details, coverage = "validated", {}, {"status": "unknown"}
    links = {}
    clock_status = "unverified"
    if kind == "plan":
        _object(evidence, ("kind",))
    elif kind == "modeled_receipt":
        _object(evidence, ("kind", "input_binding_sha256", "source_model", "expected_rows",
                           "outside_unknown", "counts", "report", "expected_keys", "result"))
        if (evidence["source_model"] != "month_end_model" or len(routes) != 1
                or next(iter(routes))[0] != "JKP153:ret_12_1"
                or not plan["batch_id"].endswith("-month56-mvp")):
            raise ValueError("Unknown modeled receipt family")
        _sha(evidence["input_binding_sha256"])
        links = {k: _pin(evidence[k]) for k in ("report", "expected_keys", "result")}
        counts = _object(evidence["counts"], (), MOMENTUM_STATES)
        coverage = _coverage(_count(evidence["expected_rows"], 1),
                             {MOMENTUM_STATES[k]: _count(v) for k, v in counts.items()},
                             _count(evidence["outside_unknown"]))
        if coverage["status"] == "complete_for_manifest":
            coverage["status"] = "counts_reconciled_for_manifest"
        details = {"reported_reasons": counts}
        clock_status = "modeled_only"
    else:
        coverage, details = _index_rows(evidence, plan, routes, stamp)
        links = {k: evidence[k] for k in ("run_id", "report", "expected_keys", "results", "sources", "decoded")}
        # Keep the decoder's ordered transport hashes intact. History compares logical rows.
        links["result_rows_by_key_sha256"] = _digest(sorted(evidence["result_rows"], key=itemgetter(*KEY)))
        if details["anomalies"]:
            status = ("version_conflict" if any(row["issue"] == "version_conflict"
                                               for row in details["anomalies"]) else "rejected")
            coverage["status"] = "partial"
        clock_status = "declared_per_row"
    return {
        "status": status, "batch_id": plan["batch_id"], "plan": plan, "kind": kind,
        "evidence_at": stamp.astimezone(timezone.utc).isoformat(), "coverage": coverage,
        "failure_scope": details, "evidence_links": links,
        "input_binding_sha256": evidence.get("input_binding_sha256"),
        "clock_status": clock_status, "method_validity": "unassessed",
        "full_scope_accepted": False, "business_adopted": False,
    }


def _plan_identity(plan):
    return {k: v for k, v in plan.items() if k != "legacy_status"} | {
        "required_inputs": sorted(plan["required_inputs"]),
        "components": sorted(_routes(plan["components"])),
    }


def _record(row):
    result = json.loads(row["result"])
    result.update(receipt_id=row["id"], fingerprint=row["fingerprint"],
                  registered_at=row["registered_at"], status=row["status"])
    return result


def _current(db, batch_id):
    cursor = db.cursor()
    cursor.row_factory = sqlite3.Row
    return cursor.execute("""
        SELECT * FROM main.control_batch_registry WHERE batch_id = ? AND status = 'registered'
        ORDER BY id DESC LIMIT 1
    """, (batch_id,)).fetchone()


def _conflicts_with_history(db, new):
    after = new["evidence_links"]
    shards = {pin["sha256"] for pin in after["results"]}
    for row in db.execute("""SELECT result FROM main.control_batch_registry
                             WHERE batch_id = ? AND status = 'registered'""", (new["batch_id"],)):
        old = json.loads(row["result"])
        if old["kind"] != "keyed":
            continue
        before = old["evidence_links"]
        same_input = old["input_binding_sha256"] == new["input_binding_sha256"]
        if before["run_id"] == after["run_id"] and (not same_input or "decoded" not in before):
            return True
        if same_input and (before["expected_keys"] != after["expected_keys"]
                           or before["sources"] != after["sources"]):
            return True
        if "decoded" not in before:
            continue
        if (before["expected_keys"]["sha256"] == after["expected_keys"]["sha256"]
                and before["decoded"]["expected_rows"] != after["decoded"]["expected_rows"]):
            return True
        if {pin["sha256"] for pin in before["results"]} != shards:
            continue
        prior = before["decoded"]["result_rows"]
        if prior == after["decoded"]["result_rows"]:
            continue
        # A legacy digest may already be in key order. Otherwise require proof of equivalence.
        if before.get("result_rows_by_key_sha256", prior) != after["result_rows_by_key_sha256"]:
            return True
    return False


def _registration_status(db, old, new):
    if _plan_identity(old["plan"]) != _plan_identity(new["plan"]):
        return "version_conflict"
    old_rank, new_rank = RANK[old["kind"]], RANK[new["kind"]]
    older = _clock(new["evidence_at"]) < _clock(old["evidence_at"])
    if new_rank < old_rank or (older and (old_rank > 0 or new_rank == old_rank)):
        return "stale"
    if new_rank == old_rank and new["evidence_at"] == old["evidence_at"]:
        return "conflict"
    if new["kind"] == "keyed" and _conflicts_with_history(db, new):
        return "version_conflict"
    return "registered"


def handle(db, action: str, payload: dict, *, now: str) -> dict:
    """Validate/register {plan, evidence_at, evidence}, get/history by batch_id, or list."""
    clock = _clock(now, utc_only=True)
    if type(action) is not str or action not in READ_ACTIONS | WRITE_ACTIONS:
        raise ValueError("Unknown batch registry action")
    if action == "list":
        _object(payload, ())
        rows = db.execute("""
            SELECT * FROM main.control_batch_registry WHERE id IN (
                SELECT MAX(id) FROM main.control_batch_registry WHERE status = 'registered' GROUP BY batch_id
            ) ORDER BY batch_id
        """)
        return {"status": "ok", "batches": [_record(row) for row in rows]}
    if action in {"get", "history"}:
        _object(payload, ("batch_id",))
        batch_id = _text(payload["batch_id"])
        if action == "history":
            rows = db.execute("SELECT * FROM main.control_batch_registry WHERE batch_id = ? ORDER BY id", (batch_id,))
            return {"status": "ok", "records": [_record(row) for row in rows]}
        row = _current(db, batch_id)
        return _record(row) if row else {"status": "not_found", "batch_id": batch_id}
    result = _validate(payload, clock)
    if action == "validate":
        return result
    fingerprint = sha256(_json({**payload, "evidence_at": result["evidence_at"]}).encode()).hexdigest()
    batch_id = result["batch_id"]
    previous = db.execute(
        "SELECT * FROM main.control_batch_registry WHERE batch_id = ? AND fingerprint = ?", (batch_id, fingerprint),
    ).fetchone()
    if previous:
        return _record(previous)
    current = _current(db, batch_id)
    if result["status"] == "validated":
        status = _registration_status(db, _record(current), result) if current else "registered"
    else:
        status = result["status"]
    if current and status != "registered":
        result["current_receipt_id"] = current["id"]
    row = db.execute("""
        INSERT INTO main.control_batch_registry (batch_id, fingerprint, status, registered_at, result)
        VALUES (?, ?, ?, ?, ?) RETURNING *
    """, (batch_id, fingerprint, status, clock.isoformat(), _json(result))).fetchone()
    return _record(row)


def verified_rows(db, payload, *, receipt_sha256, now):
    """Revalidate the reader's decoded original against the current D00-11 receipt."""
    if not db.in_transaction:
        raise ValueError("TRANSACTION_REQUIRED")
    batch_id = payload["plan"]["batch_id"]
    saved = handle(db, "get", {"batch_id": batch_id}, now=now)
    if saved["status"] != "registered":
        raise ValueError("MISSING_BATCH_REGISTRATION")
    if _clock(saved["registered_at"]) > _clock(now):
        raise ValueError("FUTURE_BATCH_REGISTRATION")
    # The host pins the receipt separately from the period archive.
    from .contracts import digest
    if digest(saved) != _sha(receipt_sha256):
        raise ValueError("BATCH_REGISTRATION_CHANGED")
    checked = handle(db, "validate", payload, now=saved["registered_at"])
    fingerprint = _digest({**payload, "evidence_at": checked["evidence_at"]})
    rebuilt = dict(checked, receipt_id=saved["receipt_id"], registered_at=saved["registered_at"],
                   status="registered", fingerprint=fingerprint)
    if checked["status"] != "validated" or digest(rebuilt) != receipt_sha256:
        raise ValueError("BATCH_ORIGINAL_CONFLICT")
    if checked["kind"] != "keyed" or checked["coverage"]["status"] != "complete_for_manifest":
        raise ValueError("INCOMPLETE_BATCH_REGISTRATION")
    return saved, payload["evidence"]["result_rows"]
