"""Offline control records. The caller owns authentication, transaction and clock.

A probe role describes a node's observed capability; it never grants the caller
a role. Only import_verified_decision can create a decision. Its verifier
resolves a native human source outside this module, independently of the request.
"""
import hashlib
import json
import re
import sqlite3
from datetime import UTC, datetime

READ_ACTIONS = frozenset({"capabilities", "budget", "issue", "issues", "decision", "check_decision"})
WRITE_ACTIONS = frozenset({"record_probe", "record_budget", "record_issue", "close_issue"})

PROBE_STATES = {"declared", "passed", "unauthenticated", "missing_tool", "permission_unknown",
                "permission_denied", "quota_exhausted", "rate_limited", "unknown"}
PROBE_KEY = ("task_id", "provider", "account", "node", "tool", "scope", "node_role")
TERMS = ("resource_id", "provider", "account", "subscription", "version", "currency",
         "limit_minor", "unit_price_minor", "tasks")
CHECK_FIELDS = {"decision_id", "revision", "subject", "scope", "object_id",
                "object_version", "amount_minor", "currency"}


def install(db: sqlite3.Connection):
    db.execute("""CREATE TABLE IF NOT EXISTS control_authority_event (
        seq INTEGER PRIMARY KEY, kind TEXT NOT NULL, object_key TEXT NOT NULL,
        event_id TEXT NOT NULL, recorded_at TEXT NOT NULL, body TEXT NOT NULL,
        UNIQUE(kind, event_id))""")
    db.execute("""CREATE INDEX IF NOT EXISTS control_authority_history
                  ON control_authority_event(kind, object_key, seq)""")


def _fields(p, required):
    if type(p) is not dict or p.keys() != set(required):
        raise ValueError("invalid or missing fields")


def _text(v):
    if type(v) is not str or not 1 <= len(v) <= 1024 or v.strip() != v or not v.isprintable():
        raise ValueError("expected nonempty printable text")
    return v


def _integer(v, minimum=0):
    if type(v) is not int or not minimum <= v <= 2**63 - 1:
        raise ValueError("expected bounded integer")
    return v


def _currency(v):
    if not re.fullmatch(r"[A-Z]{3}", _text(v)):
        raise ValueError("currency must be a three-letter uppercase code")


def _time(v):
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])", _text(v)):
        raise ValueError("expected ISO timestamp with offset")
    try:
        return datetime.fromisoformat(v).astimezone(UTC).isoformat(timespec="microseconds")
    except OverflowError as exc:
        raise ValueError("UTC timestamp out of range") from exc


def _texts(p, fields):
    for field in fields:
        _text(p[field])


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _event(row):
    return {"recorded_at": row["recorded_at"], **json.loads(row["body"])}


def _history(db, kind, key):
    rows = db.execute("""SELECT recorded_at, body FROM control_authority_event
                         WHERE kind=? AND object_key=? ORDER BY seq""", (kind, key))
    return [_event(row) for row in rows]


def _existing(db, kind, p):
    row = db.execute("SELECT body, recorded_at FROM control_authority_event WHERE kind=? AND event_id=?",
                     (kind, p["event_id"])).fetchone()
    if row is None:
        return None
    if row["body"] != _json(p):
        raise ValueError("event identifier reused with different content")
    return _event(row)


def _append(db, kind, key, p, now):
    existing = _existing(db, kind, p)
    if existing is not None:
        return existing
    db.execute("""INSERT INTO control_authority_event(kind, object_key, event_id, recorded_at, body)
                  VALUES(?,?,?,?,?)""", (kind, key, p["event_id"], now, _json(p)))
    return {"recorded_at": now, **p}


def _latest_by_key(db, kind, task_id=None):
    # Filter by the task stored in the immutable probe key before grouping.
    args = [kind]
    query = "SELECT max(seq) FROM control_authority_event WHERE kind=?"
    if task_id is not None:
        query += " AND json_extract(body,'$.task_id')=?"
        args.append(task_id)
    rows = db.execute(f"""SELECT recorded_at, body FROM control_authority_event
                          WHERE seq IN ({query} GROUP BY object_key) ORDER BY seq""", args)
    return [_event(row) for row in rows]


def _capabilities(db, task_id, now):
    probes = _latest_by_key(db, "probe", task_id)
    passed = [p for p in probes if p["outcome"] == "passed" and p["recorded_at"] <= now]
    if not passed:
        return {"items": probes, "available": []}

    # A receipt identifies one observation. Inspect earlier and cross-task
    # claims too, without exposing the other tasks in the response.
    fields = (*PROBE_KEY, "observed_at", "outcome")
    receipts = _json(sorted({p["native_receipt"] for p in passed}))
    rows = db.execute("""SELECT body FROM control_authority_event
                         WHERE kind='probe' AND json_extract(body, '$.native_receipt')
                         IN (SELECT value FROM json_each(?))""", (receipts,))
    seen, conflicts = {}, set()
    for row in rows:
        item = json.loads(row["body"])
        ref = item["native_receipt"]
        observation = tuple(item[k] for k in fields)
        if seen.setdefault(ref, observation) != observation:
            conflicts.add(ref)
    result = {"items": probes, "available": [p for p in passed if p["native_receipt"] not in conflicts]}
    if conflicts:
        result["conflicted_events"] = [p["event_id"] for p in passed if p["native_receipt"] in conflicts]
    return result


def _record_probe(db, p, now):
    _fields(p, {*PROBE_KEY, "event_id", "outcome", "native_receipt", "observed_at"})
    _texts(p, (*PROBE_KEY, "event_id", "outcome"))
    if p["outcome"] not in PROBE_STATES:
        raise ValueError("unknown probe outcome")
    if p["outcome"] != "declared" or p["native_receipt"] is not None:
        _text(p["native_receipt"])
    p = {**p, "observed_at": _time(p["observed_at"])}
    if p["observed_at"] > now:
        raise ValueError("future observation")
    key = _json([p[k] for k in PROBE_KEY])
    history = _history(db, "probe", key)
    if history and p["observed_at"] <= history[-1]["observed_at"]:
        existing = _existing(db, "probe", p)
        if existing:
            return existing
        raise ValueError("probe time does not advance")
    return _append(db, "probe", key, p, now)


def import_verified_decision(db: sqlite3.Connection, source_ref: str, *, now: str, verifier=None) -> dict:
    """Import only claims returned by a trusted, caller-installed verifier.

    verifier(source_ref) must authenticate the original user and exact instruction
    (including revision, terms, dates and revocation). Unknown references return
    None or raise PermissionError. Never expose this function as an action.
    """
    now, source_ref = _time(now), _text(source_ref)
    if not callable(verifier):
        raise PermissionError("trusted source verifier required")
    claims = verifier(source_ref)
    if type(claims) is not dict:
        raise PermissionError("no verified native human decision")
    _fields(claims, (CHECK_FIELDS - {"amount_minor"}) | {"actor", "source_sha256", "max_minor",
            "issued_at", "valid_from", "expires_at", "disposition"})
    _texts(claims, ("decision_id", "subject", "scope", "object_id", "object_version", "actor",
                    "disposition", "source_sha256"))
    if not re.fullmatch(r"[a-f0-9]{64}", claims["source_sha256"]):
        raise ValueError("invalid source digest")
    _integer(claims["revision"], 1)
    _integer(claims["max_minor"])
    _currency(claims["currency"])
    if claims["disposition"] not in {"grant", "revoke", "deny"}:
        raise ValueError("unknown disposition")
    p = {**claims, "event_id": source_ref}
    for field in ("issued_at", "valid_from", "expires_at"):
        p[field] = _time(p[field])
    if not (p["issued_at"] <= now and p["issued_at"] <= p["valid_from"] < p["expires_at"]):
        raise ValueError("invalid decision window")
    existing = _existing(db, "decision", p)
    if existing:
        return existing
    history = _history(db, "decision", p["decision_id"])
    if p["revision"] != len(history) + 1 or (history and p["issued_at"] < history[-1]["issued_at"]):
        raise ValueError("missing or stale decision revision")
    return _append(db, "decision", p["decision_id"], p, now)


def _check_decision(db, p, now):
    _fields(p, CHECK_FIELDS)
    _texts(p, ("decision_id", "subject", "scope", "object_id", "object_version"))
    _integer(p["revision"], 1)
    _integer(p["amount_minor"])
    _currency(p["currency"])
    history = _history(db, "decision", p["decision_id"])
    if not history:
        return {"status": "missing"}
    return _decision_history_status(history, p, now)


def _decision_history_status(history, p, now):
    """Only an ordered, complete prefix can grant access. Keep denials and revocations."""
    result = _decision_status(history[-1], p, now)
    if result["status"] != "applicable":
        return result
    previous = None
    for revision, event in enumerate(history, 1):
        recorded = _time(event["recorded_at"])
        if recorded > now:
            return {"status": "future_decision"}
        if (event["decision_id"] != p["decision_id"] or event["revision"] != revision
                or _time(event["issued_at"]) > recorded
                or (previous is not None and recorded < previous)):
            return {"status": "decision_time_conflict"}
        previous = recorded
    return result


def _decision_status(current, p, now):
    if current["revision"] != p["revision"]:
        status = "revision_mismatch"
    elif current["disposition"] != "grant":
        status = "revoked" if current["disposition"] == "revoke" else "denied"
    elif any(current[k] != p[k] for k in ("subject", "object_id", "object_version", "scope", "currency")):
        status = "scope_mismatch"
    elif not current["valid_from"] <= now < current["expires_at"]:
        status = "outside_window"
    elif p["amount_minor"] > current["max_minor"]:
        status = "amount_exceeded"
    else:
        status = "applicable"
    return {"status": status, "source_ref": current["event_id"], "revision": current["revision"]}


def budget_terms_digest(p):
    """Object version a human decision must bind for budget.configure."""
    terms = {k: p[k] for k in TERMS}
    terms["tasks"] = sorted(terms["tasks"])
    return hashlib.sha256(_json(terms).encode()).hexdigest()


def _record_budget(db, p, now):
    _fields(p, {*TERMS, "event_id", "used_minor", "billing_receipt", "quota_state", "decision_id",
                "revision", "observed_at"})
    _texts(p, ("resource_id", "provider", "account", "subscription", "version", "event_id", "quota_state"))
    _currency(p["currency"])
    if type(p["tasks"]) is not list or not p["tasks"]:
        raise ValueError("expected affected task identifiers")
    tasks = [_text(task) for task in p["tasks"]]
    if len(set(tasks)) != len(tasks):
        raise ValueError("duplicate task")
    p = {**p, "tasks": sorted(tasks), "observed_at": _time(p["observed_at"])}
    for field in ("limit_minor", "unit_price_minor", "used_minor"):
        if p[field] is not None:
            _integer(p[field])
    if p["quota_state"] not in {"unknown", "available", "exhausted"}:
        raise ValueError("invalid quota state")
    if p["used_minor"] is not None or p["quota_state"] != "unknown" or p["billing_receipt"] is not None:
        _text(p["billing_receipt"])
    if p["decision_id"] is not None or p["revision"] is not None:
        _text(p["decision_id"])
        _integer(p["revision"], 1)
    if p["observed_at"] > now:
        raise ValueError("future billing observation")
    existing = _existing(db, "budget", p)
    if existing:
        return existing
    history = _history(db, "budget", p["resource_id"])
    if history and p["observed_at"] <= history[-1]["observed_at"]:
        raise ValueError("billing observation did not advance")
    return _append(db, "budget", p["resource_id"], p, now)


def _budget_request(p):
    return {"decision_id": p["decision_id"], "revision": p["revision"], "subject": p["account"],
            "scope": "budget.configure", "object_id": p["resource_id"],
            "object_version": budget_terms_digest(p), "amount_minor": p["limit_minor"],
            "currency": p["currency"]}


def _bound_tasks(db, history, approval):
    # Only verified terms can release a task. Replay in insertion order, even
    # when grants, revocations and observations share the same timestamp.
    if approval["status"] == "applicable":
        return history[-1]["tasks"]
    tasks = set()
    for item in reversed(history):
        tasks.update(item["tasks"])
        if item["decision_id"] is None or item["limit_minor"] is None:
            continue
        prior = db.execute("""SELECT recorded_at, body FROM control_authority_event
            WHERE kind='decision' AND object_key=? AND seq < (
                SELECT seq FROM control_authority_event WHERE kind='budget' AND event_id=?)
            ORDER BY seq""", (item["decision_id"], item["event_id"]))
        decisions = [_event(row) for row in prior]
        if decisions:
            decision = _decision_history_status(decisions, _budget_request(item), item["recorded_at"])
            if decision["status"] == "applicable":
                break
    return sorted(tasks)


def resources_for_task(db, task_id):
    return {row[0] for row in db.execute("""SELECT DISTINCT object_key FROM control_authority_event
            WHERE kind='budget' AND EXISTS (
                SELECT 1 FROM json_each(body, '$.tasks') WHERE value=?)""", (task_id,))}


def _budget(db, resource_id, now):
    history = _history(db, "budget", resource_id)
    if not history:
        return {"status": "missing", "history": []}
    p = history[-1]
    if any(event["recorded_at"] > now for event in history):
        bound = sorted({task for event in history for task in event["tasks"]})
        return {"status": "future_budget", "approval": {"status": "not_yet_recorded"},
                "remaining_minor": None, "bound_tasks": bound, "affected_tasks": bound,
                "history": history}
    approval = {"status": "missing"}
    if p["decision_id"] is not None and p["limit_minor"] is not None:
        approval = _check_decision(db, _budget_request(p), now)
    bound = _bound_tasks(db, history, approval)
    balance = None
    if approval["status"] == "applicable" and p["used_minor"] is not None:
        balance = p["limit_minor"] - p["used_minor"]
    if p["quota_state"] == "exhausted":
        status = "quota_exhausted"
    elif balance is not None and balance < 0:
        status = "insufficient"
    elif balance is None or p["quota_state"] == "unknown" or p["unit_price_minor"] is None:
        status = "unknown"
    elif balance < p["unit_price_minor"]:
        status = "insufficient"
    else:
        status = "within_budget"
    return {"status": status, "approval": approval, "remaining_minor": balance,
            "bound_tasks": bound, "affected_tasks": [] if status == "within_budget" else bound,
            "history": history}


ISSUE_FIELDS = {"event_id", "issue_id", "error_code", "location", "evidence", "impact",
                "priority", "owner", "recovery_condition", "measure", "next_step"}


def issue_snapshot(event):
    """Map a recorded opening to the immutable S08-10 input, never infer the case."""
    _fields(event, ISSUE_FIELDS | {"status", "case_id", "recorded_at"})
    if event["status"] != "open":
        raise ValueError("open issue required")
    return {**{k: event[k] for k in ISSUE_FIELDS | {"case_id"}}, "opened_at": event["recorded_at"]}


def _review_issue(p, history, now, verifier):
    # Resolve a complete, independently authenticated history outside request JSON.
    from domains.performance.lifecycle import review_issue

    if not history or history[-1]["status"] != "open" or p["previous_event"] != history[-1]["event_id"]:
        raise ValueError("current open issue event required")
    if not callable(verifier):
        raise ValueError("independent issue verifier required")
    opening = next(e for e in reversed(history) if "review" not in e)
    issue = issue_snapshot(opening)
    packet = verifier(p["source_ref"])
    _fields(packet, {"context", "attempts", "trusted"})
    ctx = packet["context"]
    review = review_issue(ctx, issue, packet["attempts"], trusted=packet["trusted"])
    if review["source_ref"] != p["source_ref"] or _time(review["as_of"]) > now:
        raise ValueError("invalid review source or cutoff")
    previous = history[-1].get("review")
    rows = review["attempts"]
    start = 0
    if previous:
        start = len(previous["attempts"])
        if (rows[:start] != previous["attempts"] or _time(review["as_of"]) < _time(previous["as_of"])
                or any(review[k] != previous[k] for k in ("account_id", "strategy_id", "config_id", "mode"))):
            raise ValueError("review history or scope changed")
    if len(rows) <= start:
        raise ValueError("new retest required")
    used = {e.get("evidence") for e in history} | {e.get("retest_evidence") for e in history}
    for event in history:
        used.update(r["retest_evidence"] for r in event.get("review", {}).get("attempts", []))
    for row in rows[start:]:
        if row["retest_evidence"] is not None and row["retest_evidence"] in used:
            raise ValueError("new retest evidence required")
    return dict(p, status=review["status"], review=review, case_id=issue["case_id"],
                retest_evidence=rows[-1]["retest_evidence"], retest_result=rows[-1]["retest_result"])


def _write_issue(db, p, now, closing, verifier):
    if closing:
        _fields(p, {"event_id", "issue_id", "previous_event", "source_ref"})
    else:
        _fields(p, ISSUE_FIELDS | {"case_id"} if type(p) is dict and "case_id" in p else ISSUE_FIELDS)
        if _text(p["priority"]) not in {"low", "medium", "high", "critical"}:
            raise ValueError("invalid issue priority")
    _texts(p, p)
    try:
        history = _history(db, "issue", p["issue_id"])
        prior = next((i for i, e in enumerate(history) if e["event_id"] == p["event_id"]), None)
        # Rebuild an exact retry against its original prefix, without reopening or rewriting later events.
        prefix = history if prior is None else history[:prior]
        if prefix and now < prefix[-1]["recorded_at"]:
            raise ValueError("issue clock moved backwards")
        if closing:
            event = _review_issue(p, prefix, now, verifier)
        else:
            if prefix and any(p[k] != prefix[0][k] for k in ("error_code", "location")):
                raise ValueError("issue identity conflict")
            if any("case_id" in e and e["case_id"] != p.get("case_id") for e in prefix):
                raise ValueError("issue case changed")
            event = dict(p, status="open")
        return _append(db, "issue", p["issue_id"], event, now)
    except sqlite3.DatabaseError as exc:
        raise ValueError("issue record failed: " + str(exc)) from exc


def handle(db: sqlite3.Connection, action: str, payload: dict, *, now: str, issue_verifier=None) -> dict:
    now = _time(now)
    if type(action) is not str or action not in READ_ACTIONS | WRITE_ACTIONS:
        raise ValueError("unknown authority action")
    if action == "record_probe":
        return _record_probe(db, payload, now)
    if action == "record_budget":
        return _record_budget(db, payload, now)
    if action in {"record_issue", "close_issue"}:
        return _write_issue(db, payload, now, action == "close_issue", issue_verifier)
    if action == "check_decision":
        return _check_decision(db, payload, now)
    if action == "issues":
        _fields(payload, ())
        return {"items": _latest_by_key(db, "issue")}
    field = {"budget": "resource_id", "capabilities": "task_id", "decision": "decision_id", "issue": "issue_id"}[action]
    _fields(payload, {field})
    key = _text(payload[field])
    if action == "capabilities":
        return _capabilities(db, key, now)
    if action == "budget":
        return _budget(db, key, now)
    history = _history(db, action, key)
    return {"history": history, "current": history[-1] if history else None}
