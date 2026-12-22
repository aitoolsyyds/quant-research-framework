"""Read-only Portal diagnostics. No action, lease or permission is returned."""
from collections import Counter, defaultdict
from contextlib import closing
from datetime import UTC, datetime
import os
from pathlib import Path
import re
import sqlite3

from domains.research_integrations.store import JobReader, outcome_unknown
from . import authority, contracts, service, storage, tasks
from .contracts import digest, _require


TARGETS = ("01", "02", "03", "04", "Portal")
CHECKS = ("D00-07", "D00-05", "D00-10")
INVALID = (ValueError, LookupError, TypeError, AttributeError, OverflowError, RecursionError,
           OSError, RuntimeError, sqlite3.Error)


def _resolve(verifier, *keys):
    if callable(verifier):
        try:
            value = verifier(*keys)
            if type(value) is dict:
                return value
        except Exception:
            # Native adapters can fail with private identifiers in their errors.
            pass
    return None


def _logged(db, operation, request, result):
    matches = db.execute("""SELECT count(*) FROM control_events WHERE operation=?
        AND request_sha256=? AND result_sha256=? AND recorded_at=?""",
        (operation, digest(request), digest(result), result["recorded_at"])).fetchone()[0]
    _require(matches == 1)


def _sources(db, now, decision_verifier, billing_verifier):
    """Reauthenticate original records, including revisions, outside the state DB."""
    invalid = set()
    with closing(sqlite3.connect(":memory:")) as scratch:
        scratch.row_factory = sqlite3.Row
        authority.install(scratch)
        for row in db.execute("""SELECT * FROM control_authority_event
                WHERE kind IN ('decision','budget') ORDER BY seq"""):
            kind, key, ref = row["kind"], row["object_key"], row["event_id"]
            event = authority._event(row)
            at = authority._time(row["recorded_at"])
            try:
                _require(at <= now and event["event_id"] == ref)
                if kind == "decision":
                    claims = _resolve(decision_verifier, ref)
                    result = authority.import_verified_decision(
                        scratch, ref, now=at, verifier=lambda _: claims)
                    _require(result["decision_id"] == key)
                    _logged(db, "authority.import_verified_decision", ref, result)
                else:
                    request = _resolve(billing_verifier, event["billing_receipt"])
                    result = authority.handle(scratch, "record_budget", request, now=at)
                    _require(result["resource_id"] == key)
                    _logged(db, "authority.record_budget", request, result)
                _require(digest(result) == digest(event))
            except INVALID:
                invalid.add((kind, key))
    return invalid


def _decision(db, task, now, invalid):
    definition = task["definition"]
    ref = definition["approval_ref"]
    request = definition["params"].get("decision")
    if ref is None and request is None:
        return "missing"
    if (not ref or type(request) is not dict or request.get("decision_id") != ref
            or request.get("object_id") != task["task_id"]
            or request.get("object_version") != definition["config_version"]
            or request.get("scope") != definition["scope"]
            or (task["lease"] and task["lease"]["worker_id"] != request.get("subject"))):
        return "binding_mismatch"
    try:
        status = authority.handle(db, "check_decision", request, now=now)["status"]
    except ValueError:
        return "binding_mismatch"
    if status == "applicable" and ("decision", ref) in invalid:
        return "unverified"
    return status


def _bindings(db, now, invalid):
    aliases = dict(db.execute("SELECT submitted_id,task_id FROM control_task_submissions"))
    bindings = defaultdict(set)
    resources = {}
    for key, in db.execute("SELECT DISTINCT object_key FROM control_authority_event WHERE kind='budget'"):
        item = authority.handle(db, "budget", {"resource_id": key}, now=now)
        terms = item["history"][-1]
        status = item["status"]
        if status == "within_budget" and (("budget", key) in invalid
                or ("decision", terms["decision_id"]) in invalid):
            status = "unverified"
        resources[key] = status
        for name in item["bound_tasks"]:
            bindings[aliases.get(name, name)].add(key)
    return resources, bindings


def _budget(db, task, now, resources, bound, decision):
    params = task["definition"]["params"]
    if "resource_id" in params and params["resource_id"] not in bound:
        return "binding_mismatch" if params["resource_id"] in resources else "missing"
    if not bound:
        return "missing"
    for key in sorted(bound):
        if resources[key] != "within_budget":
            return resources[key]
    # Even a verified bill cannot grant a lease to a different worker or alias.
    if task["definition"]["approval_ref"] and decision != "applicable":
        return "decision_unverified"
    worker = (task["lease"] or {}).get("worker_id")
    if not worker and decision == "applicable":
        worker = params["decision"]["subject"]
    if not worker:
        return "worker_unverified"
    try:
        service._check_resources(db, task, worker, now)
    except PermissionError:
        return "binding_mismatch"
    return "within_budget"


def _task_rows(db, now, invalid, resources, bindings):
    rows, dependencies, roots = {}, defaultdict(set), defaultdict(set)
    for task_id, prerequisite in db.execute("SELECT * FROM control_task_dependencies"):
        dependencies[task_id].add(prerequisite)
    for key, in db.execute("SELECT task_id FROM control_tasks ORDER BY task_id"):
        item = tasks.handle(db, "status", {"task_id": key}, now=now)
        definition = item["definition"]
        _require(set(definition["dependencies"]) == dependencies[key])
        feature = definition["params"].get("feature")
        if not isinstance(feature, str) or not re.fullmatch(r"(?:[DSF][0-9]{2}-[0-9]{2}|[RX][0-9]{2})", feature):
            feature = None
        if feature in CHECKS:
            roots[feature].add(key)
        status = item["status"]
        health = item["health"]["status"]
        _require(status in ("paused", "interrupted", "waiting_condition", "queued", "running", "failed", "succeeded"))
        _require(health in ("healthy", "unknown", "needs_check", "waiting", "stale", "succeeded", "failed"))
        recovery = None
        if item["pending_action"]:
            recovery = "needs_reconciliation"
        elif status in ("paused", "interrupted"):
            recovery = "recovery_evidence_required" if item["last_execution"] else "paused"
        elif status == "failed" or health in ("needs_check", "failed", "stale"):
            recovery = "review_required"
        decision = _decision(db, item, now, invalid)
        rows[key] = dict(id=digest(key)[:16], feature=feature, status=status, health=health,
                         updated_at=authority._time(item["updated_at"]), recovery=recovery,
                         checkpoint=item["checkpoint"] is not None, prior_recovery=bool(item["recovery_ref"]),
                         dependencies=len(dependencies[key]), affected_by=[],
                         decision=decision, budget=_budget(db, item, now, resources, bindings[key], decision))
    downstream = defaultdict(set)
    for key, parents in dependencies.items():
        _require(key in rows and parents <= rows.keys())
        for parent in parents:
            downstream[parent].add(key)
    for check in CHECKS:
        pending = list(roots[check])
        while pending:
            key = pending.pop()
            if check not in rows[key]["affected_by"]:
                rows[key]["affected_by"].append(check)
                pending.extend(downstream[key])
    return list(rows.values())


def _issues(db, now):
    issues = authority.handle(db, "issues", {}, now=now)["items"]
    states = Counter()
    for item in issues:
        _require(authority._time(item["recorded_at"]) <= now and item["status"] in ("open", "closed"))
        states[item["status"]] += 1
    count = db.execute("SELECT count(*) FROM control_authority_event WHERE kind='issue'").fetchone()[0]
    return dict(events=count, open=states["open"], recorded_closed=states["closed"],
                failed_retests=sum(i.get("retest_result") == "failed" for i in issues))


def _chain(db, sent, receipt, endpoint, now):
    """Rebuild a single delivery using the original validators on disposable tables."""
    packet = sent["packet"]
    producer, consumer = [
        contracts.handle(db, "get_run", {"run_id": key}, now=now)
        for key in (packet["run_id"], endpoint["receiver_run_id"])]
    chain = [producer, sent, receipt, consumer, endpoint]
    times = [authority._time(record["recorded_at"]) for record in chain]
    _require(times == sorted(times) and times[-1] <= now)
    for run in (producer, consumer):
        manifest = run["manifest"]
        task = tasks._task(db, manifest["task_id"])
        _require(run["status"] == "recorded" and manifest["scope"] != "synthetic_only"
                 and authority._time(task["created_at"]) <= authority._time(run["recorded_at"])
                 and authority._time(manifest["as_of"]) <= authority._time(run["recorded_at"]))
        service._check_run(tasks._definition(task), manifest)
    _require(authority._time(packet["as_of"]) <= times[1])
    contracts._check_source_scope(db, receipt, consumer["manifest"])
    requests = (
        ("record_run", producer["manifest"]),
        ("send", {k: v for k, v in packet.items() if k != "digest"}),
        ("receive", dict(packet=packet, transfer_id=packet["transfer_id"],
                         receiver=packet["receiver"], receipt_id=receipt["receipt_id"])),
        ("record_run", consumer["manifest"]),
        ("record_endpoint", {k: endpoint[k] for k in (
            "receipt_id", "receiver_run_id", "receiver_run_digest", "result")}),
    )
    with closing(sqlite3.connect(":memory:")) as scratch:
        scratch.row_factory = sqlite3.Row
        contracts.install(scratch)
        for (action, request), record in zip(requests, chain, strict=True):
            result = contracts.handle(scratch, action, request, now=record["recorded_at"])
            _require(digest(result) == digest(record))
            _logged(db, "contracts." + action, request, record)
        for row in scratch.execute("SELECT * FROM control_contracts"):
            saved = contracts._lookup(db, row["kind"], row["identifier"])
            _require(saved is not None and all(saved[k] == row[k] for k in
                     ("transfer_id", "request_sha256", "body_sha256")))
    return digest(chain)


def _handoffs(db, now, verifier):
    pins = _resolve(verifier) or {}
    parties = {key: dict(sent=0, received=0, rejected=0, recorded_accepted=0,
                         consumed=0, invalid=0, verified=False) for key in TARGETS}
    groups = defaultdict(set)
    for key, in db.execute("SELECT identifier FROM control_contracts WHERE kind='send'"):
        history = contracts.handle(db, "history", {"transfer_id": key}, now=now)
        sent = history["sent"]
        packet = sent["packet"]
        target = packet["receiver"]
        if (target not in parties or packet["sender"] != "05" or packet["object_type"] != "DataSnapshot"
                or "snapshot_id" not in packet["data"]):
            continue
        _require(key == packet["transfer_id"])
        party = parties[target]
        party["sent"] += 1
        receipts = {}
        for item in history["receipts"]:
            if item["status"] == "received":
                receipts[item["receipt_id"]] = item
                party["received"] += 1
            else:
                party["rejected"] += 1
        endpoints = history["endpoint_receipts"]
        party["rejected"] += sum(e["status"] == "rejected" for e in endpoints)
        if not endpoints or endpoints[-1]["status"] != "accepted":
            continue
        endpoint = endpoints[-1]
        party["recorded_accepted"] += 1
        try:
            receipt = receipts[endpoint["receipt_id"]]
            actual = _chain(db, sent, receipt, endpoint, now)
        except INVALID:
            party["invalid"] += 1
            continue
        party["consumed"] += 1
        if type(pins.get(target)) is str and actual == pins[target]:
            group = digest([packet["run_id"], packet["schema_version"], packet["as_of"],
                            packet["source_ref"], packet["data"]])
            groups[group].add(target)
            party["verified"] = True
    coverage = max(map(len, groups.values()), default=0)
    complete = coverage == len(TARGETS)
    reason = "missing_verifier" if not callable(verifier) else "incomplete_or_mismatched"
    return dict(parties=parties, same_snapshot=coverage, required=len(TARGETS),
                status="verified" if complete else "unverified", reason=None if complete else reason)


def _check(counts, positive, verifier):
    matched = counts[positive]
    status = "unverified"
    if matched:
        status = "verified" if matched == sum(counts.values()) else "partial"
    reason = "missing_verifier" if not verifier else "missing_or_invalid_binding"
    return dict(status=status, reason=None if status == "verified" else reason,
                bindings=dict(counts), verified_tasks=matched)


def _snapshot(db, now, *, decision_verifier=None, billing_verifier=None, handoff_verifier=None):
    service.validate_schema(db)
    invalid = _sources(db, now, decision_verifier, billing_verifier)
    resources, bindings = _bindings(db, now, invalid)
    rows = _task_rows(db, now, invalid, resources, bindings)
    decisions = db.execute("SELECT count(*) FROM control_authority_event WHERE kind='decision'").fetchone()[0]
    checks = {
        "D00-07": dict(_check(Counter(r["decision"] for r in rows), "applicable", callable(decision_verifier)),
                       events=decisions),
        "D00-05": dict(_check(Counter(r["budget"] for r in rows), "within_budget",
                              callable(decision_verifier) and callable(billing_verifier)),
                       resources=len(resources), resource_states=dict(Counter(resources.values()))),
        "D00-10": _handoffs(db, now, handoff_verifier),
    }
    for code, check in checks.items():
        check["affected_tasks"] = sum(code in r["affected_by"] for r in rows)
    return dict(status="ok", read_only=True, as_of=now, checks=checks, issues=_issues(db, now),
                task_states=dict(Counter(r["status"] for r in rows)), task_count=len(rows), tasks=rows,
                dependencies=sum(r["dependencies"] for r in rows),
                affected_tasks=sum(bool(r["affected_by"]) for r in rows),
                pending_actions=sum(r["recovery"] == "needs_reconciliation" for r in rows))


def _jobs(state):
    from .job_review import _input
    reader = JobReader(state)
    with reader.connection() as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA temp_store=MEMORY")
        counts = Counter()
        for row in db.execute("""SELECT j.id,operation,params,status,error,started_at,b.input_sha256
                FROM jobs j LEFT JOIN job_bindings b ON j.id=b.id"""):
            counts["total"] += 1
            counts["unknown_outcomes"] += outcome_unknown(row)
            if row["input_sha256"] is None:
                counts["missing"] += 1
            elif row["input_sha256"] == _input(row):
                counts["matched"] += 1
            else:
                counts["mismatch"] += 1
        return {k: counts[k] for k in ("total", "missing", "matched", "mismatch", "unknown_outcomes")}


def summary(state: Path, *, decision_verifier=None, billing_verifier=None, handoff_verifier=None):
    """Use a server-owned state directory and optional trusted, in-process readers only.

    decision_verifier(native_ref) resolves original claims including current revocation checks.
    billing_verifier(billing_receipt) returns the independently checked record_budget payload.
    handoff_verifier() pins one current batch by receiver -> digest([producer run, send,
    receive, consumer run, endpoint]). Never derive these pins from the journal under review.
    Status 'ok' describes readability only. No field authorizes work or spending.
    """
    try:
        if not isinstance(state, Path):
            raise ValueError
        path = storage.verify_state(state) / "control.sqlite3"
        if storage.regular_file(path.with_name("control.sqlite3-journal")):
            raise RuntimeError
        identity = path.stat()
        with service._transaction(state) as db:
            now = datetime.now(UTC).isoformat(timespec="microseconds")
            result = _snapshot(db, now, decision_verifier=decision_verifier,
                               billing_verifier=billing_verifier, handoff_verifier=handoff_verifier)
        if not os.path.samestat(path.lstat(), identity):
            raise RuntimeError
    except INVALID:
        return dict(status="unavailable", read_only=True, reason="control_unavailable_or_invalid",
                    checks={k: {"status": "unverified"} for k in CHECKS}, tasks=[], task_count=None)
    try:
        result["jobs"] = _jobs(state)
    except INVALID:
        result["jobs"] = {"status": "unverified"}
    return result
