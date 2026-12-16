"""One-session, split-adjusted close handoff. No scoring, publication or job execution."""
from datetime import datetime
from hashlib import sha256
from zoneinfo import ZoneInfo
import json

from domains.control import contracts
from domains.control.tasks import _stamp
from .point_in_time import as_of, price_semantics
from .releases import _unique
from .sources import ReadScope
from .snapshots import build_snapshot, receive_snapshot
from .universe import build_universe_snapshot


def _require(ok, message):
    if not ok:
        raise ValueError(message)


def _universe(dataset, scope, plan):
    population = build_universe_snapshot(dataset, scope, plan["as_of"], replay=plan["mode"] == "replay")
    _require(population["status"] == "evaluated" and population["coverage"]["candidate_set_complete"]
             and not population["unknown"], "incomplete universe")
    expected = {row["security_id"]: label for group, label in
                (("eligible", "eligible"), ("excluded", "ineligible")) for row in population[group]}
    _require(expected == plan["eligibility"] and population["snapshot_sha256"] ==
             plan["versions"]["universe_version"], "universe changed")


def _observations(batches, plan, now):
    sources, candidates, seen = {}, [], {}
    session = datetime.fromisoformat(_stamp(plan["as_of"])).astimezone(ZoneInfo("America/New_York")).date()
    for batch, pin in plan["inputs"].items():
        raw, receipt = batches.read_with_receipt(batch, purpose="research", as_of=now)
        scope, publication = receipt["scope"], receipt["publication"]
        _require(receipt["batch_id"] == batch and receipt["status"] == "acquired"
                 and pin["source_ref"] == scope["source_id"] and pin["license_id"] == receipt["terms_ref"]
                 and pin["sha256"] == sha256(raw).hexdigest() == receipt["sha256"], "batch changed")
        _require(scope["start_date"] == scope["end_date"] == session.isoformat()
                 and publication["version"] == plan["versions"]["dataset_commit"]
                 and "close" in scope["fields"] and scope["frequency"] == "daily", "wrong source scope")
        history = batches.revision_history(ReadScope(**scope), publication["document_id"],
                                           available_by=plan["as_of"])
        if plan["mode"] == "replay":
            history = [r for r in history if _stamp(r["acquired_at"]) <= _stamp(plan["as_of"])]
        _require(history and history[-1]["publication"] == publication
                 and history[-1]["sha256"] == receipt["sha256"], "not current at cutoff")
        observations = json.loads(raw, object_pairs_hook=_unique)
        _require(type(observations) is list and len(observations) == receipt["row_count"], "row count")
        sources[batch] = raw
        for item in observations:
            key = item["key"]
            _require(item["observation_date"] == scope["start_date"] and item["evidence_ref"] == batch
                     and item["verified"] is True and item["revision"] == len(history) and item["data"]["field"] == "close", "observation mismatch")
            _require(all(_stamp(item[k]) == _stamp(publication[k]) for k in ("published_at", "available_at"))
                     and _stamp(item["received_at"]) == _stamp(receipt["acquired_at"])
                     and _stamp(item["received_at"]) <= _stamp(item["processed_at"]) <= _stamp(now),
                     "receipt clock mismatch")
            _require((key, batch) not in seen, "duplicate observation")
            if len(history) > 1:
                _require("revised_at" in item, "missing revision")
            if "revised_at" in item:
                _require(_stamp(item["published_at"]) <= _stamp(item["revised_at"])
                         <= _stamp(item["available_at"]), "invalid revision")
            seen[key, batch] = item
            price = price_semantics(item["data"])
            if price["usable"]:
                _require(all(_stamp(a["effective_at"]) <= _stamp(item["available_at"])
                             for a in price["actions"]), "future adjustment")
            candidates.append(dict(item, data=price))
    selected = as_of(candidates, plan["as_of"], "replay" if plan["mode"] == "replay" else "research")
    _require(not selected["gaps"], "unusable observation")
    rows = []
    for item in selected["rows"]:
        key, batch = item["key"], item["evidence_ref"]
        raw, price = seen[key, batch], item["data"]
        rows.append(dict(security_id=key, batch_ids=[batch], published_at=item["published_at"],
                         available_at=item["available_at"], ingested_at=raw["received_at"],
                         processed_at=raw["processed_at"], values={"price": dict(
                             value=price["value"], currency=price["currency"], unit="per_share")}))
    return rows, sources


def prepare_close(batches, dataset, scope, *, plan, licenses, now):
    """Host supplies pinned plan, source receipts and independent delivery permissions."""
    _require(plan["allow_gaps"] is False and plan["versions"]["transform"] == "split-close-v1"
             and plan["rules"]["fields"].keys() == {"price"}, "unsupported close contract")
    _universe(dataset, scope, plan)
    rows, sources = _observations(batches, plan, now)
    return build_snapshot(rows, plan=plan, sources=sources, licenses=licenses, now=now)


def check_delivery(packet, batches, *, receiver, expected_sha256, plan, licenses, now):
    """Re-read current authorizations. Partial snapshots can be diagnosed but not delivered."""
    _require(plan["allow_gaps"] is False, "partial plan")
    rows, sources = _observations(batches, plan, now)
    built = build_snapshot(rows, plan=plan, sources=sources, licenses=licenses, now=now)
    _require(sha256(built.encode()).hexdigest() == expected_sha256, "independent digest mismatch")
    return receive_snapshot(packet, receiver=receiver, expected_sha256=expected_sha256,
                            plan=plan, sources=sources, licenses=licenses, now=now)


def record_handoff(db, packet, batches, *, transfer_id, receipt_id, receiver, expected_sha256,
                   plan, licenses, now):
    """Record only metadata in the control inbox after checking the actual body.

    This does not attest to business consumption or create a consumer run.
    """
    _require(db.in_transaction, "caller transaction required")
    receipt = check_delivery(packet, batches, receiver=receiver, expected_sha256=expected_sha256,
                             plan=plan, licenses=licenses, now=now)
    _require(receipt["accepted"], receipt["reason"])
    body = json.loads(packet)
    fields = {key: body[key] for key in contracts.COMMON | {"data"}}
    envelope = dict(fields, sender="05", receiver=receiver, object_type="DataSnapshot",
                    transfer_id=transfer_id, source_ref="sha256:" + expected_sha256)
    # A receipt conflict must not leave an unmatched send if the caller continues.
    db.execute("SAVEPOINT snapshot_handoff")
    try:
        sent = contracts.handle(db, "send", envelope, now=now)
        result = contracts.handle(db, "receive", dict(transfer_id=transfer_id, receipt_id=receipt_id,
                                  receiver=receiver, packet=sent["packet"]), now=now)
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK TO snapshot_handoff")
            db.execute("RELEASE snapshot_handoff")
        raise
    db.execute("RELEASE snapshot_handoff")
    return result


def _current_decision(db, decision_id, event_id, now):
    from domains.control import authority
    item = authority.handle(db, "decision", {"decision_id": decision_id}, now=now)["current"]
    if not item or item["event_id"] != event_id or _stamp(item["recorded_at"]) > _stamp(now):
        raise PermissionError("changed or future decision")


def _authorize(db, decision_id, revision, account, action, object_id, version, now):
    from domains.control import authority
    claim = dict(decision_id=decision_id, revision=revision, subject=account, scope=action,
                 object_id=object_id, object_version=version, currency="USD", amount_minor=0)
    status = authority.handle(db, "check_decision", claim, now=now)
    if status["status"] != "applicable":
        raise PermissionError(status["status"])
    _current_decision(db, decision_id, status["source_ref"], now)


def _free_budget(db, request, now):
    from domains.control import authority
    budget = authority.handle(db, "budget", {"resource_id": request["resource_id"]}, now=now)
    if budget["status"] != "within_budget":
        raise PermissionError(budget["status"])
    row = budget["history"][-1]
    if _stamp(row["recorded_at"]) > _stamp(now):
        raise PermissionError("future budget")
    _current_decision(db, row["decision_id"], budget["approval"]["source_ref"], now)
    if (any(request[k] != row[k] for k in ("account", "provider")) or row["currency"] != "USD"
            or request["task_id"] not in row["tasks"] or request["task_id"] not in budget["bound_tasks"]):
        raise PermissionError("budget scope mismatch")
    if row["unit_price_minor"] != 0:
        raise PermissionError("paid input disabled")


def _pinned_access(verify, source_hash, read_index):
    from .evidence_access import AccessDenial, EvidenceAccess, EvidenceGrant

    def checked(request, context):
        grant = verify(request, context)
        if type(grant) is EvidenceGrant and grant.source_sha256 != source_hash:
            return AccessDenial.SCOPE_DENIED
        return grant
    return EvidenceAccess(checked, read_index)


def acquire_authorized(*, db, cache, request, scope, publication, decision_id, revision, now,
                       locator, lookup, reader, verify, context):
    """Read a host-provided, zero-cost input. Recheck grants inside the cache transaction."""
    from dataclasses import asdict
    from .sources import RawRead, ReadFailure, SourceBatches, check_source_license

    _require(cache is not None and cache is not db, "separate batch cache required")
    contracts._fields(request, {"account", "provider", "task_id", "resource_id", "batch_id",
                                "secret_ref", "sha256", "terms_ref"})
    request = {k: contracts._text(v) for k, v in request.items()}
    contracts._hash(request["sha256"])
    version = contracts.digest([request, asdict(scope), asdict(publication)])
    access = _pinned_access(verify, request["sha256"], None)
    identity = dict(paper_id=scope.source_id, revision_id=publication.version, secret_ref=request["secret_ref"])

    def authorize(key):
        _require(key == scope.dataset_key, "dataset mismatch")
        _authorize(db, decision_id, revision, request["account"], "research.read", request["batch_id"], version, now)
        _free_budget(db, request, now)
        grant = lookup(key)
        for purpose in ("research", "retention"):
            license_check = check_source_license(grant, scope, purpose=purpose, as_of=now)
            if not license_check["allowed"] or license_check["terms_ref"] != request["terms_ref"]:
                raise PermissionError("license denied or changed")
        receipt = access.check_access(identity, context=context, now=now)
        if receipt["status"] != "allowed":
            raise PermissionError(receipt["reason"])
        return grant

    def read(path, projection):
        raw = reader(path, projection)
        if type(raw) is not RawRead or raw.expected_sha256 != request["sha256"]:
            raise ReadFailure("corrupt_file")
        return raw

    authorize(scope.dataset_key)
    batches = SourceBatches({scope.dataset_key: locator}, authorize, read, connection=cache)
    result = batches.acquire(request["batch_id"], scope, publication, at=now)
    if result["status"] == "acquired":
        _require(all(result[k] == request[k] for k in ("sha256", "terms_ref")), "cached input changed")
    return result


def publish_authorized(db, store, record, *, decision_id, revision, now):
    """Publish only an approved immutable payload to an isolated store."""
    from .storage import IsolatedStore
    _require(type(store) is IsolatedStore, "isolated store required")
    contracts._fields(record, {"name", "version", "input_version", "writer", "policy", "payload"})
    record = json.loads(contracts._json(record))
    version = contracts.digest(record)

    def verify():
        _authorize(db, decision_id, revision, record["writer"], "storage.publish", record["name"], version, now)

    with store.checked_writes(verify) as publish:
        try:
            ref = publish(**record)
        except FileExistsError:
            ref = store.lookup(record["name"], record["version"], record["input_version"])
        actual = {k: ref[k] for k in record if k != "payload"}
        actual["payload"] = store.read(ref)
        _require(contracts.digest(actual) == version, "publication conflict")
    return ref


def check_storage_node(db, store, probe, *, now):
    """Run the fixed local fixture only on the exact worker that passed its probe."""
    import sys
    from domains.control import authority
    from .storage import run_sample
    contracts._fields(probe, authority.PROBE_KEY)
    if (probe["provider"], probe["node"], probe["tool"], probe["scope"], probe["node_role"]) != (
            "local", sys.executable, "python", "storage.sample", "worker"):
        raise PermissionError("wrong local probe")
    probe = dict(probe)

    def current():
        report = authority.handle(db, "capabilities", {"task_id": probe["task_id"]}, now=now)
        matches = [r for r in report["items"] if all(r[k] == v for k, v in probe.items())]
        if len(matches) != 1 or _stamp(matches[0]["recorded_at"]) > _stamp(now):
            raise PermissionError("missing or future probe")
        row = matches[0]
        if row["outcome"] != "passed":
            raise PermissionError(row["outcome"])
        if row not in report["available"]:
            raise PermissionError("probe receipt conflict")
        return row

    row = current()

    def verify():
        if current() != row:
            raise PermissionError("probe changed during sample")

    return dict(run_sample(store, verify=verify), probe_event=row["event_id"])


def search_snapshot(packet, query, *, batch_id, expected_sha256, plan, sources, licenses, now,
                    context, verify, read_index):
    """Bind reviewed research excerpts to a reproducible snapshot and both access times."""
    _require(plan["mode"] == "replay" and plan["purpose"] == "research" and plan["allow_gaps"] is False,
             "complete research replay required")
    cutoff = plan["as_of"]
    _require(_stamp(cutoff) <= _stamp(now), "future snapshot")
    for when in (cutoff, now):
        receipt = receive_snapshot(packet, receiver="01", expected_sha256=expected_sha256, plan=plan,
                                   sources=sources, licenses=licenses, now=when)
        _require(receipt["accepted"], receipt["reason"])
    pin = plan["inputs"].get(batch_id)
    _require(pin and query.get("paper_id") == pin["source_ref"]
             and query.get("revision_id") == plan["versions"]["dataset_commit"]
             and _stamp(query.get("decision_at")) == _stamp(cutoff)
             and _stamp(query.get("as_of", cutoff)) == _stamp(cutoff), "snapshot query mismatch")
    access = _pinned_access(verify, pin["sha256"], read_index)
    return dict(access.search(query, context=context, now=now), snapshot_sha256=expected_sha256)
