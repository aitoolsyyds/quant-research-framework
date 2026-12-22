"""Server-only adapters for independently authenticated, current Portal artifacts.

Pass freshly reviewed Pins from the host for each summary. Never populate them
from the journal, a request, a filename scan, or a field of the supplied proof.
Each pin identifies a separate portal-<canonical SHA256>.json index:

* decisions: native source_ref -> claims from the original human verifier.
  claims.source_sha256 addresses the original JSON evidence.
* billing: billing_receipt -> {request, source_sha256}. The request is the
  original record_budget input. The hash addresses the provider evidence.
* handoffs: receiver -> digest([producer, send, receive, consumer, endpoint]).
  The five-record JSON array must also be available under that digest.

The issuer authenticates the originals and fixes complete revision histories.
This reader checks bindings, never infers consent from text or issues a grant.
"""
from collections import Counter
from contextlib import closing
from datetime import UTC, datetime
import os
from pathlib import Path
import sqlite3
from typing import NamedTuple

from domains.portal.routes import _artifact
from . import authority, contracts, readiness, service, storage
from .contracts import _require, digest


class Pins(NamedTuple):
    decisions: str | None = None
    billing: str | None = None
    handoffs: str | None = None


def _original(state, pin, ref, request, decision):
    """Allow the issuer's compact reference, but never ignore conflicting raw terms."""
    source = _artifact(state, pin)
    _require(type(source) is dict and bool(source))
    refs = {"native_ref", "source_ref"} if decision else {"reference", "billing_receipt"}
    fields = ("claims", "request") if decision else ("request", "usage")
    bound = False
    for part in [source, *(source[k] for k in fields if k in source)]:
        _require(type(part) is dict and part)
        if not decision:
            _require("native_ref" not in part)
        if "revoked" in part:
            revoked = decision and request["disposition"] == "revoke"
            _require(part["revoked"] is revoked)
        for name in refs & part.keys():
            _require(part[name] == ref)
            bound = True
        for name in part.keys() & request.keys():
            actual, expected = part[name], request[name]
            if name in ("issued_at", "valid_from", "expires_at", "observed_at"):
                _require(authority._time(actual) == authority._time(expected))
            else:
                _require(authority._json(actual) == authority._json(expected))
    _require(bound)


def _authority_records(state, db, index, kind, now, focus):
    """Compare complete issuer histories, not just refs already known locally."""
    decision = kind == "decisions"
    event_kind = "decision" if decision else "budget"
    requests, seen = {}, set()
    status = "verified"
    if not decision:
        receipts = Counter(row[0] for row in db.execute(
            "SELECT json_extract(body,'$.billing_receipt') FROM control_authority_event WHERE kind='budget'"))
    with closing(sqlite3.connect(":memory:")) as scratch:
        scratch.row_factory = sqlite3.Row
        authority.install(scratch)
        events = {}
        for ref, entry in index.items():
            authority._text(ref)
            pin = entry["source_sha256"]
            contracts._hash(pin)
            _require(pin not in seen)
            seen.add(pin)
            if decision:
                request = entry
                key, order = request["decision_id"], authority._integer(request["revision"], 1)
            else:
                authority._fields(entry, {"request", "source_sha256"})
                request = entry["request"]
                _require(request["billing_receipt"] == ref and receipts[ref] <= 1)
                key, order = request["resource_id"], authority._time(request["observed_at"])
            events.setdefault(authority._text(key), []).append((order, ref, request))

        for key, group in events.items():
            if focus is not None and not any(ref == focus for _, ref, _ in group):
                continue
            _require(len({order for order, _, _ in group}) == len(group))
            history = db.execute("""SELECT event_id, recorded_at, body FROM control_authority_event
                WHERE kind=? AND object_key=? ORDER BY seq""", (event_kind, key)).fetchall()
            if len(history) != len(group):
                status = "mismatch"
                continue
            previous = ""
            for (_, ref, request), saved in zip(sorted(group), history, strict=True):
                _original(state, index[ref]["source_sha256"], ref, request, decision)
                at = authority._time(saved["recorded_at"])
                _require(previous <= at <= now)
                previous = at
                if decision:
                    replay = authority.import_verified_decision(
                        scratch, ref, now=at, verifier=index.get)
                    readiness._logged(db, "authority.import_verified_decision", ref, replay)
                else:
                    replay = authority.handle(scratch, "record_budget", request, now=at)
                    readiness._logged(db, "authority.record_budget", request, replay)
                body = {k: v for k, v in replay.items() if k != "recorded_at"}
                _require(saved["event_id"] == replay["event_id"] and saved["recorded_at"] == at
                         and saved["body"] == authority._json(body))
            if decision and (replay["disposition"] != "grant"
                             or not replay["valid_from"] <= now < replay["expires_at"]):
                if status == "verified":
                    status = "inactive"
                continue
            requests.update((ref, request) for _, ref, request in group)
    if focus is None and status == "verified":
        count = db.execute("SELECT count(*) FROM control_authority_event WHERE kind=?", (event_kind,)).fetchone()[0]
        if count != len(requests):
            status = "partial"
    return requests, status


def _handoffs(state, db, index, now):
    result = {}
    snapshot = None
    for receiver, pin in index.items():
        _require(receiver in readiness.TARGETS)
        chain = _artifact(state, pin)
        _require(type(chain) is list and len(chain) == 5)
        _, sent, receipt, _, endpoint = chain
        packet = sent["packet"]
        _require(packet["sender"] == "05" and packet["receiver"] == receiver
                 and packet["object_type"] == "DataSnapshot" and "snapshot_id" in packet["data"]
                 and endpoint["status"] == "accepted")
        current = digest({k: packet[k] for k in contracts.COMMON | {"data"}})
        _require(snapshot is None or snapshot == current)
        snapshot = current
        history = contracts.handle(db, "history", {"transfer_id": packet["transfer_id"]}, now=now)
        _require(history["sent"] == sent and receipt in history["receipts"]
                 and history["endpoint_receipts"][-1] == endpoint)
        _require(readiness._chain(db, sent, receipt, endpoint, now) == pin)
        result[receiver] = pin
    return result, "verified" if len(result) == len(readiness.TARGETS) else "partial"


def _inspect(state, pins, focus=None):
    """One read transaction per inspection. Never keep proof contents across calls."""
    supplied = {name: pin for name, pin in pins._asdict().items() if pin is not None}
    unavailable = {name: "unavailable" if name in supplied else "missing" for name in Pins._fields}
    if not supplied:
        return {}, unavailable
    records, statuses = {}, unavailable.copy()
    try:
        root = storage.verify_state(state)
        _require(not storage.regular_file(root / "control.sqlite3-journal"))
        with service._transaction(root) as db:
            now = datetime.now(UTC).isoformat(timespec="microseconds")
            for kind, pin in supplied.items():
                try:
                    contracts._hash(pin)
                    index = _artifact(root, pin)
                    _require(type(index) is dict and bool(index))
                    if kind == "handoffs":
                        rows, status = _handoffs(root, db, index, now)
                    else:
                        rows, status = _authority_records(root, db, index, kind, now, focus)
                    statuses[kind] = status
                    if rows:
                        records[kind] = rows
                except readiness.INVALID:
                    statuses[kind] = "mismatch"
        storage.verify_state(root)
        return records, statuses
    except readiness.INVALID:
        return {}, unavailable


def _resolver(state, pin, kind):
    pins = Pins(**{kind: pin})
    if kind == "handoffs":
        return lambda: _inspect(state, pins)[0].get(kind, {})

    def resolve(ref):
        if type(ref) is str:
            return _inspect(state, pins, ref)[0].get(kind, {}).get(ref)
        return None
    return resolve


_HOST = object()
HOST_PIN = "LANCHUAN_REVIEWED_CONTROL_SHA256"


def _host_pins(state, anchor):
    """The host supplies the independent issuer digest. Never accept one from HTTP."""
    _require(state == storage.STATE and os.environ.get(HOST_PIN) == anchor)
    contracts._hash(anchor)
    manifest = _artifact(storage.verify_state(state), anchor)
    contracts._fields(manifest, {"schema", "scope", "as_of", "expires_at", "pins"})
    _require(manifest["schema"] == "portal-control-source-v1" and manifest["scope"] == "audit_only")
    _require(contracts._time(manifest["as_of"]) <= datetime.now(UTC) < contracts._time(manifest["expires_at"]))
    pins = manifest["pins"]
    _require(type(pins) is dict and pins and pins.keys() <= set(Pins._fields))
    for value in pins.values():
        contracts._hash(value)
    _require(len(set(pins.values())) == len(pins))
    return Pins(**pins)


def _checked(state, anchor, verifier):
    def resolve(*args):
        try:
            _host_pins(state, anchor)
            result = verifier(*args)
            _host_pins(state, anchor)
            return result
        except readiness.INVALID:
            return None
    return resolve


def audit(state: Path) -> dict:
    """Redacted issuer evidence only. No task, spending or delivery approval."""
    anchor = os.environ.get(HOST_PIN)
    result = dict(read_only=True, scope="audit_only", manifest="missing_host_digest",
                  channels=dict.fromkeys(Pins._fields, "not_checked"))
    if not anchor:
        return result
    try:
        pins = _host_pins(state, anchor)
        _, statuses = _inspect(state, pins)
        _require(_host_pins(state, anchor) == pins)
        result.update(manifest="verified", channels=statuses)
    except readiness.INVALID:
        result["manifest"] = "invalid"
    return result


def callbacks(state: Path, *, trusted=_HOST) -> dict:
    """Return kwargs for readiness.summary(state, **callbacks(state, trusted=...)).

    Bind one snapshot per call. Reopen on use so withdrawal, replacement or
    loss of a file cannot leave a cached positive result. No automatic discovery.
    """
    if trusted is _HOST:
        anchor = os.environ.get(HOST_PIN)
        if not anchor:
            return {}
        try:
            readers = callbacks(state, trusted=_host_pins(state, anchor))
            return {k: _checked(state, anchor, v) for k, v in readers.items()}
        except readiness.INVALID:
            return {}
    if not isinstance(state, Path) or type(trusted) is not Pins:
        return {}
    records, _ = _inspect(state, trusted)
    return {kind.removesuffix("s") + "_verifier": _resolver(state, getattr(trusted, kind), kind)
            for kind in records}
