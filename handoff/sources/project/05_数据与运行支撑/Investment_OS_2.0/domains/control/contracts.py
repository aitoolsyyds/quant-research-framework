"""Immutable run and handoff evidence. No execution, publication or role grants.

send writes the local outbox. receive validates a separate delivery into the
local inbox. Only an independently recorded consumer run can back an endpoint
receipt. The caller authenticates producers and imports execution evidence.
"""
import hashlib
import json
import re
import sqlite3
from datetime import UTC, datetime
from pathlib import Path


READ_ACTIONS = frozenset({"get_run", "verify_run", "pack", "history"})
WRITE_ACTIONS = frozenset({"record_run", "send", "receive", "record_endpoint"})
VERSION = "1.0.0"
PACK_DIR = Path(__file__).resolve().parents[3] / "项目地图/V1.2_P1共用测试包_1.0.0"
PIN = "58b36d4dbd6e0d7a233341bcdfd35fe65a5ed1d2bef2ac20e9ee1860c74685d9"
# Known example bytes and canonical JSON, bound to PIN. Real handoffs must be
# able to exclude them even on a machine without the development fixtures.
EXAMPLE_DIGESTS = frozenset({
    PIN,
    "2d23d8823d9cb725462960fa2724c98eb78c59a1da82ad17592c43aadc8c7e25",  # fixture file
    "4c2b4d9fed1fed3122f4676e06a56bf4de7f63246efd8fcea0d9e42f03fc3b3d",  # expected file
    "32ae450cdcc1c95f1ed867a079c05ab4501e1bb83e2929546197a3615522fbda",  # manifest
    "5f1b01b64b8f66e0d772386cc1f2d6abeafa704b14a206aa9f2eddfbfc9d2a86",  # complete pack
    "6a9e2d478502ced0d862ec0685bd83633abf21515f5c146b20c30d788422f38f",  # fixture
    "93045ba2e3f5bf5bc93c50bf5b7b1f56e2d2f8fd001b872bcb055c90d1181d65",  # expected
    "35005d9fa17c08d223a6ae467271656d61a715c1e4c51da1a40aee93b1d8d611",  # records
})
COMPONENTS = {"00", "05", "01", "02", "03", "04", "Portal"}
COMMON = {"schema_version", "run_id", "as_of", "source_ref"}
ENVELOPE = COMMON | {"transfer_id", "sender", "receiver", "object_type", "data"}
RUN = COMMON | {"task_id", "component", "command", "code_version", "config", "feedback_ids",
                "sample_window", "ledger", "exit_code", "artifacts", "evidence_ref", "scope"}


def install(db: sqlite3.Connection):
    db.execute("""CREATE TABLE IF NOT EXISTS control_contracts (
        seq INTEGER PRIMARY KEY, kind TEXT NOT NULL, identifier TEXT NOT NULL,
        transfer_id TEXT, request_sha256 TEXT NOT NULL, body TEXT NOT NULL,
        body_sha256 TEXT NOT NULL, UNIQUE(kind, identifier))""")
    db.execute("""CREATE INDEX IF NOT EXISTS control_contracts_history
                  ON control_contracts(transfer_id, seq)""")


def _require(ok, reason="FIELD_INVALID"):
    if not ok:
        raise ValueError(reason)


def _text(value):
    _require(type(value) is str and value and value.strip() == value and value.isprintable())
    return value


def _time(value):
    _require(re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
                          r"(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])", _text(value)))
    try:
        return datetime.fromisoformat(value).astimezone(UTC)
    except (ValueError, OverflowError) as exc:
        raise ValueError("FIELD_INVALID") from exc


def _hash(value):
    _require(re.fullmatch("[a-f0-9]{64}", _text(value)), "CHECKSUM_MISMATCH")


def _fields(obj, names):
    _require(type(obj) is dict and obj.keys() == set(names))


def _json(value):
    try:
        return json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":"))
    except (TypeError, RecursionError) as exc:
        raise ValueError("FIELD_INVALID") from exc


def digest(value):
    return hashlib.sha256(_json(value).encode()).hexdigest()


def _read(row):
    _require(row is not None, "EVIDENCE_MISSING")
    body = json.loads(row["body"])
    _require(digest(body) == row["body_sha256"], "EVIDENCE_CORRUPT")
    return body


def _lookup(db, kind, identifier):
    return db.execute("SELECT * FROM control_contracts WHERE kind=? AND identifier=?",
                      (kind, _text(identifier))).fetchone()


def _save(db, kind, key, request, result, now, transfer=None):
    row = _lookup(db, kind, key)
    fingerprint = digest(request)
    if row is not None:
        _require(row["request_sha256"] == fingerprint, "ID_CONTENT_CONFLICT")
        return _read(row)
    body = _json(dict(result, recorded_at=now))
    db.execute("""INSERT INTO control_contracts
                  (kind,identifier,transfer_id,request_sha256,body,body_sha256) VALUES (?,?,?,?,?,?)""",
               (kind, key, transfer, fingerprint, body, hashlib.sha256(body.encode()).hexdigest()))
    return json.loads(body)


def _common(p):
    _require(p["schema_version"] == VERSION, "VERSION_MISMATCH")
    _text(p["run_id"])
    _text(p["source_ref"])
    return _time(p["as_of"])


def _record(db, p, now):
    _require(RUN <= p.keys() <= RUN | {"inputs", "environment", "failure"})
    cutoff = _common(p)
    _require(_text(p["component"]) in COMPONENTS)
    for field in ("task_id", "code_version", "evidence_ref", "scope"):
        _text(p[field])
    for field in ("command", "feedback_ids"):
        _require(type(p[field]) is list)
        for value in p[field]:
            _text(value)
    _require(p["command"] and len(set(p["feedback_ids"])) == len(p["feedback_ids"]))
    window = p["sample_window"]
    _require(type(window) is list and len(window) == 2 and _time(window[0]) <= _time(window[1]) <= cutoff)
    _fields(p["config"], {"version", "digest"})
    _text(p["config"]["version"])
    _hash(p["config"]["digest"])
    ledger = p["ledger"]
    if type(ledger) is dict and "missing_reason" in ledger:
        _fields(ledger, {"missing_reason"})
        _text(ledger["missing_reason"])
    else:
        _fields(ledger, {"ledger_id", "event_upper_seq", "digest"})
        _text(ledger["ledger_id"])
        _hash(ledger["digest"])
        _require(type(ledger["event_upper_seq"]) is int and ledger["event_upper_seq"] >= 0)
    _require(type(p["exit_code"]) is int)
    if p["exit_code"]:
        _text(p.get("failure"))
    else:
        _require("failure" not in p)
    for field in ("environment", "inputs", "artifacts"):
        values = p.get(field, {})
        _require(type(values) is dict)
        for key, value in values.items():
            _text(key)
            if field == "environment":
                _text(value)
            else:
                _hash(value)
    gaps = [k for k in ("environment", "inputs") if not p.get(k)]
    if not p["exit_code"] and not p["artifacts"]:
        gaps.append("artifacts")
    if "missing_reason" in ledger:
        gaps.append("ledger")
    status = "gap" if gaps else "failed" if p["exit_code"] else "recorded"
    return _save(db, "run", p["run_id"], p,
                 dict(manifest=p, digest=digest(p), status=status, gaps=gaps), now)


def _is_pack_run(manifest):
    return ("contracts.pack" in manifest["command"]
            or ("manifest.json" in manifest.get("inputs", {}) and "expected.json" in manifest["artifacts"]))


def _example_fields(manifest):
    if manifest["scope"] != "synthetic_only":
        for field in ("inputs", "artifacts"):
            if not EXAMPLE_DIGESTS.isdisjoint(manifest.get(field, {}).values()):
                yield field


def _pack_differences(manifest, pack):
    inputs = manifest.get("inputs", {})
    artifacts = manifest["artifacts"]
    if inputs.get("manifest.json") != PIN:
        yield "inputs"
    if artifacts.get("expected.json") != pack["sha256"]["expected.json"]:
        yield "artifacts"
    for field, values in (("inputs", inputs), ("artifacts", artifacts)):
        if any(name in pack["sha256"] and value != pack["sha256"][name]
               for name, value in values.items()):
            yield field
    if manifest["scope"] != "synthetic_only":
        yield "scope"


def _verify(db, p):
    _fields(p, {"run_id", "replay_id"})
    first, second = [_read(_lookup(db, "run", p[k])) for k in ("run_id", "replay_id")]
    original, replay = first["manifest"], second["manifest"]
    _require(original["evidence_ref"] != replay["evidence_ref"], "INDEPENDENT_EVIDENCE_REQUIRED")
    for manifest in (original, replay):
        manifest["as_of"] = _time(manifest["as_of"])
        manifest["sample_window"] = list(map(_time, manifest["sample_window"]))
    differences = {k for k in (original.keys() | replay.keys()) - {"run_id", "evidence_ref"}
                   if original.get(k) != replay.get(k)}
    for manifest in (original, replay):
        differences.update(_example_fields(manifest))
    pack_runs = [m for m in (original, replay) if _is_pack_run(m)]
    if pack_runs:
        pack = _pack()
        for manifest in pack_runs:
            differences.update(_pack_differences(manifest, pack))
    status = "mismatch" if differences else "match"
    if first["gaps"] or second["gaps"]:
        status = "gap"
    elif original["exit_code"] or replay["exit_code"]:
        status = "failed"
    return dict(status=status, differences=sorted(differences), scope=original["scope"],
                evidence_refs=[original["evidence_ref"], replay["evidence_ref"]],
                digests=[first["digest"], second["digest"]])


def _pack():
    """Only read the pinned development fixture. Never import or execute verify.py."""
    try:
        raw = (PACK_DIR / "manifest.json").read_bytes()
        _require(hashlib.sha256(raw).hexdigest() == PIN, "CHECKSUM_MISMATCH")
        manifest = json.loads(raw)
        result = dict(manifest, manifest_sha256=PIN)
        for name, expected in manifest["sha256"].items():
            raw = (PACK_DIR / name).read_bytes()
            _require(hashlib.sha256(raw).hexdigest() == expected, "CHECKSUM_MISMATCH")
            if name in ("fixture.json", "expected.json"):
                result[name[:-5]] = json.loads(raw)
        return result
    except OSError as exc:
        raise ValueError("CHECKSUM_MISSING") from exc


# Phase-one transport projections. Full P1 fixtures remain sealed in DataSnapshot.
OBJECTS = {
    "Policy": ("01", "account_id strategy_id currency budget max_order_qty max_positions status effective_at"),
    "DataSnapshot": ("05", "snapshot_id rule_version records_digest available_at"),
    "ResearchCard": ("01", "instrument_id strategy_id path decision decision_at valid_until evidence_ids "
                           "counter_evidence buy_price_cap currency invalidation_rule"),
    "FactorScore": ("02", "instrument_id symbol score missing_reason signal_available_at"),
    "PortfolioTarget": ("02", "account_id currency instrument_id strategy_id judgment_id judgment_version "
                              "position_id score_batch_id config_id decision_at earliest_execution_at "
                              "valid_until action target_qty cash_target buy_price_cap"),
    "RiskDecision": ("03", "target_id decision reason"),
    "OrderIntent": ("03", "intent_id target_id instrument_id side quantity"),
    "ExecutionEvent": ("03", "intent_id seq type at"),
    "LedgerSnapshot": ("03", "account_id currency position_id event_upper_seq cash quantity mark_price as_of supersedes"),
    "PerformanceReport": ("04", "ledger_id nav net_return_pct fee market_benchmark_id equal_weight_benchmark_id "
                                "feedback_id feedback_available_at"),
    "Experiment": ("04", "experiment_id hypothesis result_digest"),
    "RunRecord": ("00", "manifest_digest"),
}
MONEY = {"budget", "buy_price_cap", "cash_target", "cash", "mark_price", "nav", "fee", "price", "net_return_pct"}
QUANTITY = {"quantity", "qty", "max_order_qty", "target_qty", "score"}


def _validate_data(kind, data, cutoff):
    fields = set(OBJECTS[kind][1].split())
    if kind == "ExecutionEvent" and type(data) is dict and data.get("type") == "fill":
        fields.update(("qty", "price", "fee", "fill_id"))
    if kind == "DataSnapshot" and type(data) is dict and "snapshot_id" not in data:
        _require(data.get("manifest_sha256") and data.get("sha256"), "CHECKSUM_MISSING")
        _fields(data, {"version", "purpose", "publisher", "clickup_task_id", "sha256",
                       "manifest_sha256", "fixture", "expected"})
        _require(data["version"] == VERSION, "VERSION_MISMATCH")
        _require(digest(data) == digest(_pack()), "CHECKSUM_MISMATCH")
        return
    extended = kind == "ResearchCard" and isinstance(data, dict) and "judgment_id" in data
    versioned_target = kind == "PortfolioTarget" and isinstance(data, dict) and "card_digest" in data
    if versioned_target:
        fields.add("card_digest")
    if extended:
        if "score_ref" in data:
            fields.update({"score_ref", "score_version", "score_digest"})
        fields.update({"judgment_id", "judgment_version", "first_visible_at", "account_id",
                       "rule_version", "policy_version", "card_digest", "gaps"})
    _fields(data, fields)
    for key, value in data.items():
        if (extended or versioned_target) and key == "judgment_version":
            _require(type(value) is int and value > 0)
            continue
        if extended and key == "gaps":
            _require(type(value) is list and bool(value) == (data["decision"] == "insufficient_evidence"))
            for reason in value:
                _text(reason)
            continue
        if extended and key == "buy_price_cap" and value is None and data["decision"] != "candidate":
            continue
        if key == "effective_at" and data["status"] == "draft":
            _require(value is None)
            continue
        if value is None and key in {"score", "missing_reason", "supersedes"}:
            continue
        if key in MONEY | QUANTITY:
            scale = 2 if key in MONEY else 6
            sign = "-?" if key in {"score", "net_return_pct"} else ""
            _require(re.fullmatch(sign + rf"(?:0|[1-9][0-9]*)\.[0-9]{{{scale}}}", _text(value)))
        elif key in {"seq", "event_upper_seq", "max_positions"}:
            _require(type(value) is int and value >= 0)
        elif key in {"evidence_ids", "counter_evidence"}:
            _require(type(value) is list)
            for item in value:
                _text(item)
        elif key.endswith("_digest"):
            _hash(value)
        elif key.endswith("_at") or key in {"at", "valid_until", "as_of"}:
            _time(value)
        else:
            _text(value)
    if "currency" in data:
        _require(data["currency"] == "USD")
    if kind == "DataSnapshot":
        _require(_time(data["available_at"]) <= cutoff, "SNAPSHOT_NOT_AVAILABLE")
    elif kind == "FactorScore":
        _require((data["score"] is None) != (data["missing_reason"] is None))
        _require(_time(data["signal_available_at"]) <= cutoff, "SIGNAL_NOT_AVAILABLE")
    elif kind == "Policy":
        _require(data["status"] in {"draft", "effective"})
        if data["status"] == "effective":
            _require(_time(data["effective_at"]) <= cutoff)
    elif kind == "ResearchCard":
        decisions = {"candidate", "insufficient_evidence"}
        if extended:
            decisions.update({"abandon", "watch"})
            _hash(data["policy_version"])
            _require(_time(data["decision_at"]) <= _time(data["first_visible_at"]) <= cutoff,
                     "JUDGMENT_NOT_VISIBLE")
            if data["decision"] == "candidate":
                ids = data["evidence_ids"] + data["counter_evidence"]
                _require(data["buy_price_cap"] != "0.00" and data["evidence_ids"]
                         and data["counter_evidence"] and len(ids) == len(set(ids)))
        _require(data["path"] in {"value", "short_term"} and data["decision"] in decisions)
        _require(_time(data["decision_at"]) <= cutoff < _time(data["valid_until"]))
    elif kind == "PortfolioTarget":
        if not versioned_target:  # Original P1 packets only carry the legacy version string.
            _require(data["judgment_version"] == VERSION, "VERSION_MISMATCH")
        _require(data["action"] in {"set_target", "exit_to_zero", "hold", "restricted"})
        _require(_time(data["decision_at"]) <= cutoff < _time(data["earliest_execution_at"])
                 < _time(data["valid_until"]), "EXECUTION_TOO_EARLY")
    elif kind == "OrderIntent":
        _require(data["side"] in {"buy", "sell"})
    elif kind == "RiskDecision":
        _require(data["decision"] in {"allow", "reject", "hold"})
    elif kind == "ExecutionEvent":
        _require(data["type"] in {"fill", "send_claim", "submit_unknown", "cancel_confirmed", "withdraw"})
        _require(_time(data["at"]) <= cutoff)
    elif kind == "LedgerSnapshot":
        _require(_time(data["as_of"]) <= cutoff)


def _validate_packet(db, p):
    _fields(p, ENVELOPE)
    cutoff = _common(p)
    kind = _text(p["object_type"])
    _require(kind in OBJECTS and p["sender"] == OBJECTS[kind][0], "SOURCE_MISMATCH")
    _require(_text(p["receiver"]) in COMPONENTS)
    _text(p["transfer_id"])
    _validate_data(kind, p["data"], cutoff)
    if kind == "RunRecord":
        run = _read(_lookup(db, "run", p["run_id"]))
        _require(p["data"]["manifest_digest"] == run["digest"], "CHECKSUM_MISMATCH")


def _receive(db, p, now):
    _fields(p, {"receipt_id", "transfer_id", "receiver", "packet"})
    key = _text(p["transfer_id"])
    _require(_text(p["receiver"]) in COMPONENTS)
    packet = p["packet"]
    _require(type(packet) is dict)
    observed = packet.copy()
    supplied = observed.pop("digest", None)
    actual = digest(observed)
    receipt = dict(receipt_id=p["receipt_id"], transfer_id=key, receiver=p["receiver"],
                   digest=actual, observed_sha256=digest(packet), scope="local_inbox")
    sent = _lookup(db, "send", key)
    original = _read(sent)["packet"] if sent else None
    if original:
        receipt["expected_digest"] = original["digest"]
        receipt.update({k: original[k] for k in COMMON | {"sender", "object_type"}})
        if "manifest_sha256" in original["data"]:
            receipt["manifest_sha256"] = original["data"]["manifest_sha256"]
    try:
        _require(supplied, "CHECKSUM_MISSING")
        _validate_packet(db, observed)
        _require(actual == supplied, "CHECKSUM_MISMATCH")
        _require(observed["receiver"] == p["receiver"] and observed["transfer_id"] == key, "ROUTE_MISMATCH")
        _require(original, "SEND_MISSING")
        _require(original["digest"] == supplied, "ID_CONTENT_CONFLICT")
    except ValueError as exc:
        receipt.update(status="rejected", reason=str(exc),
                       missing_fields=sorted((ENVELOPE | {"digest"}) - packet.keys()))
        if type(packet.get("schema_version")) is str:
            receipt["observed_schema_version"] = packet["schema_version"]
        if original:
            changed = {k for k in original.keys() & packet.keys() if original[k] != packet[k]}
            receipt["differences"] = sorted(changed | (original.keys() ^ packet.keys()))
    else:
        receipt["status"] = "received"
    return _save(db, "receive", p["receipt_id"], p, receipt, now, key)


def _packet_index(db, scope):
    """Resolve both wire and envelope hashes, including sends predating inbox evidence."""
    transfers, bodies = {}, {}
    delivered, rejected = set(), set()
    endpoints = {}
    for row in db.execute("""SELECT * FROM control_contracts
                             WHERE kind IN ('send', 'receive', 'endpoint') ORDER BY seq"""):
        record = _read(row)
        if row["kind"] == "send":
            packet = record["packet"]
            _require(packet["digest"] == row["request_sha256"], "CHECKSUM_MISMATCH")
            wire = digest(packet)
            transfers[packet["digest"]] = transfers[wire] = row["identifier"]
            bodies.setdefault(digest(packet["data"]), set()).update((packet["digest"], wire))
        elif row["kind"] == "receive":
            # Only use hashes computed by the inbox, never a rejected sender's claimed checksum.
            target = delivered if record["status"] == "received" else rejected
            target.update((record["digest"], record["observed_sha256"]))
        elif record["scope"] == scope:
            endpoints[record["result"]["digest"]] = record["status"]
    return transfers, bodies, delivered, rejected - delivered, endpoints


def _check_source_scope(db, received, consumer):
    """Follow known packets even when an upstream run renames or hashes the full input."""
    scope = consumer["scope"]
    if scope == "synthetic_only":
        return
    transfers, bodies, delivered, rejected, endpoints = _packet_index(db, scope)
    pending = [consumer]
    checked = set()
    while pending:
        manifest = pending.pop()
        inputs = set(manifest["inputs"].values())
        _require(manifest["scope"] == scope and not _is_pack_run(manifest)
                 and not any(_example_fields(manifest)), "SCOPE_MISMATCH")
        # Equal bodies can have different senders, runs or recipients.
        for body in inputs & bodies.keys():
            _require(not inputs.isdisjoint(bodies[body]), "INBOX_NOT_RECEIVED")
        for value in inputs:
            edge = (manifest["component"], value)
            if edge in checked:
                continue
            checked.add(edge)
            _require(value not in rejected, "INBOX_NOT_RECEIVED")
            transfer = transfers.get(value)
            if transfer is None:
                _require(value != received["digest"], "SEND_MISSING")
                continue
            packet = _read(_lookup(db, "send", transfer))["packet"]
            envelope = packet["digest"]
            _require(envelope not in rejected, "INBOX_NOT_RECEIVED")
            # A receiver can retry its own decision, but cannot consume a declined upstream.
            if envelope != received["digest"]:
                _require(endpoints.get(envelope) != "rejected", "INBOX_NOT_RECEIVED")
            source = _lookup(db, "run", packet["run_id"])
            _require("manifest_sha256" not in packet["data"] and source is not None, "SCOPE_MISMATCH")
            _require(all(value not in EXAMPLE_DIGESTS for name, value in packet["data"].items()
                         if name.endswith("_digest")), "SCOPE_MISMATCH")
            run = _read(source)
            producer = run["manifest"]
            _require(producer["scope"] == scope, "SCOPE_MISMATCH")
            # Both hash forms identify the same delivery to a specific component.
            _require(envelope in delivered and packet["receiver"] == manifest["component"],
                     "INBOX_NOT_RECEIVED")
            _require(run["status"] == "recorded", "RUN_MISMATCH")
            if packet["object_type"] == "RunRecord":
                _require(packet["data"]["manifest_digest"] == run["digest"], "RUN_MISMATCH")
            else:
                outputs = producer["artifacts"].values()
                _require(producer["component"] == packet["sender"]
                         and (digest(packet["data"]) in outputs or envelope in outputs
                              or digest(packet) in outputs), "RUN_MISMATCH")
            pending.append(producer)


def _endpoint(db, p, now):
    """Bind a consumer's actual output artifact to its own run and the inbox."""
    _fields(p, {"receipt_id", "receiver_run_id", "receiver_run_digest", "result"})
    received = _read(_lookup(db, "receive", p["receipt_id"]))
    _require(received["status"] == "received", "INBOX_NOT_RECEIVED")
    run = _read(_lookup(db, "run", p["receiver_run_id"]))
    manifest = run["manifest"]
    key = received["transfer_id"]
    result = p["result"]
    _require(type(result) is dict and result.get("status") in ("accepted", "rejected"))
    fields = {"schema_version", "transfer_id", "receiver", "digest", "run_id", "receipt_id"}
    if result["status"] == "rejected":
        _text(result.get("reason"))
        _fields(result, fields | {"status", "reason"})
    else:
        _fields(result, fields | {"status"})
    _require(all(result[k] == received[k] for k in fields), "RECEIPT_MISMATCH")
    _require(run["digest"] == p["receiver_run_digest"] and not run["gaps"]
             and manifest["run_id"] != received["run_id"]
             and manifest["component"] == result["receiver"]
             and manifest["inputs"].get(key) == received["digest"]
             and manifest["artifacts"].get("receipt") == digest(result)
             and (result["status"] == "rejected" or not manifest["exit_code"])
             and _time(run["recorded_at"]) >= _time(received["recorded_at"]), "RUN_MISMATCH")
    _check_source_scope(db, received, manifest)
    evidence = dict(p, status=result["status"], evidence_ref=manifest["evidence_ref"], scope=manifest["scope"])
    if "manifest_sha256" in received:
        evidence["manifest_sha256"] = received["manifest_sha256"]
    return _save(db, "endpoint", p["receiver_run_id"], p, evidence, now, key)


def handle(db: sqlite3.Connection, action: str, payload: dict, *, now: str) -> dict:
    _require(type(action) is str and action in READ_ACTIONS | WRITE_ACTIONS, "UNKNOWN_ACTION")
    _require(type(payload) is dict)
    _time(now)
    p = payload
    if action == "pack":
        _fields(p, set())
        return _pack()
    if action == "record_run":
        return _record(db, p, now)
    if action == "get_run":
        _fields(p, {"run_id"})
        return _read(_lookup(db, "run", p["run_id"]))
    if action == "verify_run":
        return _verify(db, p)
    if action == "send":
        _validate_packet(db, p)
        sent = dict(status="sent", packet=dict(p, digest=digest(p)))
        return _save(db, "send", p["transfer_id"], p, sent, now, p["transfer_id"])
    if action == "receive":
        return _receive(db, p, now)
    if action == "record_endpoint":
        return _endpoint(db, p, now)
    _fields(p, {"transfer_id"})
    key = _text(p["transfer_id"])
    history = {"sent": None, "receipts": [], "endpoint_receipts": []}
    for row in db.execute("SELECT * FROM control_contracts WHERE transfer_id=? ORDER BY seq", (key,)):
        if row["kind"] == "send":
            history["sent"] = _read(row)
        elif row["kind"] == "receive":
            history["receipts"].append(_read(row))
        else:
            history["endpoint_receipts"].append(_read(row))
    return history
