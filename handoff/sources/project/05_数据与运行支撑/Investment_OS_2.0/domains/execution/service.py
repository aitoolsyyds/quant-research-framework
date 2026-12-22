"""Host adapters for isolated execution review. No sender or brokerage adapter."""
import json
from contextlib import contextmanager

from domains.control.contracts import _require, _text, _time, digest
from . import orders, fills, ledger


def install(db):
    db.execute("""CREATE TABLE IF NOT EXISTS execution_intent_receipt (
        intent_id TEXT PRIMARY KEY NOT NULL, body TEXT NOT NULL, sha256 TEXT NOT NULL)""")
    db.execute("""CREATE TABLE IF NOT EXISTS execution_intent_review (
        seq INTEGER PRIMARY KEY, intent_id TEXT NOT NULL UNIQUE, saved_at TEXT NOT NULL,
        source_ref TEXT NOT NULL, body TEXT NOT NULL, sha256 TEXT NOT NULL)""")


def _stored(db, key):
    row = db.execute("SELECT seq,saved_at,source_ref,body,sha256 FROM execution_intent_review "
                     "WHERE intent_id=?", (key,)).fetchone()
    if row is None:
        return {}
    seq, at, source, raw, checksum = row
    _require(digest([key,at,source,raw]) == checksum,"JOURNAL_MISMATCH")
    return {key:dict(intent=json.loads(raw),commit_seq=seq,saved_at=at,source_ref=source)}


def stage(db, proposal, *, account, expected_sha256, source_ref, as_of):
    """Save all matching intents or none. Caller holds the account transaction.

    Re-reading a proposal cannot trigger a submission. A different proposal
    for an existing decision requires a new decision, even across restarts.
    """
    _require(db.in_transaction,"CALLER_TRANSACTION_REQUIRED")
    _text(source_ref)
    _require(digest([proposal,account]) == expected_sha256 and proposal["execution_eligible"] is False
             and proposal["status"] == "risk_required" and proposal["intents"], "UNVERIFIED_PROPOSAL")
    _require(_time(account["as_of"]) <= _time(as_of) < _time(account["valid_until"])
             and account["status"] == "reconciled", "STALE_ACCOUNT")
    saved = {}
    db.execute("SAVEPOINT execution_review")
    try:
        for intent in proposal["intents"]:
            key = _text(intent["intent_id"])
            _require(key not in saved and intent["source_sha256"] == proposal["source_sha256"]
                     and intent["snapshot_sha256"] == proposal["snapshot_sha256"], "PROPOSAL_MISMATCH")
            _require(all(intent[k] == account[k] for k in ("account_id","mode","currency","position_id"))
                     and type(account["version"]) is int and account["version"] == intent["account_version"],
                     "RECHECK_ACCOUNT")
            decision = orders.register_intent(intent,journal=_stored(db,key),as_of=as_of)
            if decision["status"] == "append_required":
                raw = json.dumps(intent,sort_keys=True)
                db.execute("INSERT INTO execution_intent_review(intent_id,saved_at,source_ref,body,sha256) "
                           "VALUES(?,?,?,?,?) ON CONFLICT(intent_id) DO NOTHING",
                           (key,as_of,source_ref,raw,digest([key,as_of,source_ref,raw])))
            check = orders.register_intent(intent,journal=_stored(db,key),as_of=as_of)
            _require(check["status"] == "replay", "INTENT_CONFLICT")
            saved[key] = check["original"]
    except BaseException:
        db.execute("ROLLBACK TO execution_review")
        raise
    finally:
        db.execute("RELEASE execution_review")
    return dict(records=saved,execution_eligible=False)


def _notice_terms(notice, currency):
    """Derive ledger terms from the original notice, never from a research return."""
    from fractions import Fraction
    from domains.data_support import point_in_time as pit

    raw = notice["action"]
    kind = _text(raw["type"])
    terms = None
    allowed = {
        "split": {"ratio"}, "reverse_split": {"ratio"}, "dividend": {"amount", "currency", "pay_at"},
        "exit": {"exit_type", "amount", "currency", "pay_at"}, "mapping": {"alias"},
        "merger": {"ratio", "successor_id"}, "cash_merger": {"amount", "currency", "pay_at"},
        "delisting": {"amount", "currency", "pay_at"},
    }
    _require(kind in allowed and raw.keys() <= allowed[kind] | {"event_id", "effective_at", "type"},
             "ACTION_FIELDS")
    # A registry notice may be published before economic terms are known.
    # It can only yield a pending entry, never a manufactured entitlement.
    if notice["quote"] is None:
        if kind in ("split", "reverse_split") and "ratio" not in raw:
            return "split", None
        if kind == "dividend" and "amount" not in raw:
            return "dividend", None
    if kind in ("split", "reverse_split", "dividend", "exit"):
        quote = notice["quote"]
        ledger._fields(quote, "security_id observed_at field adjustment currency value actions")
        price = pit.price_semantics(quote)
        _require(price["usable"] and "ledger" in price["uses"] and price["currency"] == currency
                 and quote["security_id"] == notice["security_id"]
                 and _time(quote["observed_at"]) <= _time(notice["available_at"])
                 and digest(price["actions"]) == digest([raw]), "ACTION_PRICE_ORIGIN")
        raw = price["actions"][0]
    else:
        _require(notice["quote"] is None and kind in ("mapping", "merger", "cash_merger", "delisting"),
                 "ACTION_REGISTRY")
    if kind in ("split", "reverse_split", "merger"):
        if kind != "merger" or "ratio" in raw:
            ratio = Fraction(pit._number(raw["ratio"]))
            _require(ratio > 0 and (kind == "merger" or
                     (ratio > 1 if kind == "split" else ratio < 1)), "ACTION_RATIO")
            if kind != "merger" or "successor_id" in raw:
                terms = dict(numerator=ratio.numerator, denominator=ratio.denominator)
                if kind == "merger":
                    terms["successor_id"] = _text(raw["successor_id"])
        if kind == "reverse_split":
            kind = "split"
    elif kind == "mapping":
        if "alias" in raw:
            terms = dict(alias=_text(raw["alias"]))
    else:
        if kind == "exit":
            kind = raw.get("exit_type", "delisting")
            _require(kind in ("cash_merger", "delisting"), "ACTION_EXIT_TYPE")
        if "amount" in raw and "pay_at" in raw:
            _require(raw["currency"] == currency and _time(raw["pay_at"]) >= _time(raw["effective_at"]),
                     "ACTION_PAYOUT")
            cents = Fraction(pit._number(raw["amount"])) * 100
            if cents.denominator == 1 and cents > 0:
                field = "per_share_cents" if kind == "dividend" else "price_cents"
                terms = {field: cents.numerator, "pay_at": raw["pay_at"]}
    return kind, terms


def _bind_action_events(events, grant, currency, cutoff):
    """Cover each authorized economic event and each revision, including corrections."""
    notices = {}
    for notice in grant["notices"]:
        ledger._fields(notice, "security_id source_ref source_version revision published_at available_at "
                       "withdrawn_at policy_ref action quote")
        key = (_text(notice["action"]["event_id"]), ledger._units(notice["revision"], 1))
        _require(key not in notices and notice["withdrawn_at"] is None, "ACTION_NOTICE")
        notices[key] = notice

    seen = set()
    for row in events:
        data = row["payload"]
        if row["kind"] == "correction":
            data = data["replacement"]
            if "action_id" not in data:
                continue
        elif row["kind"] != "action":
            continue
        key = (_text(data["action_id"]), ledger._units(row["revision"], 1))
        _require(key in notices, "ACTION_NOT_AUTHORIZED")
        original = notices[key]
        raw = original["action"]
        _require(_text(original["source_ref"]) == row["source_ref"]
                 and _text(original["source_version"]) == row["source_version"]
                 and _text(original["security_id"]) == data["instrument_id"]
                 and _time(raw["effective_at"]) == _time(data["effective_at"])
                 and _time(original["published_at"]) == _time(row["published_at"])
                 <= _time(original["available_at"]) == _time(row["available_at"])
                 <= _time(row["read_at"]) <= cutoff, "ACTION_SOURCE")
        policy = original["policy_ref"]
        _require(policy is None or _text(policy) == grant["policy_ref"], "ACTION_POLICY")
        _require(data.get("policy_ref") == policy, "ACTION_POLICY")
        kind, terms = _notice_terms(original, currency)
        _require(kind == data["action_type"], "ACTION_TYPE")
        supplied = data.get("terms")
        if terms is None:
            _require(supplied is None or supplied == {}, "ACTION_INCOMPLETE")
        else:
            _require(digest(supplied) == digest(terms), "ACTION_TERMS")
        seen.add(key)
    _require(seen == notices.keys(), "ACTION_COVERAGE")
    return sorted(seen)


@contextmanager
def _action_window(opening, events, cutoff_at, read_at, resolve):
    """Host resolves a complete, separately licensed action set for a pinned journal cut."""
    _require(type(events) is list and all(type(e) is dict and "kind" in e for e in events), "ACTION_HISTORY")
    if resolve is None and not any(e["kind"] == "action" for e in events):
        yield None
        return
    _require(callable(resolve), "ACTION_AUTHORITY_REQUIRED")
    scope = digest(ledger._scope(opening))
    history = digest([opening, events])
    cutoff, now = _time(cutoff_at), _time(read_at)

    def read():
        try:
            grant = resolve(scope, cutoff_at, read_at)
            ledger._fields(grant, "ledger_id cutoff_at history_sha256 purpose policy_ref valid_from "
                           "valid_until revoked complete notices notices_sha256")
            _require(grant["ledger_id"] == scope and grant["purpose"] == "LEDGER_ACTIONS"
                     and grant["revoked"] is False and grant["complete"] is True
                     and _time(grant["valid_from"]) <= now < _time(grant["valid_until"])
                     and cutoff == _time(grant["cutoff_at"]) <= now, "ACTION_RIGHTS")
            _require(grant["history_sha256"] == history == digest([opening, events])
                     and type(grant["notices"]) is list
                     and grant["notices_sha256"] == digest(grant["notices"]), "ACTION_REVISION")
            if grant["policy_ref"] is not None:
                _text(grant["policy_ref"])
            return grant
        except (AttributeError, TypeError, KeyError, OverflowError) as exc:
            raise ValueError("ACTION_EVIDENCE") from exc

    grant = read()
    pin = digest(grant)
    try:
        keys = _bind_action_events(events, grant, opening["currency"], cutoff)
    except (AttributeError, TypeError, KeyError, OverflowError) as exc:
        raise ValueError("ACTION_EVIDENCE") from exc
    yield dict(authority_sha256=pin, notices_sha256=grant["notices_sha256"],
               revisions=[list(key) for key in keys])
    _require(digest(read()) == pin, "ACTION_AUTHORITY_CHANGED")


def review_actions(opening, history, *, as_of, event_upper_seq, resolve):
    """D09-09 → X10. Rebuild an isolated, non-executable book from checked actions."""
    _require(callable(resolve), "ACTION_AUTHORITY_REQUIRED")
    with _action_window(opening, history, as_of, as_of, resolve) as proof:
        book = ledger.replay(opening, history, as_of=as_of, event_upper_seq=event_upper_seq)
        return dict(book=book, action_proof=proof, execution_eligible=False)


def compare_fills(intent, events, *, opening, history, charges, as_of, pins, resolve_actions=None):
    """Compare 03 sources with an independent action grant when the journal has actions."""
    with _action_window(opening, history, as_of, as_of, resolve_actions) as proof:
        result = _compare_fills(intent, events, opening=opening, history=history, charges=charges,
                                as_of=as_of, pins=pins)
        if proof is not None:
            result["action_proof"] = proof
    _require(digest([intent, events, opening, history, charges, as_of]) == pins, "INPUT_REVISION")
    return result


def _compare_fills(intent, events, *, opening, history, charges, as_of, pins):
    """Compare independently received 03 order history and ledger events at the same cutoff."""
    _require(digest([intent,events,opening,history,charges,as_of]) == pins, "INPUT_REVISION")
    state = fills.reconcile_fills(intent,events,as_of=as_of)
    _require(not state["issues"], "ORDER_HISTORY_GAP")
    book = ledger.replay(opening,history,as_of=as_of,event_upper_seq=len(history))
    _require(all(book[k] == intent[k] for k in ("run_id","account_id","currency","config_id","position_id","mode")),
             "LEDGER_SCOPE")
    key = intent["intent_id"]
    reservation = book["orders"].get(key)
    _require(reservation and all(reservation[k] == intent[k] for k in ("instrument_id","qty","side","fee_cents"))
             and reservation["price_cents"] == intent["limit_price_cents"]
             and reservation["remaining_qty"] == state["remaining_qty"]
             and reservation["remaining_fee_cents"] == state["remaining_fee_cents"], "RESERVATION_MISMATCH")
    # This comparison is for a single strategy intent, never a netted parent.
    _require(reservation["demands"] == {intent["strategy_id"]: intent["qty"]}, "STRATEGY_MISMATCH")
    if state["status"] in ("rejected", "cancelled", "filled"):
        _require(reservation["status"] == state["status"], "ORDER_STATUS_MISMATCH")
    posted = {fid:row for fid,row in book["fills"].items() if row["order_id"] == key}
    _require(posted.keys() == charges.keys() == {r["fill_id"] for r in state["cost_inputs"]},
             "FILL_COVERAGE")
    checked = {}
    for row in state["cost_inputs"]:
        fid = row["fill_id"]
        cost = fills.fill_cost(row,as_of=as_of,**charges[fid])
        _require(all(posted[fid][k] == cost[k] for k in ("instrument_id","qty","side","fee_ref",
                 "price_cents","fee_cents","cash_change_cents","occurred_at")), "LEDGER_FILL_MISMATCH")
        checked[fid] = cost
    _require(sum(c["cash_change_cents"] for c in checked.values()) == state["cash_change_cents"],
             "CASH_MISMATCH")
    # The ledger has no distinct expiry or non-submission receipt.
    pending = (state["requires_review"] or book["status"] == "pending"
               or state["status"] in ("expired", "not_submitted"))
    return dict(status="pending" if pending else "matched_records",
                costs=checked,book=book,order=state,execution_eligible=False)


def _raw_capacity_rows(body, sources, licenses):
    """Match licensed market metadata and untransformed values against original batches."""
    def unique(pairs):
        result = dict(pairs)
        _require(len(result) == len(pairs), "CAPACITY_ORIGINAL")
        return result

    expected = {}
    for row in body["records"]:
        _require(len(row["batch_ids"]) == 1, "CAPACITY_ORIGINAL")
        expected.setdefault(row["batch_ids"][0], {})[row["security_id"]] = digest(row)
    observed = {}
    metadata = {"price_basis", "observed_at", "halted", "version", "listing_mic", "asset_class", "currency",
                "sector", "valid_until"}
    for batch, checksums in expected.items():
        ref = body["plan"]["inputs"][batch]
        _require(ref["source_ref"] == body["source_ref"], "CAPACITY_ORIGINAL_SOURCE")
        _require(metadata <= set(licenses[ref["license_id"]]["fields"]), "CAPACITY_QUOTE_LICENSE")
        try:
            original = json.loads(sources[batch], object_pairs_hook=unique)
        except (UnicodeError, ValueError, RecursionError) as exc:
            raise ValueError("CAPACITY_ORIGINAL") from exc
        _require(type(original) is list and len(original) == len(checksums), "CAPACITY_ORIGINAL")
        for row in original:
            _require(type(row) is dict and type(row.get("security_id")) is str, "CAPACITY_ORIGINAL")
            market = row.pop("market", None)
            sid = row["security_id"]
            _require(sid not in observed and digest(row) == checksums.get(sid), "CAPACITY_ORIGINAL")
            _require(type(market) is dict and set(market) == metadata, "CAPACITY_QUOTE_ORIGIN")
            observed[sid] = market
    return observed


def review_capacity(db, *, receipt_id, request, read_at, resolve):
    """D09-13 → R07, read-only risk review. No intents, orders or account changes.

    The host supplies the original D09 snapshot, grants, independent projection
    digest and purpose outside the request. The snapshot covers all quote rows.
    """
    from datetime import timedelta
    from decimal import Decimal
    import sqlite3

    from domains.control import contracts
    from domains.data_support import snapshots
    from domains.data_support.releases import delivery_terms
    from . import pretrade

    _require(type(request) is dict and "as_of" in request, "CAPACITY_INCOMPLETE")
    at = request["as_of"]
    _require(db.in_transaction, "TRANSACTION_REQUIRED")
    _require(_time(at) <= _time(read_at), "CAPACITY_CLOCK")
    key = _text(receipt_id)
    cur = db.cursor()
    cur.row_factory = sqlite3.Row
    _require(not cur.execute("SELECT 1 FROM temp.sqlite_master WHERE name='control_contracts' COLLATE NOCASE").fetchone()
             and cur.execute("SELECT 1 FROM main.sqlite_master WHERE name='control_contracts' AND type='table'").fetchone(),
             "CONTROL_REGISTER")

    def verified():
        grant = resolve(key, at, read_at)
        _require(db.in_transaction, "TRANSACTION_REQUIRED")
        terms = delivery_terms(grant, read_at, receiver="03", reason="CAPACITY_GRANT")
        plan, checksum = grant["plan"], grant["expected_sha256"]
        _require(plan["purpose"] == "capacity_review" and plan["mode"] == "replay"
                 and plan["versions"]["transform"] == "raw" and plan["allow_gaps"] is False, "CAPACITY_SCOPE")
        pin = digest([key, checksum, request])
        _require(pin == grant["projection_sha256"], "CAPACITY_PROJECTION")
        accepted = snapshots.receive_snapshot(grant["packet"], receiver="03", expected_sha256=checksum,
                                              plan=plan, sources=grant["sources"],
                                              licenses=grant["licenses"], now=read_at)
        _require(accepted["accepted"], accepted["reason"])
        body = json.loads(accepted["packet"])
        _require(request["orders"] and all(o["run_id"] == body["run_id"] for o in request["orders"]),
                 "CAPACITY_RUN")
        observed = _raw_capacity_rows(body, grant["sources"], grant["licenses"])
        rec = contracts._lookup(cur, "receive", key)
        inbox = contracts._read(rec)
        transfer = _text(inbox["transfer_id"])
        src = contracts._lookup(cur, "send", transfer)
        sent = contracts._read(src)
        envelope = dict(sender="05", receiver="03", transfer_id=transfer,
                        object_type="DataSnapshot", schema_version=body["schema_version"],
                        run_id=body["run_id"], as_of=body["as_of"], data=body["data"],
                        source_ref="sha256:" + checksum)
        wire = dict(envelope, digest=digest(envelope))
        msg = dict(transfer_id=transfer, receipt_id=key, receiver="03", packet=wire)
        _require(src["seq"] < rec["seq"] and rec["transfer_id"] == src["transfer_id"] == transfer
                 and src["request_sha256"] == wire["digest"] and rec["request_sha256"] == digest(msg)
                 and sent["packet"] == wire and sent["status"] == "sent"
                 and inbox["status"] == "received" and inbox["receipt_id"] == key
                 and inbox["scope"] == "local_inbox" and inbox["observed_sha256"] == digest(wire)
                 and inbox["expected_digest"] == inbox["digest"] == wire["digest"]
                 and all(inbox[k] == wire[k] for k in contracts.COMMON | {"sender", "receiver", "object_type"}),
                 "CAPACITY_RECEIPT")
        _require(_time(body["as_of"]) <= _time(sent["recorded_at"])
                 <= _time(inbox["recorded_at"]) <= _time(at), "CAPACITY_TIME")
        for info in plan["inputs"].values():
            grant_start = _time(grant["licenses"][info["license_id"]]["valid_from"])
            _require(grant_start <= _time(sent["recorded_at"]), "CAPACITY_LICENSE_TIME")
        units = dict.fromkeys(("price_cents", "bid_cents", "ask_cents"), ("cents_per_share", "USD"))
        units.update(volume_qty=("shares", "none"), window_seconds=("seconds", "none"))
        _require({k: (v["unit"], v["currency"]) for k, v in plan["rules"]["fields"].items()} == units,
                 "CAPACITY_FIELDS")
        quotes = request["quotes"]
        rows = body["records"]
        _require(set(quotes) == {r["security_id"] for r in rows} and len(rows) == len(quotes)
                 and all(plan["eligibility"][k] == "eligible" for k in quotes), "CAPACITY_UNIVERSE")
        limit = timedelta(seconds=plan["rules"]["max_age_seconds"])
        for row in rows:
            sid = row["security_id"]
            quote = quotes[sid]
            _require(quote["instrument_id"] == sid and quote["price_basis"] == "raw"
                     and quote["currency"] == "USD" and quote["listing_mic"] == "XNAS"
                     and quote["asset_class"] == "common_stock" and quote["source_ref"] == body["source_ref"],
                     "CAPACITY_IDENTITY")
            _require(_time(quote["observed_at"]) <= _time(row["published_at"])
                     <= _time(row["available_at"]) == _time(quote["available_at"]) <= _time(row["ingested_at"])
                     and _time(row["processed_at"]) <= _time(inbox["recorded_at"]) == _time(quote["received_at"])
                     and _time(at) - _time(quote["observed_at"]) <= limit, "CAPACITY_TIME")
            origin = observed[sid]
            _require(_time(origin["observed_at"]) == _time(quote["observed_at"]), "CAPACITY_TIME")
            allowed = origin.keys() | units.keys() | {"instrument_id", "source_ref", "available_at", "received_at"}
            _require(type(origin["halted"]) is bool and type(origin["version"]) is int
                     and quote.keys() <= allowed and all(digest(origin[k]) == digest(quote[k])
                                                        for k in origin if k not in ("observed_at", "valid_until")),
                     "CAPACITY_IDENTITY")
            license_id = plan["inputs"][row["batch_ids"][0]]["license_id"]
            expiry = min(_time(origin["valid_until"]), _time(origin["observed_at"]) + limit,
                         _time(grant["valid_until"]), _time(grant["licenses"][license_id]["valid_until"]))
            _require(_time(at) < _time(quote["valid_until"]) <= expiry, "CAPACITY_QUOTE_EXPIRY")
            for name in units:
                _require(type(quote[name]) is int and Decimal(row["values"][name]["value"]) == quote[name],
                         "CAPACITY_CONTENT")
        return dict(projection_sha256=pin, packet_sha256=checksum, delivery_sha256=digest([sent, inbox]),
                    license_sha256=digest(grant["licenses"]), valid_until=grant["valid_until"],
                    terms_sha256=terms,
                    receipt_id=key, versions=accepted["versions"], execution_eligible=False)

    try:
        proof = verified()
        risk = pretrade.assess_plan(**request)
        _require(verified() == proof, "CAPACITY_REVISION")
        return dict(proof, risk=risk)
    except (TypeError, KeyError, AttributeError, OverflowError, RecursionError) as error:
        raise ValueError("CAPACITY_INCOMPLETE") from error


def _verify_original_receipt(control, proof, saved_at):
    """Replay only the decision prefix available to the original receiver."""
    from domains.control import authority

    revision = proof.get("revision")
    decision = proof.get("decision_id")
    _require(type(revision) is int and revision > 0 and isinstance(decision, str), "RECEIPT_MISMATCH")
    events = authority.handle(control, "decision", {"decision_id": decision}, now=saved_at)["history"]
    _require(len(events) >= revision, "RECEIPT_MISMATCH")
    original = events[revision - 1]
    claim = dict(decision_id=decision, revision=revision, subject="isolated-03",
                 scope="execution.intent.receive", object_id="review",
                 object_version=proof["reference_sha256"], currency="USD", amount_minor=0)
    check = authority._decision_history_status(events[:revision], claim, authority._time(saved_at))
    _require(check["status"] == "applicable" and check["source_ref"] == proof.get("event_id")
             and digest(original) == proof.get("decision_sha256")
             and _event_matches(control, original), "RECEIPT_MISMATCH")


def _event_matches(control, event):
    row = control.execute("SELECT recorded_at,body FROM main.control_authority_event "
                          "WHERE kind='decision' AND object_key=? AND event_id=?",
                          (event["decision_id"], event["event_id"])).fetchone()
    return (row is not None and row["recorded_at"] == event["recorded_at"]
            and json.loads(row["body"]) == {k: v for k, v in event.items() if k != "recorded_at"})


def _receipt_grant(control_path, decision_id, revision, reference_sha256, as_of, originals=()):
    """Read a fresh, independently committed D00-07 decision outside the intent transaction."""
    import sqlite3
    from contextlib import closing
    from pathlib import Path
    from domains.control import authority, storage
    from domains.data_support.storage import TEMP, guard

    path = Path(control_path)
    _require(path.is_relative_to(TEMP) and path.resolve(strict=True) == path
             and path.stat().st_nlink == 1, "ISOLATED_CONTROL_REQUIRED")
    guard.require_external_output(path)
    storage.check_database(path)
    claim = dict(decision_id=decision_id, revision=revision, subject="isolated-03",
                 scope="execution.intent.receive", object_id="review",
                 object_version=reference_sha256, currency="USD", amount_minor=0)
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as control:
        control.row_factory = sqlite3.Row
        control.execute("PRAGMA trusted_schema=OFF")
        control.execute("PRAGMA query_only=ON")
        control.execute("BEGIN")
        _require(control.execute("SELECT 1 FROM main.sqlite_master WHERE type='table' "
                                 "AND name='control_authority_event'").fetchone(), "AUTHORITY_REGISTER")
        check = authority.handle(control, "check_decision", claim, now=as_of)
        if check["status"] != "applicable":
            raise PermissionError(check["status"])
        current = authority.handle(control, "decision", {"decision_id": decision_id}, now=as_of)["current"]
        _require(current["event_id"] == check["source_ref"] and _event_matches(control, current),
                 "RECEIPT_AUTHORITY_CHANGED")
        for proof, saved_at in originals:
            _verify_original_receipt(control, proof, saved_at)
        return dict(decision_id=decision_id, revision=revision, event_id=current["event_id"],
                    decision_sha256=digest(current), reference_sha256=reference_sha256)


def _bind_receipts(db, records, prior, grant, reference):
    """Do not backfill authority for an earlier unverified intent on replay."""
    receipts = {}
    for key, record in records.items():
        if key not in prior:
            body = json.dumps(dict(grant, publication=reference), sort_keys=True)
            db.execute("INSERT INTO main.execution_intent_receipt(intent_id,body,sha256) VALUES(?,?,?)",
                       (key, body, digest([key, record, body])))
        row = db.execute("SELECT body,sha256 FROM main.execution_intent_receipt WHERE intent_id=?",
                         (key,)).fetchone()
        _require(row is not None, "RECEIPT_MISSING")
        _require(row[1] == digest([key, record, row[0]]), "RECEIPT_MISMATCH")
        proof = json.loads(row[0])
        _require(type(proof) is dict, "RECEIPT_MISMATCH")
        # Older rows carry only a digest. Never guess their publication on a different version.
        original = proof.pop("publication", reference)
        _require(type(original) is dict and original.get("sha256") == record["source_ref"]
                 and digest(original) == proof.get("reference_sha256")
                 and proof.keys() == grant.keys(), "RECEIPT_MISMATCH")
        receipts[key] = proof
        _require(key in prior or receipts[key] == grant, "RECEIPT_MISMATCH")
    return receipts


@contextmanager
def _trial_window(db, trial, proposal, account, as_of):
    """Hold the X13 writer fence through the X03 SQLite commit. No order submission."""
    from .journal import IsolatedJournal

    if trial is None:
        _require(account.get("mode") != "trial", "TRIAL_JOURNAL_REQUIRED")
        yield
        return
    _require(account.get("mode") == "trial" and type(trial) is dict
             and type(trial.get("journal")) is IsolatedJournal, "TRIAL_JOURNAL_REQUIRED")
    journal = trial["journal"]
    identity = journal.reference["journal_id"]
    _require(account.get("journal_id") == identity, "RECHECK_ACCOUNT")
    with journal._transaction() as (book, data):
        db.execute("BEGIN IMMEDIATE")
        try:
            latest = next((step for step in reversed(data["steps"]) if step[0] == "acquire"), None)
            lease = trial.get("lease")
            _require(latest and type(lease) is dict and lease.get("journal_id") == identity
                     and digest({k: v for k, v in lease.items() if k != "journal_id"}) == latest[2]
                     and _time(latest[1]["now"]) <= _time(as_of) < _time(latest[1]["until"]), "LEASE_LOST")
            pin = trial.get("order_report_sha256")
            history = book.history()
            with _action_window(history["opening"], history["events"], history["snapshot"]["as_of"],
                                as_of, trial.get("resolve_actions")):
                _check_trial_cut(history, proposal, account, trial, as_of)
                yield
            _require(trial.get("order_report_sha256") == pin, "QUERY_PENDING")
            db.execute("COMMIT")
        except BaseException:
            if db.in_transaction:
                db.execute("ROLLBACK")
            raise


def _check_trial_orders(audit, events, account, trial, proposal_at):
    """Verify the host-pinned open order query against reconciled reservations and fills."""
    cut = audit["snapshot"]
    pending = account["snapshot"]["pending"]
    report = account.get("order_report")
    if not audit["open_orders"] and report is None:
        _require(pending == [] and "order_report_sha256" not in trial, "QUERY_PENDING")
        return
    _require(type(report) is dict and digest(report) == trial.get("order_report_sha256"), "QUERY_PENDING")
    published = ledger._evidence(report, ledger._scope(cut), "as_of orders", _time(proposal_at))
    _require(report["source_ref"] != audit["authority_ref"]
             and _time(report["as_of"]) == _time(cut["as_of"]) <= published
             and type(report["orders"]) is dict and report["orders"].keys() == audit["open_orders"].keys()
             and type(pending) is list and len(pending) == len(report["orders"]), "QUERY_PENDING")
    reserved = {row["payload"]["order_id"]: row["occurred_at"] for row in events if row["kind"] == "reserve"}
    fills = {}
    for key, fill in cut["fills"].items():
        fills.setdefault(fill["order_id"], []).append(key)
    expected = {}
    for key, detail in report["orders"].items():
        order = cut["orders"][key]
        _require(type(detail) is dict and order["status"] in ("open", "partial"), "QUERY_PENDING")
        fields = ("instrument_id", "side", "qty", "price_cents", "fee_cents", "remaining_qty",
                  "remaining_fee_cents", "status")
        verified = {k: order[k] for k in fields}
        expiry = detail.get("expires_at")
        confirmed = detail.get("confirmed_at")
        _require(key in reserved and _time(reserved[key]) <= _time(confirmed) <= _time(cut["as_of"]) < _time(expiry)
                 and all(_time(cut["fills"][fid]["occurred_at"]) <= _time(confirmed)
                         for fid in fills.get(key, [])), "QUERY_PENDING")
        verified.update(confirmed_at=confirmed, fill_ids=sorted(fills.get(key, [])), cancel_pending=False, expires_at=expiry)
        _require(digest(verified) == digest(detail), "QUERY_PENDING")
        expected[key] = dict(order_id=key, account_id=cut["account_id"], instrument_id=order["instrument_id"],
                             side=order["side"], status=order["status"], remaining=order["remaining_qty"],
                             available_at=confirmed, expires_at=expiry)
    _require(all(type(row) is dict and type(row.get("order_id")) is str and row["order_id"] in expected
                 and digest(row) == digest(expected[row["order_id"]]) for row in pending)
             and {row["order_id"] for row in pending} == expected.keys(), "QUERY_PENDING")


def _check_trial_cut(history, proposal, account, trial, as_of):
    from domains.quant import targets

    cut = history["snapshot"]
    snap = account.get("snapshot")
    _require(type(snap) is dict and account["version"] == cut["account_version"] == snap["account_version"]
             and snap["source_ref"] == cut["digest"] and account["as_of"] == cut["as_of"] == snap["as_of"]
             and all(snap[k] == cut[k] for k in ("account_id", "position_id", "mode", "currency", "run_id", "config_id"))
             and _time(cut["as_of"]) <= _time(proposal["as_of"]) <= _time(as_of), "RECHECK_ACCOUNT")
    audit = ledger.reconcile(**history, authority=account["authority"], marks=account["marks"],
                             checked_at=proposal["as_of"], trusted=trial["trusted"])
    _require(audit["status"] == "reconciled", "TRIAL_RECONCILIATION")
    _check_trial_orders(audit, history["events"], account, trial, proposal["as_of"])
    positions = {k: v["qty"] for k, v in cut["positions"].items()}
    _require(snap["holdings"] == positions and snap["sellable"] == cut["sellable"]
             and snap["available_cash_cents"] == cut["available_cents"]
             and snap["strategy_id"] in cut["strategy_ids"], "RECHECK_ACCOUNT")
    request = trial["request"]
    rebuilt = orders.target_orders(targets.build(request), expected=request, snapshot=snap,
                                   as_of=proposal["as_of"])
    _require(digest(proposal) == digest(rebuilt), "PROPOSAL_MISMATCH")


def stage_publication(db, *, store, reference, expected_reference_sha256, as_of,
                      control_path, decision_id, revision, trial=None):
    """D09-14 → X03. A host pins a private publication, never a submission.

    Trial receipts own the transaction. Other fixtures use the caller transaction.
    Return the original durable association
    on replay, even when another publication contains the same intent.
    """
    from pathlib import Path
    from domains.data_support.storage import IsolatedStore, TEMP, guard

    if trial is None:
        _require(db.in_transaction, "CALLER_TRANSACTION_REQUIRED")
    else:
        _require(not db.in_transaction, "TRIAL_TRANSACTION_MUST_BE_NEW")
    _require(type(store) is IsolatedStore and type(reference) is dict
             and digest(reference) == expected_reference_sha256, "PUBLICATION_REFERENCE")
    _require(reference.get("name") == "review" and reference.get("writer") == "isolated-03"
             and reference.get("policy") == "keep", "PUBLICATION_SCOPE")
    journal = next(path for _, name, path in db.execute("PRAGMA database_list") if name == "main")
    if journal:
        path = Path(journal)
        _require(path.is_relative_to(TEMP) and path.resolve(strict=True) == path
                 and path.stat().st_nlink == 1, "ISOLATED_JOURNAL_REQUIRED")
        guard.require_external_output(path)
    _require(not db.execute("SELECT 1 FROM temp.sqlite_master WHERE name='execution_intent_review' "
                            "COLLATE NOCASE").fetchone()
             and db.execute("SELECT 1 FROM main.sqlite_master WHERE name='execution_intent_review' "
                            "AND type='table'").fetchone(), "INTENT_REGISTER")

    def check_receipt(originals=()):
        return _receipt_grant(control_path, decision_id, revision, expected_reference_sha256, as_of, originals)

    ref = dict(reference)
    grant = check_receipt()
    payload = store.read(ref)
    _require(type(payload) is list and len(payload) == 2 and all(type(p) is dict for p in payload)
             and digest(payload) == ref["input_version"], "PUBLICATION_CONTENT")
    _require(trial is None or journal, "ISOLATED_JOURNAL_REQUIRED")
    with _trial_window(db, trial, payload[0], payload[1], as_of):
        db.execute("SAVEPOINT publication_review")
        try:
            prior = {i["intent_id"] for i in payload[0]["intents"] if _stored(db, i["intent_id"])}
            result = stage(db, payload[0], account=payload[1], expected_sha256=ref["input_version"],
                           source_ref=ref["sha256"], as_of=as_of)
            result["receipts"] = _bind_receipts(db, result["records"], prior, grant, ref)
            _require(digest(store.read(ref)) == ref["input_version"]
                     and digest(reference) == expected_reference_sha256, "PUBLICATION_CHANGED")
            # New rows already match the live grant. Only replays have a separate historical decision.
            originals = ((result["receipts"][key], result["records"][key]["saved_at"]) for key in prior)
            _require(check_receipt(originals) == grant, "RECEIPT_AUTHORITY_CHANGED")
            return result
        except BaseException:
            db.execute("ROLLBACK TO publication_review")
            raise
        finally:
            db.execute("RELEASE publication_review")


def _cost_period(row, frame, period, cuts, proof, series):
    """Match each ledger cut and fill before comparing after-cost money."""
    _require(all(row[k] == series[k] for k in ("account_id", "mode", "config_id"))
             and series["strategy_ids"] == [row["strategy_id"]]
             and frame["run_id"] == series["run_id"], "COST_SCOPE")
    _require(_time(row["start"]) == _time(period["start_at"])
             and _time(row["end"]) == _time(period["end_at"]), "COST_PERIOD")
    for field, point in (("opening_audit", cuts[0]), ("audit", cuts[-1])):
        audit = frame[field]
        snapshot = audit["snapshot"]
        _require(snapshot["ledger_id"] == series["ledger_id"]
                 and snapshot["strategy_ids"] == series["strategy_ids"]
                 and snapshot["digest"] == point["snapshot_digest"]
                 and snapshot["event_upper_seq"] == point["event_upper_seq"]
                 and audit["digest"] == point["audit_digest"]
                 and audit["nav_cents"] == point["nav_cents"]
                 and _time(audit["checked_at"]) <= _time(series["checked_at"]), "COST_CUT")
    _require(period["fees_cents"] == row["fees_cents"]
             and period["traded_cents"] == row["notional_cents"], "COST_AMOUNTS")
    observed = [f for segment in period["segments"] for f in segment["fills"]]
    recorded = frame["audit"]["snapshot"]["fills"]
    ids = {fill["fill_id"] for fill in row["fills"]}
    _require(len(observed) == len(ids) and {f["fill_id"] for f in observed} == ids
             and all(digest(recorded[f["fill_id"]]) == digest(f)
                     and f["fee_ref"] == series["fee_ref"] for f in observed), "COST_FILLS")
    if proof is not None:
        _require(_time(proof["available_at"]) >= max(_time(series["checked_at"]),
                                                      _time(frame["available_at"])), "COST_TIME")
        _require(type(proof["net_cents"]) is int
                 and proof["net_cents"] == period["net_pnl_cents"]
                 == row["nav_cents"] - row["opening_nav_cents"] - period["flow_cents"], "COST_NET")


def review_cost_periods(data, *, expected_sha256):
    """S07-06 → X17. The caller authenticates and pins one immutable review bundle.

    A mixed book needs separate attribution. Missing cost proofs stay excluded.
    No claims about achievable fills, future performance or trading permission.
    """
    from domains.performance.returns import analyze_returns
    from .execution_review import review_periods, cost_sensitivity

    _require(digest(data) == expected_sha256, "COST_REVISION")
    series, convention, as_of = data["series"], data["convention"], data["as_of"]
    schedule, records = data["schedule"], data["records"]
    proofs, scenarios = data["proofs"], data["scenarios"]
    review = review_periods(schedule, read=records.get, as_of=as_of)
    _require(review["complete"] and set(records) == {r["period_id"] for r in schedule}
             and len(series["periods"]) == review["required"], "COST_CHAIN")
    _require(len({r["strategy_version"] for r in schedule}) == 1
             and series["strategy_ids"] == [schedule[0]["strategy_id"]], "COST_SCOPE")
    performance = analyze_returns(series, convention=convention, as_of=as_of,
                                  trusted={"series":digest(series),"convention":digest(convention)})
    idx = 0
    for row, period in zip(review["periods"], series["periods"], strict=True):
        key = row["period_id"]
        end = idx + len(period["segments"])
        _cost_period(row, records[key], period, series["points"][idx:end + 1], proofs.get(key), series)
        idx = end
    _require(idx + 1 == len(series["points"]), "COST_CHAIN")
    costs = cost_sensitivity(review, periods=proofs, scenarios=scenarios,
                             expected_inputs=digest([review["digest"],proofs,scenarios]))
    _require(digest(data) == expected_sha256, "COST_REVISION")
    return dict(performance=performance, costs=costs, review_sha256=review["digest"],
                inputs_sha256=expected_sha256, execution_eligible=False)


def _target_order(slot, refs, frame, item, order_ids, fill_ids):
    """Compare the independent 02 evidence with 03's ledger, one intent per leg."""
    from decimal import Decimal, Context, localcontext
    from domains.quant.targets import _number

    sid = item["instrument_id"]
    book = frame["audit"]["snapshot"]
    intent = refs["order"]["intent_id"]
    _require(_time(refs["book"]["as_of"]) == _time(slot["end"]), "TARGET_CLOSE")
    order = None
    if not item["ordered"]:
        _require(intent not in book["orders"], "TARGET_ORDER")
        fills_seen = []
    else:
        _require(intent in frame["orders"] and intent not in order_ids, "TARGET_ORDER")
        order = book["orders"][intent]
        _require(
            order["instrument_id"] == sid
            and order["qty"] == item["ordered"]
            and order["side"] == refs["order"]["side"].upper()
            and order["demands"] == {slot["strategy_id"]: item["ordered"]},
            "TARGET_ORDER",
        )
        order_ids.add(intent)
        fills_seen = [rid for rid, row in book["fills"].items() if row["order_id"] == intent]
    total = fees = value = 0
    for rid in fills_seen:
        row = book["fills"][rid]
        _require(
            order is not None
            and row["instrument_id"] == sid
            and row["side"] == order["side"]
            and _time(refs["order"]["at"]) <= _time(row["occurred_at"]) <= _time(refs["fills"]["at"]),
            "TARGET_FILL",
        )
        total += row["qty"]
        fees += row["fee_cents"]
        value += row["qty"] * row["price_cents"]
        fill_ids.add(rid)
    if fills_seen:
        _require(
            max(_time(book["fills"][rid]["occurred_at"]) for rid in fills_seen)
            == _time(refs["fills"]["at"]),
            "TARGET_FILL_TIME",
        )
    _require(
        total == item["filled"] and book["positions"].get(sid, {}).get("qty", 0) == item["actual"],
        "TARGET_POSITION",
    )
    with localcontext(Context(prec=88)):
        _require(_number(item["fees"], money=True) * 100 == fees, "TARGET_FEE")
        if total:
            _require(_number(refs["fills"]["price"]) * total * 100 == Decimal(value), "TARGET_FILL_PRICE")


def _target_history(source, frame):
    """Rebuild both account cuts from the host's independent journal and statements."""
    history = source["journal"]
    ledger._fields(history, "opening events start end")
    rows = history["events"]
    _require(type(rows) is list and len(rows) == frame["audit"]["snapshot"]["event_upper_seq"],
             "TARGET_HISTORY")
    for name, key in (("start", "opening_audit"), ("end", "audit")):
        original = history[name]
        ledger._fields(original, "authority marks trusted")
        audit = frame[key]
        snapshot = audit["snapshot"]
        events = rows[:snapshot["event_upper_seq"]]
        proof = ledger.reconcile(history["opening"], events, snapshot=snapshot,
                                 checked_at=audit["checked_at"], **original)
        _require(proof["status"] == "reconciled" and digest(proof) == digest(audit),
                 "TARGET_RECONCILIATION")
    return rows[frame["opening_audit"]["snapshot"]["event_upper_seq"]:]


def _original_orders(slot, frame, packet, source, rows):
    """Recompute X01, including frozen resources and existing unfilled orders."""
    origin = source["order_origin"]
    ledger._fields(origin, "snapshot proposal opening_checks")
    snapshot, proposal = origin["snapshot"], origin["proposal"]
    start = frame["opening_audit"]["snapshot"]
    close = frame["audit"]["snapshot"]
    at = _time(proposal["as_of"])
    _require(snapshot["source_ref"] == start["digest"] and snapshot["account_version"] == start["account_version"]
             and snapshot["run_id"] == start["run_id"] and snapshot["policy_id"] == frame["policy_id"]
             and snapshot["available_cash_cents"] == start["available_cents"]
             and digest(snapshot["sellable"]) == digest(start["sellable"])
             and _time(start["as_of"]) == _time(snapshot["as_of"])
             and _time(frame["opening_audit"]["checked_at"]) <= _time(source["as_of"]) <= at,
             "TARGET_SNAPSHOT")
    pending = {r["order_id"]: r for r in snapshot["pending"]}
    _require(pending.keys() == frame["opening_audit"]["open_orders"].keys(), "TARGET_PENDING")
    health_pending = {p["order_id"]: p for p in source["account"]["pending"]}
    _require(health_pending.keys() == pending.keys(), "TARGET_PENDING")
    for oid, detail in pending.items():
        prior = start["orders"][oid]
        _require(detail["remaining"] == prior["remaining_qty"]
                 and detail["status"] == health_pending[oid]["status"]
                 and _time(detail["expires_at"]) == _time(health_pending[oid]["expires_at"])
                 and all(detail[k] == prior[k] for k in ("instrument_id", "side", "status")),
                 "TARGET_PENDING")
    rebuilt = orders.target_orders(packet, expected=packet["request"], snapshot=snapshot, as_of=proposal["as_of"])
    _require(digest(proposal) == digest(rebuilt), "TARGET_PROPOSAL")
    intents = {i["intent_id"]: i for i in rebuilt["intents"]}
    _require(len(intents) == len(rebuilt["intents"]) and intents.keys() == frame["orders"].keys(),
             "TARGET_ORIGINAL_ORDER")
    reservations = {e["payload"]["order_id"]: e for e in rows if e["kind"] == "reserve"}
    _require(reservations.keys() == intents.keys(), "TARGET_RESERVATION")
    checks = origin["opening_checks"]
    _require(type(checks) is dict and checks.keys() == intents.keys(), "TARGET_OPENING_COVERAGE")
    outcomes = {}
    for oid, intent in intents.items():
        sid = intent["instrument_id"]
        record = close["orders"][oid]
        refs = source["checks"][sid]
        _require(oid == refs["order"]["intent_id"] and intent["strategy_version"] == slot["strategy_version"]
                 and record["qty"] == intent["qty"] and record["side"] == intent["side"]
                 and record["price_cents"] == intent["limit_price_cents"]
                 and record["fee_cents"] == intent["fee_cents"]
                 and at <= _time(reservations[oid]["occurred_at"]) == _time(refs["order"]["at"])
                 < _time(intent["valid_until"]), "TARGET_ORDER_BINDING")
        actual = [f for f in close["fills"].values() if f["order_id"] == oid]
        filled = sum(f["qty"] for f in actual)
        released = record.get("released_qty", 0)
        _require(filled + record["remaining_qty"] + released == intent["qty"], "TARGET_REMAINDER")
        check = checks[oid]
        ledger._fields(check, "risk quote session model trusted as_of")
        preview = fills.match_open(intent, **check)
        _require(preview["qty"] is not None and preview["confirmed"] is False
                 and _time(refs["order"]["at"]) <= _time(check["session"]["open"])
                 <= _time(check["as_of"]) <= _time(slot["end"]), "TARGET_OPENING_PROOF")
        _require(filled <= preview["qty"] and all(
            f["price_cents"] == preview["price_cents"]
            and _time(check["as_of"]) <= _time(f["occurred_at"]) < _time(intent["valid_until"])
            for f in actual), "TARGET_OPENING_FILL")
        if preview["qty"] == 0:
            _require(refs["fills"]["reason"].upper() == preview["reason"], "TARGET_UNFILLED_REASON")
        outcomes[oid] = dict(instrument_id=sid, requested=intent["qty"], filled=filled,
                             remaining=record["remaining_qty"], released=released, status=record["status"],
                             opening_reason=preview["reason"], opening_capacity=preview["qty"],
                             intent_sha256=intent["sha256"])
    return dict(orders=outcomes, proposal_sha256=digest(rebuilt), frozen_cents=close["frozen_cents"],
                available_cents=close["available_cents"])


def _closing_risk(slot, frame, source):
    """R10 uses actual ownership only. Missing marks stay visible and incomplete."""
    from . import exposure, admission

    post = source["closing_risk"]
    ledger._fields(post, "as_of valid_until peak_nav_cents policies quotes trusted audit_sha256")
    audit = frame["audit"]
    book = audit["snapshot"]
    start = frame["opening_audit"]["snapshot"]
    at = _time(post["as_of"])
    _require(post["audit_sha256"] == digest(audit) and _time(audit["checked_at"]) <= at
             <= _time(frame["available_at"]), "TARGET_RISK_TIME")
    strategy = slot["strategy_id"]
    holdings = []
    for sid, p in book["positions"].items():
        _require(p["by_strategy"] == {strategy: p["qty"]}, "TARGET_RISK_OWNER")
        holdings.append(dict(strategy_id=strategy, instrument_id=sid, qty=p["qty"],
                             restricted_qty=p["qty"] - book["sellable"][sid]))
    scope = {k: book[k] for k in ("account_id", "mode", "currency")}
    account = dict(scope, source_ref=book["digest"], position_id=book["position_id"],
                   version=book["account_version"], strategy_ids=[strategy], status="reconciled",
                   as_of=book["as_of"], available_at=audit["checked_at"], valid_until=post["valid_until"],
                   cash_cents=book["cash_cents"], nav_cents=audit["nav_cents"],
                   peak_nav_cents=post["peak_nav_cents"], positions=holdings)
    trusted = post["trusted"]
    ledger._fields(trusted, "quotes policies")
    _require(type(post["quotes"]) is dict and post["quotes"].keys() == trusted["quotes"].keys()
             and set(post["quotes"]) <= book["positions"].keys(), "TARGET_MARK_COVERAGE")
    policy = admission.select_policy(post["policies"], account=account, strategy_id=strategy,
                                     as_of=post["as_of"], trusted=trusted)
    _require(policy["config_id"] == slot["config_id"] and policy["strategy_version"] == slot["strategy_version"],
             "TARGET_RISK_POLICY")
    marks = {m["instrument_id"]: m for m in audit["marks"]}
    for sid, quote in post["quotes"].items():
        original = marks[sid]
        _require(quote["price_cents"] == original["price_cents"]
                 and quote["source_ref"] == original["source_ref"]
                 and original["source_version"] == f'v{quote["version"]}'
                 and _time(quote["available_at"]) == _time(original["available_at"])
                 and _time(quote["observed_at"]) == _time(original["as_of"]), "TARGET_MARK_SOURCE")
    plan = None
    if book["account_version"] > start["account_version"]:
        plan = dict(scope, as_of=source["as_of"], account_version=start["account_version"],
                    projected=dict(positions=[dict(strategy_id=strategy, instrument_id=sid, qty=qty)
                                              for sid, qty in sorted(frame["target_qty"].items()) if qty]))
    report = exposure.risk_snapshot(account, as_of=post["as_of"], policies=post["policies"],
                                    quotes=post["quotes"], planned=plan,
                                    trusted=dict(trusted, account=digest(account), plan=digest(plan)))
    _require(report["execution_eligible"] is False, "TARGET_RISK_SCOPE")
    return report


def _target_sources(slot, frame, decision, source):
    from decimal import Context, localcontext
    from domains.quant import targets
    from .exposure import assess_faults

    _require(decision["status"] == "verified_contract", decision.get("reason") or "TARGET_GAP")
    packet = decision["target"]
    req = packet["request"]
    _require(
        decision["decision_id"] == req["decision_id"] == frame["target_id"] == slot["decision_id"]
        and decision.get("period_id", slot["period_id"]) == slot["period_id"]
        and digest(req) == decision["request_sha256"]
        and packet["sha256"] == frame["target_sha256"]
        and _time(req["decision_at"]) == _time(decision["decision_at"]),
        "TARGET_IDENTITY",
    )
    with localcontext(Context(prec=88)):
        _require(
            targets._number(req["nav"], money=True) * 100 == frame["opening_audit"]["nav_cents"],
            "TARGET_NAV",
        )
    if "period_id" in decision:
        proof = decision["proof"]
        receipt = source["receipt"]
        _require(
            digest(receipt) == proof["receipt_sha256"]
            and digest(source["policy"]) == proof["policy_sha256"]
            and receipt["target_sha256"] == packet["sha256"]
            and receipt["intent_key"] == packet["intent_key"]
            and receipt["execution_eligible"] is False
            and receipt["status"] == "received_for_risk_review"
            and _time(req["decision_at"])
            <= _time(receipt["received_at"])
            <= _time(decision["checkpoint"])
            <= _time(source["as_of"])
            and proof["versions"]["dataset_commit"] == frame["data_version"]
            and proof["universe_sha256"] == req["universe_sha256"]
            and proof["target_sha256"] == packet["sha256"]
            and proof["position_id"] == req["position_id"]
            and proof["config_id"] == req["config_id"],
            "SCORED_TARGET_REVISION",
        )
    quantities = {q["instrument_id"]: q["target_qty"] for q in packet["quantities"]}
    _require(digest(frame["target_qty"]) == digest(quantities), "TARGET_QUANTITY")
    _require(
        all(
            source["versions"][k] == frame[k]
            for k in (
                "run_id",
                "data_version",
                "policy_id",
                "quote_sha256",
                "rules_sha256",
                "license_sha256",
            )
        ),
        "TARGET_VERSION",
    )
    start = frame["opening_audit"]["snapshot"]
    account, health = source["account"], source["health"]
    _require(
        all(req[k] == slot[k] for k in ("account_id", "mode", "config_id", "strategy_id"))
        and all(
            account[k] == req[k] == start[k] for k in ("position_id", "account_id", "currency", "mode")
        )
        and _time(account["as_of"]) == _time(start["as_of"]),
        "TARGET_ACCOUNT",
    )
    _require(
        _time(slot["start"])
        <= _time(req["decision_at"])
        <= _time(source["as_of"])
        < _time(req["valid_until"])
        and _time(source["as_of"]) <= _time(slot["end"]),
        "TARGET_TIME",
    )
    held = {sid: r["qty"] for sid, r in start["positions"].items() if r["qty"]}
    actual = {r["instrument_id"]: r["qty"] for r in account["positions"]}
    _require(
        all(r["strategy_id"] == slot["strategy_id"] for r in account["positions"])
        and all(
            r["by_strategy"] == {slot["strategy_id"]: r["qty"]}
            for r in start["positions"].values()
            if r["qty"]
        ),
        "TARGET_ATTRIBUTION",
    )
    _require(
        len(actual) == len(account["positions"])
        and digest(held) == digest(actual) == digest(req["holdings"]),
        "TARGET_OPENING",
    )
    risk = assess_faults(
        health,
        account=account,
        as_of=source["as_of"],
        trusted={"account": digest(account), "health": digest(health)},
    )
    _require(digest(risk) == frame["risk_sha256"], "RISK_REVISION")
    _require(not risk["pause_new"] or not frame["orders"], "PAUSED_WITH_NEW_ORDER")
    checks = source["checks"]
    _require(checks.keys() == quantities.keys(), "TARGET_COVERAGE")
    legs = {leg["instrument_id"]: leg for leg in req["legs"]}
    for fill_id in frame["costs"]:
        fill = frame["audit"]["snapshot"]["fills"][fill_id]
        cap = legs[fill["instrument_id"]]["buy_price_cap"]
        if fill["side"] == "BUY" and cap is not None:
            with localcontext(Context(prec=88)):
                _require(fill["price_cents"] <= targets._number(cap) * 100, "TARGET_FILL_CAP")
        _require(
            _time(req["earliest_execution_at"]) <= _time(fill["occurred_at"]) < _time(req["valid_until"]),
            "TARGET_FILL_TIME",
        )
    result = targets.reconcile(packet, expected=req, read=lambda kind, ref, sid: checks[sid].get(kind))
    _require(result["evidence_complete"], "MISSING_TARGET_CHECK")
    orders_seen, fills_seen = set(), set()
    for item in result["rows"]:
        refs = checks[item["instrument_id"]]
        if "period_id" in decision:
            _require(_time(refs["receipt"]["at"]) == _time(receipt["received_at"]), "TARGET_RECEIPT_TIME")
        _require(
            _time(refs["receipt"]["at"])
            <= _time(source["as_of"])
            <= _time(refs["order"]["at"])
            < _time(req["valid_until"]),
            "TARGET_ORDER_TIME",
        )
        _target_order(slot, refs, frame, item, orders_seen, fills_seen)
    _require(
        orders_seen == frame["orders"].keys() and fills_seen == frame["costs"].keys(), "TARGET_COVERAGE"
    )
    _require(not {"post_trade_risk", "proposal"}.intersection(source), "TARGET_CONFLICTING_PROOF")
    required = {"order_origin", "journal", "closing_risk"}
    close = frame["audit"]["snapshot"]
    if (risk["pause_new"] and not frame["orders"] and not start["positions"] and not close["positions"]
            and not start["orders"] and not close["orders"] and required.isdisjoint(source)):
        order_review = dict(orders={})
        post = dict(status="no_positions", execution_eligible=False)
    else:
        _require(required <= source.keys(), "TARGET_ORIGIN_REQUIRED")
        order_review = _original_orders(slot, frame, packet, source, _target_history(source, frame))
        post = _closing_risk(slot, frame, source)
    return dict(
        order_review=order_review,
        post_trade_risk=post,
        target=packet["sha256"],
        risk=digest(risk),
        checks=digest(checks),
        pause_new=risk["pause_new"],
        issues=risk["issues"],
    )


def review_target_periods(*, schedule, window, source_pins, expected_sha256, as_of, read, read_source):
    """Read-only X16 check against frozen, independently authenticated host records.

    The host supplies an immutable target window and separate source hashes, never
    derived from execution frames. Only single-intent legs are supported. Neither
    manual targets nor this reconciliation prove permissions or trading readiness.
    """
    from .execution_review import review_periods

    def frozen():
        _require(digest([schedule, window, source_pins]) == expected_sha256, "TARGET_WINDOW_REVISION")

    frozen()
    _require(
        window["execution_eligible"] is False
        and len(schedule) == len(window["periods"]) == window["required"]
        and window["covered"] == sum(r["status"] == "verified_contract" for r in window["periods"]),
        "TARGET_WINDOW_SCOPE",
    )
    index = {
        r["period_id"]: (r, decision) for r, decision in zip(schedule, window["periods"], strict=True)
    }
    _require(
        len({r["decision_id"] for r in schedule}) == len(index) == len(schedule)
        and set(source_pins) <= index.keys(),
        "TARGET_WINDOW_SCOPE",
    )
    if "window_sha256" in window:
        _require(
            _time(window["read_at"]) == _time(as_of)
            and all({"period_id", "checkpoint"} <= r.keys() for r in window["periods"]),
            "SCORED_WINDOW_SCOPE",
        )
    proofs = {}

    def checked(key):
        slot, decision = index[key]
        frame = read(key)
        _require(frame is not None, "MISSING_PERIOD")
        _require(digest(frame) == slot["sha256"], "REVISED_PERIOD")
        _require(slot["decision_id"] == decision["decision_id"], "TARGET_IDENTITY")
        source = read_source(key)
        _require(source is not None and key in source_pins, "MISSING_TARGET_SOURCE")
        _require(digest(source) == source_pins[key], "TARGET_SOURCE_REVISION")
        try:
            proofs[key] = _target_sources(slot, frame, decision, source)
        except (AttributeError, IndexError, ArithmeticError) as exc:
            raise ValueError("TARGET_INVALID") from exc
        _require(digest(source) == source_pins[key], "TARGET_SOURCE_REVISION")
        return frame

    periods = [{k: v for k, v in slot.items() if k != "decision_id"} for slot in schedule]
    result = review_periods(periods, read=checked, as_of=as_of)
    frozen()
    for row in result["periods"]:
        row["decision_id"] = index[row["period_id"]][0]["decision_id"]
        if row["status"] != "gap":
            key = row["period_id"]
            row["sources"] = proofs[key]
            _require(digest(read_source(key)) == source_pins[key], "TARGET_SOURCE_REVISION")
            _require(digest(read(key)) == index[key][0]["sha256"], "REVISED_PERIOD")
            reviewed = proofs[key]["order_review"]["orders"].values()
            if any(0 < order["filled"] < order["requested"] for order in reviewed):
                row["status"] = "partial_fill"
            if proofs[key]["post_trade_risk"]["status"] == "partial":
                row.update(reason=row.get("reason") or "PARTIAL_RISK", continuous=False)
    frozen()
    result["covered"] = sum(r["continuous"] for r in result["periods"])
    result["complete"] = result["covered"] == result["required"]
    del result["digest"]
    result["window_sha256"] = expected_sha256
    return dict(result, digest=digest(result))
