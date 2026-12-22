"""03 X01–04, X12. Deterministic proposals and evidence folds, never a sender.

The host authenticates each source, pins the current revision and supplies a
complete, reconciled account snapshot. available_cash_cents and sellable are
already net of holds. terms are per instrument, with an explicit LIMIT
limit_price_cents, reference price_cents and total fee_cents reserve. active_refs
maps currently valid evidence hashes to their exclusive expiry. reports pins
the current R03 projections by instrument. report_ref identifies the pretrade
evidence, not necessarily a judgment. Times have offsets. A change requires a fresh review.
ValueError rejects invalid evidence. All outputs are memory-only.
"""
from copy import deepcopy
import re

from domains.control.contracts import _hash, _require, _text, _time, digest
from domains.investment.policy import MODES
from domains.quant import targets

_SCOPE = "account_id strategy_id mode currency config_id position_id decision_id"
_WINDOW = "decision_at earliest_execution_at valid_until"
_TERMS = "price_cents limit_price_cents fee_cents"
_REPORT = "strategy_version judgment_id judgment_version report_ref"
_SNAPSHOT = (_SCOPE + " run_id source_ref account_version policy_id as_of valid_until "
             "holdings sellable available_cash_cents pending active_refs terms reports")
_INTENT = (_SCOPE + " " + _WINDOW + " " + _TERMS + " " + _REPORT + " run_id source_ref account_version "
           "policy_id as_of instrument_id side qty order_type source route judgment_ref score_ref source_sha256 "
           "snapshot_sha256 intent_id schema_version status execution_eligible sha256")


def _check(row, keys):
    _require(type(row) is dict, "RECORD_REQUIRED")
    expected = set(keys.split())
    missing = expected - row.keys()
    if missing:
        raise ValueError("MISSING " + ", ".join(sorted(missing)))
    _require(row.keys() == expected, "UNSUPPORTED_FIELDS")


def _units(value, minimum=0):
    _require(type(value) is int and minimum <= value < 10**18, "INVALID_INTEGER_UNITS")
    return value


def _cents(price):
    match = re.fullmatch(r"(0|[1-9][0-9]{0,17})(?:\.([0-9]{1,2})0*)?", _text(price))
    _require(match, "SUBCENT_OR_INVALID_PRICE")
    return _units(int(match[1]) * 100 + int((match[2] or "").ljust(2, "0")), 1)


def _direction(side):
    _require(side in ("BUY", "SELL"), "INVALID_SIDE")
    return 1 if side == "BUY" else -1


def _check_window(row, now):
    decision, earliest, end = (_time(row[k]) for k in _WINDOW.split())
    _require(decision < earliest < end and decision <= now < end, "INVALID_ORDER_WINDOW")


def _context(request, snapshot, as_of):
    _check(snapshot, _SNAPSHOT)
    for name in _SCOPE.split():
        _require(_text(request[name]) == snapshot[name], "RECHECK_" + name.upper())
    _require(request["mode"] in MODES and request["currency"] == "USD", "INVALID_SCOPE")
    _units(snapshot["account_version"], 1)
    for key in ("source_ref", "run_id", "policy_id"):
        _text(snapshot[key])
    now = _time(as_of)
    _check_window(request, now)
    _require(_time(request["decision_at"]) <= _time(snapshot["as_of"]) <= now
             and max(now, _time(request["earliest_execution_at"])) < _time(snapshot["valid_until"]),
             "STALE_SNAPSHOT")
    _units(snapshot["available_cash_cents"])
    for name in ("holdings", "sellable", "terms", "active_refs", "reports"):
        _require(type(snapshot[name]) is dict, "INVALID_" + name.upper())
    for key, count in snapshot["holdings"].items():
        _text(key)
        _units(count, 1)
    for key, count in snapshot["sellable"].items():
        _require(key in snapshot["holdings"] and _units(count) <= snapshot["holdings"][key],
                 "UNRECONCILED_INVENTORY")
    _require(type(snapshot["pending"]) is list, "MISSING_PENDING_SNAPSHOT")
    pending, seen = {}, set()
    expiry = min(request["valid_until"], snapshot["valid_until"], key=_time)
    for row in snapshot["pending"]:
        _check(row, "order_id account_id instrument_id side status remaining available_at expires_at")
        oid, sid = _text(row["order_id"]), _text(row["instrument_id"])
        _require(oid not in seen, "DUPLICATE_PENDING")
        seen.add(oid)
        _require(row["account_id"] == snapshot["account_id"] and
                 row["status"] in ("open", "partial") and
                 _time(row["available_at"]) <= _time(snapshot["as_of"]) and
                 max(now, _time(request["earliest_execution_at"])) < _time(row["expires_at"]),
                 "QUERY_PENDING")
        expiry = min(expiry, row["expires_at"], key=_time)
        qty = _direction(row["side"]) * _units(row["remaining"], 1)
        _require(pending.get(sid, 0) * qty >= 0, "OPPOSING_PENDING")
        pending[sid] = pending.get(sid, 0) + qty
    for sid, signed in pending.items():
        if signed < 0:
            _require(-signed + snapshot["sellable"].get(sid, 0) <= snapshot["holdings"].get(sid, 0),
                     "UNRECONCILED_SELL_HOLDS")
    return pending, expiry


def _terms(snapshot, sid):
    terms = snapshot["terms"].get(sid)
    _require(terms is not None, "MISSING_PRICE_TERMS")
    _check(terms, _TERMS)
    for key, value in terms.items():
        _units(value, 0 if key == "fee_cents" else 1)
    return terms


def _intent_id(row):
    # A new run, price, quantity, revision or side cannot evade a prior command.
    key = [row[k] for k in ("account_id", "mode", "source", "decision_id")]
    if row["source"] == "target":
        key.extend((row["strategy_id"], row["instrument_id"]))
    return digest(key)


def _intent(request, snapshot, sid, delta, source, fingerprint, expires, leg=None):
    side, qty = ("BUY" if delta > 0 else "SELL"), _units(abs(delta), 1)
    terms = _terms(snapshot, sid)
    if side == "SELL":
        _require(sid in snapshot["sellable"] and qty <= snapshot["sellable"][sid],
                 "INSUFFICIENT_SELLABLE")
    fields = _SCOPE + " run_id source_ref account_version policy_id as_of"
    body = {k: snapshot[k] for k in fields.split()}
    report = snapshot["reports"].get(sid)
    _check(report, _REPORT + " judgment_ref")
    if leg is not None:
        _require(report["judgment_ref"] == leg["judgment_ref"], "JUDGMENT_MISMATCH")
    elif report["judgment_ref"] is not None:
        ref = report["judgment_ref"]
        _hash(ref)
        _require(ref in snapshot["active_refs"], "WITHDRAWN_EVIDENCE")
        expires.append(snapshot["active_refs"][ref])
    body.update(report)
    body.update(terms, instrument_id=sid, qty=qty, side=side, order_type="LIMIT",
                route=request["route"] if leg is not None else "manual",
                score_ref=leg["score_ref"] if leg is not None else None,
                source=source, source_sha256=fingerprint, snapshot_sha256=digest(snapshot),
                decision_at=request["decision_at"], earliest_execution_at=request["earliest_execution_at"],
                valid_until=min(expires, key=_time), schema_version="1.0.0",
                status="risk_required", execution_eligible=False)
    body["intent_id"] = _intent_id(body)
    intent = dict(body, sha256=digest(body))
    _validate(intent)
    return intent


def _validate(intent):
    _check(intent, _INTENT)
    for key in (_SCOPE + " run_id source_ref policy_id instrument_id report_ref").split():
        _text(intent[key])
    _require(intent["mode"] in MODES and intent["currency"] == "USD"
             and intent["source"] in ("target", "manual") and intent["order_type"] == "LIMIT"
             and intent["schema_version"] == "1.0.0" and intent["status"] == "risk_required"
             and intent["execution_eligible"] is False, "INVALID_INTENT")
    route = intent["route"]
    if intent["source"] == "target":
        _require(route in ("quant", "research", "joint"), "INVALID_ROUTE")
    else:
        _require(route == "manual" and intent["mode"] == "paper_simulation", "INVALID_MANUAL_MODE")
    buying = _direction(intent["side"]) == 1
    if intent["judgment_ref"] is None:
        _require(not (buying and route in ("research", "joint")), "MISSING_JUDGMENT")
        _require(intent["judgment_id"] is None and intent["judgment_version"] is None,
                 "UNBOUND_JUDGMENT")
    else:
        _hash(intent["judgment_ref"])
        _text(intent["judgment_id"])
        _units(intent["judgment_version"], 1)
    if intent["score_ref"] is not None:
        _hash(intent["score_ref"])
        _require(intent["score_ref"] != intent["judgment_ref"], "DUPLICATE_EVIDENCE")
    else:
        _require(not (buying and route in ("quant", "joint")), "MISSING_SCORE")
    for key in ("qty", "price_cents", "limit_price_cents", "account_version", "strategy_version"):
        _units(intent[key], 1)
    _require(intent["price_cents"] <= intent["limit_price_cents"] if buying
             else intent["price_cents"] >= intent["limit_price_cents"], "INVALID_PRICE_CONDITION")
    _units(intent["fee_cents"])
    _check_window(intent, _time(intent["as_of"]))
    _hash(intent["source_sha256"])
    _hash(intent["snapshot_sha256"])
    _require(intent["intent_id"] == _intent_id(intent)
             and digest({k: v for k, v in intent.items() if k != "sha256"}) == intent["sha256"],
             "INTENT_CONTENT_CONFLICT")


def _plan(intents, snapshot, holds, as_of, fingerprint):
    pending_ids = {row["order_id"] for row in snapshot["pending"]}
    _require(all(i["intent_id"] not in pending_ids for i in intents), "ALREADY_PENDING_QUERY_ORIGINAL")
    # A proposed sale never finances a purchase. No second deduction for frozen cash.
    required = sum(i["fee_cents"] + (i["qty"] * i["limit_price_cents"] if i["side"] == "BUY" else 0)
                   for i in intents)
    _require(required <= snapshot["available_cash_cents"], "INSUFFICIENT_AVAILABLE_CASH")
    return dict(status="risk_required" if intents else "hold", intents=intents, holds=holds,
                execution_eligible=False, required_cash_cents=required, as_of=as_of,
                source_sha256=fingerprint, snapshot_sha256=digest(snapshot))


def target_orders(packet, *, expected, snapshot, as_of):
    """X01. Independently rebuild the 02 decision. Reject the entire batch on a gap.

    expected is the independently pinned 02 request. Reconcile holdings against
    its position_id before deducting live outstanding shares. No auto-resizing.
    """
    checked = targets.verify(packet, expected)
    _require(checked["execution_eligible"] is False, "UNSUPPORTED_TARGET")
    pending, expiry = _context(expected, snapshot, as_of)
    _require(snapshot["holdings"] == expected["holdings"], "RECHECK_HOLDINGS")
    intents, holds = [], []
    fingerprint = checked["sha256"]
    for leg, quantities in zip(expected["legs"], checked["quantities"], strict=True):
        sid = leg["instrument_id"]
        terms = _terms(snapshot, sid)
        _require(terms["price_cents"] == _cents(leg["price"]), "RECHECK_PRICE")
        expires = [expiry]
        for ref in (leg["judgment_ref"], leg["score_ref"]):
            if ref is not None:
                _require(ref in snapshot["active_refs"], "WITHDRAWN_EVIDENCE")
                end = snapshot["active_refs"][ref]
                _require(max(_time(as_of), _time(expected["earliest_execution_at"])) < _time(end),
                         "EXPIRED_EVIDENCE")
                expires.append(end)
        gap = quantities["target_qty"] - snapshot["holdings"].get(sid, 0)
        outstanding = pending.pop(sid, 0)
        _require(min(0, gap) <= outstanding <= max(0, gap), "CANCEL_AND_RECHECK_PENDING")
        if gap > 0 and leg["buy_price_cap"] is not None:
            _require(terms["limit_price_cents"] <= _cents(leg["buy_price_cap"]), "BUY_CAP")
        if gap == outstanding:
            holds.append(dict(instrument_id=sid, pending_change=outstanding, action=leg["action"]))
        else:
            intents.append(_intent(expected, snapshot, sid, gap - outstanding, "target", fingerprint, expires, leg))
    _require(not pending, "UNMAPPED_PENDING")
    return _plan(intents, snapshot, holds, as_of, fingerprint)


def manual_order(request, *, snapshot, as_of):
    """X02. Explicit additional whole shares, checked against the same net resources."""
    _check(request, _SCOPE + " " + _WINDOW + " instrument_id side qty order_type price_cents limit_price_cents")
    pending, expiry = _context(request, snapshot, as_of)
    _require(request["mode"] == "paper_simulation" and request["order_type"] == "LIMIT",
             "PAPER_LIMIT_ONLY")
    sid = _text(request["instrument_id"])
    terms = _terms(snapshot, sid)
    for key in ("price_cents", "limit_price_cents"):
        _require(_units(request[key], 1) == terms[key], "RECHECK_PRICE")
    delta = _direction(request["side"]) * _units(request["qty"], 1)
    _require(delta * pending.get(sid, 0) >= 0, "CANCEL_AND_RECHECK_PENDING")
    fingerprint = digest(request)
    order = _intent(request, snapshot, sid, delta, "manual", fingerprint, [expiry])
    _check_window(order, _time(as_of))
    return _plan([order], snapshot, [], as_of, fingerprint)


def risk_order(intent):
    """Exact R02 input for either origin. Host must still perform R01–08."""
    _validate(intent)
    keys = ("run_id account_id mode currency position_id account_version strategy_id config_id "
            "instrument_id side order_type qty price_cents limit_price_cents fee_cents " + _REPORT + " " + _WINDOW)
    return dict({k: intent[k] for k in keys.split()}, order_id=intent["intent_id"],
                target_id=intent["decision_id"])


def _saved(intent, journal, as_of):
    _require(type(journal) is dict, "JOURNAL_UNAVAILABLE")
    key = intent["intent_id"]
    if key not in journal:
        return None
    saved = journal[key]
    _check(saved, "intent saved_at commit_seq source_ref")
    _text(saved["source_ref"])
    _units(saved["commit_seq"], 1)
    original = saved["intent"]
    _validate(original)
    _require(key == original["intent_id"] and _time(original["as_of"]) <= _time(saved["saved_at"])
             <= _time(as_of) and _time(saved["saved_at"]) < _time(original["valid_until"]),
             "INVALID_SAVED_INTENT")
    return saved


def register_intent(intent, *, journal, as_of):
    """X03. Pure insert-if-absent decision. journal maps intent_id to durable readback.

    Host must atomically enforce uniqueness and snapshot version, append the
    original proposal and read it back. Neither an insert proposal nor a replay
    is authorization to submit. A failed read must never be represented as {}.
    """
    _validate(intent)
    _require(_time(intent["as_of"]) <= _time(as_of), "FUTURE_INTENT")
    saved = _saved(intent, journal, as_of)
    if saved is None:
        _require(_time(as_of) < _time(intent["valid_until"]), "STALE_INTENT")
        return dict(status="append_required", intent=deepcopy(intent), execution_eligible=False)
    replay = saved["intent"]["sha256"] == intent["sha256"]
    return dict(status="replay" if replay else "conflict", original=deepcopy(saved),
                requested_sha256=intent["sha256"], execution_eligible=False,
                action="query_original" if replay else "reject")


_EVENT = "intent_id intent_sha256 event_id seq revision type at available_at source_ref"
_DETAILS = {
    "accepted": "", "submit_unknown": "", "rejected": "", "not_submitted": "",
    "fill": " fill_id qty price_cents fee_cents price_basis fee_ref",
    "cancel_request": " cancel_id", "cancel_timeout": " cancel_id",
    "cancel_confirmed": " cancel_id cancelled_qty", "cancel_rejected": " cancel_id",
    "expired": " cancelled_qty",
}
_TERMINAL = ("filled", "cancelled", "expired", "rejected", "not_submitted")


def _binding(row, intent):
    _require(row["intent_id"] == intent["intent_id"] and row["intent_sha256"] == intent["sha256"],
             "WRONG_INTENT")
    _text(row["source_ref"])


def _add_fill(state, intent, event, seen):
    fid = _text(event["fill_id"])
    qty = _units(event["qty"], 1)
    price, fee = _units(event["price_cents"], 1), _units(event["fee_cents"])
    _text(event["fee_ref"])
    _require(event["price_basis"] == "raw", "RAW_PRICE_REQUIRED")
    at = _time(event["at"])
    _require(_time(intent["earliest_execution_at"]) <= at < _time(intent["valid_until"]),
             "FILL_OUTSIDE_WINDOW")
    _require(price <= intent["limit_price_cents"] if intent["side"] == "BUY" else price >= intent["limit_price_cents"],
             "LIMIT_VIOLATION")
    fingerprint = digest([at.isoformat(), price, qty, fee, event["fee_ref"]])
    if fid in seen:
        _require(seen[fid] == fingerprint, "FILL_ID_CONFLICT")
        state["duplicates"].append(dict(event_id=event["event_id"], fill_id=fid, reason="DUPLICATE_FILL"))
        return
    _require(state["status"] not in _TERMINAL, "FILL_AFTER_TERMINAL")
    _require(qty <= state["remaining_qty"], "OVERFILL")
    _require(state["fee_cents"] + fee <= intent["fee_cents"], "FEE_CAP_EXCEEDED")
    seen[fid] = fingerprint
    state["fills"].append(deepcopy(event))
    state["filled_qty"] += qty
    state["fee_cents"] += fee
    state["remaining_qty"] -= qty
    if state["remaining_qty"] == 0:
        state["status"] = "filled"
    elif state["status"] not in ("cancel_pending", "cancel_unknown", "submit_unknown"):
        state["status"] = "partial"


def _advance(state, intent, event, fills, cancel_ids):
    kind, previous = event["type"], state["status"]
    if kind == "fill":
        _add_fill(state, intent, event, fills)
        return
    _require(previous not in _TERMINAL, "TERMINAL_ORDER")
    if kind in ("accepted", "submit_unknown", "rejected", "not_submitted"):
        _require(previous in ("pending", "submit_unknown") and not state["filled_qty"],
                 "INCONSISTENT_ACK")
    elif kind == "cancel_request":
        cid = _text(event["cancel_id"])
        _require(previous in ("accepted", "partial", "submit_unknown") and cid not in cancel_ids,
                 "INVALID_CANCEL_REQUEST")
        cancel_ids.add(cid)
        state["cancel_id"] = cid
        kind = "cancel_pending"
    elif kind != "expired":
        _require(previous in ("cancel_pending", "cancel_unknown")
                 and _text(event["cancel_id"]) == state["cancel_id"], "CANCEL_ID_MISMATCH")
        if kind == "cancel_timeout":
            kind = "cancel_unknown"
        elif kind == "cancel_rejected":
            kind = "partial" if state["filled_qty"] else "accepted"
        else:
            kind = "cancelled"
    if kind in ("cancelled", "expired"):
        _require(_units(event["cancelled_qty"], 1) == state["remaining_qty"], "CANCEL_QTY_MISMATCH")
        if kind == "expired":
            _require(_time(event["at"]) >= _time(intent["valid_until"]), "EARLY_EXPIRY")
    if kind in _TERMINAL:
        state["released_qty"] = state["remaining_qty"]
        state["remaining_qty"] = 0
    state["status"] = kind


def order_state(intent, events, *, as_of):
    """X04. Fold an authenticated, complete per-intent stream in receipt order.

    seq starts at one. Duplicates are reported separately. A gap, revision or
    conflict quarantines the suffix, leaving the last reliable prefix intact.
    A late fill may predate a cancellation request, but not the order.
    """
    _validate(intent)
    cutoff = _time(as_of)
    _require(intent["mode"] == "paper_simulation" and _time(intent["as_of"]) <= cutoff,
             "PAPER_HISTORY_ONLY")
    _require(type(events) is list, "EVENT_HISTORY_REQUIRED")
    state = dict(intent_id=intent["intent_id"], as_of=as_of, status="pending", qty=intent["qty"],
                 filled_qty=0, remaining_qty=intent["qty"], released_qty=0, fee_cents=0,
                 cancel_id=None, history=[], fills=[], duplicates=[], issues=[], execution_eligible=False)
    seen, fills, cancel_ids = {}, {}, set()
    last_received = last_at = _time(intent["as_of"])
    for index, event in enumerate(events):
        try:
            _require(type(event) is dict, "INVALID_EVENT")
            kind = _text(event.get("type"))
            _require(kind in _DETAILS, "UNKNOWN_EVENT")
            _check(event, _EVENT + _DETAILS[kind])
            _binding(event, intent)
            event_id = _text(event["event_id"])
            _require(_units(event["revision"], 1) == 1, "REVISION_REQUIRES_CORRECTION")
            fingerprint = digest(event)
            if event_id in seen:
                _require(seen[event_id] == fingerprint, "EVENT_ID_CONFLICT")
                state["duplicates"].append(dict(event_id=event_id, reason="DUPLICATE_EVENT"))
                continue
            _require(_units(event["seq"], 1) == len(seen) + 1, "EVENT_SEQUENCE")
            at, received = _time(event["at"]), _time(event["available_at"])
            _require(_time(intent["as_of"]) <= at <= received <= cutoff and received >= last_received,
                     "EVENT_TIME")
            late = kind == "fill" and state["status"] in ("cancel_pending", "cancel_unknown")
            _require(at >= last_at or late, "EVENT_OUT_OF_ORDER")
            _advance(state, intent, event, fills, cancel_ids)
        except ValueError as exc:
            state["issues"].append(dict(reason=str(exc), index=index, unresolved=deepcopy(events[index:])))
            break
        last_at, last_received = max(last_at, at), received
        seen[event_id] = fingerprint
        state["history"].append(deepcopy(event))
    state["requires_review"] = bool(state["issues"]) or state["status"] in (
        "pending", "submit_unknown", "cancel_pending", "cancel_unknown")
    return state


def recover_intent(intent, *, journal, control, events, as_of, policy=None):
    """X12. Compare durable control points from the same account sequence.

    control is a read at the same cutoff of send_seq and withdraw_seq (explicit
    None if absent). events is the complete known history, including confirmed fills
    even when the latest query failed. No result authorizes a new submission.
    """
    _validate(intent)
    saved = _saved(intent, journal, as_of)
    _require(saved is not None and digest(saved["intent"]) == digest(intent), "ORIGINAL_INTENT_REQUIRED")
    _check(control, "intent_id intent_sha256 source_ref account_version as_of send_seq withdraw_seq")
    _binding(control, intent)
    _require(_units(control["account_version"], 1) == intent["account_version"], "RECHECK_ACCOUNT")
    _require(_time(saved["saved_at"]) <= _time(control["as_of"]) == _time(as_of), "CONTROL_TIME")
    send, withdraw = control["send_seq"], control["withdraw_seq"]
    for seq in (send, withdraw):
        if seq is not None:
            _require(_units(seq, 1) > saved["commit_seq"], "CONTROL_SEQUENCE")
    _require(send is None or send != withdraw, "CONTROL_CONFLICT")
    state = order_state(intent, events, as_of=as_of)
    if state["history"]:
        _require(all(_time(event["at"]) >= _time(saved["saved_at"]) for event in state["history"]),
                 "EVENT_BEFORE_SAVE")
    stopped = send is None or (withdraw is not None and withdraw < send)
    if stopped:
        _require(not events, "CONTROL_HISTORY_CONFLICT")
        state.update(status="not_submitted", remaining_qty=0, released_qty=intent["qty"], requires_review=False)
        result, action = "not_submitted", "stop_original"
    elif state["issues"]:
        result, action = "unknown", "manual_review"
    elif state["status"] in _TERMINAL:
        result = "not_submitted" if state["status"] == "not_submitted" else "confirmed"
        action = "reconcile"
    else:
        result, action = "unknown", "manual_review"
        if policy is not None:
            _check(policy, "policy_id source_ref effective_at valid_until action")
            _text(policy["source_ref"])
            _require(policy["policy_id"] == intent["policy_id"]
                     and _time(policy["effective_at"]) <= _time(as_of) < _time(policy["valid_until"])
                     and policy["action"] in ("query_original", "manual_review"), "INVALID_RECOVERY_POLICY")
            action = policy["action"]
    return dict(status=result, action=action, query_intent_id=intent["intent_id"] if result == "unknown" else None,
                original=deepcopy(saved), control=deepcopy(control), policy=deepcopy(policy),
                state=state, held_qty=state["remaining_qty"],
                resubmit=False, execution_eligible=False)
