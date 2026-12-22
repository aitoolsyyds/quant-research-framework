"""02 target packets and independent reconciliation. No broker, orders or ledger writes.

The host provides authenticated plan, position and publication snapshots. All
prices are raw USD, decimal strings. Stock fractions are never executable.
The receipt journal records a non-executable intent in the caller's transaction.
"""
import json
import re
from copy import deepcopy
from decimal import Decimal, Context, localcontext

from domains.control.contracts import _fields, _hash, _require, _text, _time, digest
from domains.investment.policy import MODES

HEADER = ("decision_id account_id strategy_id mode currency route config_id constraint_ref "
          "data_snapshot position_id universe_sha256 decision_at earliest_execution_at "
          "valid_until nav holdings cash_weight legs")
LEG = "instrument_id action weight price buy_price_cap judgment_ref score_ref reason"
KEYS = ("account_id", "mode", "strategy_id", "decision_id")


def _number(s, *, money=False):
    _require(re.fullmatch(r"(?:0|[1-9][0-9]{0,17})(?:\.[0-9]{1,18})?", _text(s)), "INVALID_DECIMAL")
    value = Decimal(s)
    _require(not money or value.as_tuple().exponent >= -2, "INVALID_CENTS")
    return value


def _shares(n):
    _require(type(n) is int and 0 <= n < 10**18, "WHOLE_SHARES_REQUIRED")
    return n


def _amount(nav, weight):
    # Ratios from cent budgets may be recurring decimals. Never round them twice.
    if type(weight) is str and "/" in weight:
        match = re.fullmatch(r"(0|[1-9][0-9]{0,19})/([1-9][0-9]{0,19})", weight)
        _require(match and int(match[2]) == nav * 100, "WEIGHT_DENOMINATOR")
        return Decimal(match[1]).scaleb(-2)
    return nav * _number(weight)


def _leg(row, nav, route, held):
    _fields(row, LEG.split())
    sid = _text(row["instrument_id"])
    _text(row["reason"])
    old = held.get(sid, 0)
    amount, price = _amount(nav, row["weight"]), _number(row["price"])
    _require(amount <= nav and price > 0, "PRICE_OR_WEIGHT")
    qty = _shares(int(amount // price))
    action = row["action"]
    if action == "exit_to_zero":
        _require(old > 0 and amount == 0, "INVALID_EXIT")
    elif action in ("hold", "restricted"):
        _require(old > 0 and qty == old, "HOLD_MISMATCH")
    else:
        _require(action == "set_target" and amount > 0 and (qty or not old), "EXPLICIT_EXIT_REQUIRED")
    for name, required in (("judgment_ref", route != "quant"), ("score_ref", route != "research")):
        if row[name] is not None:
            _hash(row[name])
        elif required and action == "set_target":
            raise ValueError("MISSING_" + name.upper())
    if row["buy_price_cap"] is not None:
        cap = _number(row["buy_price_cap"])
        _require(cap > 0 and (qty <= old or price <= cap), "PRICE_CAP")
    elif qty > old and route != "quant":
        raise ValueError("MISSING_CAP")
    return dict(instrument_id=sid, old_qty=old, target_qty=qty, amount=str(amount),
                invested=str(price * qty), remainder=str(amount - price * qty))


def build(request):
    """Compute a deterministic target, retaining every incumbent even if restricted."""
    _fields(request, HEADER.split())
    for key in HEADER.split():
        if key not in ("legs", "holdings"):
            _text(request[key])
    route = request["route"]
    _require(route in ("research", "quant", "joint") and request["currency"] == "USD"
             and request["mode"] in MODES, "INVALID_SCOPE")
    _hash(request["universe_sha256"])
    _require(_time(request["decision_at"]) < _time(request["earliest_execution_at"])
             < _time(request["valid_until"]), "INVALID_WINDOW")
    held, legs = request["holdings"], request["legs"]
    _require(type(held) is dict and type(legs) is list)
    for sid, qty in held.items():
        _require(_text(sid) and _shares(qty) > 0, "INVALID_HOLDING")
    with localcontext(Context(prec=88)):
        nav = _number(request["nav"], money=True)
        cash = _amount(nav, request["cash_weight"])
        _require(nav > 0, "INVALID_NAV")
        rows = [_leg(row, nav, route, held) for row in legs]
        seen = {row["instrument_id"] for row in rows}
        _require(len(seen) == len(rows) and held.keys() <= seen, "DUPLICATE_OR_MISSING_HOLDING")
        _require(cash + sum(Decimal(row["amount"]) for row in rows) == nav, "WEIGHTS_NOT_BALANCED")
        residue = sum((Decimal(row["remainder"]) for row in rows), Decimal(0))
        payload = dict(request=deepcopy(request), quantities=rows, planned_cash=str(cash),
                       cash_after_rounding=str(cash + residue), execution_eligible=False,
                       intent_key=digest([request[k] for k in KEYS]))
    return dict(payload, sha256=digest(payload))


def verify(packet, expected):
    """expected is reconstructed by the host from separately pinned decision evidence."""
    rebuilt = build(expected)
    _require(digest(rebuilt) == digest(packet), "TARGET_MISMATCH")
    return rebuilt


def install(db):
    db.execute("""CREATE TABLE IF NOT EXISTS main.quant_targets (
                  intent_key TEXT PRIMARY KEY, packet_sha256 TEXT NOT NULL, body TEXT NOT NULL, body_sha256 TEXT NOT NULL)""")


def receive(db, packet, *, expected, current, at):
    """Validate at each read, including retries. No implicit authorization to act."""
    _require(db.in_transaction, "TRANSACTION_REQUIRED")
    verified = verify(packet, expected)
    _fields(current, ("account_id", "mode", "strategy_id", "config_id", "position_id",
                      "holdings", "prices", "decision_id", "active_refs", "as_of"))
    _require(_time(expected["decision_at"]) <= _time(current["as_of"]) <= _time(at)
             < _time(expected["valid_until"]), "STALE_TARGET")
    for name in (*KEYS, "config_id", "position_id", "holdings"):
        _require(digest(current[name]) == digest(expected[name]), "RECHECK_" + name.upper())
    _require(isinstance(current["prices"], dict) and type(current["active_refs"]) in (list, tuple, set))
    for ref in current["active_refs"]:
        _hash(ref)
    for leg, amounts in zip(expected["legs"], verified["quantities"], strict=True):
        for field in ("judgment_ref", "score_ref"):
            if leg[field] is not None:
                _require(leg[field] in current["active_refs"], "WITHDRAWN_EVIDENCE")
        if amounts["target_qty"] > amounts["old_qty"]:
            price = _number(current["prices"].get(leg["instrument_id"]))
            cap = leg["buy_price_cap"]
            _require(cap is None or price <= _number(cap), "PRICE_CAP")
            _require(price == _number(leg["price"]), "RECHECK_PRICE")
    key, fingerprint = verified["intent_key"], verified["sha256"]
    record = dict(intent_key=key, target_sha256=fingerprint, received_at=at,
                  status="received_for_risk_review", execution_eligible=False)
    saved_record = dict(receipt=record, packet=verified)
    db.execute("INSERT INTO main.quant_targets VALUES (?,?,?,?) ON CONFLICT(intent_key) DO NOTHING",
               (key, fingerprint, json.dumps(saved_record, sort_keys=True), digest(saved_record)))
    saved, body, proof = db.execute("SELECT packet_sha256,body,body_sha256 FROM main.quant_targets WHERE intent_key=?", (key,)).fetchone()
    _require(saved == fingerprint, "DECISION_CONFLICT")
    stored = json.loads(body)
    _require(digest(stored) == proof and digest(stored["packet"]) == digest(verified), "RECEIPT_CORRUPT")
    previous = stored["receipt"]
    _require(previous == dict(record, received_at=previous["received_at"])
             and _time(expected["decision_at"]) <= _time(previous["received_at"]) <= _time(at),
             "RECEIPT_CORRUPT")
    return previous


def reconcile(packet, *, expected, read):
    """Compare the independent 03 receipt, order, fill total and next book by instrument.

    The read callback is bound by the host to reconciled snapshots, not packet data.
    Missing or contradictory records remain visible. This never certifies live execution.
    """
    verified = verify(packet, expected)
    rows = []
    for leg, item in zip(expected["legs"], verified["quantities"], strict=True):
        sid, prior = item["instrument_id"], item["old_qty"]
        ref = verified["sha256"]
        parts = {kind: read(kind, ref, sid) for kind in ("receipt", "order", "fills", "book")}
        missing = [name for name, value in parts.items() if value is None]
        if missing:
            rows.append(dict(instrument_id=sid, status="missing", missing=missing))
            continue
        for name, p in parts.items():
            _require(p["target_sha256"] == ref and p["account_id"] == expected["account_id"]
                     and p["instrument_id"] == sid and p["kind"] == name, "EVIDENCE_SCOPE")
            _text(p["source_ref"])
        _require(len({p["source_ref"] for p in parts.values()}) == 4, "DUPLICATE_EVIDENCE")
        receipt, order, fills, book = parts.values()
        _require(receipt["position_id"] == expected["position_id"]
                 and _shares(receipt["prior_qty"]) == prior and receipt["accepted"] is True,
                 "RECEIPT_MISMATCH")
        _require(_text(order["intent_id"]) == fills["intent_id"] == book["intent_id"], "INTENT_MISMATCH")
        _require(_time(expected["decision_at"]) <= _time(receipt["at"]) <= _time(order["at"])
                 <= _time(fills["at"]) <= _time(book["as_of"]), "EVIDENCE_ORDER")
        delta = item["target_qty"] - prior
        ordered, filled = _shares(order["quantity"]), _shares(fills["quantity"])
        _require(filled <= ordered <= abs(delta) and order["side"] == (
            "buy" if delta > 0 else "sell" if delta < 0 else "hold"), "INVALID_ORDER")
        if filled:
            _require(_time(expected["earliest_execution_at"]) <= _time(fills["at"])
                     < _time(expected["valid_until"]), "FILL_TIME")
            price = _number(fills["price"])
            _require(price > 0 and (delta <= 0 or leg["buy_price_cap"] is None
                     or price <= _number(leg["buy_price_cap"])), "PRICE_CAP")
        _require(_number(fills["fees"]) == _number(book["fees"]), "FEES_MISMATCH")
        actual = _shares(book["quantity"])
        _require(actual == prior + (filled if delta > 0 else -filled), "BOOK_MISMATCH")
        rows.append(dict(instrument_id=sid, status="matched", target=item["target_qty"],
                         ordered=ordered, filled=filled, actual=actual, outstanding=abs(delta)-filled,
                         order_gap=abs(delta)-ordered, unfilled=ordered-filled,
                         reason=_text(fills["reason"]), fees=book["fees"],
                         sources={k:v["source_ref"] for k,v in parts.items()}))
    complete = bool(rows) and all(r["status"] == "matched" for r in rows)
    return dict(rows=rows, evidence_complete=complete, execution_eligible=False)


def audit_window(schedule, read):
    """Read each frozen slot once. Missing slots and failed inputs stay in the denominator."""
    _require(type(schedule) is list and schedule, "EMPTY_WINDOW")
    rows, previous, ids = [], None, set()
    for goal in schedule:
        _fields(goal, ("decision_at", "decision_id", "request_sha256"))
        at = _time(goal["decision_at"])
        key = _text(goal["decision_id"])
        _hash(goal["request_sha256"])
        _require((previous is None or previous < at) and key not in ids, "DUPLICATE_OR_UNSORTED")
        ids.add(key)
        previous = at
        try:
            evidence = read(key)
            _require(evidence is not None, "MISSING_PERIOD")
            expected = evidence["request"]
            _require(expected["decision_id"] == key and _time(expected["decision_at"]) == at, "WRONG_PERIOD")
            _require(goal["request_sha256"] == digest(expected), "REVISED_PLAN")
            packet = verify(evidence["packet"], expected)
            rows.append(dict(**goal, status="verified_contract", target=packet))
        except (KeyError, ValueError, TypeError, OSError) as error:
            rows.append(dict(**goal, status="gap", reason=str(error) or type(error).__name__))
    return dict(periods=rows, covered=sum(r["status"] == "verified_contract" for r in rows),
                required=len(rows), execution_eligible=False)


def compare(windows, *, rules, approved_common):
    """Compare target composition only. Outcome evaluation belongs to phase 6."""
    _fields(windows, ("first", "second", "combined"))
    _fields(rules, windows)
    required = ("horizon", "weights", "costs", "fusion", "universe_rule", "currency")
    for rule in rules.values():
        _fields(rule, required)
        for value in rule.values():
            _text(value)
    _require(len({digest(r) for r in rules.values()}) == 1, "INCOMPARABLE_RULES")
    approved = {_time(x) for x in approved_common}
    by_time, all_times = {}, set()
    for name, table in windows.items():
        entries = by_time[name] = {}
        for row in table["periods"]:
            at = _time(row["decision_at"])
            _require(at not in entries, "DUPLICATE_PERIOD")
            all_times.add(at)
            entries[at] = None
            if row["status"] == "verified_contract":
                packet = row["target"]
                plan = packet["request"]
                _require(_time(plan["decision_at"]) == at and plan["decision_id"] == row["decision_id"]
                         and digest(plan) == row["request_sha256"] and plan["route"] in ("joint", "quant")
                         and plan["currency"] == rules[name]["currency"], "WRONG_PERIOD")
                entries[at] = verify(packet, plan)
    matched, differences = [], []
    for at in sorted(all_times | approved):
        group = [by_time[k].get(at) for k in ("first", "second", "combined")]
        if at not in approved or None in group:
            differences.append(dict(at=at.isoformat(), reason="unapproved" if at not in approved else "gap"))
            continue
        scope = {(p["request"]["universe_sha256"], p["request"]["position_id"], p["request"]["account_id"],
                  p["request"]["mode"], p["request"]["nav"], digest(p["request"]["holdings"]),
                  p["request"]["data_snapshot"]) for p in group}
        if len(scope) != 1:
            differences.append(dict(at=at.isoformat(), reason="different_inputs"))
            continue
        portfolios = [{row["instrument_id"]:row["target_qty"] for row in p["quantities"]} for p in group]
        first, second, combined = portfolios
        sids = sorted(set().union(*portfolios))
        matched.append(dict(at=at.isoformat(), first=first, second=second, combined=combined,
                            cash=[p["cash_after_rounding"] for p in group],
                            change={s:combined.get(s, 0)-first.get(s, 0) for s in sids}))
    return dict(common=matched, excluded=differences, scope="target_difference_only",
                effect="not_evaluated" if matched else "not_comparable", execution_eligible=False)
