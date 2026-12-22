"""X08–11, X13–15. A single USD account slice, with no execution entry point.

The caller authenticates source records, the permanent ID registry, calendar,
policy/configuration and clock. Identifiers and source_refs are opaque, not
grants. Opening is a clean, settled checkpoint; retain its entire event stream
across periods. position_id pins the opening snapshot. All records use the
same scope. A new configuration needs a newly reconciled opening.

Event payloads are exact dictionaries (see _apply and _action). seq starts
at 1. event_id is the immutable source event ID. revision starts at 1. A
correction names the latest revision's event_id, gives a reason and a full
replacement payload, retaining original kind, identity and economic time.
Money is integer cents. Lots are gross FIFO, fees are separate. Unknowns
raise ValueError or return explicit pending/difference records. No I/O other
than the optional private, volatile SQLite journal.
"""
from contextlib import contextmanager
from copy import deepcopy
import json
import sqlite3
from threading import Lock

from domains.control.contracts import _require, _text, _time, digest
from domains.investment.policy import MODES


_SCOPE = "schema_version run_id account_id mode config_id position_id currency"
_PROOF = "source_ref source_version published_at available_at read_at"
_EVENT = "seq event_id revision kind occurred_at payload"
_LABEL = {"trial": "试算", "paper_simulation": "模拟交易", "actual_planning": "实际规划"}


def _fields(row, names):
    _require(type(row) is dict, "RECORD_REQUIRED")
    fields = set(names.split())
    if fields != row.keys():
        raise ValueError("FIELD_MISMATCH " + ", ".join(sorted(map(str, fields ^ row.keys()))))


def _units(value, minimum=0):
    _require(type(value) is int and minimum <= value < 10**18, "INVALID_INTEGER_UNITS")
    return value


def _scope(row):
    return {k: _text(row[k]) for k in _SCOPE.split()}


def _evidence(row, scope, fields, cutoff):
    _fields(row, f"{_SCOPE} {_PROOF} {fields}")
    _require(_scope(row) == scope, "SCOPE_MISMATCH")
    _text(row["source_ref"])
    _text(row["source_version"])
    published = _time(row["published_at"])
    _require(published <= _time(row["available_at"]) <= _time(row["read_at"]) <= cutoff,
             "EVIDENCE_TIME")
    return published


def _instrument(book, value):
    _require(_text(value) in book["instruments"], "UNKNOWN_INSTRUMENT")
    return value


def _qty(book, instrument, strategy=None):
    return sum(lot["qty"] for lot in book["lots"] if lot["instrument_id"] == instrument
               and (strategy is None or lot["strategy_id"] == strategy))


def _opening(row, cutoff):
    _require(type(row) is dict and set(_SCOPE.split()) <= row.keys(), "MISSING_SCOPE")
    scope = _scope(row)
    _require(scope["mode"] in MODES and scope["currency"] == "USD"
             and scope["schema_version"] == "1.0.0", "UNSUPPORTED_SCOPE")
    published = _evidence(row, scope, "as_of calendar_ref cost_method cash_cents instruments "
                          "strategy_ids lots orders unsettled", cutoff)
    _require(_time(row["as_of"]) <= published, "OPENING_TIME")
    _text(row["calendar_ref"])
    _require(row["cost_method"] == "FIFO", "COST_POLICY_REQUIRED")
    _require(row["orders"] == [] and row["unsettled"] == [], "REPLAY_FROM_SETTLED_OPENING")
    _require(type(row["instruments"]) is dict and row["instruments"], "ID_REGISTRY_REQUIRED")
    for instrument, alias in row["instruments"].items():
        _text(instrument)
        _text(alias)
    strategies = row["strategy_ids"]
    _require(type(strategies) is list and strategies and
             len(set(map(_text, strategies))) == len(strategies), "INVALID_STRATEGIES")
    _require(type(row["lots"]) is list, "MISSING_LOTS")
    for lot in row["lots"]:
        _fields(lot, "strategy_id instrument_id qty cost_cents")
        _instrument(row, lot["instrument_id"])
        _require(lot["strategy_id"] in strategies, "UNKNOWN_STRATEGY")
        _units(lot["qty"], 1)
        _units(lot["cost_cents"])
    return dict(scope, calendar_ref=row["calendar_ref"], cost_method="FIFO",
                instruments=deepcopy(row["instruments"]), lots=deepcopy(row["lots"]),
                strategy_ids=sorted(strategies), cash_cents=_units(row["cash_cents"]),
                fees_cents=0, realized_gross_cents=0, external_flow_cents=0,
                orders={}, fills={}, unsettled={}, actions={}, pending=[], corrections=[], movements=[])


def _allocate(total, needs):
    """Hamilton allocation over the remaining confirmed same-side demand."""
    weight = sum(needs.values())
    shares = {key: total * n // weight for key, n in needs.items()}
    ranked = sorted(needs, key=lambda key: (-(total * needs[key] % weight), key))
    for key in ranked[:total - sum(shares.values())]:
        shares[key] += 1
    return shares


def _reserve(book, p, ref):
    _fields(p, "order_id instrument_id side qty price_cents fee_cents demands")
    order = _text(p["order_id"])
    instrument = _instrument(book, p["instrument_id"])
    _require(order not in book["orders"], "DUPLICATE_ORDER")
    _require(p["side"] in ("BUY", "SELL"), "INVALID_SIDE")
    _units(p["price_cents"], 1)
    _units(p["fee_cents"])
    needs = p["demands"]
    _require(type(needs) is dict and needs and set(needs) <= set(book["strategy_ids"])
             and sum(_units(n, 1) for n in needs.values()) == _units(p["qty"], 1),
             "PENDING_ATTRIBUTION")
    if p["side"] == "SELL":
        for sid, needed in needs.items():
            prior = sum(o["remaining"].get(sid, 0) for o in book["orders"].values()
                        if o["instrument_id"] == instrument and o["side"] == "SELL")
            _require(needed + prior <= _qty(book, instrument, sid), "INSUFFICIENT_POSITION")
    book["orders"][order] = dict(deepcopy(p), remaining=needs.copy(), remaining_qty=p["qty"],
                                 remaining_fee_cents=p["fee_cents"], status="open", source_ref=ref)


def _consume(book, instrument, sid, qty):
    """Round partial lot cost down to cents. Remainder stays with that lot."""
    cost = 0
    for lot in book["lots"]:
        if lot["instrument_id"] != instrument or lot["strategy_id"] != sid:
            continue
        take = min(qty, lot["qty"])
        used = lot["cost_cents"] * take // lot["qty"]
        lot["qty"] -= take
        lot["cost_cents"] -= used
        cost += used
        qty -= take
        if not qty:
            break
    _require(not qty, "INSUFFICIENT_POSITION")
    book["lots"] = [lot for lot in book["lots"] if lot["qty"]]
    return cost


def _due(book, key, amount, when, due):
    _require(_time(due) >= when and key not in book["unsettled"], "SETTLEMENT_TIME_OR_ID")
    book["unsettled"][key] = dict(amount_cents=_units(amount), due_at=due)


def _fill(book, p, event, order):
    _fields(p, "order_id instrument_id side fill_id qty price_cents fee_cents "
            "price_basis fee_ref status settle_at")
    _require(p["status"] == "confirmed" and p["price_basis"] == "raw", "UNCONFIRMED_OR_ADJUSTED")
    _text(p["fee_ref"])
    fid = _text(p["fill_id"])
    instrument = _instrument(book, p["instrument_id"])
    buy = p["side"] == "BUY"
    qty, price, fee = _units(p["qty"], 1), _units(p["price_cents"], 1), _units(p["fee_cents"])
    _require(instrument == order["instrument_id"] and p["side"] == order["side"], "ORDER_BINDING")
    _require(qty <= order["remaining_qty"] and fee <= order["remaining_fee_cents"]
             and (price <= order["price_cents"] if buy else price >= order["price_cents"]),
             "FILL_OUTSIDE_RESERVATION")
    when = _time(event["occurred_at"])
    _require(_time(p["settle_at"]) >= when, "SETTLEMENT_TIME")
    needs = order["remaining"]
    split = _allocate(qty, needs)
    charges = _allocate(fee, {k: needs[k] for k in needs if split[k]})
    legs = []
    for sid in sorted(charges):
        count = split[sid]
        needs[sid] -= count
        if not needs[sid]:
            del needs[sid]
        if buy:
            book["lots"].append(dict(instrument_id=instrument, strategy_id=sid, qty=count,
                                     cost_cents=count * price))
        else:
            book["realized_gross_cents"] += count * price - _consume(book, instrument, sid, count)
        legs.append(dict(strategy_id=sid, qty=count, fee_cents=charges[sid]))
    order["remaining_qty"] -= qty
    order["remaining_fee_cents"] -= fee
    if not needs:
        order.update(status="filled", remaining_fee_cents=0)
    elif order["status"] != "unknown":
        order["status"] = "partial"
    cash_change = (-qty if buy else qty) * price - fee
    book["cash_cents"] += cash_change
    book["fees_cents"] += fee
    if not buy:
        _due(book, "fill:" + fid, cash_change, when, p["settle_at"])
    book["fills"][fid] = dict(p, allocations=legs, cash_change_cents=cash_change,
                              source_ref=event["source_ref"], event_id=event["event_id"],
                              occurred_at=event["occurred_at"], seq=event["seq"],
                              source_version=event["source_version"], revision=event["revision"])


def _balances(book):
    frozen = sum(o["price_cents"] * o["remaining_qty"] + o["remaining_fee_cents"]
                 for o in book["orders"].values() if o["side"] == "BUY")
    unsettled = sum(item["amount_cents"] for item in book["unsettled"].values())
    settled = book["cash_cents"] - unsettled
    _require(settled >= frozen, "INSUFFICIENT_AVAILABLE_CASH")
    book.update(available_cents=settled - frozen, settled_cents=settled,
                frozen_cents=frozen, unsettled_cents=unsettled)


def _action(book, event, cutoff):
    p = {"terms": None, "policy_ref": None, **deepcopy(event["payload"])}
    _fields(p, "instrument_id action_id action_type effective_at policy_ref terms")
    aid, kind = _text(p["action_id"]), _text(p["action_type"])
    instrument = _instrument(book, p["instrument_id"])
    effective = _time(p["effective_at"])
    _require(effective >= _time(event["occurred_at"]), "INVALID_ACTION_TIME")
    entry = dict(p, source_ref=event["source_ref"], source_version=event["source_version"],
                 event_id=event["event_id"])
    book["actions"][aid] = entry
    if effective > cutoff:
        entry["status"] = "future"
        return

    def pending(reason):
        entry.update(status="pending", reason=reason)
        book["pending"].append(dict(action_id=aid, instrument_id=instrument, reason=reason,
                                    source_ref=event["source_ref"]))

    terms = p["terms"]
    required = {"split": "numerator denominator", "merger": "numerator denominator successor_id",
                "dividend": "per_share_cents pay_at", "mapping": "alias",
                "delisting": "price_cents pay_at", "cash_merger": "price_cents pay_at"}
    if not p["policy_ref"] or kind not in required or type(terms) is not dict:
        return pending("MISSING_POLICY_OR_TERMS")
    _text(p["policy_ref"])
    if set(required[kind].split()) - terms.keys():
        return pending("INCOMPLETE_TERMS")
    _fields(terms, required[kind])
    if kind not in ("mapping", "dividend") and any(
            o["instrument_id"] == instrument and o["remaining_qty"] for o in book["orders"].values()):
        return pending("OPEN_ORDER_REVIEW")
    lots = [lot for lot in book["lots"] if lot["instrument_id"] == instrument]
    before = _qty(book, instrument)
    target = instrument
    cash = 0
    if kind == "mapping":
        book["instruments"][instrument] = _text(terms["alias"])
    elif kind in ("split", "merger"):
        num, den = _units(terms["numerator"], 1), _units(terms["denominator"], 1)
        if kind == "merger":
            target = _instrument(book, terms["successor_id"])
            _require(target != instrument, "INVALID_SUCCESSOR")
        if any(lot["qty"] * num % den for lot in lots):
            return pending("FRACTIONAL_LOT_REVIEW")
        for lot in lots:
            lot.update(instrument_id=target, qty=lot["qty"] * num // den)
        if target != instrument:
            del book["instruments"][instrument]
    else:
        dividend = kind == "dividend"
        cash = before * _units(terms["per_share_cents" if dividend else "price_cents"], 1)
        _require(_time(terms["pay_at"]) >= effective, "INVALID_PAY_TIME")
        if not dividend:
            book["realized_gross_cents"] += cash - sum(lot["cost_cents"] for lot in lots)
            book["lots"] = [lot for lot in book["lots"] if lot["instrument_id"] != instrument]
            del book["instruments"][instrument]
        if cash:
            _due(book, "action:" + aid, cash, effective, terms["pay_at"])
            book["cash_cents"] += cash
    entry.update(status="applied", before_qty=before, after_qty=_qty(book, target),
                 cash_change_cents=cash, resulting_instrument_id=target)


def _apply(book, event, cutoff):
    kind, p, ref = event["kind"], event["payload"], event["source_ref"]
    if kind == "reserve":
        _reserve(book, p, ref)
    elif kind in ("fill", "unknown", "cancel", "reject"):
        order = book["orders"].get(_text(p.get("order_id")))
        _require(order and order["remaining_qty"], "ORDER_MISSING_OR_CLOSED")
        if kind == "fill":
            _fill(book, p, event, order)
        else:
            _fields(p, "order_id status")
            _require(p["status"] == ("unknown" if kind == "unknown" else "confirmed"),
                     "UNCONFIRMED_TERMINAL")
            if kind == "unknown":
                order["status"] = "unknown"
            else:
                _require(kind != "reject" or order["remaining_qty"] == order["qty"],
                         "REJECT_AFTER_FILL")
                order.update(status="cancelled" if kind == "cancel" else "rejected",
                             released_qty=order["remaining_qty"], remaining_qty=0,
                             remaining_fee_cents=0, remaining={})
        order["last_ref"] = ref
    elif kind in ("deposit", "withdraw", "fee"):
        _fields(p, "amount_cents")
        change = _units(p["amount_cents"], 1) * (1 if kind == "deposit" else -1)
        book["cash_cents"] += change
        if kind == "fee":
            book["fees_cents"] -= change
        else:
            book["external_flow_cents"] += change
    elif kind == "settle":
        _fields(p, "due_id amount_cents calendar_ref")
        due = book["unsettled"].get(_text(p["due_id"]))
        _require(due and p["calendar_ref"] == book["calendar_ref"]
                 and _units(p["amount_cents"]) == due["amount_cents"]
                 and _time(event["occurred_at"]) >= _time(due["due_at"]), "SETTLEMENT_MISMATCH")
        del book["unsettled"][p["due_id"]]
    elif kind == "action":
        _action(book, event, cutoff)
    else:
        raise ValueError("UNSUPPORTED_LEDGER_EVENT")
    _balances(book)


def _resolve(book, opening, events, cutoff):
    active, heads, identifiers, keys = [], {}, set(), {}
    prior, last_read = _time(opening["as_of"]), _time(opening["read_at"])
    for seq, event in enumerate(events, 1):
        published = _evidence(event, _scope(book), _EVENT, cutoff)
        _require(_units(event["seq"], 1) == seq, "MISSING_OR_REORDERED_EVENT")
        eid, kind = _text(event["event_id"]), _text(event["kind"])
        _require(eid not in identifiers, "DUPLICATE_EVENT")
        identifiers.add(eid)
        when = _time(event["occurred_at"])
        read = _time(event["read_at"])
        _require(when <= published and last_read <= read, "EVENT_TIME")
        p = event["payload"]
        _require(type(p) is dict, "PAYLOAD_REQUIRED")
        revision = _units(event["revision"], 1)
        if kind == "correction":
            _require(prior <= when, "EVENT_TIME")
            _fields(p, "replaces_id reason replacement")
            predecessor = _text(p["replaces_id"])
            _text(p["reason"])
            _require(predecessor in heads, "STALE_OR_MISSING_REVISION")
            index = heads.pop(predecessor)
            original = active[index]
            replacement = p["replacement"]
            _require(type(replacement) is dict and revision == original["revision"] + 1,
                     "INVALID_REVISION")
            for field in ("fill_id", "action_id", "order_id", "instrument_id", "side", "due_id",
                          "demands", "action_type"):
                _require(original["payload"].get(field) == replacement.get(field), "REVISION_IDENTITY")
            # Do not let a valid replacement disguise an impossible original history.
            _fold(_opening(opening, last_read), active, last_read)
            updated = dict(event, kind=original["kind"], occurred_at=original["occurred_at"],
                           payload=replacement)
            active[index] = updated
            heads[eid] = index
            book["corrections"].append(dict(event_id=eid, replaces_id=predecessor, seq=seq,
                                            previous_seq=original["seq"], previous_ref=original["source_ref"],
                                            revision=revision, reason=p["reason"], source_ref=event["source_ref"]))
            prior, last_read = when, read
            continue
        _require(revision == 1, "CORRECTION_REQUIRED")
        if kind in ("fill", "action"):
            key = kind, _text(p.get(kind + "_id"))
            if key in keys:
                previous = active[keys[key]]
                _require(digest(previous["payload"]) == digest(p)
                         and _time(previous["occurred_at"]) == when
                         and previous["source_version"] == event["source_version"], "SOURCE_ID_CONFLICT")
                last_read = read
                continue
            keys[key] = len(active)
        _require(prior <= when, "EVENT_TIME")
        prior, last_read = when, read
        heads[eid] = len(active)
        active.append(event)
    return active


def _effective(event):
    if event["kind"] == "action":
        return _time(event["payload"].get("effective_at"))
    return _time(event["occurred_at"])


def _fold(book, active, cutoff):
    _balances(book)
    for event in sorted(active, key=_effective):
        p = event["payload"]
        before = {k: book[k] for k in ("cash_cents", "frozen_cents", "unsettled_cents", "fees_cents")}
        instrument = p.get("instrument_id")
        affected = [instrument] if instrument is not None else []
        if event["kind"] == "action" and type(p.get("terms")) is dict and "successor_id" in p["terms"]:
            affected.append(p["terms"]["successor_id"])
        _require(not any(item["instrument_id"] in affected for item in book["pending"]),
                 "UNRESOLVED_ACTION")
        quantities = {_text(i): _qty(book, i) for i in affected}
        cost = sum(lot["cost_cents"] for lot in book["lots"])
        _apply(book, event, cutoff)
        if _effective(event) > cutoff:
            continue
        book["movements"].append(dict(
            seq=event["seq"], event_id=event["event_id"], kind=event["kind"],
            effective_at=p.get("effective_at", event["occurred_at"]), source_ref=event["source_ref"],
            source_version=event["source_version"], revision=event["revision"],
            qty_change={i: _qty(book, i) - n for i, n in quantities.items()},
            cost_change_cents=sum(lot["cost_cents"] for lot in book["lots"]) - cost,
            changes={k: book[k] - n for k, n in before.items()}))


def replay(opening, events, *, as_of, event_upper_seq):
    """Rebuild a pinned, contiguous journal. Never infer a missing tail.

    Orders reserve a limit and a maximum total fee. Confirmed buys debit now.
    Net sales and action proceeds stay unavailable until a matching calendar
    receipt. Demand is {strategy_id: whole qty}; missing allocations are
    rejected for review. Only effective, documented actions can move assets.
    """
    cutoff = _time(as_of)
    _require(type(events) is list and len(events) == _units(event_upper_seq), "INCOMPLETE_HISTORY")
    book = _opening(opening, cutoff)
    active = _resolve(book, opening, events, cutoff)
    _fold(book, active, cutoff)
    positions = {}
    for lot in book["lots"]:
        record = positions.setdefault(lot["instrument_id"], dict(qty=0, cost_cents=0, by_strategy={}))
        record["qty"] += lot["qty"]
        record["cost_cents"] += lot["cost_cents"]
        by_strategy = record["by_strategy"]
        sid = lot["strategy_id"]
        by_strategy[sid] = by_strategy.get(sid, 0) + lot["qty"]
    unknown = sorted(key for key, o in book["orders"].items() if o["status"] == "unknown")
    sellable = {i: row["qty"] for i, row in positions.items()}
    for order in book["orders"].values():
        if order["side"] == "SELL" and order["remaining_qty"]:
            sellable[order["instrument_id"]] -= order["remaining_qty"]
    book.update(positions=positions, unknown_orders=unknown, event_upper_seq=event_upper_seq,
                sellable=sellable,
                account_version=event_upper_seq + 1, as_of=as_of, source_ref=opening["source_ref"],
                ledger_id=digest(_scope(book)), history_digest=digest([opening, events]),
                publisher="03", code_version="ledger/1", execution_eligible=False,
                status="pending" if book["pending"] or unknown else "unreconciled")
    return {**book, "digest": digest(book)}


def _compare(checks, field, actual, expected, source_ref):
    row = dict(field=field, actual=actual, expected=expected, source_ref=source_ref,
               match=actual == expected)
    if type(actual) is int and type(expected) is int:
        row["delta"] = actual - expected
    checks.append(row)


def reconcile(opening, events, *, snapshot, authority, marks, checked_at, trusted):
    """Compare a reconstruction with a separately sourced same-cut statement.

    trusted contains independently supplied history_digest, authority_digest
    and marks_digest. marks is a list of raw quotes. Authority supplies cash,
    frozen and unsettled balances, fees, NAV, positions {ID: qty}, fills
    {fill_id: {order_id, instrument_id, side, qty, price_cents, fee_cents}}
    and open_orders {order_id: remaining_qty}. Delta = ledger minus statement.
    """
    _require(type(snapshot) is dict and {"as_of", "event_upper_seq"} <= snapshot.keys(),
             "MISSING_SNAPSHOT")
    book = replay(opening, events, as_of=snapshot["as_of"], event_upper_seq=snapshot["event_upper_seq"])
    _require(digest(snapshot) == digest(book), "SNAPSHOT_MISMATCH")
    _fields(trusted, "history_digest authority_digest marks_digest")
    _require(trusted == dict(history_digest=book["history_digest"], authority_digest=digest(authority),
                             marks_digest=digest(marks)), "UNVERIFIED_OR_REVISED")
    now, cutoff = _time(checked_at), _time(book["as_of"])
    _require(cutoff <= now, "FUTURE_SNAPSHOT")
    scope = _scope(book)
    balances = "cash_cents fees_cents frozen_cents unsettled_cents nav_cents"
    pub = _evidence(authority, scope, "as_of positions fills open_orders " + balances, now)
    _require(pub >= _time(authority["as_of"]), "STATEMENT_TIME")
    source = authority["source_ref"]
    result = dict(snapshot=book, checked_at=checked_at, authority_ref=source,
                  evidence=deepcopy(trusted), authority_as_of=authority["as_of"])
    if _time(authority["as_of"]) != cutoff:
        return dict(result, status="incomparable", reason="CUTOFF_MISMATCH", differences=None)

    prices = {}
    _require(type(marks) is list, "MISSING_MARKS")
    for mark in marks:
        pub = _evidence(mark, scope, "as_of instrument_id price_cents price_basis", now)
        instrument = _instrument(book, mark["instrument_id"])
        _require(instrument not in prices and mark["price_basis"] == "raw"
                 and _time(mark["as_of"]) == cutoff <= pub, "MARK_MISMATCH")
        prices[instrument] = _units(mark["price_cents"], 1)
    positions = {i: v["qty"] for i, v in book["positions"].items()}
    _require(positions.keys() == prices.keys(), "MARK_COVERAGE")
    nav = book["cash_cents"] + sum(n * prices[i] for i, n in positions.items())
    checks = []
    for name in balances.split():
        actual = nav if name == "nav_cents" else book[name]
        _compare(checks, name, actual, _units(authority[name]), source)
    open_orders = {k: o["remaining_qty"] for k, o in book["orders"].items() if o["remaining_qty"]}
    for field, records in (("positions", positions), ("open_orders", open_orders), ("fills", book["fills"])):
        external = authority[field]
        _require(type(external) is dict, "MISSING_STATEMENT_DETAIL")
        for key in external:
            _text(key)
        for key in sorted(records.keys() | external.keys()):
            actual, expected = records.get(key), external.get(key)
            path = f"{field}.{key}"
            if field == "fills":
                cols = "order_id instrument_id side qty price_cents fee_cents"
                if key in external:
                    _fields(expected, cols)
                    _text(expected["order_id"])
                    _text(expected["instrument_id"])
                    _require(expected["side"] in ("BUY", "SELL"), "STATEMENT_SIDE")
                    for col in ("qty", "price_cents", "fee_cents"):
                        _units(expected[col], 0 if col == "fee_cents" else 1)
                for col in cols.split():
                    _compare(checks, path + "." + col, actual[col] if actual else None,
                             expected[col] if expected else None, source)
            else:
                if key in external:
                    _units(expected, 1)
                _compare(checks, path, actual, expected, source)
    differences = [row for row in checks if not row["match"]]
    status = "differences" if differences else "pending" if book["status"] == "pending" else "reconciled"
    result.update(status=status, checks=checks, differences=differences, marks=deepcopy(marks),
                  nav_cents=nav, open_orders=open_orders)
    return {**result, "digest": digest(result)}


def ledger_view(audit, risk, *, now, max_age_seconds, instrument_id=None):
    """Read-only export. A missing service response never implies an empty book.

    Caller supplies the authenticated post-trade risk result bound to this
    exact digest. Instrument filtering leaves account totals explicitly scoped.
    """
    if audit is None or risk is None:
        return dict(status="unavailable", positions=None, orders=None, risk=None)
    _require(type(audit) is dict and audit.get("status") in ("reconciled", "pending", "differences")
             and audit.get("digest") == digest({k: v for k, v in audit.items() if k != "digest"}),
             "UNCHECKED_SNAPSHOT")
    book = audit["snapshot"]
    cutoff, at = _time(book["as_of"]), _time(now)
    pub = _evidence(risk, _scope(book), "as_of snapshot_digest status findings", at)
    _require(risk["snapshot_digest"] == book["digest"] and _time(risk["as_of"]) == cutoff
             and _time(audit["checked_at"]) <= pub and risk["status"] in ("ok", "partial", "breach")
             and type(risk["findings"]) is list, "RISK_MISMATCH")
    if instrument_id is not None:
        _text(instrument_id)
    stale = (at - cutoff).total_seconds() > _units(max_age_seconds)
    positions = {k: v for k, v in book["positions"].items() if instrument_id in (None, k)}
    orders = {k: v for k, v in book["orders"].items() if instrument_id in (None, v["instrument_id"])}
    return deepcopy(dict(_scope(book), as_of=book["as_of"], ledger_id=book["ledger_id"],
                         event_upper_seq=book["event_upper_seq"], snapshot_digest=book["digest"],
                         label=_LABEL[book["mode"]], stale=stale, status=audit["status"],
                         source_ref=book["source_ref"], authority_ref=audit["authority_ref"],
                         differences=audit["differences"], pending=book["pending"], risk=risk,
                         positions=positions, orders=orders, account_nav_cents=audit["nav_cents"],
                         account_cash_cents=book["cash_cents"], execution_eligible=False))


class MemoryLedger:
    """One isolated SQLite journal per account. No path or connection input.

    A trusted coordinator supplies monotone wall times and grants a lease to
    one writer. Lease fences are local to this instance. Version 1 is opening.
    Identical event retries return the original cut, even after later writes.
    """

    def __init__(self, opening):
        _require(type(opening) is dict and "read_at" in opening, "MISSING_OPENING")
        self._opening = deepcopy(opening)
        first = replay(self._opening, [], as_of=opening["read_at"], event_upper_seq=0)
        self._lock = Lock()
        self._db = sqlite3.connect(":memory:", isolation_level=None, check_same_thread=False)
        self._db.execute("PRAGMA temp_store=MEMORY")
        self._db.execute("""CREATE TABLE head (
            version INTEGER NOT NULL, writer TEXT, fence INTEGER NOT NULL,
            since TEXT NOT NULL, expiry TEXT NOT NULL)""")
        self._db.execute("""CREATE TABLE journal (
            version INTEGER PRIMARY KEY, event_id TEXT UNIQUE, payload TEXT,
            as_of TEXT NOT NULL, checksum TEXT NOT NULL)""")
        self._db.execute("INSERT INTO head VALUES(1,NULL,0,?,?)", (first["as_of"], first["as_of"]))
        self._db.execute("INSERT INTO journal VALUES(1,NULL,NULL,?,?)", (first["as_of"], first["digest"]))

    @contextmanager
    def _write(self):
        with self._lock:
            db = self._db
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.execute("COMMIT")
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise

    def acquire(self, writer_id, *, now, until):
        """Return a fenced lease, exclusive of until. A renewal invalidates the old fence."""
        _text(writer_id)
        at = _time(now)
        _require(at < _time(until), "INVALID_LEASE")
        with self._write() as db:
            version, owner, fence, since, expiry = db.execute("SELECT * FROM head").fetchone()
            last = self._read(version)[0]
            _require(at >= max(_time(last["as_of"]), _time(since)), "CLOCK_REGRESSION")
            _require(owner == writer_id or at >= _time(expiry), "WRITER_BUSY")
            db.execute("UPDATE head SET writer=?, fence=?, since=?, expiry=?",
                       (writer_id, fence + 1, now, until))
            return dict(writer_id=writer_id, fence=fence + 1, ledger_id=last["ledger_id"])

    def _read(self, version):
        _units(version, 1)
        rows = self._db.execute("SELECT * FROM journal WHERE version<=? ORDER BY version",
                                (version,)).fetchall()
        _require(len(rows) == version and rows[0][0] == 1, "MISSING_JOURNAL_CUT")
        events = [json.loads(row[2]) for row in rows[1:]]
        _require(all(row[1] == event["event_id"] for row, event in zip(rows[1:], events)),
                 "JOURNAL_ID_MISMATCH")
        book = replay(self._opening, events, as_of=rows[-1][3], event_upper_seq=version - 1)
        _require(book["digest"] == rows[-1][4], "JOURNAL_CHECKSUM")
        return book, events

    def history(self, version=None):
        """Read the original opening, ordered events (including corrections)
        and their verified snapshot as detached inputs for reconcile().
        """
        with self._lock:
            head = self._db.execute("SELECT version FROM head").fetchone()[0]
            requested = head if version is None else _units(version, 1)
            _require(requested <= head, "UNKNOWN_VERSION")
            book, events = self._read(requested)
            return dict(opening=deepcopy(self._opening), events=events, snapshot=book)

    def snapshot(self, version=None):
        """Return a detached, verified cut. Never advance a clock on a read."""
        return self.history(version)["snapshot"]

    def append(self, event, *, lease, expected_version, now):
        """Append exactly one confirmed source record or reject without mutation."""
        _fields(lease, "writer_id fence ledger_id")
        _units(lease["fence"], 1)
        _units(expected_version, 1)
        _require(type(event) is dict, "EVENT_REQUIRED")
        eid = _text(event.get("event_id"))
        at = _time(now)
        with self._write() as db:
            version, owner, fence, since, expiry = db.execute("SELECT * FROM head").fetchone()
            previous, events = self._read(version)
            _require(owner == lease["writer_id"] and fence == lease["fence"]
                     and previous["ledger_id"] == lease["ledger_id"]
                     and _time(since) <= at < _time(expiry), "LEASE_LOST")
            _require(_time(previous["as_of"]) <= at, "CLOCK_REGRESSION")
            saved = db.execute("SELECT version, payload FROM journal WHERE event_id=?", (eid,)).fetchone()
            if saved:
                _require(digest(json.loads(saved[1])) == digest(event), "EVENT_ID_CONFLICT")
                return self._read(saved[0])[0]
            _require(expected_version == version, "VERSION_CONFLICT")
            record = deepcopy(event)
            current = replay(self._opening, events + [record], as_of=now, event_upper_seq=version)
            db.execute("INSERT INTO journal VALUES(?,?,?,?,?)",
                       (version + 1, eid, json.dumps(record, allow_nan=False), now, current["digest"]))
            changed = db.execute("UPDATE head SET version=version+1 WHERE version=? AND writer=? AND fence=?",
                                 (expected_version, owner, fence))
            _require(changed.rowcount == 1, "VERSION_CONFLICT")
            return current

    def close(self):
        with self._lock:
            self._db.close()
