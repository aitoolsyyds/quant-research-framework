"""S04-X04. Account targets and read-only attribution of confirmed 03 events.

Use a complete, authenticated 03 ledger slice from the bound opening snapshot.
The caller resolves prior request/event IDs and latest revisions across slices.
No order sizing, matching, invented transfers or ledger writes.
"""
from copy import deepcopy

from domains.control.contracts import _require, _text as _id, digest
from domains.control.tasks import _stamp
from .strategy_budget import _fields, _packet, _units, plan_budget

_EVENT_FIELDS = {
    "transfer": "from_strategy to_strategy rule_ref approval_ref valuation_ref debit_cents credit_cents",
    "fill": "fill_id side fee_cents allocations",
}


def _sign(side):
    _require(side in ("BUY", "SELL"), "UNKNOWN_SIDE")
    return 1 if side == "BUY" else -1


def _fits(delta, gap):
    return min(0, gap) <= delta <= max(0, gap)


def net_targets(request, *, portal, account, strategies):
    """One account. Net final holdings once. Pending affects the uncovered
    change only. Frozen funds are already included in total account cash.
    The earliest possible execution must strictly follow the decision.
    """
    plan = plan_budget(request, portal=portal, account=account, strategies=strategies)
    if plan["status"] != "ok":
        return plan
    _fields(request, "earliest_execution_at")
    _fields(portal, "allocation_rule transfer_rule_ref")
    _fields(account, "pending")
    earliest = _stamp(request["earliest_execution_at"])
    expiry = min(_stamp(r["expires_at"]) for r in [portal, account, *strategies])
    _require(_stamp(request["decision_at"]) < earliest < expiry, "EXECUTION_WINDOW")
    _require(portal["allocation_rule"] in (None, "03_explicit"), "UNKNOWN_ALLOCATION_RULE")
    if portal["transfer_rule_ref"] is not None:
        _id(portal["transfer_rule_ref"])
    holdings = plan["account_target"]["positions"]
    for item in holdings.values():
        item.update(net_change=item["target"] - item["actual"], pending_change=0)
    _require(type(account["pending"]) is list, "PENDING_SNAPSHOT_REQUIRED")
    pending_ids = set()
    reserved = 0
    for row in account["pending"]:
        _fields(row, "order_id account_id instrument_id status side remaining available_at expires_at "
                     "reserved_cents", optional="")
        order = _id(row["order_id"])
        instrument = _id(row["instrument_id"])
        _require(order not in pending_ids, "DUPLICATE_PENDING")
        pending_ids.add(order)
        _require(row["account_id"] == request["account_id"] and instrument in holdings, "PENDING_SCOPE")
        _require(row["status"] in ("open", "partial") and
                 _stamp(row["available_at"]) <= _stamp(account["available_at"]) and
                 earliest < _stamp(row["expires_at"]), "RECHECK_PENDING")
        item = holdings[instrument]
        change = _sign(row["side"]) * _units(row["remaining"], 1)
        amount = _units(row["reserved_cents"])
        _require((amount > 0) == (change > 0), "ORDER_RESERVATION")
        reserved += amount
        _require(_fits(change, item["net_change"] - item["pending_change"]), "PENDING_CONFLICT")
        item["pending_change"] += change
    _require(reserved <= account["frozen_cents"], "UNBACKED_ORDER_RESERVE")
    needed = 0
    for instrument, item in holdings.items():
        item["uncovered_change"] = item["net_change"] - item["pending_change"]
        needed += max(0, item["uncovered_change"]) * account["prices_cents"][instrument]
    free = account["cash_cents"] - account["frozen_cents"]
    plan.update(pending_ids=sorted(pending_ids), pending_reserved_cents=reserved,
                free_cash_cents=free, expires_at=expiry,
                allocation_rule=portal["allocation_rule"], transfer_rule_ref=portal["transfer_rule_ref"])
    if needed > free:
        plan.update(status="conflict", conflicts=["INSUFFICIENT_FREE_CASH"], account_target=None,
                    shortfall_cents=needed - free)
        return plan
    return {**plan, "target_id": digest(plan)}


def _attribute(books, sid, instrument, delta, cash, fee):
    _require(_id(sid) in books and instrument in books[sid]["positions"], "UNKNOWN_ATTRIBUTION")
    book = books[sid]
    leg = book["positions"][instrument]
    _require(_fits(delta, leg["target"] - leg["actual"]), "STRATEGY_OVERSHOOT")
    leg["actual"] += delta
    book["cash_cents"] += cash
    book["fees_cents"] += fee
    _require(book["cash_cents"] >= 0, "STRATEGY_CASH_DEFICIT")


def _transfer(plan, books, row, instrument, quantity, value):
    seller, buyer = row["from_strategy"], row["to_strategy"]
    _require(seller != buyer and _id(row["rule_ref"]) == plan["transfer_rule_ref"],
             "TRANSFER_NOT_PERMITTED")
    _id(row["approval_ref"])
    _id(row["valuation_ref"])
    _require(_units(row["credit_cents"]) == _units(row["debit_cents"]) == value, "UNBALANCED_TRANSFER")
    _attribute(books, seller, instrument, -quantity, value, 0)
    _attribute(books, buyer, instrument, quantity, -value, 0)


def _split(plan, books, row, instrument, delta, price, fee):
    allocations = row["allocations"]
    _require(type(allocations) is list, "MISSING_ALLOCATION_EVIDENCE")
    _require(not allocations or plan["allocation_rule"] == "03_explicit", "NO_ALLOCATION_RULE")
    remaining, unpaid, seen = abs(delta), fee, set()
    for leg in allocations:
        _fields(leg, "strategy_id quantity fee_cents", optional="")
        sid = _id(leg["strategy_id"])
        _require(sid not in seen, "DUPLICATE_ALLOCATION")
        seen.add(sid)
        qty, charge = _units(leg["quantity"], 1), _units(leg["fee_cents"])
        remaining -= qty
        unpaid -= charge
        _require(remaining >= 0 and unpaid >= 0, "OVER_ALLOCATION")
        change = _sign(row["side"]) * qty
        _attribute(books, sid, instrument, change, -change*price - charge, charge)
    change = _sign(row["side"]) * remaining
    return {"quantity_change": change, "fee_cents": unpaid, "cash_cents": -change*price - unpaid}


def reconcile_attribution(plan, *, ledger, ledger_sha256, as_of):
    """Check a cumulative 03 slice against an unchanged net_targets result.

    Pin ledger_sha256 separately after 03 publishes its receipt. Posted events
    have increasing seq, unique event_id, version 1 and whole quantity.
    Fill allocations are explicit positive quantities and nonnegative fees.
    Empty/rounded splits leave signed quantity, cash and fees in residuals.
    Transfers require the posted valuation, authorization and both cash legs.
    Corrections require a new reconciled snapshot. No state crosses calls.
    """
    _fields(plan, "request status target_id")
    _require(plan["status"] == "ok" and plan["target_id"] ==
             digest({k: v for k, v in plan.items() if k != "target_id"}), "INVALID_PLAN")
    request = plan["request"]
    cutoff = _stamp(as_of)
    _require(digest(ledger) == ledger_sha256, "LEDGER_REVISION_CONFLICT")
    _packet(ledger, request, cutoff, "reconciled",
            "publisher target_id snapshot_id policy_ref events positions cash_cents fees_cents")
    _require(ledger["publisher"] == "03" and ledger["target_id"] == plan["target_id"]
             and ledger["snapshot_id"] == request["snapshot_id"]
             and ledger["policy_ref"] == request["policy_ref"], "LEDGER_BINDING")
    earliest = _stamp(request["earliest_execution_at"])
    published = _stamp(ledger["published_at"])
    _require(published >= _stamp(request["decision_at"]), "STALE_LEDGER")
    books = deepcopy(plan["strategies"])
    for book in books.values():
        book["fees_cents"] = 0
    holdings = plan["account_target"]["positions"]
    positions = {i: item["actual"] for i, item in holdings.items()}
    cash = sum(book["cash_cents"] for book in books.values())
    fees, prior_seq, prior_time = 0, 0, earliest
    residuals, seen, fills = [], set(), set()
    _require(type(ledger["events"]) is list, "MISSING_EVENTS")
    for row in ledger["events"]:
        _fields(row, "kind")
        kind = _id(row["kind"])
        _require(kind in _EVENT_FIELDS, "UNSUPPORTED_LEDGER_EVENT")
        _fields(row, "seq event_id version kind status occurred_at available_at instrument_id quantity "
                     "price_cents " + _EVENT_FIELDS[kind], optional="account_id mode currency snapshot_id policy_ref")
        _require(row["status"] == "posted", "UNCONFIRMED_EVENT")
        event = _id(row["event_id"])
        instrument = _id(row["instrument_id"])
        _require(instrument in holdings and all(row.get(k, request[k]) == request[k]
                 for k in ("account_id", "mode", "currency", "snapshot_id", "policy_ref")), "EVENT_SCOPE")
        _require(event not in seen and _units(row["seq"], 1) > prior_seq, "DUPLICATE_OR_REORDERED")
        _require(_units(row["version"], 1) == 1, "CORRECTION_REQUIRES_REVIEW")
        seen.add(event)
        when = _stamp(row["occurred_at"])
        _require(prior_time <= when < plan["expires_at"] and when <= _stamp(row["available_at"]) <= published,
                 "EVENT_TIME")
        prior_seq, prior_time = row["seq"], when
        quantity, price = _units(row["quantity"], 1), _units(row["price_cents"], 1)
        if kind == "transfer":
            _transfer(plan, books, row, instrument, quantity, quantity*price)
        else:
            fill = _id(row["fill_id"])
            _require(fill not in fills, "DUPLICATE_FILL")
            fills.add(fill)
            fee = _units(row["fee_cents"])
            delta = _sign(row["side"]) * quantity
            _require(_fits(delta, holdings[instrument]["target"] - positions[instrument]), "FILL_OVERSHOOT")
            positions[instrument] += delta
            fees += fee
            cash -= delta*price + fee
            _require(cash >= 0, "ACCOUNT_CASH_DEFICIT")
            remainder = _split(plan, books, row, instrument, delta, price, fee)
            if any(remainder.values()):
                residuals.append({"fill_id": fill, "instrument_id": instrument, **remainder})

    _require(type(ledger["positions"]) is dict and positions ==
             {_id(k): _units(v) for k, v in ledger["positions"].items()}
             and cash == _units(ledger["cash_cents"]) and fees == _units(ledger["fees_cents"]),
             "LEDGER_TOTAL_MISMATCH")
    attributed = {i: 0 for i in holdings}
    for book in books.values():
        for i, leg in book["positions"].items():
            attributed[i] += leg["actual"]
    for item in residuals:
        attributed[item["instrument_id"]] += item["quantity_change"]
    assigned_cash = sum(b["cash_cents"] for b in books.values())
    assigned_fees = sum(b["fees_cents"] for b in books.values())
    _require(attributed == positions
             and assigned_cash + sum(r["cash_cents"] for r in residuals) == cash
             and assigned_fees + sum(r["fee_cents"] for r in residuals) == fees,
             "ATTRIBUTION_MISMATCH")
    return {"request": dict(request), "input_sha256": digest([plan["target_id"], ledger_sha256, as_of]),
            "code_version": plan["code_version"], "execution_eligible": False,
            "status": "partial" if residuals else "reconciled", "as_of": cutoff,
            "target_id": plan["target_id"], "ledger_ref": ledger["source_ref"],
            "positions": positions, "cash_cents": cash, "fees_cents": fees, "strategies": books,
            "ledger_sha256": ledger_sha256, "events": deepcopy(ledger["events"]), "residuals": residuals}
