"""Rebuild each 02 instruction before accepting its contribution to a combined book.

The host supplies independent pins for the 03/04 delivery, strategy archives,
and original score batches including their withdrawal index. Amounts alone
cannot identify a decision. An old reservation is not a new strategy order.
"""
from decimal import Decimal

from domains.control.contracts import _require, _time, digest
from domains.execution.admission import _fields, _pin
from domains.quant import factors, service
from .origin import _receipt, _research, _scores
from .portfolio import verify_portfolio
from .limits import verify_research
from .order_sources import verify_rows


def _manifests(batches, sources):
    ids = {b["batch_id"] for s in sources.values() for b in s["proposal"]["inputs"]["batches"]}
    _require(type(batches) is dict and ids == batches.keys(), "BATCH_COVERAGE")
    index = {}
    for key, evidence in batches.items():
        _fields(evidence, "manifest withdrawn_at", exact=True)
        row = factors.score_manifest(**evidence["manifest"])
        _require(row["batch_id"] == key, "BATCH_ID_CONFLICT")
        index[key] = dict(sha256=digest(row), withdrawn_at=evidence["withdrawn_at"])
    return index


def _books(portfolio, sources):
    planning, risk = portfolio["planning"], portfolio["risk"]["account"]
    account = planning["account"]
    _require(account["version"] == risk["version"], "ACCOUNT_REVISION")
    books = {k: v["proposal"]["snapshot"] for k, v in sources.items()}
    for field in ("cash_cents", "unsettled_cents", "frozen_cents", "nav_cents"):
        _require(sum(b[field] for b in books.values()) == risk[field], "BOOK_TOTAL:" + field)
    portions = {}
    for sid, snap in books.items():
        owned = {p["instrument_id"]: (p["qty"], p["restricted_qty"]) for p in risk["positions"]
                 if p["strategy_id"] == sid}
        holding = {p["instrument_id"]: (p["quantity"], p["restricted_qty"]) for p in snap["positions"]}
        _require(snap["snapshot_id"] == planning["request"]["snapshot_id"] == snap["source_ref"]
                 and snap["version"] == risk["version"] and digest(owned) == digest(holding)
                 and all(p["mark_price_cents"] == account["prices_cents"].get(p["instrument_id"])
                         for p in snap["positions"]), "BOOK_POSITION_CONFLICT")
        _require(sum(p["reserved_cents"] for p in snap["pending"]) == snap["frozen_cents"],
                 "STRATEGY_RESERVATION")
        for row in snap["pending"]:
            split = portions.setdefault(row["order_id"], {})
            _require(sid not in split, "DUPLICATE_RESERVATION")
            split[sid] = row
    result = {}
    _require(portions.keys() == {o["order_id"] for o in risk["pending"]}, "CARRY_COVERAGE")
    master = {o["order_id"]: o for o in account["pending"]}
    for order in risk["pending"]:
        key = order["order_id"]
        parts, total = portions[key], master[key]
        _require(digest({s: v["remaining"] for s, v in parts.items()}) == digest(order["remaining"])
                 and sum(v["reserved_cents"] for v in parts.values()) == total["reserved_cents"],
                 "CARRY_OWNERSHIP")
        for row in parts.values():
            _require(all(row[k] == order[k] == total[k] for k in
                         ("instrument_id", "account_id", "side", "status"))
                     and all(_time(row[k]) == _time(order[k]) == _time(total[k])
                             for k in ("available_at", "expires_at")), "CARRY_TERMS")
        result[key] = dict(remaining=order["remaining"], reserved_cents=total["reserved_cents"],
                           original_admission="unverified", opening_order_sha256=digest(order))
    return result


def _strategy(db, planning, row, source, index, host, checkpoint, now):
    _fields(source, "proposal receipt references", exact=True)
    proposal, receipt = source["proposal"], source["receipt"]
    inputs, req = proposal["inputs"], planning["request"]
    spec, sid = inputs["plan"], row["strategy_id"]
    member = planning["portal"]["members"][sid]
    decision = _time(req["decision_at"])
    _require(spec["strategy_id"] == sid and spec["portfolio_id"] == row["portfolio_id"]
             and spec["path"] == member["path"] and spec["run_id"] == req["request_id"]
             and spec["config_id"] == req["policy_ref"] and _time(spec["as_of"]) == decision
             and all(spec[k] == req[k] for k in ("currency", "mode", "account_id")),
             "STRATEGY_SCOPE")
    _require(proposal["snapshot"]["cash_cents"] == row["cash_cents"], "STRATEGY_CASH")
    refs = _research(db, inputs, source["references"], host, checkpoint, now)
    ids = {b["batch_id"] for b in inputs["batches"]}
    _scores(inputs, {k: index[k] for k in ids}, _time(checkpoint))
    result = service.propose(**proposal)
    packet = result["packet"]
    _require(packet is not None and packet["execution_eligible"] is False, "NO_STRATEGY_TARGET")
    _receipt(db, packet, receipt, decision, decision)
    target = packet["request"]
    _require(packet["sha256"] == row["source_ref"], "STRATEGY_TARGET_REFERENCE")
    _require(_time(receipt["received_at"]) <= _time(row["available_at"]) <= decision
             and _time(row["published_at"]) == decision
             and _time(target["earliest_execution_at"]) <= _time(req["earliest_execution_at"])
             and _time(checkpoint) < _time(row["expires_at"]) <= _time(target["valid_until"]),
             "STRATEGY_TARGET_WINDOW")
    legs = {}
    for leg, qty in zip(target["legs"], packet["quantities"], strict=True):
        symbol = leg["instrument_id"]
        _require(symbol == qty["instrument_id"] and symbol not in legs
                 and Decimal(leg["price"]) * 100 == planning["account"]["prices_cents"].get(symbol),
                 "STRATEGY_MARK")
        pos = row["positions"].get(symbol)
        _require(pos is not None and (pos["actual"], pos["target"], pos["reason"]) ==
                 (qty["old_qty"], qty["target_qty"], leg["reason"]), "STRATEGY_TARGET_CONFLICT")
        legs[symbol] = leg
    _require(legs.keys() == row["positions"].keys(), "STRATEGY_LEG_COVERAGE")
    trace = dict(packet_sha256=packet["sha256"], receipt_sha256=digest(receipt), route=spec["route"],
                 ranking_sha256=digest(result["ranking"]), allocation_sha256=digest(result["allocation"]),
                 research_receipts=refs, batches=sorted(ids), checked_at=checkpoint,
                 quantities=packet["quantities"])
    return legs, trace

def _orders(portfolio, sources, legs, traces):
    result = {}
    for order in portfolio["risk"]["orders"]:
        sid, symbol = order["strategy_id"], order["instrument_id"]
        leg = legs[sid][symbol]
        report = portfolio["risk"]["reports"][order["report_ref"]]
        _require(report["route"] == traces[sid]["route"]
                 and all(leg[k] == report[k] for k in ("score_ref", "judgment_ref")),
                 "ORDER_LEG_REFERENCE")
        _require(order["price_cents"] == Decimal(leg["price"]) * 100, "ORDER_LEG_PRICE")
        if order["side"] == "BUY" and leg["buy_price_cap"] is not None:
            _require(order["limit_price_cents"] <= Decimal(leg["buy_price_cap"]) * 100, "ORDER_LEG_CAP")
        if leg["judgment_ref"] is not None:
            cards = sources[sid]["proposal"]["inputs"]["research"]["cards"]
            matching = [c for c in cards if c["instrument_id"] == symbol]
            _require(len(matching) == 1 and matching[0]["card_digest"] == leg["judgment_ref"]
                     and all(matching[0][k] == order[k] for k in ("judgment_id", "judgment_version")),
                     "ORDER_JUDGMENT_IDENTITY")
        result[order["order_id"]] = dict(strategy_id=sid, instrument_id=symbol,
            route=traces[sid]["route"], receipt_sha256=traces[sid]["receipt_sha256"],
            packet_sha256=traces[sid]["packet_sha256"], target_id=order["target_id"],
            report_sha256=digest(report), score_ref=leg["score_ref"], judgment_ref=leg["judgment_ref"])
    return result


def _net_receipt(db, planning, target_id, *, origin=None, expected_origin=None):
    plan, output = service.read_net_receipt(db, planning, origin=origin, expected_origin=expected_origin)
    _require(plan["target_id"] == target_id, "NET_RECEIPT_CONFLICT")
    return output


def verify_net_sources(db, portfolio, sources, batches, *, trusted, host, now, origin=None):
    """Read only. Never attribute carried orders to today's decision or release a batch."""
    _require(db.in_transaction, "SNAPSHOT_TRANSACTION_REQUIRED")
    frozen, writes = digest(trusted), db.total_changes
    _pin(trusted, "sources", sources)
    _pin(trusted, "batches", batches)
    delivery = verify_portfolio(**portfolio, trusted=trusted["portfolio"], now=now)
    planning = portfolio["planning"]
    _require(type(sources) is dict and sources.keys() == {r["strategy_id"] for r in planning["strategies"]},
             "STRATEGY_COVERAGE")
    index = _manifests(batches, sources)
    times = [portfolio["decision"]["as_of"]]
    times.extend(e["occurred_at"] for e in portfolio["inputs"]["events"]
                 if e["kind"] in ("reserve", "fill") and e["payload"]["order_id"] in delivery["order_ids"])
    checkpoint = max(times, key=_time)
    _require(_time(checkpoint) <= _time(now), "READ_BEFORE_EVENT")
    legs, traces = {}, {}
    for row in planning["strategies"]:
        sid = row["strategy_id"]
        legs[sid], traces[sid] = _strategy(db, planning, row, sources[sid], index, host, checkpoint, now)
    verify_research(db, sources, portfolio["risk"], now)
    carried = _books(portfolio, sources)
    orders = _orders(portfolio, sources, legs, traces)
    _require(set(delivery["order_ids"]) == orders.keys()
             and set(delivery["carried_order_ids"]) == carried.keys()
             and not (orders.keys() & carried.keys()), "ORDER_SOURCE_COVERAGE")
    net_sha = _net_receipt(db, planning, delivery["target_id"], origin=origin,
                           expected_origin=trusted.get("origin"))
    verify_rows(portfolio["view"], orders)
    _require(frozen == digest(trusted) and db.total_changes == writes and db.in_transaction,
             "NET_SOURCE_CHANGED")
    return dict(feature="D00-12", scope="combined_source_readback", delivery=delivery, net_sha256=net_sha,
                manifests=index, strategies=traces, current_orders=orders, carried_orders=carried,
                missing_prior_admissions=sorted(carried), inputs_sha256=digest(trusted),
                execution_eligible=False, business="unverified")
