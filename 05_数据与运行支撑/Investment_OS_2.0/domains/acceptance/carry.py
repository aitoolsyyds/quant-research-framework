"""Read-only verification of prior decisions behind carried reservations.

The host supplies independent receipts for the original cycles and a separate
status index through the observed events. The ledger window and the earlier
request have different run IDs. An explicit order/decision/event association
is required. No authorization, continuation or ledger writes are produced.
"""
from collections import Counter

from domains.control.contracts import _require, _time, digest
from domains.execution import ledger
from domains.execution.admission import _fields, _pin, select_policy
from domains.execution.pretrade import recheck
from domains.portal.execution import SOURCE_KEYS
from .order_sources import verify_rows
from domains.quant.netting import net_targets
from domains.quant.service import read_prior_net_receipt
from . import net_sources
from .portfolio import _opening, _pending


def _before(cycle, plan, inputs):
    """Replay the prefix visible when the original account revision was taken."""
    planning, risk = cycle["planning"], cycle["risk"]
    account, config = risk["account"], cycle["config"]
    seq = account["version"] - 1
    first = inputs["audits"][0]["snapshot"]
    _require(0 <= seq < first["event_upper_seq"], "PRIOR_ACCOUNT_VERSION")
    cutoff = cycle["authority"]["as_of"]
    events = inputs["events"][:seq]
    book = ledger.replay(inputs["opening"], events, as_of=cutoff, event_upper_seq=seq)
    _require(book["ledger_id"] == first["ledger_id"] and _time(cutoff) >= _time(inputs["opening"]["as_of"])
             and _time(cutoff) <= _time(planning["account"]["available_at"])
             and _time(inputs["events"][seq]["occurred_at"]) >= _time(account["as_of"]),
             "PRIOR_ACCOUNT_TIME")
    _require(all(config[k] == account[k] for k in ("account_id", "currency", "mode"))
             and config["config_id"] == planning["request"]["policy_ref"]
             and config["status"] == "effective", "PRIOR_CONFIG")
    receipt = ledger.reconcile(inputs["opening"], events, snapshot=book, authority=cycle["authority"],
        marks=cycle["marks"], checked_at=planning["account"]["available_at"],
        trusted=dict(history_digest=digest([inputs["opening"], events]),
                     authority_digest=digest(cycle["authority"]), marks_digest=digest(cycle["marks"])))
    _require(receipt["status"] == "reconciled", "PRIOR_STATEMENT_CONFLICT")
    _opening(planning, plan, risk, receipt, dict(config=config))
    net_sources._books(cycle, cycle["sources"])
    return book, _pending(book, risk, planning)


def _reserve(cycle, order, event, ledger_id):
    key = order["order_id"]
    decision, risk = cycle["decision"], cycle["risk"]
    link = cycle["links"][key]
    _require(link == dict(ledger_id=ledger_id, event_id=event["event_id"], reserve_sha256=digest(event),
                          order_sha256=digest(order), decision_sha256=digest(decision)), "PRIOR_BINDING")
    expected = {k: order[k] for k in ("order_id", "instrument_id", "side", "qty", "fee_cents")}
    expected.update(price_cents=order["limit_price_cents"], demands={order["strategy_id"]: order["qty"]})
    _require(digest(expected) == digest(event["payload"]), "PRIOR_RESERVATION_TERMS")
    _require(_time(event["occurred_at"]) >= _time(order["earliest_execution_at"]), "PRIOR_RESERVATION_TIME")
    review = recheck(decision, **dict(risk, as_of=event["occurred_at"],
                     trusted=dict(risk["trusted"], decision=link["decision_sha256"])))
    _require(review["decision"] == "allow", "PRIOR_RISK:" + review["reason"])


def _net_orders(run, cycle, inputs, plan):
    risk = cycle["risk"]
    book, demand = _before(cycle, plan, inputs)
    req = plan["request"]
    opening = inputs["audits"][0]["snapshot"]
    events = inputs["events"][book["event_upper_seq"]:opening["event_upper_seq"]]
    orders = {o["order_id"]: o for o in risk["orders"]}
    _require(orders and len(orders) == len(risk["orders"]) and cycle["links"].keys() == orders.keys()
             and {o["report_ref"] for o in orders.values()} == risk["reports"].keys(), "PRIOR_COVERAGE")
    _require(len(events) >= len(orders) and all(e["kind"] == "reserve" for e in events[:len(orders)])
             and {e["payload"]["order_id"] for e in events[:len(orders)]} == orders.keys(),
             "PRIOR_RESERVATION_GAP")
    net = Counter()
    for event in events[:len(orders)]:
        key = event["payload"]["order_id"]
        order = orders[key]
        sid, symbol = order["strategy_id"], order["instrument_id"]
        _require(order["run_id"] == run and order["target_id"] == plan["target_id"]
                 and order["config_id"] == req["policy_ref"]
                 and _time(order["decision_at"]) == _time(req["decision_at"])
                 and _time(order["earliest_execution_at"]) >= _time(req["earliest_execution_at"])
                 and _time(order["valid_until"]) <= _time(plan["expires_at"]), "PRIOR_ORDER_SCOPE")
        _reserve(cycle, order, event, opening["ledger_id"])
        qty = order["qty"] if order["side"] == "BUY" else -order["qty"]
        demand[sid, symbol] += qty
        net[symbol] += qty
    positions = plan["account_target"]["positions"]
    _require(net.keys() <= positions.keys() and all(net[k] == p["uncovered_change"]
             for k, p in positions.items()), "PRIOR_NET_QUANTITY")
    for (sid, symbol), shares in demand.items():
        pos = plan["strategies"][sid]["positions"].get(symbol)
        _require(pos is not None and min(0, pos["target"] - pos["actual"]) <= shares
                 <= max(0, pos["target"] - pos["actual"]), "PRIOR_STRATEGY_QUANTITY")
    return orders

def _until(order, row, status, portfolio, cycle, now):
    """Check a carried order up to its last fill, or the statement if still open."""
    key, sid = order["order_id"], order["strategy_id"]
    risk = portfolio["risk"]
    end = portfolio["inputs"]["audits"][-1]["snapshot"]
    after = end["orders"][key]
    before = portfolio["inputs"]["audits"][0]["snapshot"]["orders"][key]
    link = cycle["links"][key]
    source = next(e for e in portfolio["inputs"]["events"] if e["event_id"] == link["event_id"])
    _require(source["source_ref"] == before["source_ref"] == after["source_ref"]
             and all(before[k] == order[k] for k in ("instrument_id", "qty", "side", "fee_cents"))
             and before["demands"] == {sid: order["qty"]}
             and before["price_cents"] == order["limit_price_cents"], "CARRY_IDENTITY")
    _require(_time(source["available_at"]) <= _time(row["available_at"])
             and _time(order["valid_until"]) == _time(row["expires_at"]), "CARRY_WINDOW")
    times = [risk["as_of"]]
    times.extend(f["occurred_at"] for f in end["fills"].values() if f["order_id"] == key)
    if after["remaining_qty"]:
        times.append(end["as_of"])
    through = max(times, key=_time)
    check = _time(through)
    _fields(status, "order_sha256 checked_through withdrawn_at", exact=True)
    _require(status["order_sha256"] == digest(order)
             and check <= _time(status["checked_through"]) <= _time(now), "CARRY_STATUS_SCOPE")
    withdrawn = status["withdrawn_at"]
    if withdrawn is not None:
        _require(_time(withdrawn) <= _time(status["checked_through"]), "CARRY_STATUS_CLOCK")
        _require(check < _time(withdrawn), "CARRY_WITHDRAWN")
    policy = select_policy(risk["policies"], account=risk["account"], strategy_id=sid, as_of=through,
                           trusted=risk["trusted"])
    _require(digest(policy) == cycle["risk"]["trusted"]["policies"][sid], "CARRY_POLICY_CHANGED")
    report = cycle["risk"]["reports"][order["report_ref"]]
    deadlines = [order["valid_until"], report["valid_until"]]
    deadlines.extend(cycle["risk"]["trusted"]["active_refs"][ref]
                     for ref in (report["score_ref"], report["judgment_ref"]) if ref is not None)
    _require(all(check < _time(t) for t in deadlines), "CARRY_EVIDENCE_EXPIRED")
    return through


def _cycle(db, portfolio, run, cycle, pending, statuses, host, now, expected_cycle):
    _fields(cycle, "planning risk decision sources batches links config authority marks origin", exact=True)
    planning = cycle["planning"]
    req = planning["request"]
    _require(run == req["request_id"] and run != portfolio["planning"]["request"]["request_id"]
             and _time(req["decision_at"]) < _time(portfolio["planning"]["request"]["decision_at"]),
             "PRIOR_RUN")
    plan = net_targets(**planning)
    _require(plan["status"] == "ok", "PRIOR_TARGET")
    original, receipt = read_prior_net_receipt(db, run, cycle, expected_cycle=expected_cycle)
    _require(original == plan, "NET_RECEIPT_CONFLICT")
    sources = cycle["sources"]
    _require(sources.keys() == plan["strategies"].keys(), "PRIOR_STRATEGY_COVERAGE")
    orders = _net_orders(run, cycle, portfolio["inputs"], plan)
    keys = orders.keys() & pending.keys()
    _require(keys and keys <= statuses.keys(), "CARRY_STATUS_REQUIRED")
    clocks = {k: _until(orders[k], pending[k], statuses[k], portfolio, cycle, now) for k in keys}
    checkpoint = max(clocks.values(), key=_time)
    index = net_sources._manifests(cycle["batches"], sources)
    traces, legs = {}, {}
    for row in planning["strategies"]:
        sid = row["strategy_id"]
        legs[sid], traces[sid] = net_sources._strategy(db, planning, row, sources[sid], index, host,
                                                       checkpoint, now)
    net_sources.verify_research(db, sources, cycle["risk"], now)
    links = net_sources._orders(cycle, sources, legs, traces)
    return {k: dict(links[k], run_id=run, order_id=k, net_sha256=receipt, checked_through=clocks[k],
                    link=cycle["links"][k], status_sha256=digest(statuses[k])) for k in sorted(keys)}


def verify_history(db, current, prior, statuses, *, trusted, host, now):
    """Join independently archived cycles. Preserve gaps without treating them as authorizations."""
    frozen, writes = digest(trusted), db.total_changes
    result = net_sources.verify_net_sources(db, **current, trusted=trusted["current"], host=host, now=now)
    _require(type(prior) is dict and type(statuses) is dict and type(trusted.get("prior")) is dict
             and prior.keys() == trusted["prior"].keys(), "PRIOR_INDEX")
    _pin(trusted, "statuses", statuses)
    portfolio = current["portfolio"]
    pending = {o["order_id"]: o for o in portfolio["risk"]["account"]["pending"]}
    verified, batches = {}, dict(current["batches"])
    for run, cycle in prior.items():
        _pin(trusted, "prior", cycle, run)
        rows = _cycle(db, portfolio, run, cycle, pending, statuses, host, now, trusted["prior"][run])
        _require(not (rows.keys() & verified.keys()), "DUPLICATE_CARRY_SOURCE")
        for key, source in cycle["batches"].items():
            _require(digest(batches.setdefault(key, source)) == digest(source), "BATCH_ID_REUSED")
        verified.update(rows)
    _require(verified.keys() == statuses.keys(), "EXTRA_CARRY_STATUS")
    missing = sorted(pending.keys() - verified.keys())
    verify_rows(portfolio["view"], verified, absent=missing)
    for row in portfolio["view"]["pages"].get("execution", []):
        key = row["order_id"]
        if key in verified:
            trace = verified[key]
            expected = dict(decision_run_id=trace["run_id"], target_id=trace["target_id"],
                            decision_sha256=trace["link"]["decision_sha256"],
                            order_sha256=trace["link"]["order_sha256"])
            _require(all(row.get(k) == expected[k] for k in SOURCE_KEYS), "DISPLAY_PRIOR_DECISION")
    for key in verified:
        result["carried_orders"][key]["original_admission"] = "matched_records"
    _require(frozen == digest(trusted) and db.total_changes == writes and db.in_transaction,
             "NET_SOURCE_CHANGED")
    return dict(result, scope="combined_order_history", prior_orders=verified,
                missing_prior_admissions=missing, history_status="partial" if missing else "matched_records",
                open_for_review=sorted(result["delivery"]["open_orders"]), inputs_sha256=digest(trusted),
                business="unverified", execution_eligible=False)
