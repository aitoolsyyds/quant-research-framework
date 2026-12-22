"""Read-only D00-12 cross-check of one combined decision, including multiple symbols.

The host pins planning (02 inputs), risk (03 pretrade inputs), decision (03
receipt), attribution (03 posted slice consumed by 02), inputs (04 sources),
report and view independently. No pin is an authorization. The four 04 chain
links carry source_sha256 for the bound 01/02 reports, target_id, signed-off
risk receipt and full 03 history respectively. Clocks refer to the original
decision window, never to wall time. A successful replay cannot submit work.
"""
from collections import Counter
from decimal import Decimal

from domains.control.contracts import _require, _time, digest
from domains.execution.admission import _fields, _pin
from domains.execution.pretrade import assess_plan, recheck
from domains.portal.workspace import Workspace
from domains.portal.execution import SOURCE_KEYS, decision_fields
from domains.quant.netting import net_targets, reconcile_attribution
from .readback import _number, _published_rows, verify_delivery
from . import limits


def _opening(planning, plan, risk, first, view):
    book = first["snapshot"]
    request, account = planning["request"], planning["account"]
    before, config = risk["account"], view["config"]
    _require(set(book["strategy_ids"]) == set(before["strategy_ids"]) == plan["strategies"].keys()
             and book["position_id"] == before["position_id"]
             and book["account_version"] == before["version"]
             and request["snapshot_id"] == before["source_ref"]
             and request["policy_ref"] == book["config_id"]
             and all(book[k] == request[k] == before[k] for k in ("account_id", "currency", "mode")),
             "OPENING_BINDING")
    _require(_time(first["checked_at"]) <= _time(account["available_at"])
             and _time(config["effective_at"]) <= _time(request["decision_at"])
             and (config.get("expires_at") is None
                  or _time(request["decision_at"]) < _time(config["expires_at"])), "OPENING_TIME")
    dollars, cents = divmod(plan["portal_limit_cents"], 100)
    _require(Decimal(config["budget"]) == Decimal(f"{dollars}.{cents:02d}"),
             "PORTAL_BUDGET_CONFLICT")
    _require(all(book[k] == before[k] for k in ("cash_cents", "settled_cents", "unsettled_cents",
                 "available_cents", "frozen_cents"))
             and all(book[k] == account[k] for k in ("cash_cents", "frozen_cents"))
             and plan["nav_cents"] == first["nav_cents"], "OPENING_BALANCE")
    for mark in first["marks"]:
        _require(account["prices_cents"].get(mark["instrument_id"]) == mark["price_cents"],
                 "OPENING_MARK")
    actual = {(sid, i): qty for i, lot in book["positions"].items()
              for sid, qty in lot["by_strategy"].items()}
    planned = {(sid, i): leg["actual"] for sid, strategy in plan["strategies"].items()
               for i, leg in strategy["positions"].items() if leg["actual"]}
    measured = {(p["strategy_id"], p["instrument_id"]): p["qty"] for p in before["positions"]}
    _require(actual == planned == measured, "OPENING_OWNERSHIP")


def _pending(book, risk, planning):
    working = {k: o for k, o in book["orders"].items() if o["remaining_qty"]}
    risk_rows = {o["order_id"]: o for o in risk["account"]["pending"]}
    pending = {o["order_id"]: o for o in planning["account"]["pending"]}
    _require(len(risk_rows) == len(risk["account"]["pending"])
             and risk_rows.keys() == pending.keys() == working.keys(), "PENDING_COVERAGE")
    demand = Counter()
    for key, order in working.items():
        row, prior = risk_rows[key], pending[key]
        sign = 1 if order["side"] == "BUY" else -1
        reserved = order["price_cents"] * order["remaining_qty"] + order["remaining_fee_cents"]
        _require(all(order[k] == row[k] == prior[k] for k in ("side", "instrument_id", "status"))
                 and all(order[k] == row[k] for k in ("remaining", "remaining_qty", "price_cents",
                                                        "remaining_fee_cents"))
                 and row["remaining_qty"] == prior["remaining"]
                 and _time(row["expires_at"]) == _time(prior["expires_at"])
                 and prior["reserved_cents"] == (reserved if sign == 1 else 0), "PENDING_CONFLICT")
        for sid, qty in order["remaining"].items():
            demand[sid, order["instrument_id"]] += sign * qty
    return demand


def _orders(planning, plan, risk, decision, start, end, events):
    request = plan["request"]
    orders = {o["order_id"]: o for o in risk["orders"]}
    positions = plan["account_target"]["positions"]
    demand = _pending(start, risk, planning)
    net = Counter()
    for order in orders.values():
        sid, i = order["strategy_id"], order["instrument_id"]
        _require(order["run_id"] == start["run_id"] and order["target_id"] == plan["target_id"]
                 and order["config_id"] == request["policy_ref"]
                 and i in positions and i in plan["strategies"][sid]["positions"]
                 and _time(order["decision_at"]) == _time(request["decision_at"])
                 and _time(order["earliest_execution_at"]) >= _time(request["earliest_execution_at"])
                 and _time(order["valid_until"]) <= _time(plan["expires_at"]), "ORDER_TARGET_CONFLICT")
        delta = order["qty"] if order["side"] == "BUY" else -order["qty"]
        demand[sid, i] += delta
        net[i] += delta
    _require(all(net[i] == row["uncovered_change"] for i, row in positions.items()), "NET_ORDER_CONFLICT")
    for (sid, i), qty in demand.items():
        leg = plan["strategies"][sid]["positions"].get(i)
        _require(leg is not None and min(0, leg["target"] - leg["actual"]) <= qty
                 <= max(0, leg["target"] - leg["actual"]), "STRATEGY_ORDER_CONFLICT")
    _require(end["orders"].keys() - start["orders"].keys() == orders.keys(), "RESERVATION_COVERAGE")
    checked_times = set()
    for row in events[start["event_upper_seq"]:]:
        _require(row["kind"] in ("reserve", "fill", "cancel", "reject", "settle"),
                 "SEPARATE_EVENT_REVIEW_REQUIRED")
        if row["kind"] != "reserve":
            continue
        order = orders[row["payload"]["order_id"]]
        expected = {k: order[k] for k in ("order_id", "instrument_id", "side", "fee_cents", "qty")}
        expected.update(price_cents=order["limit_price_cents"], demands={order["strategy_id"]: order["qty"]})
        _require(digest(row["payload"]) == digest(expected), "RESERVATION_TERMS")
        when = row["occurred_at"]
        if when not in checked_times:
            args = dict(risk, as_of=when, trusted=dict(risk["trusted"], decision=digest(decision)))
            result = recheck(decision, **args)
            _require(result["decision"] == "allow", "RESERVATION_RISK:" + result["reason"])
            checked_times.add(when)
    return orders


def _posted(start, end, events, orders, risk):
    """Use canonical 03 fills. A repeated transport event must never count twice."""
    pending = {r["order_id"]: r for r in risk["account"]["pending"]}
    result = []
    for fill in sorted(end["fills"].values(), key=lambda f: f["seq"]):
        if fill["fill_id"] in start["fills"]:
            continue
        key = fill["order_id"]
        deadline = orders[key]["valid_until"] if key in orders else pending[key]["expires_at"]
        _require(_time(fill["occurred_at"]) < _time(deadline), "EXPIRED_FILL")
        item = {k: fill[k] for k in ("seq", "event_id", "instrument_id", "occurred_at", "price_cents",
                                      "side", "fill_id", "fee_cents")}
        splits = [dict(strategy_id=x["strategy_id"], quantity=x["qty"], fee_cents=x["fee_cents"])
                  for x in fill["allocations"]]
        item.update(available_at=events[fill["seq"] - 1]["available_at"], allocations=splits,
                    version=fill["revision"], quantity=fill["qty"], kind="fill", status="posted")
        result.append(item)
    return result


def _transfers(plan, inputs, end, rows, virtual, proofs, trusted):
    """A separate virtual journal after the final physical posting, never a new fill."""
    if not rows:
        _require(virtual == [] and proofs is None and "transfer_proofs" not in trusted,
                 "UNMATCHED_TRANSFER")
        return
    _require(type(proofs) is dict and len(rows) == len(proofs)
             and proofs.keys() == {x["event_id"] for x in rows}, "TRANSFER_PROOFS_REQUIRED")
    _pin(trusted, "transfer_proofs", proofs)
    _require(not any(o["remaining_qty"] for o in end["orders"].values())
             and not end["pending"] and not end["unknown_orders"], "TRANSFER_PENDING_REVIEW")
    seq = end["event_upper_seq"]
    earliest = max((_time(e[k]) for e in inputs["events"] for k in ("occurred_at", "read_at")),
                   default=_time(inputs["opening"]["as_of"]))
    seen = {e["event_id"] for e in inputs["events"]}
    approvals, expected = set(), []
    for row in rows:
        seq += 1
        key, at = row["event_id"], _time(row["occurred_at"])
        _require(key not in seen and row["seq"] == seq and earliest <= at <= _time(end["as_of"])
                 and _time(row["available_at"]) <= _time(end["as_of"]), "TRANSFER_CUT")
        seen.add(key)
        pair = proofs[key]
        _fields(pair, "approval valuation", exact=True)
        grant, mark = pair["approval"], pair["valuation"]
        common = ("source_ref source_version account_id currency mode run_id ledger_id policy_ref "
                  "published_at available_at read_at expires_at withdrawn_at status")
        _fields(grant, common + " target_id rule_ref terms_sha256 valuation_sha256", exact=True)
        _fields(mark, common + " instrument_id as_of price_cents price_basis", exact=True)
        for p in (grant, mark):
            _require(all(p[k] == end[k] for k in ("account_id", "currency", "mode", "run_id", "ledger_id"))
                     and p["policy_ref"] == end["config_id"] and type(p["source_version"]) is str
                     and p["source_version"].strip(), "TRANSFER_SCOPE")
            _require(_time(p["published_at"]) <= _time(p["available_at"]) <= _time(p["read_at"])
                     <= at < _time(p["expires_at"]) and
                     (p["withdrawn_at"] is None or at < _time(p["withdrawn_at"])), "TRANSFER_PROOF_TIME")
        _require(mark["source_ref"] == row["valuation_ref"] and mark["status"] == "verified"
                 and mark["price_basis"] == "raw" and mark["instrument_id"] == row["instrument_id"]
                 and type(mark["price_cents"]) is int and mark["price_cents"] == row["price_cents"]
                 and _time(mark["as_of"]) <= _time(mark["published_at"])
                 and _time(mark["read_at"]) <= _time(grant["published_at"]), "TRANSFER_VALUATION")
        terms = {k: v for k, v in row.items() if k not in ("available_at", "status", "seq")}
        _require(grant["status"] == "approved" and grant["source_ref"] == row["approval_ref"]
                 and grant["source_ref"] != mark["source_ref"] and grant["source_ref"] not in approvals
                 and grant["rule_ref"] == row["rule_ref"] == plan["transfer_rule_ref"]
                 and grant["target_id"] == plan["target_id"] and grant["terms_sha256"] == digest(terms)
                 and grant["valuation_sha256"] == digest(mark), "TRANSFER_APPROVAL")
        approvals.add(grant["source_ref"])
        item = {k: row[k] for k in ("occurred_at", "from_strategy", "to_strategy", "instrument_id",
                                    "price_cents", "valuation_ref", "approval_ref", "debit_cents", "credit_cents")}
        expected.append(dict(item, transfer_id=key, qty=row["quantity"], after_seq=end["event_upper_seq"]))
    _require(digest(expected) == digest(virtual), "TRANSFER_REPORT_CONFLICT")


def _ownership(plan, attribution, report, inputs, trusted, last, posted, proofs):
    body = inputs["evidence"]["attribution"].get("strategies")
    _require(body and body["allocation_rule_ref"] == plan["allocation_rule"],
             "ALLOCATION_PROOF_REQUIRED")
    events = attribution["events"]
    _require(_time(last["checked_at"]) <= _time(attribution["published_at"])
             and digest(events[:len(posted)]) == digest(posted)
             and all(e["kind"] == "transfer" for e in events[len(posted):]), "POSTED_FILL_CONFLICT")
    result = reconcile_attribution(plan, ledger=attribution, ledger_sha256=trusted["attribution"],
                                   as_of=body["published_at"])
    _require(result["status"] == "reconciled", "UNALLOCATED_FILL")
    end = last["snapshot"]
    _transfers(plan, inputs, end, events[len(posted):], body["transfers"], proofs, trusted)
    positions = {i: row["qty"] for i, row in end["positions"].items()}
    _require({i: n for i, n in result["positions"].items() if n} == positions
             and result["cash_cents"] == end["cash_cents"] and result["fees_cents"] == report["fees_cents"],
             "ACCOUNT_TOTAL_CONFLICT")
    reviewed = report["comparison"]["attribution"]["strategies"]["strategies"]
    for sid, row in result["strategies"].items():
        held = {i: leg["actual"] for i, leg in row["positions"].items() if leg["actual"]}
        _require(body["opening_cash_cents"][sid] == plan["strategies"][sid]["cash_cents"]
                 and reviewed[sid]["positions"] == held and reviewed[sid]["cash_cents"] == row["cash_cents"]
                 and reviewed[sid]["fee_cents"] == row["fees_cents"], "STRATEGY_TOTAL_CONFLICT")
    return result


def verify_portfolio(planning, risk, decision, attribution, inputs, report, view, *, trusted, now,
                     transfer_proofs=None):
    """Rebuild a combined 02 → 03 → 04 → Portal delivery from independent pins.

    Accept whole-share reservations per strategy, including orders carried
    into the window, partial fills and explicit terminal records. Corrections,
    other economic movements and intraperiod reallocations require separate
    review. End transfers require independently pinned approvals and marks.
    Missing benchmarks, metrics and other limitations survive readback.
    """
    for k, row in (("planning", planning), ("risk", risk), ("decision", decision),
                   ("attribution", attribution)):
        _pin(trusted, k, row)
    delivery = verify_delivery(inputs, report, view, trusted=trusted, now=now)
    plan = net_targets(**planning)
    _require(plan["status"] == "ok", "TARGET_CONFLICT")
    _require(decision.get("decision") == "allow" and digest(assess_plan(**risk)) == trusted["decision"],
             "RISK_DECISION_CONFLICT")
    first, last = inputs["audits"][0], inputs["audits"][-1]
    _require(first and last and not report["valuation"]["excluded"], "INCOMPLETE_WINDOW")
    start, end = first["snapshot"], last["snapshot"]
    _opening(planning, plan, risk, first, view)
    chain = report["comparison"]["chain"]
    _fields(chain, "score target risk execution", exact=True)
    pins = dict(score=digest(risk["reports"]), target=plan["target_id"], risk=trusted["decision"],
                execution=end["history_digest"])
    for name, expected in pins.items():
        node = chain[name]
        _require(node["status"] == "sealed" and node.get("source_sha256") == expected,
                 "CHAIN_SOURCE_CONFLICT:" + name)
    _require(set(risk["reports"]) == {o["report_ref"] for o in risk["orders"]}, "REPORT_COVERAGE")
    _require(_time(chain["target"]["available_at"]) == _time(plan["request"]["decision_at"])
             and _time(chain["risk"]["available_at"]) == _time(decision["as_of"])
             and _time(chain["execution"]["available_at"]) >= _time(last["checked_at"])
             and all(_time(r["received_at"]) <= _time(chain["score"]["available_at"])
                     for r in risk["reports"].values()), "CHAIN_SOURCE_TIME")
    orders = _orders(planning, plan, risk, decision, start, end, inputs["events"])
    posted = _posted(start, end, inputs["events"], orders, risk)
    result = _ownership(plan, attribution, report, inputs, trusted, last, posted, transfer_proofs)
    model = Workspace(view, run_id=report["run_id"], account_id=end["account_id"],
                      expected_sha256=trusted["view"], permissions={"read"}, now=now)
    targets = plan["account_target"]["positions"]
    for key, item in _published_rows(model, view, "portfolio", "instrument_id", targets).items():
        _require(item.get("target_id") == plan["target_id"], "DISPLAY_TARGET")
        if "valid_until" in item:
            _require(_time(item["valid_until"]) == _time(plan["expires_at"]), "DISPLAY_VALIDITY")
        _number(item.get("target_qty"), targets[key]["target"])
    for item in model.query("risk")["items"] or []:
        if "valid_until" in item:
            _require(_time(item["valid_until"]) == _time(decision["valid_until"]), "DISPLAY_VALIDITY")
        _require(item.get("target_id") == plan["target_id"] and item.get("decision") == decision["decision"]
                 and item.get("receipt_sha256") == trusted["decision"], "DISPLAY_RISK")
    limits.verify_display(view, *limits.selected(risk, view["config"], plan["request"]["decision_at"],
                                                 inputs["events"]))
    # Check the original rows too. A hidden legacy target must not conceal a bad join.
    for item in view["pages"].get("execution", []):
        key = item["order_id"]
        if key in orders:
            expected = decision_fields(orders[key], decision)
            _require(all(item[k] == expected[k] for k in SOURCE_KEYS if k in item), "DISPLAY_EXECUTION_TARGET")
        else:
            _require(key in plan["pending_ids"] and item.get("target_id") != plan["target_id"]
                     and item.get("decision_run_id") != decision["run_id"], "DISPLAY_CARRIED_AS_CURRENT")
        if "source_sha256" in item:
            event = inputs["events"][item["event_seq"] - 1]
            _require(item["source_sha256"] == digest(event) and item["source_ref"] == event["source_ref"],
                     "DISPLAY_FILL_SOURCE")
    pages = {k: model.query(k) for k in ("overview", "portfolio", "risk", "execution", "holdings", "performance")}
    return dict(delivery, feature="D00-12", run_id=end["run_id"], ledger_id=end["ledger_id"],
                scope="combined_readback", target_id=plan["target_id"], sources=pins,
                page_status={k: p["status"] for k, p in pages.items()},
                page_gaps={k: p["gaps"] for k, p in pages.items() if p["gaps"]},
                pending_review=list(plan["pending_review"]),
                evidence_by_order={b["order_id"]: {k: b[k] for k in
                    ("route", "policy_sha256", "report_sha256", "judgment_ref", "score_ref")}
                    for b in decision["bindings"]},
                bundle_sha256=digest(trusted), order_ids=sorted(orders),
                carried_order_ids=plan["pending_ids"], open_orders=dict(last["open_orders"]),
                frozen_cents=end["frozen_cents"], unsettled_cents=end["unsettled_cents"],
                available_cents=end["available_cents"],
                transfer_ids=[x["event_id"] for x in attribution["events"][len(posted):]],
                fill_ids=[f["fill_id"] for f in posted], cash_cents=result["cash_cents"],
                positions=result["positions"], strategies=result["strategies"])


def audit_portfolio(bundle, *, trusted, now):
    """Report the exact audit boundary when earlier records are missing or disagree.

    A verified statement-to-screen match can survive an upstream failure.
    It must never upgrade a conflicting decision or an unverified source.
    """
    _time(now)
    _require(type(bundle) is dict and type(trusted) is dict, "BUNDLE_AND_PINS_REQUIRED")
    required = ("planning", "risk", "decision", "attribution", "inputs", "report", "view")
    if "transfer_proofs" in bundle or "transfer_proofs" in trusted:
        required += ("transfer_proofs",)
    _require(bundle.keys() <= set(required), "UNEXPECTED_SOURCE")
    missing = [k for k in required if bundle.get(k) is None or trusted.get(k) is None]
    result = dict(feature="D00-12", checked_at=now, missing=missing, verified=[], issues=[],
                  status="unverified", execution_eligible=False, business="unverified")
    if missing:
        for name in required:
            if name in missing:
                continue
            try:
                _pin(trusted, name, bundle[name])
            except ValueError as exc:
                result["issues"].append(dict(stage=name, reason=str(exc)))
    else:
        try:
            result["portfolio"] = verify_portfolio(**bundle, trusted=trusted, now=now)
        except (KeyError, TypeError, ValueError) as exc:
            result["issues"].append(dict(stage="portfolio", reason=str(exc)))
        else:
            return dict(result, verified=["delivery", "portfolio"], status="matched_records")
    if not set(missing).intersection(("inputs", "report", "view")):
        try:
            result["delivery"] = verify_delivery(bundle["inputs"], bundle["report"], bundle["view"],
                                                 trusted=trusted, now=now)
        except (KeyError, TypeError, ValueError) as exc:
            result["issues"].append(dict(stage="delivery", reason=str(exc)))
        else:
            result["verified"].append("delivery")
            result["status"] = "partial"
    if result["issues"]:
        result["status"] = "failed"
    return result
