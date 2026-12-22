"""D00-12. Compare a later 03 statement to a sealed portfolio without rewriting 04."""
from collections import Counter
from copy import deepcopy

from domains.control.contracts import _require, _time, digest
from domains.execution.admission import _fields, _pin, _units
from domains.execution.ledger import reconcile, replay
from .portfolio import verify_portfolio


def _fee_change(heads, row, virtual, expected_due):
    p = row["payload"]
    old = heads.pop(p["replaces_id"], None)
    _require(old and old["kind"] == "fill" and len(old["allocations"]) == 1,
             "SEPARATE_REVISION_REVIEW")
    payload = p["replacement"]
    delta = _units(payload["fee_cents"]) - old["payload"]["fee_cents"]
    _require(delta and digest(dict(old["payload"], fee_cents=payload["fee_cents"])) == digest(payload),
             "NON_FEE_REVISION")
    if payload["side"] == "SELL":
        due = expected_due.get("fill:" + payload["fill_id"])
        gross = payload["qty"] * payload["price_cents"]
        _require(due and due["due_at"] == payload["settle_at"]
                 and due["amount_cents"] == gross - old["payload"]["fee_cents"],
                 "SEPARATE_REVISION_REVIEW")
        due["amount_cents"] = gross - payload["fee_cents"]
    sid = old["allocations"][0]["strategy_id"]
    virtual[sid]["fees_cents"] += delta
    virtual[sid]["cash_cents"] -= delta
    heads[row["event_id"]] = dict(old, payload=payload)
    return delta


def _action(action, virtual, expected_due):
    kind, key, terms = action["action_type"], action["instrument_id"], action["terms"]
    _require(action["status"] == "applied" and kind in ("split", "dividend"), "ACTION_REVIEW")
    names = "numerator denominator" if kind == "split" else "per_share_cents pay_at"
    _fields(terms, names, exact=True)
    before = after = amount = 0
    for wallet in virtual.values():
        holdings = wallet["positions"]
        count = holdings.get(key, 0)
        before += count
        if kind == "split" and count:
            holdings[key], remainder = divmod(count * terms["numerator"], terms["denominator"])
            _require(remainder == 0, "FRACTIONAL_STRATEGY_REVIEW")
        elif kind == "dividend":
            credit = count * terms["per_share_cents"]
            amount += credit
            wallet["cash_cents"] += credit
        after += holdings.get(key, 0)
    _require(before == action["before_qty"] and after == action["after_qty"]
             and amount == action["cash_change_cents"], "ACTION_TOTAL_CONFLICT")
    if amount:
        expected_due["action:" + action["action_id"]] = dict(amount_cents=amount, due_at=terms["pay_at"])
    return amount


def _notices(rows, notices, prior):
    ids = {r["event_id"] for r in rows}
    _require(type(notices) is dict and ids == notices.keys() and len(rows) == len(ids),
             "NOTICE_COVERAGE")
    for row in rows:
        notice = notices[row["event_id"]]
        _fields(notice, "ledger_id report_id source_ref source_version event_sha256 status "
                        "published_at available_at read_at withdrawn_at", exact=True)
        _require(notice["ledger_id"] == prior["ledger_id"] and notice["report_id"] == prior["report_id"]
                 and notice["source_ref"] == row["source_ref"] and notice["source_version"] == row["source_version"]
                 and notice["event_sha256"] == digest(row) and notice["status"] == "verified", "NOTICE_BINDING")
        _require(_time(row["published_at"]) == _time(notice["published_at"])
                 <= _time(notice["available_at"]) == _time(row["available_at"])
                 <= _time(notice["read_at"]) <= _time(row["read_at"])
                 and notice["withdrawn_at"] is None, "NOTICE_TIME")


def verify_adjustments(original, followup, *, trusted, now):
    """Independently pin the original bundle, extension, notices, statement and raw marks.

    Only whole-share splits, dividend entitlements and single-owner fill fee
    revisions between two closed cuts are eligible. No new trading or settlement.
    A new valuation/report remains mandatory regardless of the NAV difference.
    """
    _fields(followup, "report_id history_digest as_of checked_at rows authority marks notices", exact=True)
    for key in ("rows", "authority", "marks", "notices", "followup"):
        _pin(trusted, key, followup if key == "followup" else followup[key])
    prior = verify_portfolio(**original, trusted=trusted["prior"], now=now)
    source = original["inputs"]
    first = source["audits"][-1]["snapshot"]
    _require(followup["report_id"] == prior["report_id"] and followup["history_digest"] == first["history_digest"]
             and not prior["open_orders"] and not first["pending"] and not first["unknown_orders"]
             and not any(a["status"] != "applied" for a in first["actions"].values()), "PRIOR_CUT")
    tail = followup["rows"]
    cut, check = followup["as_of"], followup["checked_at"]
    _require(type(tail) is list and tail and _time(first["as_of"]) < _time(cut) <= _time(check) <= _time(now),
             "FOLLOWUP_TIME")
    _notices(tail, followup["notices"], prior)
    for row in tail:
        _require(row["kind"] in ("action", "correction") and
                 _time(original["view"]["published_at"]) < _time(row["occurred_at"]), "NOT_LATER_ADJUSTMENT")
        if row["kind"] == "action":
            _require(row["payload"].get("policy_ref") == first["config_id"], "ACTION_POLICY")
    history = source["events"] + tail
    opening = source["opening"]
    last = replay(opening, history, as_of=cut, event_upper_seq=len(history))
    statement = followup["authority"]
    _require(statement["source_ref"] != source["audits"][-1]["authority_ref"]
             and statement["source_ref"] not in {r["source_ref"] for r in history + followup["marks"]},
             "STATEMENT_SOURCE_REUSE")
    audit = reconcile(opening, history, snapshot=last, authority=statement, marks=followup["marks"],
                      checked_at=check, trusted=dict(history_digest=digest([opening, history]),
                      marks_digest=trusted["marks"], authority_digest=trusted["authority"]))
    _require(audit["status"] == "reconciled" and not audit["differences"]
             and last["ledger_id"] == first["ledger_id"], "FOLLOWUP_NOT_RECONCILED")
    virtual = {s: dict(cash_cents=b["cash_cents"], fees_cents=b["fees_cents"],
                       positions={k: r["actual"] for k, r in b["positions"].items() if r["actual"]})
               for s, b in prior["strategies"].items()}
    heads = {f["event_id"]: dict(source["events"][f["seq"]-1], allocations=f["allocations"])
             for k, f in first["fills"].items() if k in prior["fill_ids"]}
    fees = 0
    expected_due = deepcopy(first["unsettled"])
    for row in tail:
        if row["kind"] == "correction":
            fees += _fee_change(heads, row, virtual, expected_due)
    actions = [a for k, a in last["actions"].items() if k not in first["actions"]]
    posting = {r["event_id"]: r["seq"] for r in tail}
    actions.sort(key=lambda a: (_time(a["effective_at"]), posting[a["event_id"]]))
    _require({a["action_id"] for a in actions} ==
             {r["payload"]["action_id"] for r in tail if r["kind"] == "action"}, "STALE_ACTION")
    cash = sum(_action(a, virtual, expected_due) for a in actions)
    quantities = Counter()
    for owner in virtual.values():
        quantities.update(owner["positions"])
    _require(dict(quantities) == {k: x["qty"] for k, x in last["positions"].items()}
             and first["positions"].keys() == last["positions"].keys()
             and all(p["cost_cents"] == last["positions"][k]["cost_cents"] for k, p in first["positions"].items())
             and sum(w["cash_cents"] for w in virtual.values()) == last["cash_cents"] == first["cash_cents"]+cash-fees
             and sum(w["fees_cents"] for w in virtual.values()) == prior["fees_cents"]+fees
             and last["fees_cents"] == first["fees_cents"]+fees and expected_due == last["unsettled"]
             and last["external_flow_cents"] == first["external_flow_cents"], "FOLLOWUP_TOTAL_CONFLICT")
    return dict(feature="D00-12", scope="later_statement", prior_report_id=prior["report_id"],
                prior_report_sha256=prior["report_sha256"], prior_history_sha256=first["history_digest"],
                history_sha256=last["history_digest"], ledger_id=last["ledger_id"], checked_at=check,
                event_upper_seq=last["event_upper_seq"], audit_sha256=audit["digest"],
                sources_sha256=digest(trusted), nav_cents=audit["nav_cents"], nav_change_cents=audit["nav_cents"]-prior["nav_cents"],
                fee_delta_cents=fees, dividend_cents=cash, virtual=virtual, positions=dict(quantities),
                cash_cents=last["cash_cents"], unsettled_cents=last["unsettled_cents"],
                action_ids=[a["action_id"] for a in actions],
                revision_ids=[r["event_id"] for r in tail if r["kind"] == "correction"],
                requires_new_report=True, prior_gaps=prior["gaps"], business="unverified", execution_eligible=False)
