"""Order-specific projections for immutable Portal snapshots. No journal writes."""
from domains.control.contracts import _require, _time, digest

SOURCE_KEYS = ("decision_run_id", "target_id", "decision_sha256", "order_sha256")
STRATEGY_KEYS = ("origin_strategy_id", "route", "strategy_target_sha256",
                 "strategy_receipt_sha256", "order_report_sha256")
TRACE_KEYS = STRATEGY_KEYS + ("score_sha256", "judgment_sha256")
MISSING = "ORDER_DECISION_NOT_VERIFIED"


def decision_fields(order, decision):
    """Bind exactly one original order even if several decisions used the same security."""
    key = order["order_id"]
    bindings = [x for x in decision["bindings"] if x["order_id"] == key]
    _require(decision["decision"] == "allow" and decision["execution_eligible"] is False
             and all(order[k] == decision[k] for k in
                     ("account_id", "mode", "currency", "run_id", "position_id", "account_version"))
             and len(bindings) == 1 and bindings[0]["order_sha256"] == digest(order)
             and bindings[0]["target_id"] == order["target_id"], "DISPLAY_ORDER_DECISION")
    return dict(decision_run_id=order["run_id"], target_id=order["target_id"],
                decision_sha256=digest(decision), order_sha256=digest(order))


def _dollars(cents):
    return f"{cents // 100}.{cents % 100:02d}"


def _origin(order, decision, risk, sources):
    info = decision_fields(order, decision)
    if sources is None:
        return info
    sid = order["strategy_id"]
    report = risk["reports"][order["report_ref"]]
    receipt = sources[sid]["receipt"]
    _require(all(order[k] == report[k] for k in ("run_id", "order_id", "account_id",
                                                 "strategy_id", "target_id", "instrument_id"))
             and report["route"] == sources[sid]["proposal"]["inputs"]["plan"]["route"],
             "DISPLAY_ORDER_REPORT")
    info.update(origin_strategy_id=sid, route=report["route"], order_report_sha256=digest(report),
                strategy_target_sha256=receipt["target_sha256"], strategy_receipt_sha256=digest(receipt))
    for field, ref in (("score_sha256", "score_ref"), ("judgment_sha256", "judgment_ref")):
        if report[ref] is not None:
            info[field] = report[ref]
    return info


def execution_rows(inputs, risk, decision, *, prior, sources=None):
    """Build the visible slice from reconciled 03 fills and pinned decisions.

    Prior evidence is indexed by run. Full archive and receipt checks belong
    to verify_history before publication. Missing history never inherits a
    decision from the new run.
    """
    first, last = inputs["audits"][0], inputs["audits"][-1]
    start, end = first["snapshot"], last["snapshot"]
    _require(first["status"] == last["status"] == "reconciled"
             and start["ledger_id"] == end["ledger_id"]
             and end["run_id"] == decision["run_id"] and end["account_id"] == decision["account_id"]
             and end["history_digest"] == digest([inputs["opening"], inputs["events"]]),
             "DISPLAY_LEDGER_WINDOW")
    pending = {k for k, r in start["orders"].items() if r["remaining_qty"]}
    index = {}
    for order in risk["orders"]:
        key = order["order_id"]
        _require(key not in index and key not in start["orders"], "DISPLAY_REUSED_ORDER")
        index[key] = _origin(order, decision, risk, sources)
    _require(index.keys() == end["orders"].keys() - start["orders"].keys(), "DISPLAY_NEW_ORDERS")
    for run, cycle in prior.items():
        approval = cycle["decision"]
        _require(run == approval["run_id"] and run != end["run_id"]
                 and all(approval[k] == end[k] for k in ("mode", "account_id", "currency"))
                 and _time(approval["as_of"]) <= _time(start["as_of"]), "DISPLAY_PRIOR_SCOPE")
        for order in cycle["risk"]["orders"]:
            key = order["order_id"]
            if key not in pending:
                continue
            _require(key not in index, "DISPLAY_REUSED_ORDER")
            info = _origin(order, approval, cycle["risk"], cycle["sources"] if sources is not None else None)
            link = cycle["links"][key]
            _require(link["ledger_id"] == end["ledger_id"]
                     and all(link[k] == info[k] for k in ("decision_sha256", "order_sha256")),
                     "DISPLAY_PRIOR_LINK")
            index[key] = info
    rows = []
    for fill in sorted(end["fills"].values(), key=lambda f: f["seq"]):
        if fill["fill_id"] in start["fills"]:
            continue
        key, seq = fill["order_id"], fill["seq"]
        _require(key in index or key in pending, "DISPLAY_UNKNOWN_ORDER")
        event = inputs["events"][seq - 1]
        _require(event["event_id"] == fill["event_id"] and seq > start["event_upper_seq"],
                 "DISPLAY_EVENT_MISMATCH")
        row = dict(record_id=fill["fill_id"], fill_id=fill["fill_id"], order_id=key, event_seq=seq,
                   event_ledger_id=end["ledger_id"], source_ref=event["source_ref"], source_sha256=digest(event),
                   instrument_id=fill["instrument_id"], side=fill["side"], event_at=fill["occurred_at"],
                   available_at=event["available_at"], quantity=str(fill["qty"]),
                   price=_dollars(fill["price_cents"]), fee=_dollars(fill["fee_cents"]),
                   notional=_dollars(fill["price_cents"] * fill["qty"]))
        if key in index:
            row.update(index[key])
        else:
            row["missing_reason"] = MISSING
        rows.append(row)
    return rows
