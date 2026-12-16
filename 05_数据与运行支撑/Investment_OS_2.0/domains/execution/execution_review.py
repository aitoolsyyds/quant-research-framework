"""X16–17. Read reconciled records without initiating simulations or trading.

read(period_id) is supplied by a trusted host. The independent, frozen schedule
includes failure slots. In a filled slot the host also pins the original
cost inputs separately from the derived period (cost_inputs_sha256). The only supported accounting unit here is USD cents.
"""
from decimal import Decimal, Context, localcontext

from domains.control.contracts import _fields, _hash, _require, _text, _time, digest
from .orders import _units
from .fills import fill_cost


def _verified(body, label):
    _require(isinstance(body, dict) and body.get("digest") == digest(
        {k:v for k,v in body.items() if k != "digest"}), label)
    return body


def _check_cost_input(book, fill, cost, record):
    """Replay X07 inside the pinned period. Trial statements have no fee model."""
    _units(cost["fee_version"], 1)
    _units(cost["commission_cents"])
    _units(cost["tax_cents"])
    _require(all(type(cost[k]) is int for k in (
        "qty", "price_cents", "fee_cents", "cash_change_cents", "notional_cents",
        "deviation_cents", "slippage_cents")), "COST_INTEGER_CENTS")
    if book["mode"] == "trial":
        _fields(record, ("source_ref", "published_at", "fill_sha256", "cost_sha256"))
        _text(record["source_ref"])
        # The independent statement identifies the booked fill and its complete cost line.
        line = {k: v for k, v in cost.items() if k != "input_sha256"}
        _require(record["fill_sha256"] == digest(fill) and record["cost_sha256"] == digest(line)
                 and digest(record) == cost["input_sha256"]
                 and _time(fill["occurred_at"]) <= _time(record["published_at"]) <= _time(cost["as_of"]),
                 "COST_STATEMENT_CONFLICT")
        return
    _fields(record, ("fill", "policy", "reference"))
    source = record["fill"]
    _require(all(source[k] == book[k] for k in ("account_id", "config_id", "currency", "mode"))
             and all(digest(source[k]) == digest(fill[k]) for k in (
                 "fill_id", "instrument_id", "qty", "price_cents", "side", "price_basis",
                 "fee_ref", "fee_cents", "occurred_at", "source_ref")), "COST_ORIGIN")
    calculated = fill_cost(source, policy=record["policy"], reference=record["reference"],
                           as_of=cost["as_of"])
    _require(digest(calculated) == digest(cost), "COST_RECEIPT_CONFLICT")


def _review(slot, data, as_of):
    _require(data is not None, "MISSING_PERIOD")
    _require(digest(data) == slot["sha256"], "REVISED_PERIOD")
    _require(data["period_id"] == slot["period_id"] and data["strategy_id"] == slot["strategy_id"]
             and data["strategy_version"] == slot["strategy_version"], "OUT_OF_SCOPE")
    _require(_time(data["available_at"]) <= as_of, "UNAVAILABLE")
    for k in ("target_sha256","quote_sha256","risk_sha256","license_sha256","rules_sha256"):
        _hash(data[k])
    for k in ("data_version","policy_id","target_id","run_id"):
        _text(data[k])
    prior = _verified(data["opening_audit"], "OPENING_AUDIT_DIGEST")
    _require(prior["status"] == "reconciled" and not prior["differences"]
             and _time(prior["checked_at"]) <= _time(data["available_at"]), "UNRECONCILED_OPENING")
    start = _verified(prior["snapshot"], "OPENING_DIGEST")
    audit = _verified(data["audit"], "AUDIT_DIGEST")
    _require(audit["status"] == "reconciled" and not audit["differences"], "UNRECONCILED")
    book = _verified(audit["snapshot"], "CLOSING_DIGEST")
    for item in (start,book):
        _require(item["account_id"] == slot["account_id"] and item["mode"] == slot["mode"]
                 and item["currency"] == "USD" and item["run_id"] == data["run_id"]
                 and item["config_id"] == slot["config_id"] and item["status"] == "unreconciled" and item["publisher"] == "03"
                 and slot["strategy_id"] in item["strategy_ids"], "ACCOUNT_MISMATCH")
    _require(_time(start["as_of"]) == _time(slot["start"]) < _time(slot["end"]) == _time(book["as_of"])
             <= _time(audit["checked_at"]) <= _time(data["available_at"]), "CUTOFF_MISMATCH")
    _require((start["event_upper_seq"] != book["event_upper_seq"]
              or start["history_digest"] == book["history_digest"]), "DIVERGENT_HISTORY")
    _require(start["ledger_id"] == book["ledger_id"] and start["event_upper_seq"] <= book["event_upper_seq"]
             and all(book["fills"].get(k) == v for k,v in start["fills"].items()), "REPLAY_REQUIRED")
    summary = {}
    for sid, goal in data["target_qty"].items():
        held = start["positions"].get(sid,{}).get("qty",0)
        actual = book["positions"].get(sid,{}).get("qty",0)
        summary[_text(sid)] = dict(start=held, target=_units(goal), actual=actual, gap=goal-actual)
    _require((start["positions"].keys() | book["positions"].keys()) <= summary.keys(), "MISSING_POSITION")
    _require(type(data["orders"]) is dict and
             data["orders"].keys() == (book["orders"].keys() - start["orders"].keys()), "ORDER_COVERAGE")
    for oid, ref in data["orders"].items():
        row = book["orders"][oid]
        _require(row["instrument_id"] in summary and row["qty"] == _units(ref["qty"],1)
                 and row["instrument_id"] == ref["instrument_id"] and row["side"] == ref["side"]
                 and ref["target_id"] == data["target_id"] and ref["risk_sha256"] == data["risk_sha256"],
                 "ORDER_MISMATCH")
    costs, fees, turnover, deviation, embedded = [],0,0,0,0
    executed = book["fills"].keys() - start["fills"].keys()
    _require(data["costs"].keys() == executed, "FILL_COVERAGE")
    inputs = data.get("fill_cost_inputs", {})
    _require(type(inputs) is dict and inputs.keys() == executed, "COST_EVIDENCE_COVERAGE")
    if executed or "cost_inputs_sha256" in slot:
        _require(slot.get("cost_inputs_sha256") == digest(inputs), "COST_INPUT_REVISION")
    for fid in sorted(executed):
        fill, cost = book["fills"][fid],data["costs"][fid]
        _require(fill["order_id"] in book["orders"] and fill["fill_id"] == fid
                 and fill["status"] == "confirmed" and fill["price_basis"] == "raw", "UNCONFIRMED_FILL")
        _require(all(fill[k] == cost[k] for k in ("fill_id","instrument_id","qty","price_cents",
                 "fee_cents","side","cash_change_cents","fee_ref","occurred_at")), "FILL_MISMATCH")
        _hash(cost["input_sha256"])
        _check_cost_input(book, fill, cost, inputs[fid])
        _require(_time(start["as_of"]) <= _time(fill["occurred_at"]) <= _time(book["as_of"])
                 and _time(fill["occurred_at"]) <= _time(cost["as_of"]) <= _time(data["available_at"]),
                 "FILL_TIME")
        qty = _units(fill["qty"],1)
        amount = _units(fill["price_cents"],1) * qty
        sign = 1 if fill["side"] == "BUY" else -1
        charge = _units(cost["fee_cents"])
        movement = sign * (fill["price_cents"] - _units(cost["reference_price_cents"],1)) * qty
        spread = _units(cost["embedded_spread_cents"])
        _require(cost["currency"] == "USD" and cost["notional_cents"] == amount
                 and cost["cash_change_cents"] == -sign * amount - charge
                 and cost["commission_cents"] + cost["tax_cents"] == charge
                 and movement == cost["deviation_cents"] == spread + cost["slippage_cents"],
                 "COST_MISMATCH")
        fees += charge
        turnover += amount
        deviation += movement
        embedded += spread
        costs.append(dict(fill_id=fid, instrument_id=fill["instrument_id"], notional_cents=amount,
                          fee_cents=charge, commission_cents=cost["commission_cents"],
                          tax_cents=cost["tax_cents"], fee_version=cost["fee_version"],
                          cost_sha256=digest(cost), input_sha256=cost["input_sha256"]))
    _require(book["fees_cents"] - start["fees_cents"] == fees, "FEE_MISMATCH")
    return dict(status="filled" if executed else "no_fill", differences=summary,
                opening=start["digest"],closing=book["digest"],event_upper_seq=book["event_upper_seq"],
                order_count=len(data["orders"]), fees_cents=fees, notional_cents=turnover,
                deviation_cents=deviation, embedded_spread_cents=embedded, slippage_cents=deviation-embedded,
                opening_nav_cents=prior["nav_cents"], nav_cents=audit["nav_cents"], fills=costs)


def review_periods(schedule, *, read, as_of):
    """Require a contiguous account history. A failed slot breaks continuity."""
    at = _time(as_of)
    _require(type(schedule) is list and schedule,"EMPTY_SCHEDULE")
    rows, seen, previous, last_end, identity = [],set(),None,None,None
    for slot in schedule:
        required = "period_id start end account_id mode strategy_id strategy_version config_id sha256".split()
        if type(slot) is dict and "cost_inputs_sha256" in slot:
            required.append("cost_inputs_sha256")
        _fields(slot, required)
        key = _text(slot["period_id"])
        _hash(slot["sha256"])
        _units(slot["strategy_version"],1)
        scope = tuple(_text(slot[k]) for k in ("account_id","mode","strategy_id","config_id"))
        _require(key not in seen and (not rows or identity == scope)
                 and slot["mode"] in ("trial","paper_simulation"), "DUPLICATE_OR_FOREIGN_PERIOD")
        seen.add(key)
        identity = scope
        start, end = _time(slot["start"]), _time(slot["end"])
        _require(start < end and (last_end is None or last_end == start), "NONCONTIGUOUS_SCHEDULE")
        last_end = end
        try:
            result = _review(slot, read(key), at)
            if rows and result["opening"] != previous:
                result["continuous"] = False
                result["reason"] = "BROKEN_CHAIN"
            else:
                result["continuous"] = True
            previous = result["closing"]
        except (KeyError, TypeError, ValueError, OSError) as error:
            result = dict(status="gap",reason=str(error) or type(error).__name__,continuous=False)
            previous = None
        rows.append(dict(slot,**result))
    summary = dict(periods=rows,as_of=as_of,required=len(rows),covered=sum(r["continuous"] for r in rows),
                   complete=all(r["continuous"] for r in rows),execution_eligible=False)
    return dict(summary,digest=digest(summary))


def cost_sensitivity(review, *, periods, scenarios, expected_inputs):
    """Stress observed after-cost P&L. Only incremental costs change the reported net result.

    ADV, turnover, delays and P&L are in cents. Additional rates are one-way
    basis points on filled notional. Delay costs are separately evidenced cash
    deltas. No future labels or modeled execution are derived here.
    """
    _verified(review,"REVIEW_DIGEST")
    _require(expected_inputs == digest([review["digest"],periods,scenarios]),"INPUT_CONFLICT")
    _require(type(scenarios) is list and scenarios and type(periods) is dict,"EMPTY_COST_PLAN")
    _require(periods.keys() <= {r["period_id"] for r in review["periods"]},"FOREIGN_PERIOD")
    names=set()
    for item in scenarios:
        _fields(item, ("name","extra_bps","delay_sessions"))
        _require(_text(item["name"]) not in names, "DUPLICATE_SCENARIO")
        names.add(item["name"])
        _units(item["extra_bps"])
        _units(item["delay_sessions"])
    excluded, accepted = [], []
    with localcontext(Context(prec=64)):
        for row in review["periods"]:
            key = row["period_id"]
            try:
                _require(row["continuous"],"INCOMPLETE_CHAIN")
                proof = periods[key]
                _require(proof["closing"] == row["closing"] and proof["ledger_net_of_costs"] is True
                         and proof["fees_cents"] == row["fees_cents"]
                         and proof["strategy_version"] == row["strategy_version"], "REPORT_MISMATCH")
                _text(proof["source_ref"])
                _require(_time(row["end"]) <= _time(proof["available_at"]) <= _time(review["as_of"]),
                         "REPORT_TIME")
                pnl = proof["net_cents"]
                _require(type(pnl) is int,"INVALID_PNL")
                nav = _units(row["opening_nav_cents"],1)
                limit = _units(proof["max_participation_bps"],1)
                _require(limit <= 10000,"INVALID_CAPACITY_LIMIT")
                amounts = {}
                for fill in row["fills"]:
                    sid = fill["instrument_id"]
                    amounts[sid] = amounts.get(sid,0)+fill["notional_cents"]
                capacity = {}
                for sid,amount in amounts.items():
                    adv = _units(proof["adv_cents"][sid],1)
                    capacity[sid] = dict(participation_bps=str(Decimal(amount)*10000/adv),
                        within=amount*10000 <= adv*limit, max_nav_cents=adv*limit*nav//(10000*amount))
                amount=row["notional_cents"]
                modeled={}
                for scenario in scenarios:
                    delay=scenario["delay_sessions"]
                    extra=proof["delay_cost_cents"][str(delay)] if delay else 0
                    _require(type(extra) is int and (amount or not extra),"DELAY_COST")
                    fee=(amount*scenario["extra_bps"]+5000)//10000
                    modeled[scenario["name"]]=pnl-fee-extra
                accepted.append(dict(period_id=key,net_cents=pnl,notional_cents=amount,
                    turnover=str(Decimal(amount)/nav),capacity=capacity,scenarios=modeled,
                    fees_cents=row["fees_cents"],embedded_spread_cents=row["embedded_spread_cents"],
                    slippage_cents=row["slippage_cents"]))
            except (KeyError,TypeError,ValueError) as error:
                excluded.append(dict(period_id=key,reason=str(error)))
        turnover=sum(x["notional_cents"] for x in accepted)
        net=sum(x["net_cents"] for x in accepted)
        totals={name:sum(x["scenarios"][name] for x in accepted) for name in sorted(names)} if accepted else {}
        return dict(covered=len(accepted),excluded=excluded,details=accepted,scenario_net_cents=totals,
                    extra_break_even_bps=str(Decimal(net)*10000/turnover) if turnover else None,
                    negative=[k for k,v in totals.items() if v < 0],
                    scope="observed_only" if accepted else "unavailable",
                    execution_eligible=False,tradability="unverified")
