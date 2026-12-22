"""R04–08. Whole-plan checks. No sender, simulator, ledger or wall clock.

orders are final R02 LIMIT legs. Pending rows project the 03 order's
remaining {strategy_id: qty}, remaining_qty, remaining_fee_cents, price_cents
and validity. available_cents is settled cash already net of frozen buys.
The host authenticates each current source, including trusted['calendar']
and trusted['health'], and serializes the final recheck with its intent log.
A positive risk check cannot authorize submission or change a quantity.
"""
from collections import defaultdict
from datetime import timedelta
from zoneinfo import ZoneInfo

from domains.control.contracts import _require, _text, _time, digest
from domains.data_support.universe import market_session
from .admission import _fields, _pin, _units, admit_order
from .exposure import _book, _exposures, _mark, assess_faults


def _reservations(account, orders, active, sellable, at):
    _fields(account, "settled_cents unsettled_cents frozen_cents available_cents submitted_order_ids")
    settled = _units(account["settled_cents"])
    frozen = _units(account["frozen_cents"])
    free = _units(account["available_cents"])
    _require(settled + _units(account["unsettled_cents"]) == account["cash_cents"]
             and free + frozen == settled, "CASH_RECONCILIATION")
    submitted = account["submitted_order_ids"]
    _require(type(submitted) is list and len(set(map(_text, submitted))) == len(submitted), "SUBMISSION_HISTORY")
    seen, sides, reserved = set(submitted), {}, 0
    legs, fees, required = [], 0, 0
    for row in account["pending"]:
        _fields(row, "account_id order_id instrument_id status side remaining remaining_qty "
                     "remaining_fee_cents price_cents available_at expires_at")
        _require(row["account_id"] == account["account_id"] and row["status"] in ("open", "partial")
                 and _time(row["available_at"]) <= _time(account["as_of"]) and at < _time(row["expires_at"]),
                 "RECHECK_PENDING")
        seen.add(_text(row["order_id"]))
        instrument = _text(row["instrument_id"])
        side = row["side"]
        _require(side in ("BUY", "SELL"), "PENDING_SIDE")
        remaining = row["remaining"]
        _require(type(remaining) is dict and remaining and remaining.keys() <= active.keys()
                 and sum(_units(n, 1) for n in remaining.values()) == _units(row["remaining_qty"], 1),
                 "PENDING_ALLOCATION")
        price, fee = _units(row["price_cents"], 1), _units(row["remaining_fee_cents"])
        if side == "BUY":
            reserved += row["remaining_qty"] * price + fee
        else:
            required += fee
        fees += fee
        for sid, qty in remaining.items():
            legs.append((sid, instrument, side, qty, price))
    _require(reserved == frozen, "FROZEN_CASH_MISMATCH")
    targets = set()
    for row in orders:
        sid, instrument = row["strategy_id"], row["instrument_id"]
        _require(sid in active and row["run_id"] == orders[0]["run_id"], "ORDER_SCOPE")
        key = (sid, instrument)
        _require(row["order_id"] not in seen and key not in targets, "DUPLICATE_OR_ALREADY_SUBMITTED")
        targets.add(key)
        seen.add(row["order_id"])
        fees += row["fee_cents"]
        required += row["fee_cents"]
        if row["side"] == "BUY":
            required += row["qty"] * row["limit_price_cents"]
        legs.append((sid, instrument, row["side"], row["qty"], row["limit_price_cents"]))
    for sid, instrument, side, qty, _ in legs:
        _require(sides.setdefault(instrument, side) == side, "OPPOSING_ORDERS")
        if side == "SELL":
            key = (sid, instrument)
            _require(qty <= sellable.get(key, 0), "INSUFFICIENT_INVENTORY: " + sid + "/" + instrument)
            sellable[key] -= qty
    return legs, dict(available_cents=free, frozen_cents=frozen, required_cents=required,
                      shortfall_cents=max(required - free, 0), remaining_fees_cents=fees)


def _session(calendar, trusted, as_of):
    _pin(trusted, "calendar", calendar)
    _fields(calendar, "market timezone available_at received_at processed_at")
    at = _time(as_of)
    _require(calendar["market"] == "XNAS" and calendar["timezone"] == "America/New_York"
             and _time(calendar["available_at"]) <= _time(calendar["received_at"]) <=
             _time(calendar["processed_at"]) <= at, "INVALID_CALENDAR")
    day = at.astimezone(ZoneInfo(calendar["timezone"])).date().isoformat()
    result = market_session([calendar], "XNAS", day, as_of=as_of, replay=True)
    session = result["session"]
    _require(session and _time(session["open"]) <= at < _time(session["close"]), "OUTSIDE_SESSION")
    return session


def _liquidity(orders, legs, marks, active, session):
    """Include working quantity once and apply the tightest participation
    cap to all legs sharing a window. Missing volume differs from a zero print.
    """
    capacity, violations = [], []
    new, working = defaultdict(int), defaultdict(int)
    for _, instrument, _, qty, _ in legs:
        working[instrument] += qty
    for row in orders:
        new[row["instrument_id"]] += row["qty"]
    for instrument, qty in sorted(new.items()):
        quote = marks[instrument]
        _require(quote.get("volume_qty") is not None, "MISSING_VOLUME: " + instrument)
        _fields(quote, "window_seconds bid_cents ask_cents")
        volume, window = _units(quote["volume_qty"]), _units(quote["window_seconds"], 1)
        ask, bid = _units(quote["ask_cents"], 1), _units(quote["bid_cents"], 1)
        _require(ask >= bid and _time(session["open"]) <= _time(quote["observed_at"]), "INVALID_MARKET")
        policies = [active[sid] for sid, i, *_ in legs if i == instrument]
        _require(all(p["window_seconds"] == window for p in policies), "VOLUME_WINDOW_MISMATCH")
        rate = min(p["participation_bps"] for p in policies)
        available = max(0, volume * rate // 10000 - (working[instrument] - qty))
        spread = min(p["max_spread_bps"] for p in policies)
        if (ask - bid) * 20000 > spread * (ask + bid):
            violations.append("SPREAD: " + instrument)
        if qty > available:
            violations.append(("ZERO_VOLUME: " if volume == 0 else "CAPACITY: ") + instrument)
        capacity.append(dict(instrument_id=instrument, requested_qty=qty, capacity_qty=available,
                             pending_qty=working[instrument] - qty, volume_qty=volume, window_seconds=window,
                             participation_bps=rate, spread_cents=ask - bid, max_spread_bps=spread))
    for row in orders:
        instrument = row["instrument_id"]
        policy = active[row["strategy_id"]]
        price = marks[instrument]["price_cents"]
        deviation = max(abs(row[key] - price) for key in ("price_cents", "limit_price_cents"))
        if deviation * 10000 > price * policy["max_deviation_bps"]:
            violations.append("PRICE_DEVIATION: " + row["order_id"])
        if (row["qty"] > policy["strategy_limits"]["max_order_qty"]
                or new[instrument] > policy["account_limits"]["max_order_qty"]):
            violations.append("ORDER_SIZE: " + row["order_id"])
    return capacity, violations


def _projection(account, active, holdings, legs, marks, fees):
    """Compare current shares, signed plan and the risk if sales lag buys.
    Use common raw marks and deduct fees and adverse limit moves from NAV.
    Never assume sale proceeds are available, or sell orders already filled.
    """
    peak = account["peak_nav_cents"]
    nav = account["cash_cents"] + sum(qty * marks[i]["price_cents"] for (_, i), qty in holdings.items())
    _require(nav == _units(account["nav_cents"], 1), "NAV_MISMATCH")
    before = _exposures(holdings, marks, active, nav, peak)
    projected, buys = holdings.copy(), holdings.copy()
    nav -= fees
    for sid, instrument, side, qty, price in legs:
        key = (sid, instrument)
        change = qty if side == "BUY" else -qty
        projected[key] = projected.get(key, 0) + change
        if change > 0:
            buys[key] = buys.get(key, 0) + change
        nav -= max(0, (price - marks[instrument]["price_cents"]) * change)
    after = _exposures(projected, marks, active, nav, peak)
    stress = _exposures(buys, marks, active, nav, peak)
    return before, after, stress


def _assess(orders, *, account, policies, reports, quotes, calendar, health, trusted, as_of):
    at = _time(as_of)
    _require(type(orders) is list and orders, "NO_FINAL_ORDERS")
    faults = assess_faults(health, account=account, trusted=trusted, as_of=as_of)
    if faults["pause_new"]:
        return dict(decision="hold", reason=", ".join(faults["issues"]), faults=faults)
    active, holdings, sellable = _book(account, policies, trusted, as_of)
    checks = [admit_order(o, account=account, policies=policies, reports=reports, trusted=trusted, as_of=as_of)
              for o in orders]
    legs, funds = _reservations(account, orders, active, sellable, at)
    session = _session(calendar, trusted, as_of)
    deadlines = [session["close"], account["valid_until"], health["valid_until"], health["plan"]["expires_at"]]
    deadlines.extend(p["expires_at"] for p in active.values())
    deadlines.extend(p["expires_at"] for p in account["pending"])
    deadlines.extend(check["report_valid_until"] for check in checks)
    deadlines.extend(o["valid_until"] for o in orders)
    owners = defaultdict(set)
    for sid, instrument in holdings:
        owners[instrument].add(sid)
    for sid, instrument, *_ in legs:
        owners[instrument].add(sid)
    marks = {}
    for instrument, strategies in sorted(owners.items()):
        max_age = min(active[s]["max_quote_age_seconds"] for s in strategies)
        try:
            row = _mark(instrument, quotes, trusted, at, max_age)
        except ValueError as exc:
            return dict(decision="hold", reason=str(exc), refresh_instrument_ids=[instrument])
        marks[instrument] = row
        deadlines.extend([row["valid_until"], (_time(row["observed_at"]) + timedelta(seconds=max_age)).isoformat()])
    capacity, reasons = _liquidity(orders, legs, marks, active, session)
    if funds["shortfall_cents"]:
        reasons.append("INSUFFICIENT_CASH")
    before, projected, stress = _projection(account, active, holdings, legs, marks, funds["remaining_fees_cents"])
    if projected["breaches"] or stress["breaches"]:
        reasons.append("LIMIT_BREACH")
    bindings = [dict(order_id=o["order_id"], target_id=o["target_id"], config_id=o["config_id"],
                     strategy_id=o["strategy_id"], instrument_id=o["instrument_id"], judgment_id=o["judgment_id"],
                     judgment_version=o["judgment_version"], route=c["route"], judgment_ref=c["judgment_ref"],
                     score_ref=c["score_ref"], report_ref=o["report_ref"], order_sha256=c["order_sha256"],
                     policy_sha256=c["policy_sha256"], report_sha256=c["report_sha256"])
                for o, c in zip(orders, checks, strict=True)]
    return dict(decision="reject" if reasons else "allow", reason=", ".join(reasons) or "RISK_CHECKS_ONLY",
                run_id=orders[0]["run_id"], account_id=account["account_id"], mode=account["mode"], currency="USD",
                position_id=account["position_id"], account_version=account["version"], source_ref=account["source_ref"],
                account_sha256=digest(account), valid_until=min(deadlines, key=_time), bindings=bindings,
                input_sha256=digest([bindings, account, active, marks, calendar, health]),
                session=session, funds=funds, capacity=capacity, before=before, projected=projected,
                sales_pending=stress)


def assess_plan(orders, *, account, policies, reports, quotes, calendar, health, trusted, as_of):
    """Return a content-bound risk receipt. allow means risk checks only.
    hold denotes missing, invalid or stale inputs, reject a measured breach.
    """
    try:
        result = _assess(orders, account=account, policies=policies, reports=reports, quotes=quotes,
                         calendar=calendar, health=health, trusted=trusted, as_of=as_of)
    except (ValueError, KeyError, TypeError, OverflowError) as exc:
        result = dict(decision="hold", reason=str(exc) or "INVALID_EVIDENCE")
    result.update(schema_version="1.0.0", as_of=as_of, execution_eligible=False)
    return dict(result, sha256=digest(result))


def recheck(decision, orders, *, account, policies, reports, quotes, calendar, health, trusted, as_of):
    """Recompute against current evidence and require exact original readback.
    A change, even when independently acceptable, needs a new decision.
    The host must pin the persisted receipt in trusted['decision'].
    """
    inputs = dict(account=account, policies=policies, reports=reports, quotes=quotes,
                  calendar=calendar, health=health, trusted=trusted)
    try:
        _fields(decision, "decision as_of valid_until sha256")
        _require(decision["decision"] == "allow", "PRIOR_NOT_ALLOWED")
        _pin(trusted, "decision", decision)
        _require(_time(decision["as_of"]) <= _time(as_of) < _time(decision["valid_until"]), "EXPIRED_OR_FUTURE")
        current = assess_plan(orders, as_of=as_of, **inputs)
        _require(current["decision"] == "allow", current["reason"])
        prior = assess_plan(orders, as_of=decision["as_of"], **inputs)
        _require(digest(decision) == digest(prior) and prior["input_sha256"] == current["input_sha256"],
                 "DECISION_BINDING_CHANGED")
    except (ValueError, KeyError, TypeError, OverflowError) as exc:
        return dict(decision="hold", reason=str(exc) or "INVALID_RECEIPT", as_of=as_of, execution_eligible=False)
    return dict(decision="allow", reason="IDENTICAL_RISK_INPUTS", as_of=as_of,
                decision_sha256=decision["sha256"], valid_until=decision["valid_until"],
                bindings=current["bindings"], execution_eligible=False)
