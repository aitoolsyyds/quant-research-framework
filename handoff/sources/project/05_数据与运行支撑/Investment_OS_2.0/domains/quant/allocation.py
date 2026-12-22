"""S04-06..12. One reconciled long-only book, whole shares and USD cents.

The host supplies independent expected IDs, versions and digests. Only 03
owns orders and fills. Cash includes freezes, excludes unsettled receivables.
No sale proceeds are assumed available. A locked or unreviewed holding is
kept in full and occupies one seat. Constraints are checked after rounding
and again after suppression. There is no implicit relaxation or rescaling.
"""
from collections import defaultdict
from decimal import Context, Decimal, ROUND_CEILING, localcontext
from fractions import Fraction
import re

from domains.control.contracts import _require, _text, _time, digest
from domains.investment.policy import MODES
from .ranking import _fields, _number


_BOOK = ("account_id", "portfolio_id", "strategy_id", "mode", "currency", "as_of")


def _units(value, minimum=0):
    _require(type(value) is int and minimum <= value < 10**18, "INVALID_UNITS")
    return value


def _bind(record, expected, kind):
    _require(digest(record) == expected[kind + "_sha256"], kind.upper() + "_REVISION_CONFLICT")


def _scope(row, expected):
    _require(all(_text(row[key]) == expected[key] for key in _BOOK), "SNAPSHOT_SCOPE_OR_TIME")
    _require(row["currency"] == "USD" and row["mode"] in MODES, "UNSUPPORTED_SCOPE")


def _snapshot(snapshot, expected):
    _bind(snapshot, expected, "snapshot")
    _fields(snapshot, "account_id portfolio_id strategy_id mode currency as_of source_ref snapshot_id "
            "version status available_at valid_until cash_cents frozen_cents unsettled_cents nav_cents "
            "positions pending", "INCOMPLETE_SNAPSHOT")
    _scope(snapshot, expected)
    _text(snapshot["source_ref"])
    cutoff = _time(expected["as_of"])
    _require(_text(snapshot["snapshot_id"]) == expected["snapshot_id"]
             and _units(snapshot["version"], 1) == _units(expected["snapshot_version"], 1)
             and snapshot["status"] == "reconciled", "SNAPSHOT_VERSION_OR_STATUS")
    _require(_time(snapshot["available_at"]) <= cutoff < _time(snapshot["valid_until"]), "STALE_SNAPSHOT")
    cash = _units(snapshot["cash_cents"])
    frozen = _units(snapshot["frozen_cents"])
    unsettled = _units(snapshot["unsettled_cents"])
    nav = _units(snapshot["nav_cents"], 1)
    _require(frozen <= cash, "INVALID_FROZEN_CASH")
    _require(type(snapshot["positions"]) is list and type(snapshot["pending"]) is list, "MISSING_BOOK")
    holdings, locked, marks = {}, {}, {}
    for row in snapshot["positions"]:
        _fields(row, "instrument_id quantity restricted_qty mark_price_cents", "POSITION_SCHEMA")
        sid = _text(row["instrument_id"])
        _require(sid not in holdings, "DUPLICATE_POSITION")
        holdings[sid] = _units(row["quantity"], 1)
        locked[sid] = _units(row["restricted_qty"])
        marks[sid] = _units(row["mark_price_cents"], 1)
        _require(locked[sid] <= holdings[sid], "RESTRICTION_EXCEEDS_HOLDING")
    _require(cash + unsettled + sum(qty * marks[s] for s, qty in holdings.items()) == nav,
             "NAV_MISMATCH")
    orders, pending, reserved = set(), defaultdict(int), defaultdict(int)
    for order in snapshot["pending"]:
        _fields(order, "order_id account_id instrument_id status side remaining available_at expires_at "
                "reserved_cents", "ORDER_SCHEMA")
        key = _text(order["order_id"])
        sid = _text(order["instrument_id"])
        _require(key not in orders and order["account_id"] == expected["account_id"], "ORDER_CONFLICT")
        orders.add(key)
        _require(order["status"] in ("open", "partial") and order["side"] in ("BUY", "SELL")
                 and _time(order["available_at"]) <= _time(snapshot["available_at"])
                 and cutoff < _time(order["expires_at"]), "RECHECK_PENDING")
        buy = order["side"] == "BUY"
        amount = _units(order["reserved_cents"])
        _require((amount > 0) == buy, "ORDER_RESERVATION")
        change = _units(order["remaining"], 1) * (1 if buy else -1)
        _require(pending[sid] * change >= 0, "OPPOSING_ORDERS")
        pending[sid] += change
        reserved[sid] += amount
        _require(-pending[sid] <= holdings.get(sid, 0) - locked.get(sid, 0), "OVERSELL")
    _require(sum(reserved.values()) <= frozen, "UNBACKED_ORDER_RESERVE")
    return dict(holdings=holdings, restricted=locked, marks=marks, nav_cents=nav,
                cash_cents=cash, unsettled_cents=unsettled, free_cash_cents=cash - frozen,
                pending=dict(pending), reserved_cents=dict(reserved), snapshot_id=snapshot["snapshot_id"],
                version=snapshot["version"], source_ref=snapshot["source_ref"])


def validate_snapshot(snapshot, *, expected):
    """Check an exact as-of 03 snapshot. Return booked shares separately from signed pending.

    expected binds account_id, portfolio_id, strategy_id, mode, currency, as_of,
    snapshot_id, snapshot_version and snapshot_sha256. A missing holding means
    zero only inside this complete, reconciled snapshot.
    """
    try:
        return _snapshot(snapshot, expected)
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError("MISSING_SNAPSHOT_EVIDENCE") from exc


def _policy(policy, plan, cutoff):
    _fields(policy, "config_id available_at valid_until source_ref weighting budget_cents buffer "
            "missing restricted empty exit_rule cash_floor min_equity max_single max_sector "
            "max_participation max_turnover min_trade_weight fee_cents cost_rate",
            "MISSING_CONFIG: allocation")
    _text(policy["source_ref"])
    _require(policy["config_id"] == plan["config_id"] and _time(policy["available_at"])
             <= cutoff < _time(policy["valid_until"]), "CONFIG_REVISION_OR_TIME")
    _require(policy["weighting"] in ("equal", "score", "inverse_volatility")
             and policy["missing"] == "hold_review" and policy["restricted"] == "hold"
             and policy["empty"] == "hold" and policy["exit_rule"] == "outside_buffer",
             "MISSING_CONFIG: decision_policy")
    _units(policy["buffer"])
    _units(policy["budget_cents"], 1)
    _units(policy["fee_cents"])
    rules = dict(policy)
    for key in ("cash_floor", "min_equity", "max_single", "max_sector", "max_participation",
                "max_turnover", "min_trade_weight", "cost_rate"):
        rules[key] = _number(policy[key])
        _require(0 <= rules[key] <= (2 if key == "max_turnover" else 1), "INVALID_LIMIT: " + key)
    return rules


def _quotes(packet, cutoff, book):
    _fields(packet, "source_ref version currency price_basis observed_at available_at valid_until rows",
            "QUOTE_SCHEMA")
    _text(packet["source_ref"])
    _text(packet["version"])
    _require(packet["currency"] == "USD" and packet["price_basis"] == "raw"
             and _time(packet["observed_at"]) <= _time(packet["available_at"])
             <= cutoff < _time(packet["valid_until"]), "INVALID_PRICE_OR_TIME")
    _require(type(packet["rows"]) is list, "QUOTE_SCHEMA")
    quotes = {}
    for row in packet["rows"]:
        _fields(row, "instrument_id price_cents sector volume buy_allowed sell_allowed natr14", "MARKET_SCHEMA")
        sid = _text(row["instrument_id"])
        _require(sid not in quotes, "DUPLICATE_QUOTE")
        price = _units(row["price_cents"], 1)
        _require(sid not in book["marks"] or price == book["marks"][sid], "VALUATION_MISMATCH")
        if row["sector"] is not None:
            _text(row["sector"])
        if row["volume"] is not None:
            _units(row["volume"])
        for key in ("buy_allowed", "sell_allowed"):
            _require(type(row[key]) is bool or row[key] is None, "INVALID_TRADABILITY")
        quotes[sid] = row
    return quotes


def _select(ranking, book, quotes, rules):
    plan = ranking["plan"]
    held, k = book["holdings"], plan["top_k"]
    route = plan["route"]
    _require(route in ("research", "quant", "joint"), "INVALID_ROUTE")
    if route != "research" and ranking["ranked"]:
        required = {f["batch_id"] for f in plan["factors"]}
        _require(required and required == ranking["batches"].keys()
                 and all(s == "COMPLETE_NONEMPTY" for s in ranking["batches"].values()), "BATCH_GAP")
    ordered = {}
    for i, row in enumerate(ranking["ranked"], 1):
        sid = _text(row["instrument_id"])
        _require(sid not in ordered and _units(row["rank"], 1) == i
                 and row["held"] is (sid in held) and sid not in ranking["review"]
                 and sid not in ranking["excluded"], "RANK_CONFLICT")
        if route != "research":
            _require(sid not in ranking["missing"] and isinstance(row["score"], str)
                     and re.fullmatch(r"-?[0-9]{1,18}(?:\.[0-9]{1,100})?", row["score"]),
                     "SCORE_REQUIRED")
        if route != "quant":
            card = row.get("judgment")
            _require(card and card["decision"] == "candidate" and card["instrument_id"] == sid
                     and card["strategy_id"] == plan["strategy_id"] and card["account_id"] == plan["account_id"]
                     and card["path"] == plan["path"] and _time(card["first_visible_at"]) <= _time(plan["as_of"])
                     and _time(ranking["window"]["earliest_execution_at"]) < _time(card["valid_until"]),
                     "JUDGMENT_REQUIRED")
        ordered[sid] = row
    _require(type(k) is int and k > 0 and list(ordered)[:k] == ranking["selected"], "RANK_SELECTION")
    reasons, locked, skipped = {}, {}, {}
    for sid, qty in held.items():
        if book["restricted"][sid] or quotes[sid]["sell_allowed"] is False:
            reasons[sid] = "restricted"
        elif sid not in ordered:
            reasons[sid] = ranking["review"].get(sid, ranking["excluded"].get(sid, "unranked_review"))
        else:
            continue
        locked[sid] = qty
    seats = max(0, k - len(locked))
    picks = []
    available = [sid for sid in ordered if sid not in locked]
    for rank, sid in enumerate(available, 1):
        if len(picks) == seats or rank > seats + rules["buffer"]:
            break
        if sid in held:
            picks.append(sid)
            reasons[sid] = "retain" if rank <= seats else "retain_buffer"
    for sid, row in ordered.items():
        if len(picks) == seats:
            break
        if sid in reasons:
            continue
        quote = quotes[sid]
        if sid not in held and quote["buy_allowed"] is False:
            skipped[sid] = "buy_restricted"
            continue
        if (sid not in held and "judgment" in row
                and quote["price_cents"] > _number(row["judgment"]["buy_price_cap"]) * 100):
            skipped[sid] = "price_cap"
            continue
        picks.append(sid)
        reasons[sid] = "retain_refill" if sid in held else "fill"
    for sid in held:
        reasons.setdefault(sid, "exit_outside_rank")
    return ordered, picks, locked, reasons, skipped, seats


def _targets(book, quotes, rules, ordered, picks, locked, seats):
    nav = book["nav_cents"]
    frozen_other = book["cash_cents"] - book["free_cash_cents"] - sum(book["reserved_cents"].values())
    cap = min(rules["budget_cents"], int(nav * (1 - rules["cash_floor"])),
              nav - book["unsettled_cents"] - frozen_other)
    lock_value = sum(qty * quotes[s]["price_cents"] for s, qty in locked.items())
    remaining = max(0, cap - lock_value)
    invest = remaining * len(picks) // seats if seats else 0
    # Exact ratios avoid dropping a cent at integer boundaries with recurring inverse risks.
    factors = {}
    for sid in picks:
        if rules["weighting"] == "score":
            score = ordered[sid]["score"]
            _require(score is not None and Decimal(score) > 0, "POSITIVE_SCORE_REQUIRED")
            factors[sid] = Fraction(Decimal(score))
        elif rules["weighting"] == "inverse_volatility":
            risk = _number(quotes[sid]["natr14"])
            _require(risk > 0, "POSITIVE_NATR_REQUIRED")
            factors[sid] = 1 / Fraction(risk)
        else:
            factors[sid] = 1
    total = sum(factors.values())
    quantities = {**dict.fromkeys(book["holdings"], 0), **locked}
    budgets = {}
    for sid, factor in factors.items():
        budgets[sid] = invest * factor // total
        quantities[sid] = budgets[sid] // quotes[sid]["price_cents"]
    return quantities, budgets, cap, lock_value


def _exposure(qtys, quotes, nav, rules):
    issues, sectors = [], defaultdict(int)
    for sid in sorted(qtys):
        amount = qtys[sid] * quotes[sid]["price_cents"]
        if not amount:
            continue
        if amount > rules["max_single"] * nav:
            issues.append("SINGLE_LIMIT:" + sid)
        sector = quotes[sid]["sector"]
        if sector is None:
            issues.append("UNKNOWN_SECTOR:" + sid)
        else:
            sectors[sector] += amount
    for sector, amount in sorted(sectors.items()):
        if amount > rules["max_sector"] * nav:
            issues.append("SECTOR_LIMIT:" + sector)
    return issues, dict(sectors)


def _assess(qtys, book, quotes, rules, ordered, cap):
    """Recompute every limit on final quantities. Turnover is gross buy + sell / NAV."""
    nav, held = book["nav_cents"], book["holdings"]
    issues, sectors = _exposure(qtys, quotes, nav, rules)
    exposure = traded = fees = required = 0
    capacity = {}
    for sid in sorted(qtys.keys() | book["pending"].keys()):
        qty = qtys.get(sid, 0)
        delta = qty - held.get(sid, 0)
        pending = book["pending"].get(sid, 0)
        if not min(0, delta) <= pending <= max(0, delta):
            issues.append("PENDING_CONFLICT:" + sid)
        quote = quotes[sid]
        amount = abs(delta) * quote["price_cents"]
        exposure += qty * quote["price_cents"]
        if not delta:
            continue
        side = "buy" if delta > 0 else "sell"
        allowed = quote[side + "_allowed"]
        volume = quote["volume"]
        maximum = None if volume is None else int(volume * rules["max_participation"])
        capacity[sid] = dict(side=side, quantity=abs(delta), volume=volume, limit=maximum,
                             notional_cents=amount, recheck=True)
        if allowed is None or maximum is None:
            issues.append("UNKNOWN_CAPACITY:" + sid)
        elif not allowed or abs(delta) > maximum:
            issues.append("CAPACITY_LIMIT:" + sid)
        if delta > 0:
            card = ordered[sid].get("judgment")
            if card and quote["price_cents"] > _number(card["buy_price_cap"]) * 100:
                issues.append("PRICE_CAP:" + sid)
            # Excess reserve on one resting order cannot fund additional shares.
            credit = min(max(0, pending) * quote["price_cents"], book["reserved_cents"].get(sid, 0))
            required += amount - credit
        traded += amount
        fees += rules["fee_cents"] + int((amount * rules["cost_rate"]).to_integral_value(rounding=ROUND_CEILING))
    if exposure > cap:
        issues.append("EQUITY_BUDGET")
    if exposure < rules["min_equity"] * nav:
        issues.append("MIN_EQUITY")
    if traded > rules["max_turnover"] * nav:
        issues.append("TURNOVER_LIMIT")
    if required + fees > book["free_cash_cents"]:
        issues.append("INSUFFICIENT_FREE_CASH")
    if nav - exposure - fees < rules["cash_floor"] * nav:
        issues.append("CASH_AFTER_COST")
    return dict(issues=issues, sectors_cents=sectors, capacity=capacity, equity_cents=exposure,
                cash_cents=nav - exposure, estimated_cost_cents=fees, required_free_cents=required + fees,
                gross_change_cents=traded, turnover=str(Decimal(traded) / nav))


def _allocate(ranking, snapshot, quotes, policy, expected):
    plan = ranking["plan"]
    _scope(plan, expected)
    _require(plan["run_id"] == expected["run_id"] and plan["config_id"] == expected["config_id"]
             and ranking["execution_eligible"] is False, "RANKING_SCOPE")
    _bind(ranking, expected, "ranking")
    result = dict(execution_eligible=False, target=None, run_id=plan["run_id"], as_of=plan["as_of"],
                  account_id=plan["account_id"], strategy_id=plan["strategy_id"],
                  portfolio_id=plan["portfolio_id"], source_ref=plan["source_ref"],
                  ranking_status=ranking["status"], input_sha256=digest(expected),
                  ranking_sha256=expected["ranking_sha256"], code_version="S04-06:12/1")
    if ranking["status"] == "MISSING_BATCH":
        return dict(result, status="MISSING_BATCH", issues=["REQUIRE_COMPLETE_BATCH"])
    _require(ranking["status"] in ("RANKED", "PARTIAL", "COMPLETE_EMPTY", "NO_CANDIDATES")
             and bool(ranking["ranked"]) == (ranking["status"] in ("RANKED", "PARTIAL")),
             "INVALID_RANKING")
    book = validate_snapshot(snapshot, expected=expected)
    _require(ranking["held_ids"] == sorted(book["holdings"]), "HOLDINGS_CHANGED")
    cutoff = _time(plan["as_of"])
    auction = _time(ranking["window"]["earliest_execution_at"])
    _require(cutoff < auction < _time(ranking["window"]["valid_until"]), "EXECUTION_WINDOW")
    _bind(policy, expected, "policy")
    rules = _policy(policy, plan, cutoff)
    _require(auction < _time(policy["valid_until"]), "CONFIG_EXPIRES_BEFORE_EXECUTION")
    for order in snapshot["pending"]:
        _require(auction < _time(order["expires_at"]), "RECHECK_PENDING")
    _bind(quotes, expected, "quotes")
    prices = _quotes(quotes, cutoff, book)
    held, nav = book["holdings"], book["nav_cents"]
    ordered, picks, locked, reasons, skipped, seats = _select(ranking, book, prices, rules)
    raw, budgets, cap, locked_amount = _targets(book, prices, rules, ordered, picks, locked, seats)
    drift, current_sectors = _exposure(held, prices, nav, rules)
    proposed = _assess(raw, book, prices, rules, ordered, cap)
    final = raw.copy()
    suppressed = []
    for sid in sorted(raw):
        qty = held.get(sid, 0)
        if 0 < abs(raw[sid] - qty) * prices[sid]["price_cents"] < rules["min_trade_weight"] * nav:
            suppressed.append(sid)
            final[sid] = qty
    checks = _assess(final, book, prices, rules, ordered, cap)
    issues = checks["issues"] + [i for i in drift if i.startswith("UNKNOWN_") and i not in checks["issues"]]
    occupied = sum(q > 0 for q in final.values())
    if occupied > plan["top_k"]:
        issues.append("POSITION_LIMIT")
    ceiling = min(cap, plan["top_k"] * int(rules["max_single"] * nav))
    if ceiling < rules["min_equity"] * nav:
        issues.append("MIN_EQUITY_IMPOSSIBLE")
    result.update(snapshot_id=book["snapshot_id"], snapshot_version=book["version"],
                  policy_ref=policy["source_ref"], quote_ref=quotes["source_ref"],
                  quote_version=quotes["version"], snapshot_ref=book["source_ref"],
                  earliest_execution_at=ranking["window"]["earliest_execution_at"],
                  valid_until=min(ranking["window"]["valid_until"], policy["valid_until"], key=_time),
                  config_id=plan["config_id"], locked_cents=locked_amount, equity_cap_cents=cap,
                  single_limit_ceiling_cents=ceiling, unsettled_cents=book["unsettled_cents"],
                  free_cash_cents=book["free_cash_cents"], proposed=proposed, checks=checks,
                  current_sectors_cents=current_sectors, drift=drift, suppressed=suppressed,
                  issues=issues, skipped=skipped, reasons=reasons, vacancies=max(0, plan["top_k"] - occupied))
    if issues:
        if suppressed and not proposed["issues"]:
            return dict(result, status="SUPPRESSION_CONFLICT")
        if any(i.startswith("UNKNOWN_") for i in issues):
            return dict(result, status="MISSING_DATA")
        if any(i.startswith(("CAPACITY_LIMIT:", "PENDING_CONFLICT:", "PRICE_CAP:")) for i in issues):
            return dict(result, status="RESTRICTED")
        return dict(result, status="INFEASIBLE")
    rows = []
    for sid, qty in sorted(final.items()):
        actual = held.get(sid, 0)
        price = prices[sid]["price_cents"]
        amount = qty * price
        if sid in locked:
            action = "restricted" if reasons[sid] == "restricted" else "hold"
        elif qty == actual:
            action = "hold"
        else:
            action = "exit_to_zero" if qty == 0 else "set_target"
        reason = reasons[sid]
        if sid in suppressed:
            reason = "below_min_trade"
        elif sid in budgets and not qty:
            reason = "below_one_share"
        if not actual and not qty:
            skipped[sid] = reason
            continue
        rows.append(dict(instrument_id=sid, actual=actual, target_qty=qty, price_cents=price,
                         target_cents=amount, target_weight=str(Decimal(amount) / nav),
                         weight_ratio=f"{amount}/{nav}",
                         pending_change=book["pending"].get(sid, 0), action=action, reason=reason,
                         rounding_cents=budgets.get(sid, raw[sid] * price) - raw[sid] * price))
    target = dict(positions=rows, nav_cents=nav, cash_cents=checks["cash_cents"], currency="USD",
                  cash_ratio=f"{checks['cash_cents']}/{nav}",
                  cash_weight=str(Decimal(checks["cash_cents"]) / nav))
    if ranking["status"] in ("COMPLETE_EMPTY", "NO_CANDIDATES"):
        status = ranking["status"]
    elif any(qty != held.get(sid, 0) for sid, qty in final.items()):
        status = "PROPOSED"
    else:
        status = "NO_TRADE"
    return dict(result, status=status, target=target)


def allocate(ranking, snapshot, quotes, *, policy, expected):
    """Check S04 ranking against a 03 book, raw quotes and confirmed rules.

    expected extends validate_snapshot pins with run_id, config_id and
    ranking_sha256, quotes_sha256, policy_sha256. Rates are decimal strings.
    Equal, positive-score or inverse-NATR weights use remaining budget after
    locks. Each vacancy retains a proportional cash slot. Fees are estimated
    per changed instrument plus a rounded-up variable charge. Output target
    is pre-cost, after whole-share rounding. weight_ratio and cash_ratio are
    exact cents/NAV for next-stage handoff. No target on conflict. Invalid
    evidence/configuration raises ValueError; the caller must not reuse a
    prior target. Recheck account, quotes, judgments and orders in 03.
    """
    try:
        with localcontext(Context(prec=64)):
            return _allocate(ranking, snapshot, quotes, policy, expected)
    except KeyError as exc:
        raise ValueError(f"MISSING_CONFIG_OR_EVIDENCE: {exc}") from exc
    except (TypeError, AttributeError, OverflowError) as exc:
        raise ValueError("INVALID_ALLOCATION_INPUT") from exc
