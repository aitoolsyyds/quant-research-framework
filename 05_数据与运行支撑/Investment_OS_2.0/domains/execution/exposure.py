"""R09–10 and shared limit arithmetic for R05. Pure checks over host projections.

positions are reconciled quantities aggregated once per (strategy_id,
instrument_id), excluding pending orders. Ledger cash_cents includes unsettled
receivables and frozen funds. Marks are raw USD cents. Strategy contributions
and account limits both use account NAV. Each policy can stop additions on
account drawdown. Basis points are integers (10000 = 1).
The host pins account, health, quotes[instrument_id], policies[strategy_id]
and optional plan independently. A missing mark never means zero exposure.
"""
from collections import defaultdict
from copy import deepcopy
from datetime import timedelta

from domains.control.contracts import _require, _text, _time, digest
from .admission import _ACTIONS, _account, _fields, _pin, _scope, _units, select_policy


def assess_faults(health, *, account, trusted, as_of):
    """R09. Report containment and original IDs to query, never issue actions.

    health is a complete current read of connectivity, data, stop state and
    unknown intents. Recovery options are advisory and require a new check.
    Unknown or missing telemetry cannot establish a healthy account.
    """
    at = _time(as_of)
    _scope(account)
    _pin(trusted, "account", account)
    _fields(account, "position_id positions pending status as_of available_at valid_until")
    _text(account["position_id"])
    _require(type(account["positions"]) is list and type(account["pending"]) is list, "MISSING_BOOK")
    issues, queries = [], set()
    if account["status"] != "reconciled" or not (
            _time(account["as_of"]) <= _time(account["available_at"]) <= at < _time(account["valid_until"])):
        issues.append("RECONCILE_ACCOUNT")
    seen = set()
    for pending in account["pending"]:
        _fields(pending, "order_id status")
        _require(pending.get("account_id", account["account_id"]) == account["account_id"], "PENDING_SCOPE")
        key = _text(pending["order_id"])
        _require(key not in seen, "DUPLICATE_PENDING")
        seen.add(key)
        if (pending["status"] not in ("open", "partial") or not pending.get("expires_at")
                or _time(pending["expires_at"]) <= at):
            queries.add(key)
    owner, action, recovery = None, None, None
    if health is None:
        issues.append("HEALTH_UNAVAILABLE")
    else:
        _pin(trusted, "health", health)
        _fields(health, "position_id source_ref available_at valid_until")
        _require(_scope(health) == _scope(account) and health["position_id"] == account["position_id"],
                 "HEALTH_SCOPE")
        _text(health["source_ref"])
        available = _time(health["available_at"])
        _require(available <= at, "FUTURE_HEALTH")
        if not _time(account["as_of"]) <= available <= at < _time(health["valid_until"]):
            issues.append("STALE_HEALTH")
        for field, expected, reason in (("connected", True, "DISCONNECTED"), ("data_fresh", True, "STALE_DATA"),
                                        ("stop", False, "STOP_OR_UNKNOWN")):
            if health.get(field) is not expected:
                issues.append(reason)
        unknown = health.get("unknown_order_ids")
        if type(unknown) is not list:
            issues.append("UNKNOWN_INTENT_STATE")
        else:
            ids = {_text(key) for key in unknown}
            _require(len(ids) == len(unknown), "DUPLICATE_UNKNOWN_INTENT")
            queries.update(ids)
        plan = health.get("plan")
        if plan is not None:
            _fields(plan, "owner action recovery source_ref effective_at expires_at", exact=True)
            _text(plan["source_ref"])
            _require(plan["action"] in _ACTIONS and plan["recovery"] in ("manual_review", "reconcile_and_review"),
                     "INVALID_RECOVERY")
            if "STALE_HEALTH" not in issues and _time(plan["effective_at"]) <= at < _time(plan["expires_at"]):
                owner, action, recovery = _text(plan["owner"]), plan["action"], plan["recovery"]
    if queries:
        issues.append("QUERY_ORIGINAL_ORDER")
    if not action:
        issues.append("MISSING_CONTINGENCY_PLAN")
    return dict(as_of=as_of, account_id=account["account_id"], position_id=account["position_id"],
                input_sha256=digest([account, health]), issues=issues, pause_new=bool(issues),
                query_order_ids=sorted(queries), retained_positions=deepcopy(account["positions"]),
                owner=owner, action=action if issues else None, recovery=recovery if issues else None,
                manual_review=bool(issues), execution_eligible=False)


def _book(account, policies, trusted, as_of):
    _account(account, trusted, _time(as_of))
    _fields(account, "strategy_ids positions cash_cents nav_cents peak_nav_cents")
    _units(account["cash_cents"])
    if account["nav_cents"] is not None:
        _units(account["nav_cents"], 1)
        _require(_units(account["peak_nav_cents"], 1) >= account["nav_cents"], "INVALID_PEAK_NAV")
    ids = account["strategy_ids"]
    _require(type(ids) is list and ids and len(set(map(_text, ids))) == len(ids), "INVALID_STRATEGY_IDS")
    active = {sid: select_policy(policies, account=account, strategy_id=sid, as_of=as_of, trusted=trusted)
              for sid in ids}
    _require(all(p["account_limits"] == active[ids[0]]["account_limits"] for p in active.values()),
             "CONFLICTING_ACCOUNT_LIMITS")
    _require(type(account["positions"]) is list, "MISSING_POSITIONS")
    holdings, sellable = {}, {}
    for row in account["positions"]:
        _fields(row, "strategy_id instrument_id qty restricted_qty", exact=True)
        key = (_text(row["strategy_id"]), _text(row["instrument_id"]))
        _require(key[0] in active and key not in holdings, "UNBOUND_OR_DUPLICATE_POSITION")
        holdings[key] = _units(row["qty"], 1)
        sellable[key] = row["qty"] - _units(row["restricted_qty"])
        _require(sellable[key] >= 0, "INVALID_RESTRICTION")
    return active, holdings, sellable


def _mark(instrument, quotes, trusted, at, max_age):
    _require(type(quotes) is dict and instrument in quotes, "MISSING_QUOTE")
    row = quotes[instrument]
    _fields(row, "instrument_id currency price_basis price_cents listing_mic asset_class sector "
                 "source_ref version observed_at available_at received_at valid_until halted")
    _pin(trusted, "quotes", row, instrument)
    _require(row["instrument_id"] == instrument and row["price_basis"] == "raw" and row["currency"] == "USD"
             and row["listing_mic"] == "XNAS" and row["asset_class"] == "common_stock", "QUOTE_SCOPE")
    _text(row["source_ref"])
    _units(row["version"], 1)
    _units(row["price_cents"], 1)
    _require(row["halted"] is False, "HALTED_OR_UNKNOWN")
    _require(_text(row["sector"]).casefold() not in ("unknown", "n/a", "unclassified", "未知"), "UNKNOWN_SECTOR")
    observed = _time(row["observed_at"])
    _require(observed <= _time(row["available_at"]) <= _time(row["received_at"]) <= at
             < _time(row["valid_until"]), "QUOTE_TIME")
    _require(at - observed < timedelta(seconds=max_age), "STALE_QUOTE")
    return row


def _positions(holdings):
    return [dict(strategy_id=sid, instrument_id=instrument, qty=qty)
            for (sid, instrument), qty in sorted(holdings.items()) if qty]


def _exposures(holdings, marks, active, nav, peak):
    """Aggregate by permanent instrument across owners before applying limits.
    Round caps down to whole cents and displayed basis points up.
    """
    _require(nav > 0, "INVALID_NAV")
    totals, breaches = [], []
    account_limits = next(iter(active.values()))["account_limits"]
    for sid in [None, *sorted(active)]:
        limits = account_limits if sid is None else active[sid]["strategy_limits"]
        groups = {kind: defaultdict(int) for kind in ("position", "sector", "asset", "gross")}
        for (owner, instrument), qty in sorted(holdings.items()):
            if (sid is not None and owner != sid) or not qty:
                continue
            row = marks[instrument]
            amount = qty * row["price_cents"]
            for kind, key in (("position", instrument), ("sector", row["sector"]),
                              ("asset", row["asset_class"]), ("gross", "all")):
                groups[kind][key] += amount
        count = len(groups["position"])
        if count > limits["max_positions"]:
            breaches.append(dict(strategy_id=sid, kind="positions", observed=count,
                                 limit=limits["max_positions"], action=limits["limit_action"]))
        groups["drawdown"] = {"account": max(0, peak - nav)}
        for kind, by_key in groups.items():
            denominator = peak if kind == "drawdown" else nav
            limit = limits["max_" + kind + "_bps"]
            for key, amount in by_key.items():
                cap = limit * denominator // 10000
                item = dict(strategy_id=sid, kind=kind, key=key, amount_cents=amount,
                            denominator_cents=denominator, observed_bps=(amount * 10000 + denominator - 1) // denominator,
                            limit_bps=limit, headroom_cents=cap - amount)
                totals.append(item)
                if amount > cap:
                    action = limits["drawdown_action" if kind == "drawdown" else "limit_action"]
                    breaches.append(dict(item, action=action))
    return dict(nav_cents=nav, positions=_positions(holdings), exposures=totals, breaches=breaches)


def risk_snapshot(account, *, policies, quotes, trusted, as_of, planned=None):
    """R10. Mark only confirmed holdings. Optionally compare against an
    independently pinned prior plan. Unknown marks suppress total ratios.
    """
    active, holdings, _ = _book(account, policies, trusted, as_of)
    marks, gaps, covered = {}, [], []
    at = _time(as_of)
    for position in _positions(holdings):
        sid, instrument = position["strategy_id"], position["instrument_id"]
        try:
            row = _mark(instrument, quotes, trusted, at, active[sid]["max_quote_age_seconds"])
        except ValueError as exc:
            gaps.append(dict(position, reason=str(exc)))
        else:
            marks[instrument] = row
            covered.append(dict(position, source_ref=row["source_ref"], price_cents=row["price_cents"],
                                value_cents=row["price_cents"] * position["qty"]))
    result = dict(schema_version="1.0.0", as_of=as_of, source_ref=account["source_ref"],
                  account_id=account["account_id"], position_id=account["position_id"], mode=account["mode"],
                  currency="USD", account_version=account["version"], account_sha256=digest(account),
                  input_sha256=digest([account, active, quotes, planned]), covered=covered, uncovered=gaps,
                  config_ids={k: p["config_id"] for k, p in active.items()}, execution_eligible=False,
                  status="partial", review_required=True, positions=_positions(holdings),
                  nav_cents=None, exposures=None, breaches=None, deviations=None)
    if planned is not None:
        _pin(trusted, "plan", planned)
        _fields(planned, "as_of projected account_version")
        _require(_scope(planned) == _scope(account) and _time(planned["as_of"]) <= _time(account["as_of"])
                 and _units(planned["account_version"], 1) < account["version"], "PLAN_SCOPE_OR_TIME")
        _fields(planned["projected"], "positions")
        expected = {}
        _require(type(planned["projected"]["positions"]) is list, "MISSING_PLAN_POSITIONS")
        for row in planned["projected"]["positions"]:
            _fields(row, "strategy_id instrument_id qty")
            key = (_text(row["strategy_id"]), _text(row["instrument_id"]))
            _require(key not in expected, "DUPLICATE_PLAN_POSITION")
            expected[key] = _units(row["qty"], 1)
        result["deviations"] = [dict(strategy_id=k[0], instrument_id=k[1], planned_qty=expected.get(k, 0),
                                     actual_qty=holdings.get(k, 0), delta_qty=holdings.get(k, 0) - expected.get(k, 0))
                                for k in sorted(expected.keys() | holdings.keys()) if holdings.get(k) != expected.get(k)]
    if not gaps:
        nav = account["cash_cents"] + sum(row["value_cents"] for row in covered)
        _require(nav == account["nav_cents"], "NAV_MISMATCH")
        result.update(_exposures(holdings, marks, active, nav, account["peak_nav_cents"]))
        result.update(status="breach" if result["breaches"] else "ok",
                      review_required=bool(result["breaches"] or result["deviations"]))
    return dict(result, sha256=digest(result))
