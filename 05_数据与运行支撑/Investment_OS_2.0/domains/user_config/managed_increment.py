"""Admit one authorized opening-only paper target on the same managed book."""

import argparse
from datetime import date
from decimal import Decimal, DecimalException
import json
from pathlib import Path
import sqlite3

from . import managed_close as native, managed_opening, managed_open_sources, replay
from domains.historical_performance.managed_batch_close import quote_points
from domains.data_support import close_batches
from performance import instant, timestamp


CONTROL_DIR = replay.PROJECT / "05_数据与运行支撑/项目地图/V1.2并行分派/portal/managed_current_increment_candidate"

EVENT_KIND = "managed_open_rebalance"
RECEIPT_KIND = "03_managed_current_target"
INPUT_SCHEMA = "03.managed_open_market.v1"
TARGET_SCHEMA = "V1.2.02.managed_open_weights.v1"
CATALOG_SCHEMA = "03.managed_open_input_catalog.v1"
CONTROL = "isolated_synthetic_test_only"
OPEN_ALL_OR_NONE = "all_or_none"
OPEN_IOC = "immediate_or_cancel"
engine = native.engine
require = replay.require


def ref_json(ref, scope):
    path = replay.PROJECT / ref["path"]
    require(scope != native.CONTROL or path.is_relative_to(CONTROL_DIR), "MANAGED_TARGET_CONTROL_SOURCE_PATH")
    return managed_opening.pinned_json(path, ref["sha256"])


def selected_input(store, db, origin, approval, run, session, target_id, as_of):
    scope = approval["source_scope"]
    if scope == native.CURRENT or approval.get("open_input_publishers"):
        grant = managed_open_sources.publisher_authority(origin, approval, run)
        pair = managed_open_sources.bound_pair(store, db, run, session, target_id, as_of, grant)
        target, market = pair.pop("target"), pair.pop("market")
        target_sha, market_sha = pair.pop("target_sha256"), pair.pop("market_sha256")
        return target, market, {"target_received_at": pair["target_received_at"],
                                "target": {"sha256": target_sha}, "market": {"sha256": market_sha},
                                "open_input_receipts": pair}
    require(scope == native.CONTROL, "MANAGED_TARGET_RUN_SCOPE")
    credential = CONTROL
    require(approval.get("increment_catalog"), "MANAGED_TARGET_NO_APPROVED_INPUT_CATALOG")
    catalog = ref_json(approval["increment_catalog"], scope)
    require(catalog["schema"] == CATALOG_SCHEMA and catalog["run_id"] == run and
            catalog["scope"] == credential, "MANAGED_TARGET_CATALOG_SCOPE_MISMATCH")
    entry = catalog["sessions"].get(session)
    require(entry and entry["target_id"] == target_id, "MANAGED_TARGET_VERSION_NOT_APPROVED")
    target = ref_json(entry["target"], scope)
    market = ref_json(entry["market"], scope)
    require(target["schema"] == TARGET_SCHEMA and target["publisher"] == "02" and
            target["scope"] == market["scope"] == credential and market["schema"] == INPUT_SCHEMA and
            market["publisher"] == "05" and target["run_id"] == market["run_id"] == run and
            market["target_id"] == target_id == engine.hash_body(target) and
            target["session_date"] == market["session_date"] == session,
            "MANAGED_TARGET_PUBLISHER_OR_SCOPE_MISMATCH")
    return target, market, entry


def session_open(origin, session):
    schedule = native.reference(origin["schedule"])
    require(origin["calendar_rows"] == "cash_core_sessions", "MANAGED_TARGET_REQUIRES_PRIMARY_XNYS_CALENDAR")
    row = next((r for r in schedule["cash_core_sessions"] if r["date"] == session), None)
    require(row is not None, "MANAGED_TARGET_NOT_XNYS_SESSION")
    return timestamp(row["open_at"])


def initial_visibility(store, db, run, approval, previous):
    if previous["kind"] == "daily_close":
        return previous["recorded_at"]
    opening = store.read_record(db, managed_opening.KIND, run)
    require(opening["scope"] == approval["source_scope"] and opening["run_id"] == run and
            opening["opening_baseline"] == approval["opening_baseline"] and
            opening["opening_baseline"]["ledger_snapshot_id"] == previous["ledger_id"] and
            opening["policy_sha256"] == approval["policy_sha256"] and
            opening["plan_sha256"] == approval["opening_admission"]["plan_sha256"],
            "MANAGED_TARGET_OPENING_ADMISSION_MISMATCH")
    return opening["admitted_at"]


def validated_inputs(store, db, run, config, approval, origin, calendar, chain, closed, session, target_id, at):
    target, market, entry = selected_input(store, db, origin, approval, run, session, target_id, at)
    previous = chain[-1]
    prior_day, prior_id = native.opening_binding(list(calendar), session, approval["opening_baseline"], closed)
    require(previous["ledger_id"] == prior_id == target["expected_ledger_id"] and
            previous["event_upper_seq"] == target["expected_event_upper_seq"] and
            previous["as_of"] == calendar[prior_day], "MANAGED_TARGET_STALE_LEDGER")
    policy = config["portal_policy"]["configuration"]
    require(target["account_id"] == config["account_id"] == replay.ACCOUNT and
            target["strategy_id"] == config["strategy_id"] and target["policy_id"] == approval["policy_id"] and
            target["policy_sha256"] == approval["policy_sha256"] and
            target["currency"] == market["currency"] == config["currency"] == "USD" and
            target["asset_class"] == config["asset_class"] == "common_stock" and
            config["mode"] == replay.MODE and market["price_use"] == "raw_open_execution",
            "MANAGED_TARGET_RUN_POLICY_OR_ASSET_MISMATCH")
    opening = session_open(origin, session)
    visible = initial_visibility(store, db, run, approval, previous)
    require(timestamp(target["earliest_execution_at"]) == timestamp(market["observed_at"]) == opening and
            instant(previous["as_of"]) <= instant(visible) <= instant(target["decision_at"]) <=
            instant(entry["target_received_at"]) < instant(opening) <= instant(market["received_at"]) <=
            instant(at) < instant(target["expires_at"]) <= instant(calendar[session]),
            "MANAGED_TARGET_CLOCK_OR_SOURCE_VISIBILITY")
    for cutoff in (target["decision_at"], opening, at):
        replay.effective(store, db, approval["policy_scope"], cutoff, expected=policy)
    return target, market, entry, policy, previous, opening


def peak_nav(store, chain, closed, baseline, as_of):
    opening = chain[baseline["event_upper_seq"]]
    settlements = {baseline["session_date"]: opening, **closed}
    peak = max((engine.decimal(value) for event in chain[baseline["event_upper_seq"]:]
                for key in ("pretrade_nav_exact", "nav_exact") if (value := event.get(key)) is not None),
               default=Decimal(0))
    requests = [snapshot | {"session_date": day, "closed_at": snapshot["as_of"] if day == baseline["session_date"]
                            else snapshot["closed_at"]} for day, snapshot in settlements.items()]
    points, evidence = quote_points(store.path.parent / "data_support", close_batches.authority()["source_id"],
                                    requests, timestamp(as_of))
    for point in points:
        prior_close = settlements[point["session_date"]]
        positions = {sec: engine.decimal(qty) for sec, qty in prior_close["positions"].items()}
        prices = {sec: engine.decimal(price) for sec, price in point["marks"].items()}
        peak = max(peak, engine.valuation(positions, prices, engine.decimal(prior_close["cash"])))
    return peak, {key: row["mark_sha256"] for key, row in evidence.items()}


def within_limit(target, security, side, price):
    bound = target["price_limits"].get(security, {}).get("buy_cap" if side == "buy" else "sell_floor")
    require(bound is not None and engine.decimal(bound) > 0,
            "MANAGED_TARGET_EXECUTION_PRICE_LIMIT", security_id=security)
    limit = engine.decimal(bound)
    return price <= limit if side == "buy" else price >= limit


def affordable_open_buy(capacity, price, rate, cash, reserve, cash_weight):
    """Find whole shares using the same rounded value and fee as the native book."""
    low, high = 0, int(capacity)
    while low < high:
        shares = (low + high + 1) // 2
        value = engine.dollars(shares * price)
        fee = engine.dollars(value * rate)
        if cash - value - fee >= reserve - cash_weight * fee:
            low = shares
        else:
            high = shares - 1
    return Decimal(low)


def opening_ioc(plan, prices, quotes, target, rate, cash, before_nav, cash_weight, run, target_id, opening):
    """Fill only at the opening and end each residual order in the same event."""
    trades, orders = [], []
    reserve = before_nav * cash_weight
    # Native target_fills sorts sells first, then buys by permanent security ID.
    for security, change, _, _, side in plan:
        requested = abs(change)
        liquidity = min(Decimal(int(requested)), Decimal(int(engine.decimal(quotes[security]["executable_quantity"]))))
        quantity = liquidity
        constraints = []
        if not within_limit(target, security, side, prices[security]):
            quantity = Decimal(0)
            constraints.append("price_limit")
        else:
            if liquidity < requested:
                constraints.append("opening_capacity")
            if side == "buy":
                quantity = affordable_open_buy(liquidity, prices[security], rate, cash, reserve, cash_weight)
                if quantity < liquidity:
                    constraints.append("cash_reserve")
        if quantity:
            signed = quantity if side == "buy" else -quantity
            trade, = engine.fills_for({security: signed}, prices, rate)
            trades.append(trade)
            cash += engine.cash_effect([trade])
            reserve -= cash_weight * trade[3]
        cancelled = requested - quantity
        orders.append({"order_id": engine.hash_body([run, target_id, opening, security, side]),
                       "security_id": security, "side": side, "requested_quantity": str(requested),
                       "filled_quantity": str(quantity), "cancelled_quantity": str(cancelled),
                       "state": "partially_filled_cancelled" if quantity and cancelled else
                                "cancelled" if cancelled else "filled",
                       "constraints": constraints})
    return trades, orders


def simulate(run, target_id, target, market, policy, config, previous, opening, at, peak):
    weights = {key: engine.decimal(value) for key, value in target["weights"].items()}
    cash_weight = engine.decimal(target["cash_weight"])
    positions = {key: engine.decimal(value) for key, value in previous["positions"].items()}
    held_or_targeted = positions.keys() | weights.keys()
    require(all(engine.ID_PATTERN.fullmatch(key) and value > 0 for key, value in weights.items()) and
            sum(weights.values(), Decimal(0)) + cash_weight == 1 and
            held_or_targeted == market["quotes"].keys() and len(weights) <= policy["max_positions"],
            "MANAGED_TARGET_WEIGHTS_OR_EXACT_MARKS")
    quote = market["quotes"]
    prices = engine.prices_for({key: value["raw_open"] for key, value in quote.items()}, held_or_targeted)
    cash = engine.decimal(previous["cash"])
    old_fee = engine.decimal(previous["fees_to_date"])
    rate = engine.decimal(str(config["fee_bps"])) / Decimal(10000)
    require(rate <= 1, "MANAGED_TARGET_FEE_LIMIT")
    trades = engine.target_fills(positions, cash, prices, weights, rate, increment=Decimal(1))
    projected, fills = dict(positions), []
    seq = previous["event_upper_seq"] + 1
    before_nav = engine.valuation(positions, prices, cash)
    execution_policy = config.get("open_execution_policy", OPEN_ALL_OR_NONE)
    require(execution_policy in (OPEN_ALL_OR_NONE, OPEN_IOC), "MANAGED_TARGET_UNKNOWN_OPEN_EXECUTION_POLICY")
    orders = None
    if execution_policy == OPEN_IOC:
        trades, orders = opening_ioc(trades, prices, quote, target, rate, cash, before_nav, cash_weight, run, target_id,
                                     opening)
    require(sum((fee for _, _, _, fee, _ in trades), Decimal(0)) <=
            engine.decimal(target["fee_cap"]), "MANAGED_TARGET_FEE_LIMIT")
    for security, change, value, fee, side in trades:
        price = prices[security]
        if orders is None:
            require(within_limit(target, security, side, price), "MANAGED_TARGET_EXECUTION_PRICE_LIMIT",
                    security_id=security)
            require(abs(change) <= engine.decimal(quote[security]["executable_quantity"]),
                    "MANAGED_TARGET_OPEN_LIQUIDITY_NOT_PROVED", security_id=security)
        projected[security] = projected.get(security, Decimal(0)) + change
        fill = {"security_id": security, "quantity": str(abs(change)), "side": side, "price": str(price),
                "notional": str(value), "fee": str(fee), "mode": "paper_simulation"}
        fills.append(fill | {"fill_id": engine.hash_body([run, target_id, opening, fill])})
    projected = {key: quantity for key, quantity in projected.items() if quantity}
    after_cash = cash + engine.cash_effect(trades)
    after_fee = old_fee + sum((fee for _, _, _, fee, _ in trades), Decimal(0))
    require(all(value > 0 for value in projected.values()) and after_cash >= 0, "MANAGED_TARGET_NEGATIVE_BALANCE")
    marks = {key: str(value) for key, value in prices.items()}
    event = {"kind": EVENT_KIND, "event_upper_seq": seq, "as_of": opening, "recorded_at": at,
             "target_id": target_id, "previous_ledger_id": previous["ledger_id"],
             "cash": str(engine.dollars(after_cash)), "positions": {key: str(value) for key, value in projected.items()},
             "fees_to_date": str(engine.dollars(after_fee)), "fills": fills, "marks": marks,
             "pretrade_nav_exact": str(before_nav),
             "nav_exact": str(engine.valuation(projected, prices, after_cash))}
    if orders is not None:
        event.update(open_execution_policy=execution_policy, opening_orders=orders)
    limits = {key: engine.decimal(policy[key]) for key in replay.FIELDS}
    audit = replay.audit([
        {"event_upper_seq": seq - 1, "kind": "reference_nav", "positions": {}, "marks": {}, "nav_exact": str(peak)},
        {"event_upper_seq": seq - 1, "kind": "open_before", "positions": previous["positions"],
         "marks": marks, "nav_exact": str(before_nav)},
        event,
    ], limits, policy["max_positions"])
    return event | {"ledger_id": engine.hash_body(event)}, audit


def evaluate(store, db, run, config, approval, origin, calendar, chain, closed, session, target_id, at):
    target, market, entry, policy, previous, opening = validated_inputs(
        store, db, run, config, approval, origin, calendar, chain, closed, session, target_id, at)
    sources = entry.get("open_input_receipts")
    quote_cutoff = sources["market_registered_at"] if sources else market["received_at"]
    peak, close_evidence = peak_nav(store, chain, closed, approval["opening_baseline"], quote_cutoff)
    event = None
    try:
        event, risk = simulate(run, target_id, target, market, policy, config, previous, opening, at, peak)
        risk = {"status": "accepted", "audit": risk}
    except replay.Rejected as error:
        risk = {"status": "rejected", "reason": error.code, "evidence": error.evidence,
                "limit_action": policy["limit_action"], "drawdown_action": policy["drawdown_action"]}
    if sources and event is not None:
        event.pop("ledger_id")
        event["open_input_receipts"] = sources
        event["ledger_id"] = engine.hash_body(event)
    receipt = {"schema": "03.managed_current_target_receipt.v1", "run_id": run, "target_id": target_id,
               "session_date": session, "scope": approval["source_scope"], "policy_id": approval["policy_id"],
               "policy_sha256": approval["policy_sha256"], "previous_ledger_id": previous["ledger_id"],
               "ledger_snapshot_id": event["ledger_id"] if event else None, "recorded_at": at,
               "opening_at": opening, "target_sha256": entry["target"]["sha256"],
               "market_sha256": entry["market"]["sha256"], "close_mark_sha256s": close_evidence, "risk": risk}
    if sources:
        receipt["open_input_receipts"] = sources
    if event is not None and "opening_orders" in event:
        receipt.update(open_execution_policy=event["open_execution_policy"], opening_orders=event["opening_orders"])
    return event, receipt


def verify_event(store, db, run, config, approval, calendar, chain, closed, event):
    """Called by the native book reader before admitting an increment to its chain."""
    target_id, at = event["target_id"], event["recorded_at"]
    session = event["as_of"][:10]
    expected, receipt = evaluate(store, db, run, config, approval, native.registry()["calendar"],
                                 calendar, chain, closed, session, target_id, at)
    saved = store.read_record(db, RECEIPT_KIND, f"{run}/{target_id}", required=False)
    require(event == expected and saved == receipt and
            store.read_owner(db, RECEIPT_KIND, f"{run}/{session}") == [receipt],
            "MANAGED_TARGET_ATOMIC_RECEIPT_OR_EXECUTION_MISMATCH")


def verify_rejection(store, db, run, config, approval, origin, calendar, chain, closed, receipt):
    session = receipt["session_date"]
    previous_index = next((index for index, event in enumerate(chain)
                           if event["ledger_id"] == receipt["previous_ledger_id"]), None)
    require(previous_index is not None, "MANAGED_TARGET_RISK_RECEIPT_DRIFT")
    event, expected = evaluate(store, db, run, config, approval, origin, calendar, chain[:previous_index + 1],
                               {day: row for day, row in closed.items() if day < session},
                               session, receipt["target_id"], receipt["recorded_at"])
    require(event is None and receipt == expected, "MANAGED_TARGET_RISK_RECEIPT_DRIFT")


def run_authority(state, run, control_registry, control_sha):
    require(state.is_absolute() and state.resolve() == state and state.is_dir() and native.DIGEST.fullmatch(run),
            "MANAGED_TARGET_STATE_OR_RUN_INVALID")
    if control_registry is None:
        require(state == managed_opening.LOCAL_STATE and native.REGISTRY == managed_opening.CANONICAL_REGISTRY,
                "MANAGED_TARGET_REQUIRES_CANONICAL_STATE_AND_AUTHORITY")
        registry = native.registry()
        scope = native.CURRENT
    else:
        require(state.is_relative_to(CONTROL_DIR) and control_registry.is_relative_to(CONTROL_DIR) and
                control_registry != managed_opening.CANONICAL_REGISTRY, "MANAGED_TARGET_CONTROL_STATE_REQUIRED")
        registry = managed_opening.pinned_json(control_registry, control_sha)
        require(registry["schema"] == managed_opening.REGISTRY_SCHEMA and registry["scope"] == CONTROL and
                registry["calendar"] == native.registry()["calendar"], "MANAGED_TARGET_CONTROL_AUTHORITY_INVALID")
        scope = native.CONTROL
    approval = registry["runs"].get(run)
    require(approval is not None and approval["source_scope"] == scope, "MANAGED_TARGET_NO_APPROVED_CURRENT_RUN")
    return registry["calendar"], approval


def receive(state, run, session, target_id, *, control_registry=None, control_sha=None, preflight=False):
    origin, approval = run_authority(state, run, control_registry, control_sha)
    require(native.DIGEST.fullmatch(target_id), "MANAGED_TARGET_ID_INVALID")
    calendar = native.sessions(origin, include_previous=True)
    require(date.fromisoformat(session).isoformat() == session and session in calendar and
            session > approval["opening_baseline"]["session_date"], "MANAGED_TARGET_NOT_XNYS_SESSION")
    store = replay.shared_store(state / "policies.sqlite3")
    if preflight:
        with store.transaction() as db:
            replay.verify_namespace(store, db)
            selected_input(store, db, origin, approval, run, session, target_id, store.now())
        return {"status": "approved_input_read_only", "run_id": run, "target_id": target_id, "session_date": session}
    with replay.transaction(store) as db:
        require(run_authority(state, run, control_registry, control_sha) == (origin, approval),
                "MANAGED_TARGET_AUTHORITY_CHANGED")
        config, policy, chain, closed = native.context(store, db, run, approval["policy_id"], approval, calendar)
        saved = store.read_record(db, RECEIPT_KIND, f"{run}/{target_id}", required=False)
        owner = f"{run}/{session}"
        claimed = store.read_owner(db, RECEIPT_KIND, owner)
        if saved:
            require(claimed == [saved], "MANAGED_TARGET_RECEIPT_OWNER_DRIFT")
            if saved["ledger_snapshot_id"] is None:
                require(saved["session_date"] == session and saved["target_id"] == target_id,
                        "MANAGED_TARGET_RISK_RECEIPT_DRIFT")
                verify_rejection(store, db, run, config, approval, origin, calendar, chain, closed, saved)
            else:
                require(any(event["ledger_id"] == saved["ledger_snapshot_id"] and event.get("target_id") == target_id
                            for event in chain), "MANAGED_TARGET_RECEIPT_WITHOUT_EVENT")
            return {"status": "replayed", "receipt": saved}
        require(not claimed, "MANAGED_TARGET_SESSION_ALREADY_OWNED")
        now = store.now()
        event, receipt = evaluate(store, db, run, config, approval, origin, calendar, chain, closed,
                                  session, target_id, now)
        if event is not None:
            db.execute("INSERT INTO portfolio_events VALUES (?, ?, ?)",
                       (run, event["event_upper_seq"], engine.encoded(event)))
        store.put(db, RECEIPT_KIND, f"{run}/{target_id}", owner, receipt)
        native.context(store, db, run, approval["policy_id"], approval, calendar)
        commit_clock = store.now()
        target, _, _ = selected_input(store, db, origin, approval, run, session, target_id, commit_clock)
        require(instant(receipt["recorded_at"]) <= instant(commit_clock) < instant(target["expires_at"]),
                "MANAGED_TARGET_EXPIRED_DURING_COMMIT")
        replay.effective(store, db, approval["policy_scope"], commit_clock, expected=policy)
    return {"status": "admitted" if event is not None else "risk_rejected", "receipt": receipt}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("preflight", "receive"))
    parser.add_argument("--state", type=Path, default=managed_opening.LOCAL_STATE)
    parser.add_argument("--run", required=True)
    parser.add_argument("--session", required=True)
    parser.add_argument("--target", required=True)
    args = parser.parse_args()
    try:
        result = receive(args.state, args.run, args.session, args.target, preflight=args.operation == "preflight")
    except (ValueError, OSError, KeyError, TypeError, DecimalException, sqlite3.Error) as error:
        result = {"status": "rejected", "reason": getattr(error, "code", str(error))}
    print(json.dumps(result, ensure_ascii=False))
    return 2 if result["status"] == "rejected" else 0


if __name__ == "__main__":
    raise SystemExit(main())
