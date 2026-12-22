"""Synthetic per-strategy attribution over the existing 03 SQLite account ledger."""
import argparse
from contextlib import closing
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import continuous_paper as engine

POLICY = "whole-share-weighted-deficit-v1"
SCHEMA = """
CREATE TABLE IF NOT EXISTS strategy_batch (
    batch_id TEXT PRIMARY KEY,
    input TEXT NOT NULL,
    plan TEXT NOT NULL,
    target_id TEXT NOT NULL UNIQUE REFERENCES execution_intent(id)
);
CREATE TABLE IF NOT EXISTS strategy_settlement (
    batch_id TEXT PRIMARY KEY REFERENCES strategy_batch(batch_id),
    settled_at TEXT NOT NULL,
    ledger_id TEXT NOT NULL,
    crosses TEXT NOT NULL
);
"""
require, instant, read, digest, encoded = engine.require, engine.instant, engine.read, engine.hash_body, engine.encoded


def units(raw):
    value = engine.amount(raw, 6)
    require(value == value.to_integral_value(), "WHOLE_SHARES_REQUIRED")
    return int(value)


def cents(raw):
    return int(engine.amount(raw, 2) * 100)


def money(value):
    return engine.money(Decimal(value) / 100)


def split_fees(fee, distribution):
    total = sum(distribution.values())
    parts = {owner: divmod(fee * count, total) for owner, count in distribution.items()}
    result = {owner: whole for owner, (whole, _) in parts.items()}
    largest = sorted(parts, key=lambda owner: (-parts[owner][1], owner))
    for owner in largest[:fee - sum(result.values())]:
        result[owner] += 1
    return result


def plan_sides(deltas):
    """Match opposite demand once. Only residual demand goes to the market."""
    buys = {key: amount for key, amount in sorted(deltas.items()) if amount > 0}
    sells = {key: -amount for key, amount in sorted(deltas.items()) if amount < 0}
    crosses = []
    for buyer in buys:
        for seller in sells:
            crossed = min(sells[seller], buys[buyer])
            if crossed:
                crosses.append({"buyer": buyer, "seller": seller, "shares": crossed})
                buys[buyer] -= crossed
                sells[seller] -= crossed
    residual = {key: amount for key, amount in (buys if sum(deltas.values()) > 0 else sells).items() if amount}
    return crosses, residual


def account_tip(db, account):
    row = db.execute(
        """SELECT e.ledger FROM execution_event e JOIN execution_intent i ON i.id=e.target_id
           WHERE i.account_id=? ORDER BY seq DESC LIMIT 1""", (account,)).fetchone()
    require(row is not None, "OPENING_LEDGER_UNKNOWN")
    return json.loads(row["ledger"])


def batch_record(db, key):
    row = db.execute("SELECT * FROM strategy_batch WHERE batch_id=?", (key,)).fetchone()
    require(row is not None, "STRATEGY_BATCH_UNKNOWN")
    return json.loads(row["input"]), json.loads(row["plan"]), row["target_id"]


def strategy_opening(db, batch, start):
    previous = db.execute(
        """SELECT b.batch_id FROM strategy_batch b JOIN execution_intent i ON i.id=b.target_id
           WHERE i.account_id=? ORDER BY i.opening_at DESC LIMIT 1""", (batch["account_id"],)).fetchone()
    if previous:
        prior = view(db, previous["batch_id"])
        require(prior["status"] == "SETTLED" and prior["account"]["ledger_id"] == start["ledger_id"],
                "PRIOR_STRATEGY_SETTLEMENT_REQUIRED")
        require(instant(prior["as_of"]) <= instant(batch["decision_at"]), "STRATEGY_OPENING_NOT_YET_AVAILABLE")
        require("opening_allocations" not in batch, "CANNOT_REALLOCATE_STRATEGY_OPENING")
        return prior["closing"]
    require("opening_allocations" in batch, "OPENING_ALLOCATION_REQUIRED")
    opening = batch["opening_allocations"]
    require(bool(opening) and all(set(item) == {"cash", "quantity", "cumulative_fees"}
                                  for item in opening.values()), "OPENING_ALLOCATION_REQUIRED")
    for field, parse in (("cash", cents), ("quantity", units), ("cumulative_fees", cents)):
        require(sum(parse(item[field]) for item in opening.values()) == parse(start[field]),
                "OPENING_ALLOCATION_MISMATCH:" + field)
    return opening


def submit(db, batch, market):
    required = set("""batch_id scope policy cross_mode account_id instrument_id currency config_id
                   config_sha256 opening_ledger_id market_sha256 market_context_id decision_at
                   earliest_execution_at expires_at buy_price_cap sell_price_floor fee_cap targets""".split())
    require(isinstance(batch, dict) and set(batch) in (required, required | {"opening_allocations"}),
            "BAD_STRATEGY_BATCH_FIELDS")
    key = batch["batch_id"]
    require(isinstance(key, str) and key and batch["scope"] == "synthetic_only"
            and batch["policy"] == POLICY and batch["cross_mode"] in ("disabled", "cash_balanced_open"),
            "STRATEGY_POLICY_UNSUPPORTED")
    require(engine.sha256(market).hexdigest() == batch["market_sha256"], "MARKET_FIXTURE_HASH_MISMATCH")
    existing = db.execute("SELECT input FROM strategy_batch WHERE batch_id=?", (key,)).fetchone()
    if existing:
        require(existing["input"] == encoded(batch), "STRATEGY_BATCH_CONTENT_CONFLICT")
        return view(db, key)
    account, instrument, currency = (batch[field] for field in ("account_id", "instrument_id", "currency"))
    start = account_tip(db, account)
    require(start["status"] in engine.END_STATES and start["ledger_id"] == batch["opening_ledger_id"],
            "STALE_OR_UNRESOLVED_ACCOUNT_LEDGER")
    require((instrument, currency, batch["config_id"], batch["config_sha256"])
            == (start["instrument_id"], start["currency"], start["config_id"], start["config_sha256"]),
            "STRATEGY_BATCH_BINDING_MISMATCH")
    opening = strategy_opening(db, batch, start)
    targets = batch["targets"]
    require(isinstance(targets, dict) and set(targets) == set(opening)
            and all(isinstance(owner, str) and owner.strip() for owner in targets), "STRATEGY_TARGET_SET_INCOMPLETE")
    desired = {}
    for owner, target in targets.items():
        require(set(target) == {"quantity", "reason", "signal_available_at"}
                and isinstance(target["reason"], str) and target["reason"].strip(), "STRATEGY_TARGET_PROVENANCE_MISSING")
        require(instant(target["signal_available_at"]) <= instant(batch["decision_at"]), "STRATEGY_SIGNAL_IN_FUTURE")
        desired[owner] = units(target["quantity"])
    delta = {owner: desired[owner] - units(opening[owner]["quantity"]) for owner in targets}
    net = sum(delta.values())
    crosses, residual = plan_sides(delta)
    cap, floor, fees = (cents(batch[field]) for field in ("buy_price_cap", "sell_price_floor", "fee_cap"))
    require(cap > 0 and floor > 0, "INVALID_STRATEGY_PRICE_LIMITS")
    for owner, position in opening.items():
        out = residual.get(owner, 0)
        # Every participant can owe the whole fee cap if it gets the only fill.
        cash_needed = (out * cap if net > 0 else 0) + (fees if out else 0)
        if batch["cross_mode"] == "cash_balanced_open":
            cash_needed += sum(item["shares"] * cap for item in crosses if item["buyer"] == owner)
        require(cash_needed <= cents(position["cash"]), "STRATEGY_CASH_INSUFFICIENT:" + owner)
    target = {
        "publisher": "02", "scope": "synthetic_only", "manifest_sha256": engine.P1_MANIFEST,
        "card_id": "fixture-netting:" + digest(batch), "batch_id": key,
        "strategy_id": start["strategy_id"], "account_id": account, "instrument_id": instrument,
        "currency": currency, "position_id": start["ledger_id"], "config_id": batch["config_id"],
        "decision_at": batch["decision_at"], "earliest_execution_at": batch["earliest_execution_at"],
        "expires_at": batch["expires_at"], "target_quantity": engine.qty(sum(desired.values())),
        "buy_price_cap": batch["buy_price_cap"], "fee_cap": batch["fee_cap"],
        "market_fixture_sha256": batch["market_sha256"], "market_context_id": batch["market_context_id"],
    }
    if net < 0:
        target["sell_price_floor"] = batch["sell_price_floor"]
    target_id = digest(target)
    engine.submit(db, {"status": "TARGET", "target_id": target_id, "target": target},
                  market, batch["market_sha256"], batch["market_context_id"])
    plan = {"opening": opening, "delta": delta, "offsets": crosses, "residual": residual, "net_shares": net,
            "opening_event_seq": start["event_upper_seq"], "batch_sha256": digest(batch)}
    db.execute("INSERT INTO strategy_batch VALUES (?,?,?,?)", (key, encoded(batch), encoded(plan), target_id))
    return view(db, key)


def assign_fill(ordered_owners, planned, used, count):
    """Allocate each known share by greatest cumulative deficit, staying inside its original intent."""
    apportioned = {}
    total, filled = sum(planned.values()), sum(used.values())
    for position in range(filled + 1, filled + count + 1):
        candidates = [owner for owner in ordered_owners if used[owner] < planned[owner]]
        require(bool(candidates), "FILL_EXCEEDS_RESIDUAL_ORDER")
        owner = max(candidates, key=lambda key: position * planned[key] - total * used[key])
        used[owner] += 1
        apportioned[owner] = apportioned.get(owner, 0) + 1
    return apportioned


def view(db, key):
    batch, plan, target_id = batch_record(db, key)
    state = engine.latest(db, target_id)
    resolved = db.execute("SELECT * FROM strategy_settlement WHERE batch_id=?", (key,)).fetchone()
    state_cash = {owner: cents(row["cash"]) for owner, row in plan["opening"].items()}
    state_quantity = {owner: units(row["quantity"]) for owner, row in plan["opening"].items()}
    fee_total = {owner: 0 for owner in state_cash}
    uses = dict.fromkeys(plan["residual"], 0)
    ordered = sorted(uses)
    fill_allocations, crosses = [], []
    for event in db.execute(
            "SELECT seq,fill FROM execution_event WHERE target_id=? AND fill_id IS NOT NULL ORDER BY seq", (target_id,)):
        fill = json.loads(event["fill"])
        price, fee = cents(fill["price"]), cents(fill["fee"])
        signed = 1 if fill["side"] == "BUY" else -1
        require(signed * plan["net_shares"] > 0, "ACCOUNT_FILL_WRONG_SIDE")
        distribution = assign_fill(ordered, plan["residual"], uses, units(fill["quantity"]))
        allocation_fees = split_fees(fee, distribution)
        allocations = []
        for owner, shares in sorted(distribution.items()):
            cash_delta = -signed * shares * price - allocation_fees[owner]
            fee_total[owner] += allocation_fees[owner]
            state_cash[owner] += cash_delta
            state_quantity[owner] += signed * shares
            allocations.append({"strategy_id": owner, "shares": signed * shares, "fee": money(allocation_fees[owner]),
                                "cash_delta": money(cash_delta)})
        fill_allocations.append({"account_seq": event["seq"], "fill": fill, "strategies": allocations})
    mark = state["mark_price"]
    at = state["as_of"]
    if resolved:
        require(resolved["ledger_id"] == state["ledger_id"], "ACCOUNT_CHANGED_AFTER_STRATEGY_SETTLEMENT")
        crosses = json.loads(resolved["crosses"])
        at = resolved["settled_at"]
        context = json.loads(engine.get_intent(db, target_id)["context"])
        if at >= context["open_at"]:
            mark = context["open_price"]
    for cross in crosses:
        buyer, seller, shares, price = (cross[k] for k in ("buyer", "seller", "shares", "price"))
        value = shares * cents(price)
        state_cash[buyer] -= value
        state_cash[seller] += value
        state_quantity[buyer] += shares
        state_quantity[seller] -= shares
    require(all(cash >= 0 for cash in state_cash.values()) and all(q >= 0 for q in state_quantity.values()),
            "STRATEGY_ALLOCATION_OVERDRAWN")
    require(sum(state_cash.values()) == cents(state["cash"]) and sum(state_quantity.values()) == units(state["quantity"])
            and sum(fee_total.values()) == cents(state["fees"]), "STRATEGY_ACCOUNT_RECONCILIATION_FAILED")
    closing, strategies = {}, {}
    pending = state["status"] in engine.ACTIVE
    for owner, start in plan["opening"].items():
        closing[owner] = {"cash": money(state_cash[owner]), "quantity": engine.qty(state_quantity[owner]),
                          "cumulative_fees": money(cents(start["cumulative_fees"]) + fee_total[owner])}
        remaining = plan["residual"].get(owner, 0) - uses.get(owner, 0) if pending else 0
        desired = units(batch["targets"][owner]["quantity"])
        strategies[owner] = {
            **closing[owner], "external_fees": money(fee_total[owner]),
            "nav": money(state_cash[owner] + state_quantity[owner] * cents(mark)) if mark is not None else None,
            "target_quantity": engine.qty(desired), "unrealized_target_shares": desired - state_quantity[owner],
            "external_reserved_sell_shares": remaining if plan["net_shares"] < 0 else 0,
            "external_buy_notional_hold": money(remaining * cents(batch["buy_price_cap"])) if plan["net_shares"] > 0
            else "0.00",
        }
    if mark is not None:
        expected_nav = cents(state["cash"]) + units(state["quantity"]) * cents(mark)
        require(sum(cents(row["nav"]) for row in strategies.values()) == expected_nav, "STRATEGY_NAV_MISMATCH")
    else:
        expected_nav = None
    fee_hold = cents(batch["fee_cap"]) - cents(state["fees"]) if pending else 0
    require(sum(cents(item["external_buy_notional_hold"]) for item in strategies.values()) + fee_hold
            == cents(state["reserved_cash"])
            and sum(item["external_reserved_sell_shares"] for item in strategies.values())
            == units(state["reserved_sell_quantity"]), "STRATEGY_RESERVATION_RECONCILIATION_FAILED")
    return {
        "source": "03_STRATEGY_ATTRIBUTION_SQLITE", "scope": batch["scope"], "policy": POLICY, "batch_id": key,
        "batch_sha256": plan["batch_sha256"], "currency": batch["currency"], "instrument_id": batch["instrument_id"],
        "status": "SETTLED" if resolved else "AWAITING_SETTLEMENT", "as_of": at,
        "opening": plan["opening"], "closing": closing, "strategies": strategies, "account": state,
        "account_nav": money(expected_nav) if expected_nav is not None else None, "mark_price": mark,
        "share_offsets": plan["offsets"], "external_order": {
            "exists": plan["net_shares"] != 0, "signed_quantity": plan["net_shares"], "residual_by_strategy": plan["residual"],
            "fee_cash_hold": money(fee_hold),
        },
        "external_fill_allocations": fill_allocations, "internal_transfers": crosses,
    }


def settle(db, key, when):
    batch, plan, target_id = batch_record(db, key)
    when = instant(when)
    existing = db.execute("SELECT settled_at FROM strategy_settlement WHERE batch_id=?", (key,)).fetchone()
    if existing:
        require(existing["settled_at"] == when, "SETTLEMENT_CONTENT_CONFLICT")
        return view(db, key)
    state = engine.latest(db, target_id)
    require(state["status"] in engine.END_STATES and when >= state["as_of"], "ACCOUNT_EXECUTION_UNRESOLVED")
    context = json.loads(engine.get_intent(db, target_id)["context"])
    crosses = []
    if (batch["cross_mode"] == "cash_balanced_open" and plan["offsets"]
            and state["status"] in {"NO_CHANGE", "FILLED", "CANCELLED", "PARTIAL_REMAINDER_CANCELLED"}):
        require(when >= context["open_at"], "INTERNAL_TRANSFER_BEFORE_OPEN")
        price = context["open_price"]
        if price is not None and cents(batch["sell_price_floor"]) <= cents(price) <= cents(batch["buy_price_cap"]):
            for transfer in plan["offsets"]:
                identity = {"batch_id": key, "account_id": batch["account_id"], "instrument_id": batch["instrument_id"],
                            "kind": "fixture_internal_transfer", "policy": POLICY, **transfer}
                crosses.append({
                    **transfer, "transfer_id": digest(identity), "price": price, "currency": batch["currency"],
                    "buyer_cash_delta": money(-transfer["shares"] * cents(price)),
                    "seller_cash_delta": money(transfer["shares"] * cents(price)),
                    "fee": "0.00", "occurred_at": context["open_at"], "available_at": when,
                })
    db.execute("INSERT INTO strategy_settlement VALUES (?,?,?,?)", (key, when, state["ledger_id"], encoded(crosses)))
    return view(db, key)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    actions = parser.add_subparsers(dest="action", required=True)
    p = actions.add_parser("submit")
    p.add_argument("--batch", type=Path, required=True)
    p.add_argument("--market", type=Path, required=True)
    p = actions.add_parser("advance")
    p.add_argument("--batch-id", required=True)
    p.add_argument("--event-id", required=True)
    p.add_argument("--kind", choices=("claim", "match", "cancel", "unknown", "withdraw"), required=True)
    p.add_argument("--at", required=True)
    p.add_argument("--slice", type=int)
    p = actions.add_parser("settle")
    p.add_argument("--batch-id", required=True)
    p.add_argument("--at", required=True)
    actions.add_parser("lookup").add_argument("--batch-id", required=True)
    args = parser.parse_args()
    readonly = args.action == "lookup"
    try:
        mode = "ro" if readonly else "rw"
        with closing(sqlite3.connect(args.db.resolve().as_uri() + "?mode=" + mode, uri=True)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            if args.action == "submit":
                db.executescript(SCHEMA)
            db.execute("BEGIN" if readonly else "BEGIN IMMEDIATE")
            with db:
                if args.action == "submit":
                    result = submit(db, read(args.batch), args.market.read_bytes())
                elif args.action == "advance":
                    _, _, target_id = batch_record(db, args.batch_id)
                    engine.advance(db, target_id, args.event_id, args.kind, args.at, args.slice)
                    result = view(db, args.batch_id)
                elif args.action == "settle":
                    result = settle(db, args.batch_id, args.at)
                else:
                    result = view(db, args.batch_id)
    except (ValueError, KeyError, TypeError, sqlite3.Error, OSError) as error:
        parser.exit(2, f"{error}\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
