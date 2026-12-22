"""Opening-only synthetic execution and single-instrument USD ledger."""
import argparse
from contextlib import closing
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys

PROJECT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(PROJECT / "03_风控与交易执行/V1.2自有模拟"))
from paper_ledger import (ACTIVE, TERMINAL, amount, encoded, execution_target, frozen_records, hash_body, instant,
                          read, require)
import p1_send_guard as guard

SOURCE = "03_CONTINUOUS_SQLITE"
P1_MANIFEST = "58b36d4dbd6e0d7a233341bcdfd35fe65a5ed1d2bef2ac20e9ee1860c74685d9"
END_STATES = TERMINAL | {"MARKET_HALTED"}
TARGET_FIELDS = set("""
    publisher scope manifest_sha256 card_id batch_id instrument_id strategy_id account_id
    target_quantity position_id config_id decision_at earliest_execution_at expires_at
    currency buy_price_cap fee_cap
""".split())
SCHEMA = """
CREATE TABLE IF NOT EXISTS execution_intent (
    id TEXT PRIMARY KEY, account_id TEXT NOT NULL, opening_at TEXT NOT NULL,
    target TEXT NOT NULL, context TEXT NOT NULL, opening_balance TEXT NOT NULL,
    UNIQUE (account_id, opening_at)
);
CREATE TABLE IF NOT EXISTS execution_event (
    seq INTEGER PRIMARY KEY, target_id TEXT NOT NULL REFERENCES execution_intent(id),
    event_id TEXT NOT NULL UNIQUE, kind TEXT NOT NULL, request TEXT NOT NULL,
    fill_id TEXT UNIQUE, fill TEXT, ledger_id TEXT UNIQUE, ledger TEXT
);
CREATE INDEX IF NOT EXISTS execution_event_target ON execution_event(target_id, seq);
CREATE TABLE IF NOT EXISTS replay_event (
    event_id TEXT PRIMARY KEY, fill_id TEXT NOT NULL REFERENCES execution_event(fill_id),
    request TEXT NOT NULL
);
"""


def qty(value):
    return f"{value:.6f}"


def money(value):
    return f"{value:.2f}"


def get_intent(db, target_id):
    row = db.execute("SELECT * FROM execution_intent WHERE id=?", (target_id,)).fetchone()
    require(row is not None, "INTENT_UNKNOWN")
    return row


def latest(db, target_id):
    row = db.execute("SELECT ledger FROM execution_event WHERE target_id=? ORDER BY seq DESC LIMIT 1",
                     (target_id,)).fetchone()
    require(row is not None, "INTENT_UNKNOWN")
    return json.loads(row["ledger"])


def mark_pending(ledger):
    return ledger["status"] == "NO_CHANGE" and Decimal(ledger["quantity"]) > 0 and ledger["mark_price"] is None


def context_for(raw, fixture_sha, records, target, context_id):
    require(sha256(raw).hexdigest() == fixture_sha, "MARKET_FIXTURE_HASH_MISMATCH")
    fixture = json.loads(raw)
    require(fixture["version"] == "03-continuous-fixture-1" and fixture["scope"] == "synthetic_only",
            "MARKET_FIXTURE_UNSUPPORTED")
    entry = fixture["contexts"][context_id]
    if "open_at" not in entry:
        session = records[entry["session_id"]]
        quote = records[entry["quote_id"]]
        require(quote["session_date"] == session["session_date"]
                and quote["observed_at"] == session["open_at"]
                and quote["instrument_id"] == target["instrument_id"]
                and quote["currency"] == target["currency"] and quote["price_use"] == "raw_execution",
                "QUOTE_BINDING_MISMATCH")
        open_at, close_at, price = session["open_at"], session["close_at"], quote["open_price"]
        limit = amount(quote["available_qty"], 6)
    else:
        # Newly authored synthetic sessions are explicit UTC opens, with fixed 21:00Z closes.
        open_at, price = instant(entry["open_at"]), entry["open_price"]
        close_at = open_at[:10] + "T21:00:00Z"
        limit = None
    if price is not None:
        require(amount(price, 2) > 0, "INVALID_OPEN_PRICE")
    volume = Decimal(0)
    for units, fee in entry["slices"]:
        count = amount(units, 6)
        require(count == count.to_integral_value() and count > 0, "INVALID_SLICE_QUANTITY")
        amount(fee, 2)
        volume += count
    require((price is not None or volume == 0) and (limit is None or volume <= limit),
            "INVALID_MARKET_FIXTURE_LIQUIDITY")
    return {
        "id": context_id, "fixture_sha256": fixture_sha, "session_id": entry["session_id"],
        "quote_id": entry["quote_id"], "risk_id": entry["risk_id"], "open_at": open_at,
        "close_at": close_at, "open_price": price, "price_use": "raw_execution",
        "slices": entry["slices"], "risk": records[entry["risk_id"]],
        "config": records[target["config_id"]],
    }


def submit(db, document, fixture, fixture_sha, context_id):
    target = execution_target(document)
    require(set(document) == {"status", "target_id", "target"}, "NO_TARGET")
    target_id = document["target_id"]
    first_target = target.get("position_id") == "POS-FLAT"
    fields = TARGET_FIELDS if first_target else TARGET_FIELDS | {"market_fixture_sha256", "market_context_id"}
    if "execution_profile" in target:
        guard.authorize(document, fixture_sha, context_id)
        fields |= {"execution_profile"}
    if not first_target and "sell_price_floor" in target:
        fields |= {"sell_price_floor"}
    require(set(target) == fields and target_id == hash_body(target), "TARGET_CONTENT_MISMATCH")
    require(target["scope"] == "synthetic_only" and target["publisher"] == "02"
            and target["manifest_sha256"] == P1_MANIFEST, "TARGET_SCOPE_MISMATCH")
    require(all(isinstance(target[key], str) and target[key] for key in ("card_id", "batch_id")),
            "TARGET_PROVENANCE_MISSING")
    if not first_target:
        require(target["market_fixture_sha256"] == fixture_sha and target["market_context_id"] == context_id,
                "TARGET_MARKET_MISMATCH")
    records = frozen_records(P1_MANIFEST)
    context = context_for(fixture, fixture_sha, records, target, context_id)
    require(not first_target or context["session_id"] == "OPEN-SESSION", "P1_SESSION_REQUIRED")
    prior = db.execute("SELECT * FROM execution_intent WHERE id=?", (target_id,)).fetchone()
    if prior:
        require(prior["target"] == encoded(target) and prior["context"] == encoded(context),
                "REPLAY_CONTEXT_CONFLICT")
        return latest(db, target_id)
    config, risk = context["config"], context["risk"]
    opening = records["POS-FLAT"]
    account, currency, instrument, strategy = (target[key] for key in
                                              ("account_id", "currency", "instrument_id", "strategy_id"))
    require(account == opening["account_id"] == config["account_id"] == risk["account_id"]
            and currency == opening["currency"] == config["currency"] == risk["currency"] == "USD"
            and instrument == opening["instrument_id"] and strategy == config["strategy_id"] == risk["strategy_id"],
            "ACCOUNT_INSTRUMENT_MISMATCH")
    decision, earliest, expiry = (instant(target[key])
                                  for key in ("decision_at", "earliest_execution_at", "expires_at"))
    require(decision < earliest == context["open_at"] < expiry <= context["close_at"],
            "INVALID_EXECUTION_WINDOW")
    require(config["status"] == risk["status"] == "effective"
            and instant(config["effective_at"]) <= decision and instant(risk["effective_at"]) <= earliest,
            "CONFIG_INEFFECTIVE")
    previous = db.execute(
        """SELECT e.ledger,i.context FROM execution_event e JOIN execution_intent i ON i.id=e.target_id
           WHERE i.account_id=? ORDER BY e.seq DESC LIMIT 1""", (account,)).fetchone()
    if previous:
        start = json.loads(previous["ledger"])
        require(start["status"] in END_STATES, "ACCOUNT_HAS_UNRESOLVED_ORDER")
        require(target["position_id"] == start["ledger_id"] and start["strategy_id"] == strategy,
                "STALE_POSITION_SNAPSHOT")
        require(earliest > start["session_open_at"], "SESSION_ALREADY_PROCESSED")
        require(not mark_pending(start) or json.loads(previous["context"])["open_price"] is None,
                "OPEN_VALUATION_PENDING")
    else:
        require(first_target, "OPENING_POSITION_UNKNOWN")
        start = {**opening, "ledger_id": None, "lots": [], "cumulative_fees": "0.00",
                 "cumulative_realized_pnl_gross": "0.00"}
    require(start["as_of"] <= decision, "POSITION_NOT_YET_AVAILABLE")
    desired = amount(target["target_quantity"], 6)
    require(desired == desired.to_integral_value(), "WHOLE_SHARE_QUANTITY_REQUIRED")
    delta = desired - amount(start["quantity"], 6)
    fee_cap = amount(target["fee_cap"], 2)
    cap = amount(target["buy_price_cap"], 2)
    require(cap > 0 and abs(delta) <= amount(config["max_order_qty"], 6), "BASE_ORDER_LIMIT")
    if delta < 0:
        require("sell_price_floor" in target and amount(target["sell_price_floor"], 2) > 0,
                "SELL_PRICE_FLOOR_REQUIRED")
    else:
        require("sell_price_floor" not in target, "UNEXPECTED_SELL_PRICE_FLOOR")
    side = "BUY" if delta > 0 else "SELL" if delta < 0 else "NONE"
    reserved = abs(delta) * cap + fee_cap if side == "BUY" else fee_cap
    if delta:
        require(reserved <= min(amount(start["cash"], 2), amount(config["budget"], 2)),
                "INSUFFICIENT_CASH")
    if "execution_profile" in target:
        guard.initialize(db)
    db.execute("INSERT INTO execution_intent VALUES (?,?,?,?,?,?)",
               (target_id, account, earliest, encoded(target), encoded(context), encoded(start)))
    state = {
        "source": SOURCE, "scope": "synthetic_only", "manifest_sha256": P1_MANIFEST,
        "market_fixture_sha256": fixture_sha, "market_context_id": context_id,
        "target_id": target_id, "account_id": account, "instrument_id": instrument,
        "strategy_id": strategy, "currency": currency, "card_id": target["card_id"],
        "batch_id": target["batch_id"], "config_id": target["config_id"], "risk_id": context["risk_id"],
        "config_effective_at": config["effective_at"], "config_sha256": hash_body(config),
        "risk_sha256": hash_body(risk), "position_id": target["position_id"],
        "position_as_of": start["as_of"],
        "previous_ledger_id": start["ledger_id"], "decision_at": decision, "expires_at": expiry,
        "session_id": context["session_id"], "session_open_at": earliest, "quote_id": context["quote_id"],
        "opening_cash": start["cash"], "opening_quantity": start["quantity"],
        "cash": start["cash"], "quantity": start["quantity"], "lots": start["lots"],
        "side": side, "target_quantity": target["target_quantity"], "order_quantity": qty(abs(delta)),
        "filled_quantity": "0.000000", "unfilled_quantity": qty(abs(delta)),
        "fees": "0.00", "cumulative_fees": start["cumulative_fees"],
        "realized_pnl_gross": "0.00", "cumulative_realized_pnl_gross": start["cumulative_realized_pnl_gross"],
        "status": "PENDING" if delta else "NO_CHANGE",
    }
    return record(db, target, context, state, "submit:" + target_id, "submit", {"at": decision})


def record(db, target, context, state, event_id, kind, request, fill=None):
    state.pop("ledger_id", None)
    receipt_at = request["at"]
    seq = db.execute(
        """INSERT INTO execution_event(target_id,event_id,kind,request,fill_id,fill)
           VALUES (?,?,?,?,?,?)""",
        (state["target_id"], event_id, kind, encoded(request),
         fill["fill_id"] if fill else None, encoded(fill) if fill else None)).lastrowid
    remaining = Decimal(state["unfilled_quantity"]) if state["status"] in ACTIVE else Decimal(0)
    sell_reserve = remaining if state["side"] == "SELL" else Decimal(0)
    fee_reserve = Decimal(target["fee_cap"]) - Decimal(state["fees"]) if remaining else Decimal(0)
    buy_reserve = remaining * Decimal(target["buy_price_cap"]) if state["side"] == "BUY" else Decimal(0)
    cash_reserve = buy_reserve + fee_reserve
    available_cash = Decimal(state["cash"]) - cash_reserve
    available_qty = Decimal(state["quantity"]) - sell_reserve
    require(available_cash >= 0 and available_qty >= 0, "OVERCOMMITTED_LEDGER")
    recheck = state.get("pre_send_recheck")
    opening_valid = recheck is None or recheck["reason"] == guard.PASSED
    mark = context["open_price"] if opening_valid and receipt_at >= context["open_at"] else None
    state.update({
        "event_upper_seq": seq, "as_of": receipt_at,
        "mark_price": mark, "mark_as_of": context["open_at"] if mark is not None else None,
        "net_asset_value": money(Decimal(state["cash"]) + Decimal(state["quantity"]) * Decimal(mark))
        if mark is not None else None,
        "reserved_quantity": qty(remaining), "reserved_sell_quantity": qty(sell_reserve),
        "reserved_cash": money(cash_reserve), "available_cash": money(available_cash),
        "available_quantity": qty(available_qty),
        "position_cost_gross": money(sum(Decimal(lot["quantity"]) * Decimal(lot["price"])
                                         for lot in state["lots"])),
    })
    ledger_id = hash_body(state)
    state["ledger_id"] = ledger_id
    db.execute("UPDATE execution_event SET ledger_id=?,ledger=? WHERE seq=?", (ledger_id, encoded(state), seq))
    return state


def mark_at_open(db, target, context, state, event_id, request):
    when = request["at"]
    require(state["status"] == "NO_CHANGE" and state["side"] == "NONE"
            and Decimal(state["quantity"]) > 0 and state["quantity"] == state["opening_quantity"]
            and state["cash"] == state["opening_cash"] and state["fees"] == state["reserved_cash"] == "0.00"
            and all(state[key] == "0.000000" for key in
                    ("order_quantity", "filled_quantity", "unfilled_quantity", "reserved_quantity", "reserved_sell_quantity")),
            "OPEN_VALUATION_POSITION_NOT_ELIGIBLE")
    require(when == context["open_at"] and when >= state["as_of"], "OPEN_VALUATION_TIME_MISMATCH")
    require(state["mark_price"] is None, "OPEN_VALUATION_ALREADY_RECORDED")
    require(context["price_use"] == "raw_execution" and context["open_price"] is not None,
            "OPEN_VALUATION_QUOTE_UNAVAILABLE")
    later = db.execute(
        """SELECT 1 FROM execution_event e JOIN execution_intent i ON i.id=e.target_id
           WHERE i.account_id=? AND e.seq>? LIMIT 1""", (state["account_id"], state["event_upper_seq"])).fetchone()
    require(later is None, "OPEN_VALUATION_STALE")
    return record(db, target, context, state, event_id, "mark-open", request)


def advance(db, target_id, event_id, kind, when, slice_number):
    when = instant(when)
    require(event_id and not event_id.startswith("submit:"), "INVALID_EVENT_ID")
    require((kind == "match") == (slice_number is not None), "SLICE_ARGUMENT_MISMATCH")
    target_row = get_intent(db, target_id)
    target, context = map(json.loads, (target_row["target"], target_row["context"]))
    state = latest(db, target_id)
    request = {"at": when, **({"slice": slice_number} if kind == "match" else {})}
    previous = db.execute("SELECT target_id,kind,request FROM execution_event WHERE event_id=?",
                          (event_id,)).fetchone()
    if previous:
        require(tuple(previous) == (target_id, kind, encoded(request)), "EVENT_CONTENT_CONFLICT")
        return state
    fill_id = f"{target_id}:open:{slice_number}"
    alias = db.execute("SELECT fill_id,request FROM replay_event WHERE event_id=?", (event_id,)).fetchone()
    if alias:
        require(kind == "match" and tuple(alias) == (fill_id, encoded(request)), "EVENT_CONTENT_CONFLICT")
        return state
    if kind == "mark-open":
        return mark_at_open(db, target, context, state, event_id, request)
    if kind == "match":
        known = db.execute("SELECT request FROM execution_event WHERE fill_id=?", (fill_id,)).fetchone()
        if known:
            require(when >= json.loads(known["request"])["at"], "REPLAY_BEFORE_FIRST_RECEIPT")
            db.execute("INSERT INTO replay_event VALUES (?,?,?)", (event_id, fill_id, encoded(request)))
            return state
    status = state["status"]
    require(status not in END_STATES, "INTENT_TERMINAL")
    require(when >= state["as_of"], "EVENT_OUT_OF_ORDER")
    open_at = context["open_at"]
    if kind != "withdraw":
        require(when >= open_at, "EXECUTION_EVENT_BEFORE_OPEN")
    remaining = Decimal(state["unfilled_quantity"])
    fill = None
    if kind == "claim":
        require(status == "PENDING" and when == open_at, "CLAIM_OUTSIDE_OPENING_OR_ALREADY_CLAIMED")
        risk = context["risk"]
        price = context["open_price"]
        if target.get("execution_profile") == guard.PROFILE:
            status, recheck = guard.recheck(db, target, context, state, when)
            state["pre_send_recheck"] = recheck
        elif (remaining > amount(risk["max_order_qty"], 6)
                or Decimal(state["reserved_cash"]) > amount(risk["budget"], 2)):
            status = "RISK_RECHECK_REJECT"
        elif price is None:
            status = "MARKET_HALTED"
        elif ((state["side"] == "BUY" and Decimal(price) > Decimal(target["buy_price_cap"]))
              or (state["side"] == "SELL" and Decimal(price) < Decimal(target["sell_price_floor"]))):
            status = "PRICE_OUT_OF_BOUNDS"
        else:
            status = "SEND_CLAIMED"
    elif kind == "withdraw":
        status = "WITHDRAWN_BEFORE_SEND" if status == "PENDING" else "QUERY_ORIGINAL"
    else:
        require(status in {"SEND_CLAIMED", "PARTIAL", "QUERY_ORIGINAL"}, "SEND_NOT_CLAIMED")
        if kind == "unknown":
            status = "QUERY_ORIGINAL"
        elif kind == "cancel":
            status = "PARTIAL_REMAINDER_CANCELLED" if Decimal(state["filled_quantity"]) else "CANCELLED"
        else:
            count = db.execute("SELECT COUNT(*) FROM execution_event WHERE target_id=? AND fill_id IS NOT NULL",
                               (target_id,)).fetchone()[0]
            require(slice_number == count + 1 and slice_number <= len(context["slices"]),
                    "INVALID_MATCH_SLICE")
            units, fee = map(Decimal, context["slices"][slice_number - 1])
            units = min(units, remaining)
            require(units > 0 and Decimal(state["fees"]) + fee <= Decimal(target["fee_cap"]),
                    "FILL_OUT_OF_BOUNDS")
            price = Decimal(context["open_price"])
            fill = {"fill_id": fill_id, "side": state["side"], "quantity": qty(units),
                    "price": money(price), "fee": money(fee), "currency": state["currency"],
                    "occurred_at": open_at, "available_at": when, "instrument_id": state["instrument_id"]}
            apply_fill(state, units, price, fee)
            status = "FILLED" if units == remaining else "QUERY_ORIGINAL" if status == "QUERY_ORIGINAL" else "PARTIAL"
    state["status"] = status
    return record(db, target, context, state, event_id, kind, request, fill)


def receive_open(db, target_id, event_id, received_at):
    state = latest(db, target_id)
    # The caller supplies the receipt clock. The original actions compare it with the sealed open.
    kind = "mark-open" if state["status"] == "NO_CHANGE" and Decimal(state["quantity"]) > 0 else "claim"
    return advance(db, target_id, event_id, kind, received_at, None)


def apply_fill(state, units, price, fee):
    value = units * price
    cash = Decimal(state["cash"])
    holding = Decimal(state["quantity"])
    if state["side"] == "BUY":
        holding += units
        cash -= value + fee
        state["lots"].append({"quantity": qty(units), "price": money(price)})
    else:
        require(units <= holding, "INSUFFICIENT_POSITION")
        holding -= units
        cash += value - fee
        to_close, sold_cost = units, Decimal(0)
        while to_close:
            lot = state["lots"][0]
            size = Decimal(lot["quantity"])
            used = min(size, to_close)
            sold_cost += used * Decimal(lot["price"])
            to_close -= used
            if used == size:
                state["lots"].pop(0)
            else:
                lot["quantity"] = qty(size - used)
        gross = value - sold_cost
        state["realized_pnl_gross"] = money(Decimal(state["realized_pnl_gross"]) + gross)
        state["cumulative_realized_pnl_gross"] = money(Decimal(state["cumulative_realized_pnl_gross"]) + gross)
    state["cash"], state["quantity"] = money(cash), qty(holding)
    state["fees"] = money(Decimal(state["fees"]) + fee)
    state["cumulative_fees"] = money(Decimal(state["cumulative_fees"]) + fee)
    state["filled_quantity"] = qty(Decimal(state["filled_quantity"]) + units)
    state["unfilled_quantity"] = qty(abs(Decimal(state["target_quantity"]) - holding))


def history(db, account_id):
    rows = db.execute(
        """SELECT e.event_id,e.kind,e.seq,e.fill,e.ledger FROM execution_event e
           JOIN execution_intent i ON i.id=e.target_id WHERE i.account_id=? ORDER BY e.seq""", (account_id,))
    events, periods = [], []
    for row in rows:
        event = dict(row)
        event["fill"] = json.loads(row["fill"]) if row["fill"] else None
        event["ledger"] = json.loads(row["ledger"])
        events.append(event)
        if event["kind"] == "mark-open":
            # Keep the decision event, but export one confirmed valuation for its target.
            require(periods and periods[-1]["target_id"] == event["ledger"]["target_id"], "OPEN_VALUATION_CHAIN_MISMATCH")
            periods[-1] = event["ledger"]
        elif event["ledger"]["status"] in END_STATES:
            periods.append(event["ledger"])
    require(bool(events), "ACCOUNT_UNKNOWN")
    first = events[0]["ledger"]
    return {"source": SOURCE, "scope": first["scope"], "account_id": account_id, "currency": first["currency"],
            "initial": {"position_id": first["position_id"], "as_of": first["position_as_of"],
                        "cash": first["opening_cash"], "quantity": first["opening_quantity"],
                        "net_asset_value": first["opening_cash"]},
            "confirmed_through_seq": periods[-1]["event_upper_seq"] if periods else 0,
            "periods": periods, "events": events, "latest": events[-1]["ledger"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    sub = parser.add_subparsers(dest="action", required=True)
    subm = sub.add_parser("submit")
    subm.add_argument("--target", type=Path, required=True)
    subm.add_argument("--market", type=Path, required=True)
    subm.add_argument("--market-sha256", required=True)
    subm.add_argument("--context", required=True)
    adv = sub.add_parser("advance")
    adv.add_argument("--target-id", required=True)
    adv.add_argument("--event-id", required=True)
    adv.add_argument("--kind", choices=("claim", "unknown", "withdraw", "cancel", "match", "mark-open"), required=True)
    adv.add_argument("--at", required=True)
    adv.add_argument("--slice", type=int)
    opening = sub.add_parser("receive-open", help="Process one synthetic opening receipt")
    opening.add_argument("--target-id", required=True)
    opening.add_argument("--event-id", required=True)
    opening.add_argument("--received-at", required=True, help="Observed P1 receipt time in UTC, not a requested fill time")
    evidence = sub.add_parser("record-opening-evidence", help="Receive one sealed synthetic P1 rehearsal snapshot")
    evidence.add_argument("--target-id", required=True)
    evidence.add_argument("--evidence-id", required=True)
    sub.add_parser("lookup").add_argument("--target-id", required=True)
    sub.add_parser("history").add_argument("--account", required=True)
    args = parser.parse_args()
    read_only = args.action in {"lookup", "history"}
    mode = "ro" if read_only else "rwc" if args.action == "submit" else "rw"
    try:
        if args.action == "submit":
            document = read(args.target)
            target = execution_target(document)
            if "execution_profile" in target:
                guard.authorize(document, args.market_sha256, args.context)
        with closing(sqlite3.connect(args.db.resolve().as_uri() + "?mode=" + mode, uri=True)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys = ON")
            if args.action == "submit":
                db.executescript(SCHEMA)
            db.execute("BEGIN" if read_only else "BEGIN IMMEDIATE")
            with db:
                if args.action == "submit":
                    result = submit(db, document, args.market.read_bytes(), args.market_sha256, args.context)
                elif args.action == "advance":
                    result = advance(db, args.target_id, args.event_id, args.kind, args.at, args.slice)
                elif args.action == "receive-open":
                    result = receive_open(db, args.target_id, args.event_id, args.received_at)
                elif args.action == "record-opening-evidence":
                    intent = get_intent(db, args.target_id)
                    require(latest(db, args.target_id)["status"] == "PENDING", "OPENING_EVIDENCE_AFTER_SEND_DECISION")
                    result = guard.record_evidence(db, json.loads(intent["target"]), args.target_id, args.evidence_id)
                elif args.action == "lookup":
                    result = latest(db, args.target_id)
                else:
                    result = history(db, args.account)
    except (ValueError, KeyError, TypeError, sqlite3.Error, OSError) as error:
        parser.exit(2, f"{error}\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
