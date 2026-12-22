"""Isolated SQLite ledger for an SPY opening-price and dividend research replay."""
import argparse
from contextlib import closing
from datetime import date
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
WAVE2 = HERE.parent / "wave2"
ETF_PATH = WAVE2 / "run/etf_for_03.json"
ETF_SHA = "de8fcf03828bae6941a415cdceb04c45ccaf2c88baa1c40145430d5c52c34160"
SCOPE = "isolated_etf_historical_research_simulation"
SCHEMA = """
CREATE TABLE IF NOT EXISTS ledger_config (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    body TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ledger_event (
    seq INTEGER PRIMARY KEY,
    event_key TEXT NOT NULL UNIQUE,
    request TEXT NOT NULL,
    ledger_id TEXT NOT NULL UNIQUE,
    snapshot TEXT NOT NULL
);
"""
sys.path.insert(0, str(PROJECT / "03_风控与交易执行/V1.2自有模拟"))
from historical_portfolio import dollars, prices_for
from paper_ledger import encoded, hash_body, require

MICROS_PER_CENT = 10_000


def source_packet():
    raw = ETF_PATH.read_bytes()
    require(sha256(raw).hexdigest() == ETF_SHA, "ETF_SOURCE_SHA_MISMATCH")
    pack = json.loads(raw)
    instrument = pack["instrument"]
    require(pack["scope"] == "historical_research_only"
            and pack["version"] == "V1.2.05.etf_asset_context.v1"
            and not pack["can_create_execution_target"]
            and instrument["asset_class"] == "ETF" and instrument["currency"] == "USD",
            "ETF_SCOPE_MISMATCH")
    actions = pack["corporate_actions"]
    require(len(actions) == 1 and actions[0]["instrument_id"] == instrument["instrument_id"]
            and actions[0]["event_type"] == "cash_distribution"
            and actions[0]["cash_currency"] == "USD", "ETF_ACTION_SCOPE_MISMATCH")
    action = actions[0]
    require(action["ex_date"] < action["record_date"] < action["us_pay_date"], "ETF_ACTION_DATES_INVALID")
    return pack, instrument["instrument_id"], action


def precise_micros(value):
    micros = Decimal(value) * 1_000_000
    require(micros.is_finite() and micros == micros.to_integral_value(), "INVALID_RECEIVABLE_PRECISION")
    return int(micros)


def cash_cents(value):
    return int(dollars(Decimal(value)) * 100)


def display_units(integer, scale):
    return f"{Decimal(integer).scaleb(-scale):.{scale}f}"


def connect(path, writable):
    uri = path.resolve().as_uri() + ("?mode=rwc" if writable else "?mode=ro")
    db = sqlite3.connect(uri, uri=True, timeout=10)
    db.row_factory = sqlite3.Row
    if writable:
        db.execute("PRAGMA synchronous=FULL")
    return db


def persist_event(db, key, request, previous, *, kind, business_date, event_at_utc,
                  shares_delta=0, cash_delta_cents=0, receivable_delta_micros=0, **detail):
    seq = 0 if previous is None else previous["event_seq"] + 1
    position = shares_delta + (previous["position_shares"] if previous else 0)
    cash = cash_delta_cents + (previous["available_cash_cents"] if previous else 0)
    receivable = receivable_delta_micros + (previous["receivable_micros"] if previous else 0)
    require(min(position, cash, receivable) >= 0, "NONNEGATIVE_BALANCE_REQUIRED")
    row = {
        "event_seq": seq, "event_key": key, "kind": kind, "business_date": business_date,
        "event_at_utc": event_at_utc, "previous_ledger_id": previous["ledger_id"] if previous else None,
        "request_sha256": hash_body(request),
        "position_delta_shares": shares_delta, "cash_delta_cents": cash_delta_cents,
        "receivable_delta_micros": receivable_delta_micros, "position_shares": position,
        "available_cash_cents": cash, "receivable_micros": receivable, "detail": detail,
    }
    row["ledger_id"] = hash_body(row)
    db.execute("INSERT INTO ledger_event VALUES(?,?,?,?,?)",
               (seq, key, encoded(request), row["ledger_id"], encoded(row)))
    return row


def initialize(path, opening_cash_cents):
    require(type(opening_cash_cents) is int and 0 < opening_cash_cents <= 1_000_000_000_00,
            "INVALID_OPENING_CASH")
    pack, instrument, action = source_packet()
    first_day = min(row["session_date"] for row in pack["opening_references"])
    config = {"scope": SCOPE, "currency": "USD", "instrument_id": instrument,
              "input_sha256": ETF_SHA, "action_id": action["event_id"],
              "opening_cash_cents": opening_cash_cents, "commission_cents_per_fill": 0,
              "trade_cash_policy": "immediate book-only modeled cash on historical opening reference",
              "dividend_policy": "gross exact receivable; modeled pay date; round only cash to cents"}
    with closing(connect(path, True)) as db, db:
        db.executescript(SCHEMA)
        db.execute("BEGIN IMMEDIATE")
        prior = db.execute("SELECT body FROM ledger_config WHERE singleton=1").fetchone()
        if prior:
            require(prior["body"] == encoded(config), "CONFIG_CONFLICT")
            row = db.execute("SELECT snapshot FROM ledger_event WHERE seq=0").fetchone()
            require(row is not None, "INITIAL_EVENT_MISSING")
            return {"state": "REPLAYED", "event": json.loads(row["snapshot"])}
        db.execute("INSERT INTO ledger_config VALUES(1,?)", (encoded(config),))
        event = persist_event(db, "INITIAL_CASH", config, None, kind="initial_cash",
                              business_date=first_day, event_at_utc=None,
                              cash_delta_cents=opening_cash_cents, origin="modeled_research_cash")
        return {"state": "INSERTED", "event": event}


def trade_terms(pack, instrument, action, accrued, args):
    require(type(args.shares) is int and 0 < args.shares <= 100_000, "INVALID_TRADE_QUANTITY")
    require(args.day < action["ex_date"] or accrued is not None, "EX_DATE_ACCRUAL_REQUIRED_BEFORE_TRADE")
    markets = [row for row in pack["opening_references"] if row["session_date"] == args.day]
    require(len(markets) == 1, "OPEN_REFERENCE_UNAVAILABLE")
    mark = markets[0]
    require(mark["instrument_id"] == instrument and mark["price_basis"] == "vendor_split_normalized"
            and mark["checked_close_factor"] == "1" and mark["currency"] == "USD",
            "OPEN_REFERENCE_BINDING_MISMATCH")
    price = prices_for({instrument: mark["observed_open_price"]}, {instrument})[instrument]
    quantity = args.shares if args.kind == "buy" else -args.shares
    return {
        "event_at_utc": mark["session_open_at"], "shares_delta": quantity,
        "cash_delta_cents": cash_cents(-quantity * price),
        "fill_state": "MODELED_HISTORICAL_OPEN", "native_market_fill_id": None,
        "cash_settlement_confirmed_at": None, "reference_price_usd": str(price),
        "reference_sha256": hash_body([ETF_SHA, mark]), "capacity_observed": None,
    }


def distribution_terms(action, accrued, previous, args):
    if args.kind == "accrue":
        require(args.day == action["ex_date"], "DISTRIBUTION_WRONG_EX_DATE")
        require(previous["business_date"] < args.day, "MISSING_PRE_EX_POSITION")
        quantity = previous["position_shares"]
        rate = precise_micros(action["cash_per_share_usd"])
        return {"event_at_utc": None, "receivable_delta_micros": quantity * rate,
                "entitlement_shares": quantity, "per_share_micros": rate,
                "issuer_notice_sha256": action["issuer_notice_sha256"],
                "recognition_basis": "pre-ex holding; ex-date, time unknown"}
    require(args.day == action["us_pay_date"], "DISTRIBUTION_WRONG_US_PAY_DATE")
    require(accrued is not None, "PAYMENT_REQUIRES_ACCRUAL")
    exact = accrued["receivable_delta_micros"]
    require(previous["receivable_micros"] == exact, "RECEIVABLE_BALANCE_MISMATCH")
    paid = cash_cents(Decimal(exact).scaleb(-6))
    return {"event_at_utc": None, "cash_delta_cents": paid, "receivable_delta_micros": -exact,
            "entitlement_shares": accrued["detail"]["entitlement_shares"],
            "accrual_ledger_id": accrued["ledger_id"], "rounding_delta_micros": paid * MICROS_PER_CENT - exact,
            "confirmed_broker_cash_posting": None, "recognition_basis": "US pay date; posting time unknown"}


def append(path, args):
    require(path.is_file(), "LEDGER_NOT_INITIALIZED")
    pack, instrument, action = source_packet()
    action = {**action, "issuer_notice_sha256": pack["input_bindings"]["issuer_notice"]["sha256"]}
    is_trade = args.kind in {"buy", "sell"}
    if is_trade:
        require(args.trade_id and args.trade_id.isascii() and args.trade_id.isalnum()
                and len(args.trade_id) <= 40 and args.shares is not None, "TRADE_ID_AND_SHARES_REQUIRED")
        key = "TRADE:" + args.trade_id
        request = {"kind": args.kind, "business_date": args.day, "shares": args.shares, "trade_id": args.trade_id}
    else:
        require(args.trade_id is None and args.shares is None, "DISTRIBUTION_INPUT_CONFLICT")
        key = f"{action['event_id']}:{args.kind}"
        request = {"kind": args.kind, "business_date": args.day, "action_id": action["event_id"]}
    request.update(instrument_id=instrument, input_sha256=ETF_SHA)
    accrual_key = f"{action['event_id']}:accrue"
    with closing(connect(path, True)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        config = db.execute("SELECT body FROM ledger_config WHERE singleton=1").fetchone()
        require(config is not None and json.loads(config["body"])["input_sha256"] == ETF_SHA, "CONFIG_SOURCE_DRIFT")
        old = db.execute("SELECT request,snapshot FROM ledger_event WHERE event_key=?", (key,)).fetchone()
        if old is not None:
            require(old["request"] == encoded(request), "EVENT_KEY_PAYLOAD_CONFLICT")
            return {"state": "REPLAYED", "event": json.loads(old["snapshot"])}
        row = db.execute("SELECT snapshot FROM ledger_event ORDER BY seq DESC LIMIT 1").fetchone()
        require(row is not None, "INITIAL_EVENT_MISSING")
        previous = json.loads(row["snapshot"])
        require(previous["business_date"] <= args.day, "OUT_OF_ORDER_BUSINESS_DATE")
        row = db.execute("SELECT snapshot FROM ledger_event WHERE event_key=?", (accrual_key,)).fetchone()
        accrued = json.loads(row["snapshot"]) if row else None
        terms = (trade_terms(pack, instrument, action, accrued, args) if is_trade
                 else distribution_terms(action, accrued, previous, args))
        event = persist_event(db, key, request, previous, kind=args.kind, business_date=args.day, **terms)
        return {"state": "INSERTED", "event": event}


def snapshot(path):
    with closing(connect(path, False)) as db:
        db.execute("BEGIN")
        meta = db.execute("SELECT body FROM ledger_config WHERE singleton=1").fetchone()
        require(meta is not None, "LEDGER_NOT_INITIALIZED")
        events = []
        for row in db.execute("SELECT seq,event_key,request,ledger_id,snapshot FROM ledger_event ORDER BY seq"):
            event = json.loads(row["snapshot"])
            calculated = {key: val for key, val in event.items() if key != "ledger_id"}
            predecessor = events[-1] if events else None
            require(row["seq"] == event["event_seq"] == len(events)
                    and row["event_key"] == event["event_key"]
                    and row["ledger_id"] == event["ledger_id"] == hash_body(calculated)
                    and event["request_sha256"] == hash_body(json.loads(row["request"]))
                    and event["previous_ledger_id"] == (predecessor["ledger_id"] if predecessor else None),
                    "LEDGER_CHAIN_INVALID")
            events.append(event)
        require(bool(events), "EMPTY_LEDGER")
        last = events[-1]
        return {"config": json.loads(meta["body"]), "events": events,
                "position_shares": last["position_shares"],
                "available_cash_usd": display_units(last["available_cash_cents"], 2),
                "receivable_usd": display_units(last["receivable_micros"], 6),
                "ledger_id": last["ledger_id"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parsers = parser.add_subparsers(dest="operation", required=True)
    init = parsers.add_parser("initialize")
    init.add_argument("--cash-cents", type=int, required=True)
    apply = parsers.add_parser("append")
    apply.add_argument("kind", choices=("buy", "sell", "accrue", "pay"))
    apply.add_argument("day")
    apply.add_argument("--shares", type=int)
    apply.add_argument("--trade-id")
    parsers.add_parser("snapshot")
    args = parser.parse_args()
    path = args.database.resolve()
    try:
        require(HERE in path.parents, "DATABASE_OUTSIDE_WAVE3")
        if args.operation == "initialize":
            result = initialize(path, args.cash_cents)
        elif args.operation == "append":
            require(date.fromisoformat(args.day).isoformat() == args.day, "INVALID_BUSINESS_DATE")
            result = append(path, args)
        else:
            result = snapshot(path)
    except (ValueError, KeyError, sqlite3.Error) as error:
        print(json.dumps({"state": "REJECTED", "reason": str(error)}))
        raise SystemExit(2) from error
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
