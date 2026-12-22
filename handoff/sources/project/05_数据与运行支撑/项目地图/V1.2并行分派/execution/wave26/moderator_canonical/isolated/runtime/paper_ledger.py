"""Deterministic opening-only P1 simulator with an append-only SQLite ledger."""
import argparse
from contextlib import closing
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3

from jsonschema import FormatChecker


PROJECT = Path(__file__).resolve().parents[2]
PACK = PROJECT / "05_数据与运行支撑/项目地图/V1.2_P1共用测试包_1.0.0"
SCHEMA = """
CREATE TABLE IF NOT EXISTS intent (
    id TEXT PRIMARY KEY, account TEXT NOT NULL UNIQUE, body TEXT NOT NULL, market TEXT NOT NULL,
    opening_cash TEXT NOT NULL, opening_qty TEXT NOT NULL, status TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS event (
    seq INTEGER PRIMARY KEY, intent_id TEXT NOT NULL REFERENCES intent(id),
    event_id TEXT NOT NULL UNIQUE, kind TEXT NOT NULL, payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS fill (
    fill_id TEXT PRIMARY KEY, intent_id TEXT NOT NULL REFERENCES intent(id),
    seq INTEGER NOT NULL REFERENCES event(seq), qty TEXT NOT NULL, price TEXT NOT NULL, fee TEXT NOT NULL
);
"""
ACTIVE = {"PENDING", "SEND_CLAIMED", "PARTIAL", "QUERY_ORIGINAL"}
TERMINAL = {"NO_CHANGE", "PRICE_OUT_OF_BOUNDS", "RISK_RECHECK_REJECT",
            "WITHDRAWN_BEFORE_SEND", "FILLED", "PARTIAL_REMAINDER_CANCELLED", "CANCELLED"}


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def read(path):
    return json.loads(Path(path).read_bytes())


def hash_body(value):
    return sha256(encoded(value).encode()).hexdigest()


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def amount(raw, precision):
    require(isinstance(raw, str) and re.fullmatch(r"(?:0|[1-9][0-9]*)\.[0-9]{%d}" % precision, raw),
            "INVALID_DECIMAL")
    return Decimal(raw)


def instant(value):
    require(isinstance(value, str) and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", value)
            and FormatChecker().conforms(value, "date-time"),
            "INVALID_TIMESTAMP")
    return value


def frozen_records(manifest):
    control = PACK / "manifest.json"
    require(sha256(control.read_bytes()).hexdigest() == manifest, "MANIFEST_HASH_MISMATCH")
    fixture = PACK / "fixture.json"
    require(sha256(fixture.read_bytes()).hexdigest() == read(control)["sha256"]["fixture.json"],
            "FIXTURE_HASH_MISMATCH")
    return {r["id"]: r["data"] for rows in read(fixture)["records"].values() for r in rows}


def balance(db, row):
    cash, qty, fees = Decimal(row["opening_cash"]), Decimal(row["opening_qty"]), Decimal(0)
    for fill in db.execute("SELECT qty, price, fee FROM fill WHERE intent_id = ? ORDER BY seq", (row["id"],)):
        traded, price, fee = map(Decimal, fill)
        qty += traded
        cash -= traded * price + fee
        fees += fee
    return cash, qty, fees


def receipt(db, row):
    target = json.loads(row["body"])
    market = json.loads(row["market"])
    cash, qty, fees = balance(db, row)
    events = db.execute("SELECT seq, payload FROM event WHERE intent_id = ? ORDER BY seq", (row["id"],)).fetchall()
    seq = events[-1]["seq"]
    as_of = max(json.loads(event["payload"])["at"] for event in events)
    open_qty = Decimal(target["target_quantity"]) - qty
    pending = row["status"] in ACTIVE
    reserve_qty = open_qty if pending else Decimal(0)
    cap = Decimal(target["buy_price_cap"])
    fees_left = Decimal(target["fee_cap"]) - fees if pending else Decimal(0)
    ledger = {
        "source": "03_P1_SQLITE", "scope": "synthetic_only", "manifest_sha256": target["manifest_sha256"],
        "target_id": row["id"], "account_id": row["account"], "instrument_id": target["instrument_id"],
        "card_id": target["card_id"], "config_id": target["config_id"], "position_id": target["position_id"],
        "as_of": as_of, "event_upper_seq": seq,
        "opening_cash": row["opening_cash"], "quantity": f"{qty:.6f}", "cash": f"{cash:.2f}",
        "mark_price": market["open_price"] if as_of >= market["observed_at"] else None, "fees": f"{fees:.2f}",
        "reserved_quantity": f"{reserve_qty:.6f}", "reserved_cash": f"{reserve_qty * cap + fees_left:.2f}",
        "status": row["status"], "currency": target["currency"],
    }
    return {"ledger_id": hash_body(ledger), **ledger}


def get_intent(db, id):
    row = db.execute("SELECT * FROM intent WHERE id = ?", (id,)).fetchone()
    require(row is not None, "INTENT_UNKNOWN")
    return row


def execution_target(document):
    require(isinstance(document, dict), "NO_TARGET")
    target = document.get("target")
    if isinstance(target, dict):
        require(document.get("status") != "ANALYSIS_TARGET"
                and target.get("scope") != "historical_judgment_analysis_only"
                and target.get("target_kind") != "POSITION_WEIGHT_CANDIDATE"
                and target.get("execution_eligibility") is not False
                and target.get("order_authorization") is not False,
                "RESEARCH_TARGET_NOT_EXECUTABLE")
    require(document.get("status") == "TARGET" and isinstance(target, dict), "NO_TARGET")
    return target


def submit(db, document, quote_id, risk_id):
    target = execution_target(document)
    require("execution_profile" not in target, "APPROVED_PROFILE_REQUIRES_CONTINUOUS")
    id = document["target_id"]
    require(id == hash_body(target) and target["scope"] == "synthetic_only" and target["publisher"] == "02",
            "TARGET_CONTENT_MISMATCH")
    records = frozen_records(target["manifest_sha256"])
    position, config, current = (records[key] for key in (target["position_id"], target["config_id"], risk_id))
    quote = records[quote_id]
    decision, earliest, expiry = (instant(target[key])
                                  for key in ("decision_at", "earliest_execution_at", "expires_at"))
    session = records["OPEN-SESSION"]
    require(position["account_id"] == config["account_id"] == current["account_id"] == target["account_id"]
            and position["instrument_id"] == quote["instrument_id"] == target["instrument_id"]
            and position["currency"] == config["currency"] == quote["currency"] == target["currency"] == "USD"
            and config["strategy_id"] == current["strategy_id"] == target["strategy_id"],
            "ACCOUNT_INSTRUMENT_MISMATCH")
    require(position["as_of"] <= decision < earliest == session["open_at"] == quote["observed_at"] < expiry
            and expiry <= session["close_at"] and quote["price_use"] == "raw_execution"
            and session["session_date"] == quote["session_date"], "INVALID_EXECUTION_WINDOW")
    require(config["status"] == current["status"] == "effective"
            and config["effective_at"] <= decision and current["effective_at"] <= earliest,
            "CONFIG_INEFFECTIVE")
    delta = amount(target["target_quantity"], 6) - amount(position["quantity"], 6)
    require(delta >= 0 and delta == delta.to_integral_value(), "P1_ONLY_WHOLE_SHARE_BUY")
    cap = amount(target["buy_price_cap"], 2)
    require(cap > 0 and delta <= amount(config["max_order_qty"], 6), "BASE_ORDER_LIMIT")
    require(delta == 0 or delta * cap + amount(target["fee_cap"], 2)
            <= min(Decimal(position["cash"]), Decimal(config["budget"])), "INSUFFICIENT_CASH")
    market = {**quote, "quote_id": quote_id, "current_risk_id": risk_id,
              "current_max_order_qty": current["max_order_qty"]}
    existing = db.execute("SELECT * FROM intent WHERE id = ?", (id,)).fetchone()
    if existing:
        require(existing["body"] == encoded(target) and existing["market"] == encoded(market),
                "REPLAY_CONTEXT_CONFLICT")
        return receipt(db, existing)
    status = "PENDING"
    if delta == 0:
        status = "NO_CHANGE"
    require(not db.execute("SELECT 1 FROM intent WHERE account = ?", (target["account_id"],)).fetchone(),
            "P1_ACCOUNT_HAS_INITIAL_TARGET")
    db.execute("INSERT INTO intent VALUES (?,?,?,?,?,?,?)",
               (id, target["account_id"], encoded(target), encoded(market), position["cash"], position["quantity"], status))
    db.execute("INSERT INTO event(intent_id,event_id,kind,payload) VALUES (?,?,?,?)",
               (id, "submit:" + id, "submit", encoded({"at": decision, "quote": quote_id, "risk": risk_id})))
    return receipt(db, get_intent(db, id))


def append(db, intent_id, event_id, kind, value):
    require(event_id and not event_id.startswith("submit:"), "INVALID_EVENT_ID")
    row = get_intent(db, intent_id)
    payload = encoded(value)
    duplicate = db.execute("SELECT intent_id, kind, payload FROM event WHERE event_id = ?", (event_id,)).fetchone()
    if duplicate:
        require(tuple(duplicate) == (intent_id, kind, payload), "EVENT_CONTENT_CONFLICT")
        return receipt(db, row)
    target, market = json.loads(row["body"]), json.loads(row["market"])
    cash, qty, fees = balance(db, row)
    status = row["status"]
    when = instant(value["at"])
    remaining = Decimal(target["target_quantity"]) - qty
    require(kind != "withdraw" or when >= target["decision_at"], "WITHDRAWAL_BEFORE_DECISION")
    if kind in ("claim", "fill"):
        require(when == market["observed_at"], "OUTSIDE_OPENING_MATCH")
    if kind in ("unknown", "cancel"):
        require(when >= market["observed_at"], "EXECUTION_EVENT_BEFORE_OPEN")
    if kind == "fill":
        existing = db.execute("""SELECT f.intent_id, e.payload FROM fill f JOIN event e ON e.seq = f.seq
                                 WHERE f.fill_id = ?""", (value["fill_id"],)).fetchone()
        if existing:
            require(tuple(existing) == (intent_id, payload), "FILL_CONTENT_CONFLICT")
            return receipt(db, row)
    require(status not in TERMINAL, "INTENT_TERMINAL")
    if kind == "claim":
        require(status == "PENDING", "SEND_ALREADY_CLAIMED")
        if remaining > amount(market["current_max_order_qty"], 6):
            status = "RISK_RECHECK_REJECT"
        elif amount(market["open_price"], 2) > amount(target["buy_price_cap"], 2):
            status = "PRICE_OUT_OF_BOUNDS"
        else:
            status = "SEND_CLAIMED"
    elif kind == "unknown":
        require(status in {"SEND_CLAIMED", "PARTIAL", "QUERY_ORIGINAL"}, "SEND_NOT_CLAIMED")
        status = "QUERY_ORIGINAL"
    elif kind == "withdraw":
        status = "WITHDRAWN_BEFORE_SEND" if status == "PENDING" else "QUERY_ORIGINAL"
    elif kind == "cancel":
        require(status in {"SEND_CLAIMED", "PARTIAL", "QUERY_ORIGINAL"}, "SEND_NOT_CLAIMED")
        status = "PARTIAL_REMAINDER_CANCELLED" if qty > Decimal(row["opening_qty"]) else "CANCELLED"
    elif kind == "fill":
        require(status in {"SEND_CLAIMED", "PARTIAL", "QUERY_ORIGINAL"}, "SEND_NOT_CLAIMED")
        units, price, fee = (amount(value["qty"], 6), amount(value["price"], 2), amount(value["fee"], 2))
        counterparty_volume = Decimal(market["available_qty"]) - (qty - Decimal(row["opening_qty"]))
        require(bool(value["fill_id"]) and units == units.to_integral_value()
                and 0 < units <= min(remaining, counterparty_volume) and price == Decimal(market["open_price"])
                and units * price + fee <= cash and fees + fee <= Decimal(target["fee_cap"]), "FILL_OUT_OF_BOUNDS")
        if units == remaining:
            status = "FILLED"
        elif status != "QUERY_ORIGINAL":
            status = "PARTIAL"
    else:
        raise ValueError("UNSUPPORTED_EVENT")
    seq = db.execute("INSERT INTO event(intent_id,event_id,kind,payload) VALUES (?,?,?,?)",
                     (intent_id, event_id, kind, payload)).lastrowid
    if kind == "fill":
        db.execute("INSERT INTO fill VALUES (?,?,?,?,?,?)",
                   (value["fill_id"], intent_id, seq, value["qty"], value["price"], value["fee"]))
    db.execute("UPDATE intent SET status=? WHERE id=?", (status, intent_id))
    return receipt(db, get_intent(db, intent_id))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    sub = parser.add_subparsers(dest="action", required=True)
    initial = sub.add_parser("submit")
    initial.add_argument("--target", type=Path, required=True)
    initial.add_argument("--quote", default="QUOTE-OPEN-10")
    initial.add_argument("--risk", default="CONFIG-01")
    advance = sub.add_parser("advance")
    advance.add_argument("--target-id", required=True)
    advance.add_argument("--event-id", required=True)
    advance.add_argument("--kind", choices=("claim", "unknown", "withdraw", "cancel", "fill"), required=True)
    advance.add_argument("--at", required=True)
    advance.add_argument("--fill-id")
    advance.add_argument("--qty")
    advance.add_argument("--price")
    advance.add_argument("--fee")
    lookup = sub.add_parser("lookup")
    lookup.add_argument("--target-id", required=True)
    args = parser.parse_args()
    if args.action == "submit":
        try:
            document = read(args.target)
            target = execution_target(document)
            require("execution_profile" not in target, "APPROVED_PROFILE_REQUIRES_CONTINUOUS")
        except (ValueError, KeyError, TypeError, OSError) as error:
            parser.exit(2, f"{error}\n")
    uri = args.db.resolve().as_uri()
    dsn = uri + ("?mode=ro" if args.action == "lookup" else "?mode=rwc" if args.action == "submit" else "?mode=rw")
    with closing(sqlite3.connect(dsn, uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys = ON")
        if args.action == "lookup":
            db.execute("BEGIN")
            result = receipt(db, get_intent(db, args.target_id))
        else:
            if args.action == "submit":
                db.executescript(SCHEMA)
            db.execute("BEGIN IMMEDIATE")
            with db:
                if args.action == "submit":
                    result = submit(db, document, args.quote, args.risk)
                else:
                    value = {"at": args.at}
                    if args.kind == "fill":
                        value.update(fill_id=args.fill_id, qty=args.qty, price=args.price, fee=args.fee)
                    result = append(db, args.target_id, args.event_id, args.kind, value)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
