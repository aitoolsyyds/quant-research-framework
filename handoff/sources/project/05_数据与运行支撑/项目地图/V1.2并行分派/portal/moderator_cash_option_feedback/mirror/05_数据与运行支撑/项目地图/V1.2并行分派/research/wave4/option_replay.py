"""Append-only, single-position option research replay with isolated SQLite storage."""
import argparse
from contextlib import closing
from datetime import date, datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys

from build_inputs import HERE, PROJECT, require

sys.path.insert(0, str(PROJECT / "03_风控与交易执行/V1.2自有模拟"))
from paper_ledger import encoded, hash_body

SCOPE = "historical_option_research_simulation"
CONFIG = """
CREATE TABLE IF NOT EXISTS research_book (
    account TEXT PRIMARY KEY,
    config TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS research_event (
    account TEXT NOT NULL REFERENCES research_book(account),
    seq INTEGER NOT NULL,
    kind TEXT NOT NULL,
    request TEXT NOT NULL,
    ledger_id TEXT NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (account, seq),
    UNIQUE (account, kind)
);
"""
PREVIOUS = {"open": "initial_cash", "mark": "open", "expiry": "mark", "cash_delivery": "expiry", "close": "mark"}
NATIVE_UNKNOWN = {"broker_fill_id": None, "actual_account_position": None, "exercise_instruction": None,
                  "actual_exercise": None, "actual_assignment": None, "actual_cash_or_share_delivery": None}


def connection(path, writable):
    mode = "rwc" if writable else "ro"
    db = sqlite3.connect(path.as_uri() + f"?mode={mode}", uri=True, timeout=10)
    db.row_factory = sqlite3.Row
    if writable:
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA synchronous=FULL")
    return db


def cents(value):
    return int((Decimal(value) * 100).quantize(Decimal(1), rounding=ROUND_HALF_UP))


def display(value):
    return None if value is None else f"{Decimal(value) / 100:.2f}"


def event_for(account, previous, kind, when, request, **deltas):
    earlier = {
        "contracts_open": 0, "contracts_expired_outcome_unresolved": 0,
        "available_cash_cents": 0, "settlement_receivable_cents": 0,
        "option_mark_cents": 0,
    }
    if previous:
        earlier = {key: previous[key] for key in earlier}
    after = {**earlier, **deltas.pop("balances")}
    require(all(value is None or value >= 0 for value in after.values()), "NEGATIVE_ACCOUNT_BALANCE")
    nav = (None if after["option_mark_cents"] is None else sum(after[key] for key in
           ("available_cash_cents", "settlement_receivable_cents", "option_mark_cents")))
    row = {
        "account": account, "event_seq": previous["event_seq"] + 1 if previous else 0,
        "previous_ledger_id": previous["ledger_id"] if previous else None,
        "request_sha256": hash_body(request), "kind": kind, "business_date": when, **after,
        "cash_delta_cents": after["available_cash_cents"] - earlier["available_cash_cents"],
        "receivable_delta_cents": after["settlement_receivable_cents"] - earlier["settlement_receivable_cents"],
        "nav_cents": nav, "detail": deltas, "native_evidence": dict(NATIVE_UNKNOWN),
    }
    row["ledger_id"] = hash_body(row)
    return row


def post(db, account, previous, kind, when, request, **deltas):
    row = event_for(account, previous, kind, when, request, **deltas)
    db.execute("INSERT INTO research_event VALUES (?,?,?,?,?,?)",
               (account, row["event_seq"], kind, encoded(request), row["ledger_id"], encoded(row)))
    return {"status": "INSERTED", "event": row}


def existing(db, account, kind, request):
    row = db.execute("SELECT request,body FROM research_event WHERE account=? AND kind=?",
                     (account, kind)).fetchone()
    if row:
        require(row["request"] == encoded(request), "EVENT_KEY_PAYLOAD_CONFLICT")
        return {"status": "REPLAYED", "event": json.loads(row["body"])}
    return None


def initialize(db_path, account, args):
    require(args.cash_cents > 0 and 0 < args.contracts <= 20, "INVALID_RESEARCH_ACCOUNT_CONFIG")
    raw = args.evidence.read_bytes()
    require(sha256(raw).hexdigest() == args.evidence_sha256, "EVIDENCE_PACKET_SHA_MISMATCH")
    source = json.loads(raw)
    terms = source["cases"][account]
    require(source["version"] == "wave4-option-evidence-v1" and terms["right"] == "call"
            and terms["premium_multiplier_usd"] == 100, "OPTION_INPUT_SCOPE_MISMATCH")
    quote = terms["quote"]
    require(0 < Decimal(quote["bid"]) <= Decimal(quote["ask"])
            and 0 < args.contracts <= quote["ask_size_contracts"], "DISPLAYED_ASK_SIZE_LIMIT")
    config = {"case": account, "scope": SCOPE, "currency": "USD", "cash_cents": args.cash_cents,
              "contracts": args.contracts, "assumed_fees_cents": 0,
              "evidence_packet_sha256": args.evidence_sha256, "terms": terms}
    if getattr(args, "same_day_close", False):
        from spy_close_evidence import BASE_SHA as SPY_BASE_SHA, reviewed_pair

        require(account == "spy", "SPY_CLOSE_CONTRACT_NOT_APPROVED")
        require(args.contracts == 1, "SPY_CLOSE_ONE_CONTRACT_REQUIRED")
        require(args.cash_cents == 1_000_000 and args.evidence_sha256 == SPY_BASE_SHA, "SPY_CLOSE_BASE_RESEARCH_INPUT_MISMATCH")
        config["same_day_close"] = reviewed_pair(terms, check_archive=True)
    with closing(connection(db_path, True)) as db, db:
        db.executescript(CONFIG)
        db.execute("BEGIN IMMEDIATE")
        replay = existing(db, account, "initial_cash", config)
        if replay:
            if "same_day_close" in config:
                read_events(db, account, config)
            return replay
        db.execute("INSERT INTO research_book VALUES (?,?)", (account, encoded(config)))
        return post(db, account, None, "initial_cash", quote["observed_at_utc"][:10], config,
                    balances={"available_cash_cents": args.cash_cents}, basis="assumed_simulation_deposit")


def transition(when, kind, config, prev):
    require(prev["kind"] == PREVIOUS[kind] and prev["business_date"] <= when, "LIFECYCLE_ORDER_INVALID")
    terms = config["terms"]
    option_quote = terms["quote"]
    multiplier = terms["premium_multiplier_usd"]
    quantity = config["contracts"]
    if kind == "close":
        paired = config.get("same_day_close")
        require(paired is not None, "SPY_CLOSE_RESEARCH_PROFILE_REQUIRED")
        require(when < terms["expiration"], "SPY_CLOSE_MUST_BE_PRE_EXPIRY")
        require(when == paired["quote_date"], "SPY_CLOSE_QUOTE_DATE_MISMATCH")
        quote = paired["eod_quote"]
        require(quantity == prev["contracts_open"] == 1 and quote["bid_size_contracts"] >= quantity,
                "SPY_CLOSE_DISPLAYED_BID_SIZE_LIMIT")
        require(prev["settlement_receivable_cents"] == 0 and prev["contracts_expired_outcome_unresolved"] == 0,
                "SPY_CLOSE_ACTIVE_POSITION_REQUIRED")
        bid = Decimal(quote["bid_usd_per_point"])
        premium = cents(bid * multiplier * quantity)
        return {"balances": {"contracts_open": 0, "option_mark_cents": 0,
                             "available_cash_cents": prev["available_cash_cents"] + premium},
                "lifecycle_status": "MODEL_SOLD_TO_CLOSE", "assumed_fill_price": str(bid), "premium_cents": premium,
                "realized_model_pnl_cents": premium - cents(Decimal(option_quote["ask"]) * multiplier * quantity),
                "quote_hash": hash_body(quote), "displayed_size_reference": quote["bid_size_contracts"],
                "market_observation_utc": None, "historical_project_received_at_utc": None,
                "modeled_exit_cut_at_utc": paired["model_valuation_cutoff_utc"],
                "cash_posting_basis": "local_model_premium_credit_at_close", "actual_cash_settled_at_utc": None,
                "assumed_fees_cents": 0}
    if kind in {"open", "mark"}:
        require(when == option_quote["observed_at_utc"][:10], "HISTORICAL_QUOTE_DATE_MISMATCH")
        ask = Decimal(option_quote["ask"])
        bid = Decimal(option_quote["bid"])
        if kind == "open":
            premium = cents(ask * multiplier * quantity)
            cash = prev["available_cash_cents"] - premium - config["assumed_fees_cents"]
            return {"balances": {"contracts_open": quantity, "available_cash_cents": cash,
                                 "option_mark_cents": premium},
                    "modeled_entry_at_utc": option_quote["observed_at_utc"],
                    "event_time_basis": "reference quote observation; historic feed delivery unknown",
                    "assumed_fill_price": str(ask), "premium_cents": premium,
                    "quote_hash": hash_body(option_quote), "displayed_size_reference": option_quote["ask_size_contracts"],
                    "spread_reduction_booked_as_fee_cents": 0}
        mid = (ask + bid) / 2
        return {"balances": {"option_mark_cents": cents(mid * multiplier * quantity)},
                "marked_from_quote_at_utc": option_quote["observed_at_utc"], "mark_style": "same_snapshot_mid",
                "mark_premium_per_unit": str(mid), "valuation_source_hash": hash_body(option_quote),
                "available_exit_price_verified": False}

    if kind == "expiry":
        require(when == terms["expiration"], "EXPIRY_DATE_MISMATCH")
        if terms["settlement_type"] == "physical_etf_shares":
            ref = terms["expiry_underlier_reference"]
            require(ref["date"] == when and ref["occ_designated_expiration_exercise_price"] is None,
                    "SPY_REFERENCE_SCOPE_INVALID")
            return {"balances": {"contracts_open": 0, "contracts_expired_outcome_unresolved": quantity,
                                 "option_mark_cents": None},
                    "lifecycle_status": "PHYSICAL_EXPIRY_UNRESOLVED",
                    "underlier_raw_close_reference": ref["raw_underlying_close_usd"],
                    "official_expiration_exercise_price": None, "cash_or_shares_posted": False}

        ref = terms["cash_settlement_reference"]
        require(terms["root"] == "SPX" and terms["style"] == "European"
                and terms["settlement_type"] == "cash_standard_am_set"
                and ref["business_date"] == when and ref["symbol"] == "SET", "SPX_SETTLEMENT_SOURCE_MISMATCH")
        right = terms["right"]
        require(right in {"call", "put"}, "SPX_OPTION_RIGHT_UNSUPPORTED")
        spread = Decimal(ref["value"]) - Decimal(terms["strike"])
        intrinsic = max(spread if right == "call" else -spread, Decimal(0))
        amount = cents(intrinsic * quantity * multiplier)
        return {"balances": {"contracts_open": 0, "option_mark_cents": 0,
                             "settlement_receivable_cents": amount},
                "lifecycle_status": "MODEL_CASH_RECEIVABLE" if amount else "MODEL_EXPIRED_WORTHLESS",
                "price_source_kind": "CBOE_SET", "settlement_reference": ref, "cash_posting_at_utc": None}

    require(terms["settlement_type"] == "cash_standard_am_set", "PHYSICAL_SETTLEMENT_CANNOT_POST_CASH")
    require(when == terms["cash_settlement_reference"]["cash_value_date"], "WRONG_CASH_VALUE_DATE")
    pending = prev["settlement_receivable_cents"]
    require(pending > 0 and prev["detail"]["lifecycle_status"] == "MODEL_CASH_RECEIVABLE",
            "NO_POSITIVE_CASH_RECEIVABLE")
    return {"balances": {"available_cash_cents": prev["available_cash_cents"] + pending,
                         "settlement_receivable_cents": 0},
            "lifecycle_status": "MODEL_CASH_DELIVERED", "receipt_type": "local_simulation",
            "actual_posting_at_utc": None, "settlement_reference_ledger_id": prev["ledger_id"]}


def advance(path, account, kind, when):
    require(path.is_file(), "BOOK_NOT_INITIALIZED")
    request = {"kind": kind, "business_date": when}
    with closing(connection(path, True)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT config FROM research_book WHERE account=?", (account,)).fetchone()
        require(row is not None, "ACCOUNT_NOT_FOUND")
        config = json.loads(row["config"])
        if kind == "close" or "same_day_close" in config:
            read_events(db, account, config)
        prior = existing(db, account, kind, request)
        if prior:
            return prior
        previous = db.execute("SELECT body FROM research_event WHERE account=? ORDER BY seq DESC LIMIT 1",
                              (account,)).fetchone()
        require(previous is not None, "ACCOUNT_LEDGER_EMPTY")
        event = json.loads(previous["body"])
        delta = transition(when, kind, config, event)
        if kind == "close":
            recorded = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            validate_close_clock(config["same_day_close"], recorded)
            delta["local_recorded_at_utc"] = recorded
        return post(db, account, event, kind, when, request, **delta)


def validate_close_clock(pair, recorded):
    require(isinstance(recorded, str) and recorded.endswith("Z")
            and datetime.fromisoformat(pair["local_input_materialized_at_utc"]) <= datetime.fromisoformat(recorded)
            <= datetime.now(timezone.utc), "SPY_CLOSE_LOCAL_RECORDING_CLOCK_INVALID")


def read_events(db, account, config):
    managed = config.get("same_day_close")
    if "same_day_close" in config:
        from spy_close_evidence import BASE_SHA as SPY_BASE_SHA, reviewed_pair

        require(account == config["case"] == "spy" and config["scope"] == SCOPE and config["currency"] == "USD"
                and config["contracts"] == 1 and config["cash_cents"] == 1_000_000 and config["assumed_fees_cents"] == 0
                and config["evidence_packet_sha256"] == SPY_BASE_SHA and managed == reviewed_pair(config["terms"]),
                "SPY_CLOSE_CONFIG_BINDING_MISMATCH")
    events = []
    for row in db.execute("SELECT * FROM research_event WHERE account=? ORDER BY seq", (account,)):
        item, request = json.loads(row["body"]), json.loads(row["request"])
        checksum = hash_body({k: v for k, v in item.items() if k != "ledger_id"})
        previous = events[-1] if events else None
        require(checksum == item["ledger_id"] == row["ledger_id"] and item["account"] == row["account"]
                and len(events) == item["event_seq"] == row["seq"] and item["kind"] == row["kind"]
                and item["request_sha256"] == hash_body(request)
                and item["previous_ledger_id"] == (previous["ledger_id"] if previous else None), "LEDGER_CHAIN_MISMATCH")
        kind, when = item["kind"], item["business_date"]
        require(kind != "close" or managed, "SPY_CLOSE_RESEARCH_PROFILE_REQUIRED")
        if managed:
            if previous is None:
                require(kind == "initial_cash" and request == config and when == managed["quote_date"], "SPY_CLOSE_FUNDING_BINDING_MISMATCH")
                delta = {"balances": {"available_cash_cents": config["cash_cents"]}, "basis": "assumed_simulation_deposit"}
            else:
                require(request == {"kind": kind, "business_date": when}, "SPY_CLOSE_REQUEST_BINDING_MISMATCH")
                delta = transition(when, kind, config, previous)
            if kind == "close":
                recorded = item["detail"]["local_recorded_at_utc"]
                validate_close_clock(managed, recorded)
                delta["local_recorded_at_utc"] = recorded
            require(item == event_for(account, previous, kind, when, request, **delta), "SPY_CLOSE_ACCOUNTING_MISMATCH")
        events.append(item)
    require(bool(events), "ACCOUNT_LEDGER_EMPTY")
    return events


def snapshot(path, account):
    with closing(connection(path, False)) as db:
        db.execute("BEGIN")
        meta = db.execute("SELECT config FROM research_book WHERE account=?", (account,)).fetchone()
        require(meta is not None, "ACCOUNT_NOT_FOUND")
        config = json.loads(meta["config"])
        events = read_events(db, account, config)
        last = events[-1]
        return {"status": "READ_OK", "scope": SCOPE,
                "terms": config["terms"], "events": events,
                **({"same_day_close": config["same_day_close"]} if "same_day_close" in config else {}),
                "cash_usd": display(last["available_cash_cents"]), "nav_usd": display(last["nav_cents"]),
                "settlement_receivable_usd": display(last["settlement_receivable_cents"]),
                "contracts_open": last["contracts_open"], "unresolved_expiries": last["contracts_expired_outcome_unresolved"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("account", choices=("spx", "spy"))
    p = parser.add_subparsers(dest="action", required=True)
    initial = p.add_parser("init")
    initial.add_argument("--evidence", type=Path, required=True)
    initial.add_argument("--evidence-sha256", required=True)
    initial.add_argument("--cash-cents", type=int, required=True)
    initial.add_argument("--contracts", type=int, required=True)
    initial.add_argument("--same-day-close", action="store_true", help="Use the sealed one-contract SPY two-snapshot research case.")
    step = p.add_parser("append")
    step.add_argument("kind", choices=tuple(PREVIOUS))
    step.add_argument("day")
    p.add_parser("snapshot")
    args = parser.parse_args()
    path = args.database.resolve()
    try:
        require(HERE in path.parents, "DB_OUTSIDE_WAVE4")
        if args.action == "init":
            result = initialize(path, args.account, args)
        elif args.action == "append":
            require(date.fromisoformat(args.day).isoformat() == args.day, "INVALID_DAY")
            result = advance(path, args.account, args.kind, args.day)
        else:
            result = snapshot(path, args.account)
    except (KeyError, OSError, ValueError, sqlite3.Error) as error:
        print(json.dumps({"status": "REJECTED", "reason": str(error)}))
        raise SystemExit(2) from error
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
