"""Admit only the ETF control into its own offline SQLite and produce a scoped 04 report."""
from decimal import Decimal
import sys

from . import replay


LANES = replay.PROJECT / "05_数据与运行支撑/项目地图/V1.2并行分派"
sys.path.insert(0, str(LANES / "selection"))
from etf_simulation import ROOT, SCOPE, available_quote, receive
from selection import Rejected as ScoreRejected, instant, read_json


def database(state):
    state = state.resolve(strict=True)
    replay.require(state.is_relative_to(ROOT) and state != ROOT, "ETF_ISOLATED_STATE_REQUIRED")
    db = state / "etf_control.sqlite3"
    for file in (db, *(db.with_name(db.name + suffix) for suffix in ("-wal", "-journal", "-shm"))):
        replay.require(not file.is_symlink() and (not file.exists() or file.is_file() and file.stat().st_nlink == 1),
                       "ETF_ISOLATED_DATABASE_REQUIRED")
    return db


def prepare(case, output):
    try:
        plan, expected = receive(case)
    except ScoreRejected as error:
        raise replay.Rejected(str(error)) from error
    replay.require(read_json(output) == expected, "ETF_02_TARGET_BINDING_MISMATCH")
    policy, engine = plan["policy"], replay.engine
    instrument = expected["selected_security"]
    buy, sell = plan["quotes"]
    for i, quote in enumerate((buy, sell)):
        try:
            available_quote(quote, instrument, policy, instant(plan["decisions"][i]), instant(plan["cuts"][i]))
        except ScoreRejected as error:
            raise replay.Rejected(str(error)) from error
    ex, pay = plan["cuts"][1], plan["cuts"][-1]
    dividend = plan["cash_distribution"]
    replay.require(dividend["security_id"] == instrument and dividend["ex_at"] == ex and dividend["pay_at"] == pay
                   and instant(dividend["received_at"]) <= instant(plan["cutoff"]), "ETF_DIVIDEND_INPUT_NOT_BOUND")
    source_sha = expected["bindings"]["fixture_sha256"]
    config = {"scope": engine.SCOPE, "asset_class": "ETF", "currency": "USD", "account_id": policy["account_id"],
              "strategy_id": policy["strategy_id"], "starting_cash": policy["budget"], "effective_at": policy["valid_from"],
              "matching": "modeled_complete_fill_at_observed_open", "price_basis": "vendor_split_normalized",
              "fee_bps": policy["fee_bps"], "max_positions": policy["max_positions"],
              "etf_model_terms": {"share_unit": "one_fund_share", "share_increment": policy["share_increment"]},
              "etf_synthetic_control": {**expected["bindings"], "policy_id": policy["policy_id"],
                                        "scope": SCOPE, "actual_order_authority": False}}
    periods = []
    opens = [{instrument: buy["ask"]}, {instrument: sell["bid"]}, {}]
    closes = [{instrument: sell["bid"]}, {}, {}]
    for i, target in enumerate(expected["targets"]):
        opening, closing = plan["cuts"][i:i+2]
        periods.append({"target": target, "open_at": opening, "close_at": closing, "open_prices": opens[i],
                        "close_prices": closes[i], "cash_per_unit": {key: "0" for key in closes[i]},
                        "open_ref": engine.hash_body([source_sha, opening, opens[i]]),
                        "close_ref": engine.hash_body([source_sha, closing, closes[i], source_sha])})
    packet = {"config": config, "periods": periods, "source_bindings": {"sha256": source_sha},
              "research_report_sha256": source_sha, "dividend_events": [
                  {"event_id": f"{instrument}:CASH_DISTRIBUTION:{ex[:10]}", "security_id": instrument,
                   "cash_per_unit": dividend["cash_per_unit"], "ex_at": ex, "pay_at": pay,
                   "evidence_sha256": engine.hash_body(dividend)}]}
    events = engine.events_for(packet)
    actual = [(event, fill) for event in events for fill in event.get("fills", [])]
    replay.require([fill["side"] for _, fill in actual] == ["buy", "sell"], "ETF_EXPECTED_MODEL_FILLS_MISSING")
    for (event, fill), quote, price_key, qty_key, at in zip(
            actual, (buy, sell), ("ask", "bid"), ("ask_shares", "bid_shares"), plan["cuts"][:2], strict=True):
        replay.require(event["as_of"] == at and fill["security_id"] == instrument
                       and event["price_grid"][instrument] == quote[price_key], "ETF_MODEL_FILL_QUOTE_MISMATCH")
        replay.require(Decimal(fill["quantity"]) <= quote[qty_key], "ETF_QUOTE_SIZE_EXCEEDED")
    limits = {field: engine.decimal(policy["limits"][field]) for field in replay.FIELDS}
    risk = replay.audit(events, limits, policy["max_positions"])
    return plan, packet, events, risk


def run(case, target, state):
    _, packet, events, risk = prepare(case, target)
    db = database(state)
    book = replay.engine.persist(db, packet)
    replay.require(book["events"] == events and book["config"] == packet["config"], "ETF_LEDGER_REPLAY_MISMATCH")
    return {"status": "ETF_SYNTHETIC_03_ACCEPTED", "scope": SCOPE, "book": book,
            "risk": risk, "actual_order_authority": False}


def report(case, target, state, run_id, ledger_tools):
    plan, packet, events, _ = prepare(case, target)
    engine = replay.engine
    replay.require(run_id == engine.hash_body(packet), "ETF_RUN_ID_MISMATCH")
    db = database(state)
    replay.require(db.is_file(), "ETF_ISOLATED_ADMISSION_MISSING")
    book = engine.load_book(db, run_id)
    replay.require(book["config"] == packet["config"] and book["events"] == events, "ETF_LEDGER_REPLAY_MISMATCH")
    report_inputs, verify = ledger_tools()
    count = verify(book)
    projection = report_inputs(book, plan["report_inputs_ready_at"])
    projection["scope"] = SCOPE
    projection["execution_assumptions"]["availability"] = "synthetic_control_clock_only"
    from performance import build_report
    return {"status": "ETF_SYNTHETIC_04_ACCEPTED", "scope": SCOPE, "report": build_report(projection),
            "reconciled_fills": count, "actual_order_authority": False}
