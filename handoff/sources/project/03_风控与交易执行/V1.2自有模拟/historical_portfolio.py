"""Long-only, split-normalized opening replay for historical research accounts."""
from collections import defaultdict
from contextlib import closing
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
import json
from datetime import datetime, timezone
import re
import sqlite3

from paper_ledger import encoded, hash_body, require


SCOPE = "historical_research_only"
CASH_OPTION_MODEL = "managed_cash_settled_option"
PHYSICAL_OPTION_MODEL = "managed_physically_settled_option"
OPTION_MODELS = {CASH_OPTION_MODEL, PHYSICAL_OPTION_MODEL}
UNIT_CLAIM_MODEL = "frozen_slot_unit_pro_rata_claim"
UNIT_CLAIM_SEALED_RUN = "9224902d5cca84ee0d69c1b8739e017c81bad53f78716a4440050c690c988f94"
MERGER_MODEL = "frozen_slot_cash_merger_receivable"
SLOT_EXIT_MODEL = "frozen_slot_pre_merger_ordinary_exit"
SLOT_EXIT_SEALED_RUN = "9224b4676bf45b4600108632eedfda9f110bf167766aeddfd5163a554c8cf108"
UNIT = Decimal("0.000001")
CENT = Decimal("0.01")
ZERO = Decimal(0)
ID_PATTERN = re.compile(r"SHARADAR:[1-9][0-9]*")


def utc(value):
    time = datetime.fromisoformat(value)
    require(time.utcoffset() == timezone.utc.utcoffset(None), "HISTORICAL_CLOCK_REQUIRES_UTC")
    return time


def decimal(value):
    require(isinstance(value, str), "HISTORICAL_DECIMAL_MUST_BE_STRING")
    number = Decimal(value)
    require(number.is_finite() and number >= 0, "HISTORICAL_DECIMAL_INVALID")
    return number


def dollars(value):
    return value.quantize(CENT, rounding=ROUND_HALF_UP)


def valuation(position, prices, cash):
    return cash + sum((quantity * prices[name] for name, quantity in position.items()), ZERO)


def etf_share_increment(config):
    if "etf_model_terms" not in config:
        return UNIT
    terms = config["etf_model_terms"]
    require(config.get("asset_class") == "ETF" and isinstance(terms, dict)
            and set(terms) == {"share_unit", "share_increment"}
            and terms["share_unit"] == "one_fund_share", "ETF_MODEL_TERMS_INVALID")
    increment = decimal(terms["share_increment"])
    require(increment >= UNIT and increment % UNIT == ZERO, "ETF_MODEL_SHARE_INCREMENT_INVALID")
    return increment


def order_deltas(position, weights, prices, capital, increment=UNIT):
    def round_quantity(shares):
        if increment == UNIT:
            return shares.quantize(UNIT, rounding=ROUND_DOWN)
        return (shares / increment).to_integral_value(rounding=ROUND_DOWN) * increment

    desired = {name: round_quantity(capital * weight / prices[name])
               for name, weight in weights.items()}
    return {name: desired.get(name, ZERO) - position.get(name, ZERO)
            for name in sorted(position.keys() | desired.keys())}


def fills_for(deltas, prices, rate):
    trade_plan = []
    for name, change in sorted(deltas.items(), key=lambda pair: (pair[1] >= 0, pair[0])):
        if not change:
            continue
        cash_value = dollars(abs(change) * prices[name])
        fee = dollars(cash_value * rate)
        side = "buy" if change > 0 else "sell"
        trade_plan.append((name, change, cash_value, fee, side))
    return trade_plan


def cash_effect(trades):
    return sum(((value if side == "sell" else -value) - fee
                for _, _, value, fee, side in trades), ZERO)


def target_fills(position, cash, prices, weights, rate, increment=UNIT):
    lo, hi = ZERO, valuation(position, prices, cash)
    best = fills_for(order_deltas(position, weights, prices, lo, increment), prices, rate)
    cash_weight = 1 - sum(weights.values())
    for _ in range(48):
        middle = (lo + hi) / 2
        trial = fills_for(order_deltas(position, weights, prices, middle, increment), prices, rate)
        cash_after = cash + cash_effect(trial)
        if cash_after >= middle * cash_weight:
            lo, best = middle, trial
        else:
            hi = middle
    return best


def prices_for(raw, names):
    require(set(raw) == set(names), "OPEN_QUOTE_GRID_MISMATCH")
    result = {name: decimal(value) for name, value in raw.items()}
    require(all(value > 0 for value in result.values()), "NONPOSITIVE_NORMALIZED_OPEN")
    return result


def checked_target(value, open_at, config, previous_decision):
    target = value["target"]
    target_id = value["target_id"]
    require(value["status"] == "TARGET" and hash_body(target) == target_id
            and target["publisher"] == "02" and target["scope"] == SCOPE
            and target["schema_version"] == "V1.2.02.historical_target.v1"
            and target["target_kind"] == "PORTFOLIO_WEIGHTS"
            and target["strategy_id"] == config["strategy_id"] and target["currency"] == "USD",
            "HISTORICAL_TARGET_BINDING_MISMATCH")
    decision = utc(target["decision_at"])
    require(utc(config["effective_at"]) <= decision < utc(open_at) == utc(target["earliest_execution_at"])
            < utc(target["expires_at"]) and (previous_decision is None or previous_decision < decision),
            "HISTORICAL_TARGET_CLOCK_MISMATCH")
    weights = {row["security_id"]: decimal(row["target_weight"]) for row in target["positions"]}
    require(len(weights) == len(target["positions"]) <= config["max_positions"]
            and all(ID_PATTERN.fullmatch(name) and weight > 0 for name, weight in weights.items())
            and sum(weights.values()) + decimal(target["cash_weight"]) == 1, "HISTORICAL_TARGET_WEIGHT_INVALID")
    return target_id, decision, weights


def dividend_schedule(packet):
    """Bind date-only ETF evidence to explicit, ordered replay checkpoints."""
    schedule = defaultdict(list)
    if packet["config"].get("asset_class") != "ETF":
        require("dividend_events" not in packet, "HISTORICAL_DIVIDEND_ASSET_CLASS_INVALID")
        return schedule
    events = packet.get("dividend_events")
    require(isinstance(events, list), "HISTORICAL_ETF_DIVIDEND_SCHEDULE_REQUIRED")
    require(all(decimal(value) == ZERO for period in packet["periods"]
                for value in period["cash_per_unit"].values()), "HISTORICAL_DIVIDEND_LEGACY_CASH_CONFLICT")
    opens = {utc(period["open_at"]) for period in packet["periods"]}
    checkpoints = {utc(period["close_at"]) for period in packet["periods"]}
    seen = set()
    fields = {"event_id", "security_id", "ex_at", "pay_at", "cash_per_unit", "evidence_sha256"}
    for event in events:
        require(isinstance(event, dict) and event.keys() == fields
                and isinstance(event["security_id"], str) and ID_PATTERN.fullmatch(event["security_id"]),
                "HISTORICAL_DIVIDEND_FIELDS_INVALID")
        ex_at, pay_at = (utc(event[key]) for key in ("ex_at", "pay_at"))
        require(ex_at in opens and ex_at in checkpoints and pay_at in checkpoints and ex_at < pay_at,
                "HISTORICAL_DIVIDEND_CLOCK_INVALID")
        event_id = f"{event['security_id']}:CASH_DISTRIBUTION:{ex_at.date().isoformat()}"
        require(event["event_id"] == event_id and isinstance(event["evidence_sha256"], str)
                and re.fullmatch(r"[a-f0-9]{64}", event["evidence_sha256"])
                and decimal(event["cash_per_unit"]) > ZERO, "HISTORICAL_DIVIDEND_EVIDENCE_INVALID")
        require(event_id not in seen, "DUPLICATE_HISTORICAL_DIVIDEND")
        seen.add(event_id)
        schedule[ex_at].append(("accrue", event))
        schedule[pay_at].append(("pay", event))
    return schedule


def events_for(packet):
    if packet["config"].get("model_basis") == PHYSICAL_OPTION_MODEL:
        from historical_physical_option import option_events

        return option_events(packet)
    if packet["config"].get("model_basis") == CASH_OPTION_MODEL:
        from historical_cash_option import option_events

        return option_events(packet)
    if packet["config"].get("model_basis") == UNIT_CLAIM_MODEL:
        from historical_unit_claim import checked_packet, unit_claim_events

        rule = checked_packet(packet)
        events = unit_claim_events(packet)
        require(events[-1]["ledger_id"] == rule["terminal_ledger_id"], "UNIT_CLAIM_LEDGER_NOT_REGISTERED")
        return events
    if packet["config"].get("model_basis") == SLOT_EXIT_MODEL:
        from historical_slot_exit import admitted_packet, slot_events

        row = admitted_packet(packet)
        events = slot_events(packet)
        require(events[-1]["ledger_id"] == row["terminal_ledger_id"], "FROZEN_SLOT_EXIT_NOT_REGISTERED")
        return events
    if packet["config"].get("model_basis") == MERGER_MODEL:
        from historical_merger_receivable import merger_events
        from historical_merger_registry import registered_packet

        expected = registered_packet(packet)
        events = merger_events(packet)
        require(events[-1]["ledger_id"] == expected["terminal_ledger_id"], "CASH_MERGER_RESULTS_NOT_REGISTERED")
        return events
    config = packet["config"]
    require(config["scope"] == SCOPE and config["currency"] == "USD"
            and config["matching"] == "modeled_complete_fill_at_observed_open"
            and config["price_basis"] == "vendor_split_normalized"
            and type(config["max_positions"]) is int and config["max_positions"] > 0
            and type(config["fee_bps"]) is int and 0 <= config["fee_bps"] <= 100,
            "HISTORICAL_CONFIGURATION_INVALID")
    cash = decimal(config["starting_cash"])
    require(cash == dollars(cash) and cash > 0 and bool(packet["periods"]), "HISTORICAL_START_INVALID")
    schedule = dividend_schedule(packet)
    etf = config.get("asset_class") == "ETF"
    increment = etf_share_increment(config)
    receivables = {}
    fees_to_date = ZERO
    held = {}
    ledger = []
    rate = Decimal(config["fee_bps"]) / 10000

    def append(kind, at, prices, marks_ref, **fields):
        snapshot = dict(event_upper_seq=len(ledger), kind=kind, as_of=at,
                        previous_ledger_id=ledger[-1]["ledger_id"] if ledger else None,
                        cash=str(cash), fees_to_date=str(fees_to_date), marks_ref=marks_ref,
                        positions={name: str(qty) for name, qty in sorted(held.items())},
                        marks={name: str(prices[name]) for name in sorted(held)},
                        nav_exact=str(valuation(held, prices, cash)), **fields)
        if etf:
            total = sum(receivables.values(), ZERO)
            snapshot.update(cash_receivables={key: str(value) for key, value in sorted(receivables.items()) if value},
                            cash_receivables_total=str(total),
                            nav_exact=str(valuation(held, prices, cash) + total))
        ledger.append({**snapshot, "ledger_id": hash_body(snapshot)})

    def trade(trades):
        nonlocal cash, fees_to_date
        receipts = []
        for name, change, value, fee, side in trades:
            cash += (value if side == "sell" else -value) - fee
            next_qty = held.get(name, ZERO) + change
            require(cash >= 0 and next_qty >= 0, "HISTORICAL_RISK_LIMIT_BREACH")
            if next_qty:
                held[name] = next_qty
            else:
                held.pop(name, None)
            fees_to_date += fee
            receipts.append(dict(security_id=name, side=side, quantity=str(abs(change)),
                                 notional=str(value), fee=str(fee)))
        return receipts

    append("initial_cash", packet["periods"][0]["open_at"], {}, None)
    previous_close = previous_decision = previous_open = None
    previous_targets = set()
    for period in packet["periods"]:
        open_at, close_at = period["open_at"], period["close_at"]
        require(utc(open_at) < utc(close_at) and previous_close in (None, open_at), "HISTORICAL_WINDOW_GAP")
        target_id, previous_decision, weights = checked_target(period["target"], open_at, config, previous_decision)
        require(previous_open is None or previous_open < previous_decision,
                "PREVIOUS_OPENING_HOLDINGS_NOT_YET_KNOWN")
        quote_sha = packet["source_bindings"]["sha256"]
        require(period["open_ref"] == hash_body([quote_sha, open_at, period["open_prices"]])
                and period["close_ref"] == hash_body([quote_sha, close_at, period["close_prices"],
                                                      packet["research_report_sha256"]]),
                "HISTORICAL_OPEN_PROVENANCE_MISMATCH")
        required_quotes = held.keys() | weights.keys()
        supplied_quotes = period["open_prices"]
        # A prior target can round to zero units. Its staged quote is valid but unused.
        supplied_prior_quotes = supplied_quotes.keys() & previous_targets
        priced = prices_for(supplied_quotes, required_quotes | supplied_prior_quotes)
        marks = {name: value for name, value in priced.items() if name in required_quotes}
        if previous_close:
            require(ledger[-1]["marks"] == {name: str(marks[name]) for name in sorted(held)},
                    "OPEN_DIFFERS_FROM_LAST_SETTLEMENT")
        receipts = trade(target_fills(held, cash, marks, weights, rate, increment))
        append("rebalance", open_at, marks, period["open_ref"], target_id=target_id,
               price_grid={name: str(value) for name, value in marks.items()}, fills=receipts)

        held_close = prices_for({name: period["close_prices"][name] for name in held}, held)
        require(set(period["close_prices"]) == set(period["cash_per_unit"]) == set(weights),
                "HISTORICAL_SETTLEMENT_GRID_MISMATCH")
        distributed = {name: dollars(quantity * decimal(period["cash_per_unit"][name]))
                       for name, quantity in held.items()}
        cash += sum(distributed.values(), ZERO)
        postings = []
        for stage, event in sorted(schedule.get(utc(close_at), ()), key=lambda item: item[1]["event_id"]):
            event_id = event["event_id"]
            if stage == "accrue":
                units = held.get(event["security_id"], ZERO)
                amount = units * decimal(event["cash_per_unit"])
                receivables[event_id] = amount
                credit = ZERO
                change = amount
            else:
                amount = receivables.pop(event_id)
                credit = dollars(amount)
                change = -amount
                cash += credit
            posting = {"event_id": event_id, "stage": stage, "evidence_sha256": event["evidence_sha256"],
                       "receivable_change": str(change), "cash_credit": str(credit),
                       "rounding_delta": str(credit - amount if stage == "pay" else ZERO)}
            if stage == "accrue":
                posting["entitlement_units"] = str(units)
            postings.append(posting)
        append("settle", close_at, held_close, period["close_ref"], target_id=target_id,
               cash_distributions={name: str(value) for name, value in sorted(distributed.items())},
               **({"dividend_postings": postings} if postings else {}))
        previous_close, previous_open = close_at, utc(open_at)
        previous_targets = weights.keys()
    require(not receivables, "HISTORICAL_DIVIDEND_NOT_CLEARED")
    prices = {name: decimal(value) for name, value in ledger[-1]["marks"].items()}
    receipts = trade(fills_for({name: -qty for name, qty in held.items()}, prices, rate))
    append("liquidate", previous_close, {}, ledger[-1]["marks_ref"], fills=receipts,
           price_grid={name: str(value) for name, value in prices.items()})
    return ledger


def load_book(db_path, run_id):
    with closing(sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        description = db.execute("SELECT config FROM portfolio_runs WHERE run_id=?", (run_id,)).fetchone()
        require(description is not None, "HISTORICAL_RUN_UNKNOWN")
        rows = db.execute("SELECT seq, snapshot FROM portfolio_events WHERE run_id=? ORDER BY seq", (run_id,))
        events = []
        for seq, data in rows:
            snapshot = json.loads(data)
            ledger_id = snapshot.pop("ledger_id")
            require(seq == len(events) == snapshot["event_upper_seq"] and ledger_id == hash_body(snapshot)
                    and snapshot["previous_ledger_id"] == (events[-1]["ledger_id"] if events else None),
                    "HISTORICAL_LEDGER_CHAIN_MISMATCH")
            events.append({**snapshot, "ledger_id": ledger_id})
    config = json.loads(description[0])
    require(bool(events), "HISTORICAL_LEDGER_NOT_SETTLED")
    if config.get("model_basis") in OPTION_MODELS:
        require(events[-1]["kind"] in option_terminal(config["model_basis"]), "HISTORICAL_OPTION_LEDGER_NOT_SETTLED")
        return {"source": "03_historical_portfolio_sqlite", "run_id": run_id, "config": config, "events": events}
    if (config.get("model_basis") == UNIT_CLAIM_MODEL or run_id == UNIT_CLAIM_SEALED_RUN
            or events[-1]["kind"] == "unit_claim_valuation"):
        from historical_unit_claim import checked_run

        rule = checked_run(run_id, config)
        require(events[-1]["kind"] == "unit_claim_valuation"
                and events[-1]["ledger_id"] == rule["terminal_ledger_id"], "UNIT_CLAIM_LEDGER_NOT_REGISTERED")
        return {"source": "03_historical_portfolio_sqlite", "run_id": run_id, "config": config, "events": events}
    if (config.get("model_basis") == SLOT_EXIT_MODEL or run_id == SLOT_EXIT_SEALED_RUN
            or "opening_exit_evidence_sha256" in events[-1]):
        from historical_slot_exit import admitted_run

        row = admitted_run(run_id, config)
        require(events[-1]["kind"] == "liquidate" and events[-1]["ledger_id"] == row["terminal_ledger_id"],
                "FROZEN_SLOT_EXIT_NOT_REGISTERED")
    if config.get("model_basis") == MERGER_MODEL or events[-1]["kind"] == "receivable_valuation":
        from historical_merger_registry import registered_run

        expected = registered_run(run_id, config)
        require(events[-1]["kind"] == "receivable_valuation"
                and events[-1]["ledger_id"] == expected["terminal_ledger_id"], "CASH_MERGER_RESULTS_NOT_REGISTERED")
    else:
        require(events[-1]["kind"] == "liquidate", "HISTORICAL_LEDGER_NOT_SETTLED")
    return {"source": "03_historical_portfolio_sqlite", "run_id": run_id, "config": config, "events": events}


def option_terminal(model):
    if model == CASH_OPTION_MODEL:
        from historical_cash_option import TERMINAL
    else:
        require(model == PHYSICAL_OPTION_MODEL, "UNSUPPORTED_OPTION_LEDGER")
        from historical_physical_option import TERMINAL
    return TERMINAL


def persist(db_path, packet):
    require(packet["config"].get("model_basis") not in OPTION_MODELS, "MANAGED_OPTION_POLICY_ENTRY_REQUIRED")
    run_id = hash_body(packet)
    if packet["config"].get("model_basis") == UNIT_CLAIM_MODEL:
        from historical_unit_claim import checked_packet

        checked_packet(packet)
    if packet["config"].get("model_basis") == SLOT_EXIT_MODEL:
        from historical_slot_exit import admitted_packet

        admitted_packet(packet)
    if packet["config"].get("model_basis") == MERGER_MODEL:
        from historical_merger_registry import registered_packet

        registered_packet(packet)
    with closing(sqlite3.connect(db_path)) as db, db:
        db.execute("PRAGMA foreign_keys = ON")
        db.execute("CREATE TABLE IF NOT EXISTS portfolio_runs (run_id TEXT PRIMARY KEY, config TEXT NOT NULL)")
        db.execute("""CREATE TABLE IF NOT EXISTS portfolio_events (
            run_id TEXT REFERENCES portfolio_runs(run_id), seq INTEGER, snapshot TEXT NOT NULL,
            PRIMARY KEY(run_id, seq))""")
        db.execute("BEGIN IMMEDIATE")
        if not db.execute("SELECT 1 FROM portfolio_runs WHERE run_id=?", (run_id,)).fetchone():
            events = events_for(packet)
            db.execute("INSERT INTO portfolio_runs VALUES (?, ?)", (run_id, encoded(packet["config"])))
            db.executemany("INSERT INTO portfolio_events VALUES (?, ?, ?)",
                           ((run_id, row["event_upper_seq"], encoded(row)) for row in events))
    return load_book(db_path, run_id)
