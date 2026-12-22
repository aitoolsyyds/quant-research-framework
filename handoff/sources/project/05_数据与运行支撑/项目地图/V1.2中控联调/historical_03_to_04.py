"""Run frozen Mom12m weights through 03 and read its real SQLite ledger in 04."""
import argparse
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
from io import BytesIO
import json
from pathlib import Path
import sqlite3
import sys


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[2]
LANES = HERE.parent / "V1.2并行分派"
TARGET_DIRECTORY = LANES / "selection/moderator_score_reproduction"
sys.path[:0] = [str(PROJECT / "03_风控与交易执行/V1.2自有模拟"),
                str(LANES / "portal"), str(LANES / "selection")]

from historical_portfolio import CASH_OPTION_MODEL, PHYSICAL_OPTION_MODEL, OPTION_MODELS, SCOPE, etf_share_increment, load_book, persist
from performance import BASIS, SCHEMA, build_report, document, require


RESEARCH = HERE / "historical_cost_replay.json"
RESEARCH_SHA = "6c0f5bd17fe03bdc7ca7aadbe17f01bbbab896bbc21324ca8e15702b68ecd2ac"
MARKET = HERE / "historical_market_benchmark.json"
MARKET_SHA = "e14ea1584d22f62d79a789464f0b0ded050e8cb461acb1600e21480a967aab85"
BASIS_QUOTES = "split_normalized_session_open"


def prepare():
    import pyarrow.parquet as pq
    from selection import checked_bytes

    research = json.loads(checked_bytes(dict(path=str(RESEARCH), sha256=RESEARCH_SHA)), parse_float=Decimal)
    inputs = research["inputs"]["Mom12m"]
    ids = {int(name.split(":")[1]) for batch in inputs for name in batch["weights"]}
    days = {datetime.fromisoformat(row[key]).date() for row in inputs for key in ("entry", "exit")}
    quotes = pq.read_table(BytesIO(checked_bytes(research["quote_ref"])), use_threads=False,
                           pre_buffer=False, columns=["permaticker", "date", "open", "zero_volume"],
                           filters=[("permaticker", "in", sorted(ids)), ("date", "in", sorted(days))]).to_pylist()
    grid = {(f"SHARADAR:{row['permaticker']}", row["date"].isoformat()): row for row in quotes}
    require(len(grid) == len(quotes), "DUPLICATE_SOURCE_OPEN")

    def at(instant, names):
        prices = {}
        for name in sorted(names):
            record = grid[name, instant[:10]]
            price = Decimal(str(record["open"]))
            require(price.is_finite() and price > 0 and not record["zero_volume"], "SOURCE_OPEN_UNAVAILABLE")
            prices[name] = str(price)
        return prices

    previous = set()
    packet = {"config": dict(scope=SCOPE, account_id="v12-research-mom12m-001", currency="USD",
                             starting_cash="1000.00", fee_bps=10, max_positions=10,
                             matching="modeled_complete_fill_at_observed_open",
                             price_basis="vendor_split_normalized", effective_at=inputs[0]["decision"]),
              "periods": [], "source_bindings": research["quote_ref"], "research_report_sha256": RESEARCH_SHA}
    for period in inputs:
        path = TARGET_DIRECTORY / f"Mom12m-{period['period']}.json"
        raw = checked_bytes(dict(path=str(path), sha256=period["target_file_sha256"]))
        target = json.loads(raw)
        names = set(period["weights"])
        entry, exit_at = period["entry"], period["exit"]
        opening, ending = at(entry, previous | names), at(exit_at, names)
        cash_per_unit = {name: str(Decimal(opening[name]) * period["cash_yields"][name]) for name in sorted(names)}
        for name in names:
            require(abs(Decimal(ending[name]) / Decimal(opening[name]) - period["marks"][name]) < Decimal("1e-12"),
                    "MARK_SOURCE_DIFFERS_FROM_RESEARCH")
        require(target["target_id"] == period["target_id"], "RESEARCH_TARGET_MISMATCH")
        packet["config"]["strategy_id"] = target["target"]["strategy_id"]
        quote_sha = research["quote_ref"]["sha256"]
        packet["periods"].append(dict(target=target, open_at=entry, close_at=exit_at,
                                      open_prices=opening, close_prices=ending,
                                      cash_per_unit=cash_per_unit,
                                      open_ref=document([quote_sha, entry, opening])[1],
                                      close_ref=document([quote_sha, exit_at, ending, RESEARCH_SHA])[1]))
        previous = names
    return packet, research


def fee_basis_points(config):
    if config.get("asset_class") != "ETF":
        return 10
    bps = config["fee_bps"]
    require(type(bps) is int and 0 <= bps <= 100, "ETF_MODEL_FEE_BPS_INVALID")
    return bps


def verify_cash_option(book):
    """Independently reconcile contract, premium, cash and settlement from 03 snapshots."""
    config = book["config"]
    terms = config["option_contract"]
    events = book["events"]
    require(len(events) in (4, 5), "OPTION_LIFECYCLE_LENGTH_MISMATCH")
    initial, opening, mark, expiry, *posting = events
    fill, = opening["fills"]
    name = terms["instrument_id"]
    count = int(fill["quantity"])
    multiplier = terms["premium_multiplier_usd"]
    premium = Decimal(fill["premium_usd_per_point"]) * multiplier * count
    fee = Decimal(config["entry_fee_per_contract_usd"]) * count
    starting_cash = Decimal(config["starting_cash"])
    cash = starting_cash - premium - fee
    strike = Decimal(terms["strike"])
    official = Decimal(expiry["option_detail"]["asset_value"])
    difference = official - strike if terms["right"] == "call" else strike - official
    receivable = (max(Decimal(0), difference) * multiplier * count).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
    require(fill["side"] == "buy" and fill["security_id"] == name and count > 0
            and fill["multiplier"] == multiplier and Decimal(fill["notional"]) == premium
            and Decimal(fill["price"]) == premium / count and Decimal(fill["fee"]) == fee and cash >= 0,
            "OPTION_FILL_PREMIUM_RECONCILIATION_FAILED")
    require([row["kind"] for row in events[:3]] == ["initial_cash", "option_open", "option_mark"]
            and initial["as_of"] < opening["as_of"] == mark["as_of"] < expiry["as_of"]
            and expiry["kind"] == ("option_receivable" if receivable else "option_expire_worthless")
            and len(posting) == int(receivable > 0), "OPTION_EXPIRY_RECONCILIATION_FAILED")
    posted = [cash + receivable] if receivable else []
    expected_cash = [starting_cash, cash, cash, cash, *posted]
    midpoint = Decimal(mark["marks"][name])
    due = [0, 0, 0, receivable, *([0] if receivable else [])]
    marks = [0, premium, midpoint * count, 0, *([0] if receivable else [])]
    for index, event in enumerate(events):
        held = {name: str(count)} if index in (1, 2) else {}
        require(event["positions"] == held and set(event["marks"]) == set(held)
                and (index == 1 or not event["fills"])
                and (index != 1 or Decimal(event["marks"][name]) * count == premium)
                and Decimal(event["cash"]) == expected_cash[index]
                and Decimal(event["fees_to_date"]) == (fee if index else 0)
                and {key: Decimal(value) for key, value in event["cash_receivables"].items()}
                == ({name: receivable} if due[index] else {})
                and Decimal(event["cash_receivables_total"]) == due[index]
                and Decimal(event["nav_exact"]) == expected_cash[index] + marks[index] + due[index],
                "OPTION_LEDGER_CASH_OR_NAV_RECONCILIATION_FAILED")
    if posting:
        posted_at, = posting
        detail = posted_at["option_detail"]
        require(posted_at["kind"] == "option_cash_posting" and posted_at["as_of"] > expiry["as_of"]
                and detail["receivable_ledger_id"] == expiry["ledger_id"]
                and Decimal(detail["cash_credit_usd"]) == receivable
                and detail["actual_broker_cash_posting_at"] is None
                and Decimal(posted_at["nav_exact"]) == Decimal(expiry["nav_exact"]),
                "OPTION_CASH_POSTING_RECONCILIATION_FAILED")
    return 1


def verify_physical_option(book):
    config = book["config"]
    contract = config["option_contract"]
    initial, opening, mark, terminal = book["events"]
    fill, = opening["fills"]
    name, underlying = contract["instrument_id"], contract["underlying_id"]
    count = int(fill["quantity"])
    multiplier = contract["premium_multiplier_usd"]
    premium = Decimal(fill["premium_usd_per_point"]) * multiplier * count
    fee = Decimal(config["entry_fee_per_contract_usd"]) * count
    start = Decimal(config["starting_cash"])
    cash = start - premium - fee
    detail = terminal["option_detail"]
    exercise = detail["decision"] == "exercise"
    shares = count * contract["deliverable_shares"] if exercise else 0
    debit = Decimal(contract["strike"]) * shares
    closing = {underlying: str(shares)} if exercise else {}
    require([row["kind"] for row in (initial, opening, mark)] == ["initial_cash", "option_open", "option_mark"]
            and initial["as_of"] < opening["as_of"] == mark["as_of"] < terminal["as_of"]
            and fill["side"] == "buy" and fill["security_id"] == name and count > 0 and multiplier == fill["multiplier"]
            and Decimal(fill["notional"]) == premium and Decimal(fill["price"]) == premium / count
            and Decimal(opening["marks"][name]) == premium / count and Decimal(fill["fee"]) == fee,
            "PHYSICAL_OPTION_OPEN_RECONCILIATION_FAILED")
    require(detail["decision"] in {"exercise", "do_not_exercise"}
            and terminal["kind"] == ("option_physical_delivery" if exercise else "option_confirmed_no_exercise")
            and detail["share_quantity"] == shares and Decimal(detail["exercise_debit_usd"]) == debit
            and bool(detail["share_delivery_ref"]) == bool(detail["cash_delivery_ref"]) == exercise
            and cash >= debit, "PHYSICAL_OPTION_DELIVERY_RECONCILIATION_FAILED")
    positions = ({}, {name: str(count)}, {name: str(count)}, closing)
    balances = (start, cash, cash, cash - debit)
    for index, (event, held, balance) in enumerate(zip(book["events"], positions, balances, strict=True)):
        market = sum(Decimal(held[key]) * Decimal(value) for key, value in event["marks"].items())
        require(event["positions"] == held and set(event["marks"]) == set(held)
                and Decimal(event["cash"]) == balance and Decimal(event["fees_to_date"]) == (fee if index else 0)
                and (index == 1 or not event["fills"]) and not event["cash_receivables"]
                and Decimal(event["cash_receivables_total"]) == 0
                and Decimal(event["nav_exact"]) == balance + market,
                "PHYSICAL_OPTION_CASH_SHARES_OR_NAV_RECONCILIATION_FAILED")
    return 1


def verify(book):
    config = book["config"]
    if config.get("model_basis") == CASH_OPTION_MODEL:
        return verify_cash_option(book)
    if config.get("model_basis") == PHYSICAL_OPTION_MODEL:
        return verify_physical_option(book)
    if config.get("model_basis") == "frozen_slot_unit_pro_rata_claim":
        initial, opening, closing = book["events"]
        fill, = opening["fills"]
        claim = closing["unit_claim"]
        name, units = fill["security_id"], Fraction(fill["quantity"])
        claim_id = claim["instrument_id"]
        price = Decimal(opening["price_grid"][name])
        notional = (Decimal(fill["quantity"]) * price).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
        fee = (notional / 1000).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
        start = Fraction(config["starting_cash"])
        cash = start - Fraction(notional) - Fraction(fee)
        gross_units = units * Fraction(11, 10)
        gross_mark = Fraction(closing["marks"][claim_id])
        require([e["kind"] for e in (initial, opening, closing)] ==
                ["initial_cash", "rebalance", "unit_claim_valuation"]
                and initial["as_of"] == opening["as_of"] < closing["as_of"]
                and Fraction(initial["nav_exact"]) == Fraction(initial["cash"]) == start
                and not initial["positions"] and fill["side"] == "buy"
                and Decimal(fill["notional"]) == notional and Decimal(fill["fee"]) == fee
                and cash >= 0 and units > 0 and gross_mark > 0
                and {k: Fraction(v) for k, v in opening["positions"].items()} == {name: units}
                and Fraction(opening["marks"][name]) == Fraction(price)
                and Fraction(opening["nav_exact"]) == cash + units * Fraction(price)
                and Fraction(opening["cash"]) == Fraction(closing["cash"]) == cash
                and Fraction(opening["fees_to_date"]) == Fraction(closing["fees_to_date"]) == Fraction(fee)
                and claim["old_security_id"] == name and Fraction(claim["original_quantity"]) == units
                and claim["proof_sha256"] == config["proof_sha256"]
                and Fraction(claim["common_equivalent"]) == units
                and Fraction(claim["right_equivalent"]) == units / 10
                and {k: Fraction(v) for k, v in closing["positions"].items()} == {claim_id: gross_units}
                and Fraction(closing["nav_exact"]) == cash + gross_units * gross_mark
                and not closing.get("fills") and not closing.get("cash_receivables")
                and all(claim[key] is None for key in ("actual_cash_at", "fractional_delivery_at", "successor_sellable_at")),
                "UNIT_CLAIM_LEDGER_RECONCILIATION_FAILED")
        return 1
    if config.get("model_basis") == "frozen_slot_cash_merger_receivable":
        from verify_merger_receivable import verify_merger

        return verify_merger(book, require)
    etf = config.get("asset_class") == "ETF"
    increment = etf_share_increment(config)
    rate = Decimal(fee_basis_points(config)) / 10000
    cash, fees, held = Decimal(0), Decimal(0), {}
    receivables = {}
    receipts = 0
    for event in book["events"]:
        match event["kind"]:
            case "initial_cash":
                cash = Decimal(book["config"]["starting_cash"])
            case "settle":
                cash += sum(Decimal(value) for value in event["cash_distributions"].values())
                for posting in event.get("dividend_postings", []):
                    event_id = posting["event_id"]
                    delta, credit = (Decimal(posting[key]) for key in ("receivable_change", "cash_credit"))
                    if posting["stage"] == "accrue":
                        require(event_id not in receivables and delta >= 0 and credit == 0,
                                "DIVIDEND_RECEIVABLE_INVALID")
                        receivables[event_id] = delta
                    else:
                        require(posting["stage"] == "pay" and event_id in receivables,
                                "DIVIDEND_PAYMENT_WITHOUT_RECEIVABLE")
                        due = receivables.pop(event_id)
                        require(delta == -due and credit == due.quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
                                and Decimal(posting["rounding_delta"]) == credit - due,
                                "DIVIDEND_PAYMENT_RECONCILIATION_FAILED")
                        cash += credit
            case "rebalance" | "liquidate":
                for fill in event["fills"]:
                    name = fill["security_id"]
                    direction = 1 if fill["side"] == "buy" else -1
                    fee, notional, shares = map(Decimal, (fill["fee"], fill["notional"], fill["quantity"]))
                    q = held.get(name, Decimal(0)) + direction * shares
                    valid_fee = (fee == (notional * rate).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                                 if etf else abs(fee - notional * rate) <= Decimal("0.005"))
                    priced = shares * Decimal(event["price_grid"][name])
                    valid_notional = (notional == priced.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                                      if etf else abs(notional - priced) <= Decimal("0.005"))
                    require(q >= 0 and (not etf or (shares > 0 and shares % increment == 0))
                            and valid_notional and valid_fee, "FILL_CASH_OR_FEE_WRONG")
                    if q:
                        held[name] = q
                    else:
                        held.pop(name, None)
                    cash -= direction * notional + fee
                    fees += fee
                    receipts += 1
                    require(cash >= 0, "NEGATIVE_CASH")
            case _:
                raise ValueError("UNKNOWN_LEDGER_EVENT")
        due = sum(receivables.values(), Decimal(0))
        require({key: value for key, value in receivables.items() if value}
                == {key: Decimal(value) for key, value in event.get("cash_receivables", {}).items()}
                and Decimal(event.get("cash_receivables_total", "0")) == due, "DIVIDEND_BALANCE_MISMATCH")
        nav = cash + due + sum(shares * Decimal(event["marks"][name]) for name, shares in held.items())
        require((cash, fees, held, nav) == (Decimal(event["cash"]), Decimal(event["fees_to_date"]),
                {name: Decimal(q) for name, q in event["positions"].items()}, Decimal(event["nav_exact"])),
                "LEDGER_RECONCILIATION_FAILED")
    require(not held and not receivables, "ACCOUNT_REPLAY_NOT_CLOSED")
    return receipts


def verify_rejections(output, packet):
    def rejection(edit, code):
        candidate = deepcopy(packet)
        edit(candidate["periods"][0])
        try:
            persist(output / "rejected.sqlite3", candidate)
        except ValueError as error:
            require(str(error) == code, "UNEXPECTED_REJECTION_REASON")
        else:
            raise ValueError("INVALID_ORDER_WAS_ACCEPTED")
        return code

    def future(period):
        from historical_portfolio import hash_body

        target = period["target"]["target"]
        target["decision_at"] = period["open_at"]
        period["target"]["target_id"] = hash_body(target)

    checks = [rejection(future, "HISTORICAL_TARGET_CLOCK_MISMATCH"),
              rejection(lambda period: period.update(open_ref="unbound"), "HISTORICAL_OPEN_PROVENANCE_MISMATCH")]
    with sqlite3.connect(output / "rejected.sqlite3") as db:
        require(db.execute("SELECT COUNT(*) FROM portfolio_events").fetchone()[0] == 0,
                "INVALID_REQUEST_LEFT_LEDGER_WRITES")
    return checks


def report_inputs(book, available_at):
    original, *_, last = book["events"]
    settlements = [row for row in book["events"] if row["kind"] == "settle"]
    ordered = [original, *settlements[:-1], last]
    config = book["config"]
    etf = config.get("asset_class") == "ETF"
    merger = config.get("model_basis") == "frozen_slot_cash_merger_receivable"
    etf_share_increment(config)
    model = config.get("model_basis")
    option = model in OPTION_MODELS
    bps = None if option else fee_basis_points(config)
    if option:
        # Use the last valuation at the simultaneous buy and midpoint mark.
        ordered = [row for row in book["events"] if row["kind"] != "option_open"]
    if etf:
        # 04 accepts one checkpoint per UTC instant. The latest snapshot preserves the settled sequence.
        by_time = {datetime.fromisoformat(row["as_of"]): row for row in book["events"]}
        ordered = [original, *(row for at, row in by_time.items() if
                    datetime.fromisoformat(original["as_of"]) < at < datetime.fromisoformat(last["as_of"])), last]
    if merger:
        ordered = [original, book["events"][2], last]
    valuations = []
    for event in ordered:
        at = event["as_of"]
        positions = [dict(instrument_id=name, quantity=quantity, mark={"ref": event["marks_ref"],
                          "as_of": at, "available_at": available_at, "price": event["marks"][name]})
                     for name, quantity in event["positions"].items()]
        for event_id, due in event.get("cash_receivables", {}).items():
            positions.append({"instrument_id": "receivable:" + event_id, "quantity": "1", "kind": "cash_receivable",
                              "mark": {"ref": event["ledger_id"], "as_of": at, "available_at": available_at,
                                       "price": due}})
        valuations.append(dict(as_of=at, available_at=available_at, cash=event["cash"], positions=positions,
                               fees_to_date=event["fees_to_date"], event_upper_seq=event["event_upper_seq"]))
    ledger = dict(schema=SCHEMA, publisher="03", scope=SCOPE, account_id=book["config"]["account_id"], currency="USD",
                  return_basis=BASIS, valuation_basis=BASIS_QUOTES, cash_flow_policy="no_external_cash_flows",
                  cost_policy=f"{bps}_bps_one_way_rounded_per_fill_in_USD",
                  execution_assumptions={"matching": book["config"]["matching"], "lot_basis": "fractional_split_units",
                                         "liquidity": "unmeasured", "actual_broker_orders": False},
                  source_ledger_id=last["ledger_id"], source_ledger_sha256=document(book)[1], valuations=valuations)
    if model == CASH_OPTION_MODEL:
        _, opening, _, expiry, *posting = book["events"]
        fill, = opening["fills"]
        detail = expiry["option_detail"]
        ledger["valuation_basis"] = "received_option_midpoint_then_official_SET_cash_receivable"
        ledger["cost_policy"] = "configured_USD_fee_per_opened_contract"
        ledger["execution_assumptions"].update(
            lot_basis="integer_contracts", liquidity="displayed_ask_size_model",
            cash_option={"instrument_id": fill["security_id"], "contracts": int(fill["quantity"]),
                         "multiplier": fill["multiplier"], "entry_premium_per_point": fill["premium_usd_per_point"],
                         "entry_premium_usd": fill["notional"], "official_set_value": detail["asset_value"],
                         "official_set_available_at": detail["source_available_at"],
                         "official_set_received_at": detail["historical_project_received_at"],
                         "modeled_cash_posting_at": posting[0]["as_of"] if posting else None,
                         "actual_broker_cash_posting_at": None})
    if model == PHYSICAL_OPTION_MODEL:
        detail = last["option_detail"]
        ledger["valuation_basis"] = "received_option_midpoint_then_confirmed_spy_delivery_or_no_exercise"
        ledger["cost_policy"] = "configured_USD_fee_per_opened_contract"
        ledger["execution_assumptions"].update(
            lot_basis="integer_contracts", liquidity="displayed_ask_size_model",
            physical_option={"instrument_id": config["option_contract"]["instrument_id"],
                             "terminal_at": last["as_of"], **detail})
    if etf:
        ledger["valuation_basis"] = "split_normalized_replay_checkpoints_with_etf_receivables"
        ledger["execution_assumptions"]["corporate_actions"] = "ex_entitlement_and_modeled_pay_checkpoint"
        if "etf_model_terms" in config:
            ledger["execution_assumptions"].update(lot_basis="configured_fund_share_increment",
                                                   etf_model_terms=config["etf_model_terms"])
    if merger:
        ledger["valuation_basis"] = "frozen_open_slot_and_undiscounted_cash_merger_receivable"
        ledger["execution_assumptions"].update(
            corporate_actions="automatic_cash_entitlement_without_payment_credit",
            lot_basis="fractional_research_slot_no_broker_cash_credit", actual_cash_receipt=False)
    if config.get("model_basis") == "frozen_slot_unit_pro_rata_claim":
        ledger["valuation_basis"] = "conditional_gross_unit_claim_at_successor_open"
        ledger["execution_assumptions"].update(
            corporate_actions="ordinary_share_not_redeemed_and_pro_rata_right_before_rounding",
            broker_delivery_verified=False, successor_available_to_sell=False,
            portfolio_benchmark_admission=False, actual_cash_receipt=False)
        for position in valuations[-1]["positions"]:
            position["kind"] = "conditional_unit_claim"
    return ledger


def market(available_at):
    from selection import checked_bytes

    snapshot = json.loads(checked_bytes(dict(path=str(MARKET), sha256=MARKET_SHA)))
    prices = {quote["date"]: Decimal(quote["open"]) for quote in snapshot["quotes"]}
    previous_cash = Decimal(0)
    periods, rate = [], Decimal("0.001")
    for index, item in enumerate(snapshot["periods"]):
        start, end = item["entry"], item["exit"]
        start_nav = prices[start[:10]] + previous_cash
        previous_cash = Decimal(item["cash_per_share"])
        finish = prices[end[:10]] + previous_cash
        gross = finish / start_nav - 1
        if not index:
            cost = gross + 1 - (finish / start_nav / (1 + rate))
        elif index == len(snapshot["periods"]) - 1:
            cost = prices[end[:10]] * rate / start_nav
        else:
            cost = Decimal(0)
        periods.append(dict(start_at=start, end_at=end, available_at=available_at,
                            gross_return=str(gross), cost_fraction=str(cost)))
    return {"market": dict(kind="market", scope=SCOPE, currency="USD", return_basis=BASIS,
                           valuation_basis=BASIS_QUOTES, benchmark_id="SPY_research_buy_and_hold",
                           source="Sharadar full history funds/actions", version=MARKET_SHA,
                           license_ref="local purchased snapshot DATA_HANDOFF.md", cost_policy="10_bps_buy_and_sell",
                           periods=periods)}


def main(output):
    from selection import file_sha

    packet, research = prepare()
    output.mkdir(exist_ok=False)
    path = output / "ledger.sqlite3"
    book = persist(path, packet)
    require(load_book(path, book["run_id"]) == book and persist(path, packet) == book, "REOPEN_REPLAY_MISMATCH")
    receipts = verify(book)
    rejected = verify_rejections(output, packet)
    available_at = datetime.fromtimestamp(max(RESEARCH.stat().st_mtime, MARKET.stat().st_mtime),
                                          tz=timezone.utc).isoformat()
    ledger = report_inputs(book, available_at)
    baselines = market(available_at)
    report = build_report(ledger, baselines)
    comparison, = [row for row in research["results"]["Mom12m"]["scenarios"] if row["cost_bps_one_way"] == 10]
    require(abs(Decimal(report["closing_nav"]) - comparison["terminal_nav"]) <= Decimal("0.15"),
            "CENT_ACCOUNTING_AND_RESEARCH_DRIFT")
    require(report["benchmarks"]["market"]["status"] == "comparable"
            and report["benchmarks"]["eligible_universe_equal_weight"]["status"] == "missing", "BENCHMARK_STATUS_WRONG")
    for filename, data in {"03_book.json": book, "04_ledger_input.json": ledger, "04_report.json": report,
                           "benchmarks.json": baselines, "verification.json": dict(
                               status="PASS_HISTORICAL_MODEL_EXECUTION_AND_ACCOUNTING",
                               scope=SCOPE, fills_independently_reconciled=receipts,
                               rejected_cases=rejected,
                               reopening_and_exact_replay_passed=True, sqlite_sha256=file_sha(path),
                               terminal_nav=report["closing_nav"], terminal_event_seq=report["event_upper_seq"],
                               report_id=report["report_id"], normalized_input_sha256=document(ledger)[1])}.items():
        (output / filename).write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"{receipts} fills, terminal NAV {report['closing_nav']}, return {report['net_return_pct']}%")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    main(cli.parse_args().output)
