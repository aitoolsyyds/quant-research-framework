"""Read two settled 03 SQLite histories and model synchronized opening netting in USD."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
sys.path[:0] = [str(PROJECT / "03_风控与交易执行/V1.2自有模拟"), str(HERE.parents[1] / "portal")]
from historical_portfolio import (CENT, ID_PATTERN, SCOPE, UNIT, decimal, dollars, hash_body, load_book,
                                  require, utc, valuation)
from performance import BASIS, SCHEMA, build_report, document

ZERO = Decimal(0)
POLICY = "fixed_native_targets_full_open_cash_balanced_netting_v1"
EVENT_KINDS = {"initial_cash", "rebalance", "settle", "liquidate"}


def write(path, value):
    with path.open("x") as file:
        json.dump(value, file, indent=2, ensure_ascii=False)
        file.write("\n")


def checked(ref):
    path = (PROJECT / ref["path"]).resolve(strict=True)
    require(path.is_relative_to(PROJECT), "INPUT_OUTSIDE_PROJECT")
    require(sha256(path.read_bytes()).hexdigest() == ref["sha256"], "SOURCE_CHECKSUM_MISMATCH:" + path.name)
    return path


def read_ref(ref):
    return json.loads(checked(ref).read_bytes())


def numbers(fields):
    return {key: decimal(value) for key, value in fields.items()}


def as_strings(fields):
    return {key: str(value) for key, value in sorted(fields.items())}


def add_position(positions, symbol, delta):
    new_quantity = positions.get(symbol, ZERO) + delta
    require(new_quantity >= ZERO, "SHORT_POSITION_UNSUPPORTED")
    if new_quantity:
        positions[symbol] = new_quantity
    else:
        positions.pop(symbol, None)


def initialize():
    return {"cash": ZERO, "fees": ZERO, "positions": {}}


def trade(portfolio, symbol, delta, notional, fee):
    add_position(portfolio["positions"], symbol, delta)
    portfolio["cash"] += (-notional if delta > ZERO else notional) - fee
    portfolio["fees"] += fee


def state(portfolio, marks):
    require(portfolio["cash"] >= ZERO, "NEGATIVE_CASH_UNSUPPORTED")
    return {"cash": str(portfolio["cash"]), "fees": str(portfolio["fees"]),
            "positions": as_strings(portfolio["positions"]),
            "nav": str(valuation(portfolio["positions"], marks, portfolio["cash"]))}


def open_native(entry):
    path = checked(entry["sqlite"])
    require(not Path(str(path) + "-wal").exists(), "SOURCE_HAS_UNSETTLED_WAL")
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as conn:
        require(conn.execute("PRAGMA quick_check").fetchall() == [("ok",)], "SOURCE_SQLITE_CHECK_FAILED")
    book = load_book(path, entry["run_id"])
    checked(entry["sqlite"])
    require(book == read_ref(entry["book"]), "SQLITE_EXPORT_MISMATCH")
    report, normalized = read_ref(entry["report"]), read_ref(entry["ledger_for_04"])
    book_hash, terminal = document(book)[1], book["events"][-1]
    require(report["source_ledger_sha256"] == normalized["source_ledger_sha256"] == book_hash
            and report["source_ledger_id"] == normalized["source_ledger_id"] == terminal["ledger_id"]
            and report["ledger_snapshot_sha256"] == document(normalized)[1]
            and report["report_id"] == document({key: value for key, value in report.items() if key != "report_id"})[1]
            and decimal(report["closing_nav"]) == dollars(decimal(terminal["nav_exact"]))
            and decimal(report["fees"]) == decimal(terminal["fees_to_date"]), "SOURCE_04_REPORT_MISMATCH")
    if "packet" in entry:
        packet = read_ref(entry["packet"])
        require(hash_body(packet) == entry["run_id"], "SOURCE_03_PACKET_MISMATCH")
        for name, ref in entry.get("label_bindings", {}).items():
            bound = packet["label_bindings"][name]
            require(checked(ref) == Path(bound["path"]).resolve() and ref["sha256"] == bound["sha256"],
                    "ASSETGROWTH_COST_BINDING_MISMATCH")
    return book, report


def source_event(portfolio, event, rate, cash_seed):
    kind, moves, distributions = event["kind"], {}, {}
    if kind == "initial_cash":
        portfolio["cash"] = cash_seed
    elif kind == "settle":
        distributions = numbers(event["cash_distributions"])
        require(distributions.keys() == portfolio["positions"].keys()
                and all(value == dollars(value) for value in distributions.values()), "NATIVE_DISTRIBUTION_GRID")
        portfolio["cash"] += sum(distributions.values(), ZERO)
    else:
        prices = numbers(event["price_grid"])
        for fill in event["fills"]:
            name = fill["security_id"]
            quantity, notional, fee = (decimal(fill[key]) for key in ("quantity", "notional", "fee"))
            side = fill["side"]
            require(name not in moves and ID_PATTERN.fullmatch(name) and quantity > ZERO and quantity % UNIT == 0
                    and side in ("buy", "sell") and notional == dollars(quantity * prices[name])
                    and fee == dollars(notional * rate), "NATIVE_FILL_MISMATCH")
            delta = quantity if side == "buy" else -quantity
            trade(portfolio, name, delta, notional, fee)
            require(portfolio["cash"] >= ZERO, "NATIVE_CASH_NEGATIVE")
            moves[name] = {"delta": delta, "notional": notional, "fee": fee}
    marks = numbers(event["marks"])
    require(marks.keys() == portfolio["positions"].keys()
            and all(ID_PATTERN.fullmatch(name) and price > ZERO for name, price in marks.items())
            and portfolio["positions"] == numbers(event["positions"])
            and portfolio["cash"] == decimal(event["cash"]) and portfolio["fees"] == decimal(event["fees_to_date"])
            and valuation(portfolio["positions"], marks, portfolio["cash"]) == decimal(event["nav_exact"]),
            "NATIVE_REPLAY_DIVERGENCE")
    return moves, distributions


def allocate(amount, weights):
    """Split full cents by exact relative magnitude and prefer stable ID on tied remainders."""
    total = sum(weights.values(), ZERO)
    cents = int(amount / CENT)
    quotients = {key: Fraction(cents) * Fraction(weight) / Fraction(total) for key, weight in weights.items()}
    whole = {key: int(value) for key, value in quotients.items()}
    priority = sorted(whole, key=lambda key: (-(quotients[key] - whole[key]), key))
    for key in priority[:cents - sum(whole.values())]:
        whole[key] += 1
    return {key: value * CENT for key, value in whole.items()}


def net_symbol(symbol, moves, price, rate, event_key):
    """Return a residual order and optional double-entry transfers; none are routed to a broker."""
    buys = {owner: change for owner, change in sorted(moves.items()) if change > ZERO}
    sells = {owner: -change for owner, change in sorted(moves.items()) if change < ZERO}
    transfers = []
    for buyer in buys:
        for seller in sells:
            volume = min(buys[buyer], sells[seller])
            if volume:
                identity = {"event": event_key, "security_id": symbol, "buyer": buyer, "seller": seller,
                            "quantity": str(volume)}
                transfers.append({**identity, "transfer_id": hash_body(identity), "price": str(price),
                                  "notional": str(dollars(volume * price)), "fee": "0.00"})
                buys[buyer] -= volume
                sells[seller] -= volume
    net = sum(moves.values(), ZERO)
    if not net:
        return None, transfers
    quantities = {owner: size for owner, size in (buys if net > ZERO else sells).items() if size}
    require(sum(quantities.values()) == abs(net), "NET_QUANTITY_RECIPIENTS_MISMATCH")
    notional = dollars(abs(net) * price)
    fee = dollars(notional * rate)
    notionals, fees = allocate(notional, quantities), allocate(fee, quantities)
    identity = {"event": event_key, "security_id": symbol, "signed_quantity": str(net)}
    fill = {**identity, "fill_id": hash_body(identity), "price": str(price), "notional": str(notional), "fee": str(fee),
            "strategies": {owner: {"quantity": str(quantity), "notional": str(notionals[owner]), "fee": str(fees[owner])}
                           for owner, quantity in quantities.items()}}
    return fill, transfers


def add_prices(grid, prices):
    for name, value in numbers(prices).items():
        require(ID_PATTERN.fullmatch(name) and value > ZERO, "INVALID_COMMON_MARK")
        require(name not in grid or grid[name] == value, "COMMON_OPEN_PRICE_CONFLICT:" + name)
        grid[name] = value


def aggregate(portfolios):
    combined = initialize()
    for portfolio in portfolios.values():
        combined["cash"] += portfolio["cash"]
        combined["fees"] += portfolio["fees"]
        for name, value in portfolio["positions"].items():
            add_position(combined["positions"], name, value)
    return combined


def combine(books, account_id):
    require(len(books) == 2, "TWO_DISTINCT_SOURCE_STRATEGIES_REQUIRED")
    configs = [book["config"] for book in books.values()]
    require(len({config["strategy_id"] for config in configs}) == len({config["account_id"] for config in configs}) == 2,
            "DUPLICATE_SOURCE_ACCOUNT_OR_STRATEGY")
    require(all(config["currency"] == "USD" and config["scope"] == SCOPE and config["price_basis"] == "vendor_split_normalized"
                and config["matching"] == "modeled_complete_fill_at_observed_open"
                and type(config["fee_bps"]) is int and config["fee_bps"] == configs[0]["fee_bps"]
                and 0 <= config["fee_bps"] <= 100 for config in configs), "INCOMPATIBLE_RESEARCH_CONFIG")
    seeds = {name: decimal(book["config"]["starting_cash"]) for name, book in books.items()}
    require(all(seed > ZERO and seed == dollars(seed) for seed in seeds.values()), "BAD_INITIAL_ALLOCATION")
    rate = Decimal(configs[0]["fee_bps"]) / 10000
    strategy_names = sorted(books)
    native = {name: initialize() for name in strategy_names}
    attributed = {name: initialize() for name in strategy_names}
    account = initialize()
    rounds = []
    gross_notional_to_date = net_notional_to_date = ZERO
    for index, events in enumerate(zip(*(books[name]["events"] for name in strategy_names), strict=True)):
        kind, stamp = events[0]["kind"], events[0]["as_of"]
        require(all(event["kind"] == kind and utc(event["as_of"]) == utc(stamp) for event in events)
                and kind in EVENT_KINDS and (not rounds or utc(stamp) >= utc(rounds[-1]["as_of"]))
                and ((index == 0) == (kind == "initial_cash")), "ALIGNED_SOURCE_WINDOW_REQUIRED")
        event_ids = {name: event["ledger_id"] for name, event in zip(strategy_names, events)}
        event_key = hash_body({"account_id": account_id, "source_ledger_ids": event_ids, "as_of": stamp, "kind": kind})
        marks, gross_orders, cash_distributions = {}, {}, {}
        for name, event in zip(strategy_names, events):
            add_prices(marks, event.get("price_grid", event["marks"]))
            add_prices(marks, event["marks"])
            gross_orders[name], cash_distributions[name] = source_event(native[name], event, rate, seeds[name])
            credited = sum(cash_distributions[name].values(), ZERO)
            if kind == "initial_cash":
                credited = seeds[name]
            attributed[name]["cash"] += credited
            account["cash"] += credited
        symbols = sorted({symbol for orders in gross_orders.values() for symbol in orders})
        directions = [sum(change["notional"] if change["delta"] > ZERO else -change["notional"]
                          for change in orders.values()) for orders in gross_orders.values()]
        gross_notional_to_date += sum(directions)
        transfers, modeled_fills, overlaps = [], [], []
        for symbol in symbols:
            candidate = {name: orders[symbol]["delta"] for name, orders in gross_orders.items() if symbol in orders}
            market, crosses = net_symbol(symbol, candidate, marks[symbol], rate, event_key)
            if len(candidate) > 1:
                overlaps.append({"security_id": symbol, "direction": "opposite" if crosses else "same",
                                 "signed_quantity_by_strategy": as_strings(candidate)})
            for cross in crosses:
                quantity, notional = decimal(cross["quantity"]), decimal(cross["notional"])
                trade(attributed[cross["buyer"]], symbol, quantity, notional, ZERO)
                trade(attributed[cross["seller"]], symbol, -quantity, notional, ZERO)
            transfers.extend(crosses)
            if market:
                delta, notional, fee = Decimal(market["signed_quantity"]), decimal(market["notional"]), decimal(market["fee"])
                sign = 1 if delta > ZERO else -1
                trade(account, symbol, delta, notional, fee)
                net_notional_to_date += sign * notional
                for name, allocation in market["strategies"].items():
                    trade(attributed[name], symbol, sign * decimal(allocation["quantity"]),
                          decimal(allocation["notional"]), decimal(allocation["fee"]))
                modeled_fills.append(market)
        summed_native = aggregate(native)
        cash_delta = account["cash"] - summed_native["cash"]
        fee_delta = summed_native["fees"] - account["fees"]
        rounding_delta = gross_notional_to_date - net_notional_to_date
        modeled = state(account, marks)
        independent_sum = aggregate(attributed)
        strategy_nav = sum(valuation(item["positions"], marks, item["cash"]) for item in attributed.values())
        require(independent_sum == account and strategy_nav == Decimal(modeled["nav"])
                and summed_native["positions"] == account["positions"]
                and all(native[name]["positions"] == attributed[name]["positions"] for name in strategy_names)
                and cash_delta == fee_delta + rounding_delta, "COMBINED_ACCOUNT_CONSERVATION_FAILED")
        native_state = state(summed_native, marks)
        require(Decimal(modeled["nav"]) - Decimal(native_state["nav"]) == cash_delta, "NATIVE_TO_NET_NAV_BRIDGE")
        snapshot = {
            "event_upper_seq": index, "source_ledger_ids": event_ids, "event_id": event_key,
            "previous_ledger_id": rounds[-1]["ledger_id"] if rounds else None, "kind": kind, "as_of": stamp,
            "account": modeled, "account_native_sum": native_state,
            "strategies": {name: {"native": state(native[name], marks), "net_modeled": state(attributed[name], marks)}
                           for name in strategy_names},
            "marks": as_strings({name: marks[name] for name in account["positions"]}),
            "native_fill_count": sum(len(item) for item in gross_orders.values()), "overlaps": overlaps,
            "cash_distributions_by_strategy": {name: as_strings(values) for name, values in cash_distributions.items()},
            "modeled_external_fills": modeled_fills, "modeled_internal_transfers": transfers,
            "bridge": {"net_cash_minus_native": str(cash_delta), "native_fees_minus_net": str(fee_delta),
                       "signed_notional_rounding_delta": str(rounding_delta)},
        }
        rounds.append({**snapshot, "ledger_id": hash_body(snapshot)})
    require(rounds and rounds[-1]["kind"] == "liquidate" and not account["positions"], "COMBINED_HISTORY_NOT_CLOSED")
    return {
        "source": "03_HISTORICAL_STRATEGY_NETTING_REPLAY", "scope": SCOPE, "policy": POLICY, "account_id": account_id,
        "currency": "USD", "research_config": {"initial_cash_per_strategy": as_strings(seeds), "fee_bps": configs[0]["fee_bps"],
        "source_targets": "unchanged_native_quantities", "liquidity": "assumed_complete_open",
        "units": "six_decimal_vendor_split_adjusted", "cash_policy": "prefunded_strategies_no_external_cash_flows",
        "internal_cross_policy": "same_time_same_security_cash_balanced_at_common_adjusted_open"},
        "strategies": {name: {"run_id": book["run_id"], "account_id": book["config"]["account_id"],
                              "book_sha256": document(book)[1]} for name, book in books.items()},
        "events": rounds,
    }


def for_04(book, available_at):
    events = book["events"]
    chosen = [events[0], *[event for event in events if event["kind"] == "settle"][:-1], events[-1]]
    valuations = []
    for event in chosen:
        value = event["account"]
        valuations.append({
            "as_of": event["as_of"], "available_at": available_at, "event_upper_seq": event["event_upper_seq"],
            "cash": value["cash"], "fees_to_date": value["fees"],
            "positions": [{"instrument_id": name, "quantity": quantity, "mark": {
                "ref": event["ledger_id"], "price": event["marks"][name], "as_of": event["as_of"],
                "available_at": available_at}} for name, quantity in value["positions"].items()],
        })
    return {"schema": SCHEMA, "publisher": "03", "scope": SCOPE, "account_id": book["account_id"], "currency": "USD",
            "valuation_basis": "split_normalized_session_open", "return_basis": BASIS,
            "cash_flow_policy": "no_external_cash_flows", "cost_policy": "half_up_per_modeled_net_fill",
            "execution_assumptions": book["research_config"], "source_ledger_id": events[-1]["ledger_id"],
            "source_ledger_sha256": document(book)[1], "valuations": valuations}


def run(manifest, output, available_at):
    require(manifest["policy"] == POLICY and len(manifest["sources"]) == 2, "UNSUPPORTED_RESEARCH_MANIFEST")
    books, reports = {}, {}
    for name, source in sorted(manifest["sources"].items()):
        books[name], reports[name] = open_native(source)
    combined = combine(books, manifest["account_id"])
    available_at = available_at or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    require(all(utc(report["first_input_complete_at"]) <= utc(available_at) for report in reports.values()),
            "COMBINED_AVAILABILITY_BEFORE_UPSTREAM")
    ledger04 = for_04(combined, available_at)
    report04 = build_report(ledger04)
    output.mkdir()
    write(output / "combined_book.json", combined)
    write(output / "combined_04_ledger_input.json", ledger04)
    write(output / "combined_04_report.json", report04)
    return {"status": "PASS", "events": len(combined["events"]), "terminal_nav": report04["closing_nav"],
            "fees": report04["fees"], "available_at": available_at,
            "native_fills": sum(event["native_fill_count"] for event in combined["events"]),
            "modeled_net_fills": sum(len(event["modeled_external_fills"]) for event in combined["events"]),
            "modeled_internal_transfers": sum(len(event["modeled_internal_transfers"]) for event in combined["events"])}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--available-at")
    args = parser.parse_args()
    output = args.out.resolve()
    require(output.is_relative_to(HERE) and output != HERE, "OUTPUT_MUST_BE_IN_WAVE4")
    print(json.dumps(run(json.loads(args.manifest.read_bytes()), output, args.available_at)))


if __name__ == "__main__":
    main()
