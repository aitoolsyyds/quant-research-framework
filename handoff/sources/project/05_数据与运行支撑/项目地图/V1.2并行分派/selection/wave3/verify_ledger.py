"""Reopen 03 SQLite in a separate process and check every fill and the 04 report."""
from argparse import ArgumentParser
from contextlib import closing
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path
import sqlite3


HERE = Path(__file__).resolve().parent
UNIT = Decimal("0.000001")
CENT = Decimal("0.01")
SPECIAL = "SHARADAR:121393"


def read(path):
    return json.loads(path.read_bytes())


def digest(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def values(items):
    return {name: Decimal(x) for name, x in items.items()}


def cents(value):
    return value.quantize(CENT, rounding=ROUND_HALF_UP)


def direction(side):
    assert side in ("buy", "sell")
    return 1 if side == "buy" else -1


def time(value):
    return datetime.fromisoformat(value)


def position_step_check(prior, final, cash, weights, prices, fee_rate):
    """Prove the next common allocation step fails cash feasibility."""
    ratios = {name: Fraction(prices[name]) / Fraction(weight) for name, weight in weights.items()}
    lower = max(Fraction(final[name]) * ratios[name] for name in weights)
    upper = min(Fraction(final[name] + UNIT) * ratios[name] for name in weights)
    assert lower < upper
    budget = cash + sum(quantity * prices[name] for name, quantity in prior.items())
    assert lower <= Fraction(budget)
    if upper > Fraction(budget):
        return
    larger = {name: (upper / (ratio * Fraction(UNIT)) // 1) * UNIT
              for name, ratio in ratios.items()}
    assert any(larger[name] > final[name] for name in weights)
    remaining_cash = cash
    for name in prior.keys() | larger.keys():
        difference = larger.get(name, 0) - prior.get(name, 0)
        notional = cents(abs(difference) * prices[name])
        remaining_cash += (notional if difference < 0 else -notional) - cents(notional * fee_rate)
    assert Fraction(remaining_cash) < upper * Fraction(1 - sum(weights.values()))


def independent_book(run):
    book = read(run / "03_book.json")
    packet = read(run / "03_packet.json")
    run_id = digest(packet)
    ledger_digest = sha256((run / "ledger.sqlite3").read_bytes()).hexdigest()
    assert run_id == book["run_id"]
    assert packet["research_report_sha256"] == digest(packet["label_bindings"])
    for ref in (*packet["label_bindings"]["frozen_labels"].values(), *packet["label_bindings"]["target_refs"],
                *(packet["label_bindings"][field] for field in
                  ("wave2_result", "wave2_replay", "supplement", "frozen_parent_replay", "quote_snapshot"))):
        data = Path(ref["path"]).read_bytes()
        assert len(data) == ref["bytes"] and sha256(data).hexdigest() == ref["sha256"]
    with closing(sqlite3.connect((run / "ledger.sqlite3").resolve().as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("PRAGMA quick_check").fetchall() == [("ok",)]
        assert db.execute("SELECT COUNT(*) FROM portfolio_runs").fetchone() == (1,)
        identity, config_text = db.execute("SELECT run_id, config FROM portfolio_runs").fetchone()
        assert identity == run_id and json.loads(config_text) == book["config"] == packet["config"]
        rows = db.execute("SELECT seq, snapshot FROM portfolio_events WHERE run_id=? ORDER BY seq",
                          (run_id,)).fetchall()
    assert ledger_digest == sha256((run / "ledger.sqlite3").read_bytes()).hexdigest()
    events = [json.loads(value) for _, value in rows]
    assert events == book["events"] and [seq for seq, _ in rows] == list(range(8))
    assert [event["kind"] for event in events] == ["initial_cash", "rebalance", "settle", "rebalance",
                                                   "settle", "rebalance", "settle", "liquidate"]
    orders, inspected_amounts, brpa_orders = [], [], []
    cash = Decimal(packet["config"]["starting_cash"])
    fees, held, prior_hash = Decimal(0), {}, None
    fee_rate = Decimal(packet["config"]["fee_bps"]) / 10000
    total_distributions = 0
    for event in events:
        index = event["event_upper_seq"]
        assert event["previous_ledger_id"] == prior_hash
        prior_hash = event["ledger_id"]
        assert digest({k: v for k, v in event.items() if k != "ledger_id"}) == prior_hash
        if event["kind"] in ("rebalance", "liquidate"):
            holdings_before, cash_before = dict(held), cash
            receipts = event["fills"]
            prices = values(event["price_grid"])
            assert len({fill["security_id"] for fill in receipts}) == len(receipts)
            assert [direction(fill["side"]) for fill in receipts] == sorted(direction(fill["side"])
                                                                            for fill in receipts)
            if event["kind"] == "rebalance":
                batch = packet["periods"][(index - 1) // 2]
                target = batch["target"]
                assert event["target_id"] == target["target_id"] == digest(target["target"])
                assert time(target["target"]["decision_at"]) < time(event["as_of"]) == time(batch["open_at"])
                assert event["price_grid"] == batch["open_prices"] and event["marks_ref"] == batch["open_ref"]
                weights = {row["security_id"]: Decimal(row["target_weight"])
                           for row in target["target"]["positions"]}
            else:
                last = packet["periods"][-1]
                assert event["as_of"] == last["close_at"] and event["price_grid"] == last["close_prices"]
                assert event["marks_ref"] == last["close_ref"]
            for fill in receipts:
                name = fill["security_id"]
                amount, qty, charge = (Decimal(fill[field]) for field in ("notional", "quantity", "fee"))
                side = direction(fill["side"])
                assert qty > 0 and qty % UNIT == 0
                assert amount == cents(qty * prices[name]) and charge == cents(amount * fee_rate)
                quantity = held.get(name, Decimal(0)) + qty * side
                cash -= amount * side + charge
                fees += charge
                assert cash >= 0 and quantity >= 0
                if quantity:
                    held[name] = quantity
                else:
                    held.pop(name, None)
                if name == SPECIAL:
                    brpa_orders.append({"historical_ticker": "BRPA" if side == 1 else "NRXP",
                                        "as_of": event["as_of"], **fill})
                orders.append(fill)
            if event["kind"] == "rebalance":
                assert set(held) == set(weights)
                position_step_check(holdings_before, held, cash_before, weights, prices, fee_rate)
                inspected_amounts.append({"sequence": index, "post_rebalance_cash": str(cash),
                                          "normalized_prices_over_usd_1m": {
                                              name: str(value) for name, value in prices.items()
                                              if value >= 1_000_000}})
        elif event["kind"] == "settle":
            batch = packet["periods"][(index - 2) // 2]
            assert event["as_of"] == batch["close_at"] and event["marks_ref"] == batch["close_ref"]
            assert event["marks"] == batch["close_prices"]
            required = {name: cents(qty * Decimal(batch["cash_per_unit"][name])) for name, qty in held.items()}
            assert required == values(event["cash_distributions"])
            cash += sum(required.values())
            total_distributions += len(required)
        nav = cash + sum(qty * Decimal(event["marks"][name]) for name, qty in held.items())
        assert (cash, fees, held, nav) == (Decimal(event["cash"]), Decimal(event["fees_to_date"]),
                                           values(event["positions"]), Decimal(event["nav_exact"]))
    assert held == {} and len(brpa_orders) == 2
    assert [fill["side"] for fill in brpa_orders] == ["buy", "sell"]
    assert brpa_orders[0]["quantity"] == brpa_orders[1]["quantity"]
    brpa_settle = events[2]["cash_distributions"][SPECIAL]
    assert Decimal(brpa_settle) == 0
    with closing(sqlite3.connect((run / "rejected.sqlite3").resolve().as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("SELECT COUNT(*) FROM portfolio_runs").fetchone() == (0,)
        assert db.execute("SELECT COUNT(*) FROM portfolio_events").fetchone() == (0,)
    return book, len(orders), total_distributions, ledger_digest, inspected_amounts, brpa_orders


def check_report(run, book):
    report = read(run / "04_report.json")
    ledger = read(run / "04_ledger_input.json")
    assert report["source_ledger_sha256"] == ledger["source_ledger_sha256"] == digest(book)
    assert report["source_ledger_id"] == ledger["source_ledger_id"] == book["events"][-1]["ledger_id"]
    assert report["ledger_snapshot_sha256"] == digest(ledger)
    assert report["report_id"] == digest({k: v for k, v in report.items() if k != "report_id"})
    assert report["report_publisher"] == "04"
    seqs = [0, 2, 4, 7]
    assert [item["event_upper_seq"] for item in report["valuations"]] == seqs
    path = [book["events"][i] for i in seqs]
    opening = Decimal(path[0]["nav_exact"])
    peak, trough, worst = opening, opening, Decimal(0)
    prior = opening
    for reference, actual in zip(path, report["valuations"], strict=True):
        nav = Decimal(reference["nav_exact"])
        peak = max(nav, peak)
        draw = nav / peak - 1
        if draw < worst:
            worst, trough = draw, nav
        assert actual["nav"] == f"{nav:.2f}" and actual["cumulative_fees"] == f"{Decimal(reference['fees_to_date']):.2f}"
        assert actual["drawdown_pct"] == f"{draw * 100:.8f}"
        if actual["event_upper_seq"]:
            assert actual["period_net_return_pct"] == f"{(nav / prior - 1) * 100:.8f}"
        prior = nav
    wealth = Decimal(1)
    benchmark_input = read(run / "benchmarks.json")
    assert report["benchmark_input_sha256"] == digest(benchmark_input)
    for period in benchmark_input["market"]["periods"]:
        wealth *= 1 + Decimal(period["gross_return"]) - Decimal(period["cost_fraction"])
    net = prior / opening - 1
    assert report["closing_nav"] == f"{prior:.2f}" and report["net_return_pct"] == f"{net * 100:.8f}"
    assert report["max_drawdown_pct"] == f"{worst * 100:.8f}" and trough == prior
    benchmark = report["benchmarks"]
    assert benchmark["market"]["status"] == "comparable"
    assert benchmark["market"]["cumulative_net_return_pct"] == f"{(wealth - 1) * 100:.8f}"
    assert benchmark["market"]["active_return_percentage_points"] == f"{(net - (wealth - 1)) * 100:.8f}"
    assert benchmark["eligible_universe_equal_weight"]["status"] == "missing"
    assert all(time(value["available_at"]) >= time(value["as_of"]) for value in ledger["valuations"])
    assert time(report["first_input_complete_at"]) == max(time(value["available_at"]) for value in ledger["valuations"])
    return report


def verified(run, reproduced):
    matched = []
    for file in run.iterdir():
        assert file.read_bytes() == (reproduced / file.name).read_bytes(), file.name
        matched.append(file.name)
    book, fills, distributions, database, qty_checks, brpa_orders = independent_book(run)
    report = check_report(run, book)
    return {
        "status": "PASS_SEPARATE_PROCESS_SQLITE_AND_EACH_FILL_AND_REPORT",
        "matched_reproduction_files": sorted(matched),
        "sqlite_sha256": database, "run_id": book["run_id"], "03_event_count": len(book["events"]),
        "fills_independently_reconciled": fills, "distributions_independently_reconciled": distributions,
        "allocation_step_and_residual_cash_checks": qty_checks,
        "brpa_nrxp_native_fills": brpa_orders, "brpa_nrxp_modeled_distribution_usd": "0.00",
        "rejected_runs_and_events": 0, "report_id": report["report_id"],
        "source_ledger_id": report["source_ledger_id"], "checked_report_points": len(report["valuations"]),
        "terminal_nav": report["closing_nav"], "fee_total": report["fees"],
        "net_return_pct": report["net_return_pct"], "max_drawdown_pct": report["max_drawdown_pct"],
        "spy_net_return_pct": report["benchmarks"]["market"]["cumulative_net_return_pct"],
        "historical_scope": "full modeled support at bound research opens; no real order or capacity evidence",
    }


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("reproduced", type=Path)
    parser.add_argument("receipt", type=Path)
    args = parser.parse_args()
    assert args.receipt.resolve().parent == HERE
    evidence = verified(args.output, args.reproduced)
    with args.receipt.open("x", encoding="utf-8") as handle:
        json.dump(evidence, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
