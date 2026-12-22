"""Exercise the normal 03 events_for, persist, and load_book functions."""
import argparse
from contextlib import closing
from copy import deepcopy
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from hashlib import sha256
from importlib.util import spec_from_file_location, module_from_spec
import json
import os
from pathlib import Path
import sqlite3
import signal
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parents[1]
NATIVE = PROJECT / "03_风控与交易执行/V1.2自有模拟"
SOURCE = LANES / "research/wave2/run/etf_for_03.json"
ETF = "SHARADAR:118691"
SETTLEMENT = "2021-07-30T20:00:00Z"
EX = "2021-06-18T13:30:00Z"


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def load(path):
    sys.path.insert(0, str(NATIVE))
    spec = spec_from_file_location("engine_under_test", path)
    engine = module_from_spec(spec)
    spec.loader.exec_module(engine)
    return engine


def cash(value):
    return value.quantize(Decimal(".01"), rounding=ROUND_HALF_UP)


def make_packet(engine, case):
    source = read(SOURCE)
    marks = {row["session_date"]: row for row in source["opening_references"]}
    action = source["corporate_actions"][0]
    assert action["actual_cash_posting_at"] is None and action["first_public_at"] is None
    calendar = ["2021-06-01", "2021-06-17", action["ex_date"], "2021-06-21", action["us_pay_date"]]
    source_sha = sha256(SOURCE.read_bytes()).hexdigest()
    quote_sha = source["input_bindings"]["normalized_quotes"]["sha256"]
    event = {"event_id": action["event_id"], "security_id": ETF, "ex_at": EX, "pay_at": SETTLEMENT,
             "cash_per_unit": action["cash_per_share_usd"],
             "evidence_sha256": source["input_bindings"]["issuer_notice"]["sha256"]}
    weight = Decimal("0.986670534")
    sizes = {
        "sell_before_ex": [weight, 0, 0, 0],
        "sell_on_ex": [0, weight, 0, 0],
        "sell_after_ex": [0, weight, weight, 0],
        "buy_on_ex_only": [0, 0, weight, 0],
        "hold_through_pay": [0, weight, weight, weight],
    }[case]
    cfg = {"scope": engine.SCOPE, "currency": "USD", "asset_class": "ETF",
           "account_id": "isolated-etf-dividend-" + case, "strategy_id": "isolated:etf:" + case,
           "starting_cash": "100000.00", "effective_at": "2021-05-31T13:00:00Z",
           "matching": "modeled_complete_fill_at_observed_open", "price_basis": "vendor_split_normalized",
           "fee_bps": 10, "max_positions": 1}
    periods = []
    for index, (day, next_day, target_weight) in enumerate(zip(calendar, calendar[1:], sizes)):
        open_row, close_row = marks[day], marks[next_day]
        opening = open_row["session_open_at"]
        closing = close_row["session_open_at"] if next_day != action["us_pay_date"] else close_row["session_close_at"]
        # This fixture selects dates before running the engine. It carries no published 02 signal.
        decision = (datetime.fromisoformat(opening) - timedelta(minutes=1)).isoformat()
        target = {"schema_version": "V1.2.02.historical_target.v1", "scope": engine.SCOPE, "publisher": "02",
                  "strategy_id": cfg["strategy_id"], "currency": "USD", "target_kind": "PORTFOLIO_WEIGHTS",
                  "decision_at": decision, "earliest_execution_at": opening, "expires_at": open_row["session_close_at"],
                  "positions": [{"target_weight": str(target_weight), "security_id": ETF}] if target_weight else [],
                  "cash_weight": str(1 - target_weight), "bindings": {"use": "isolated_no_published_02_signal"}}
        begin = {ETF: open_row["observed_open_price"]} if target_weight or index and sizes[index - 1] else {}
        end = ({ETF: close_row["observed_open_price"] if next_day != action["us_pay_date"] else close_row["raw_close_price"]}
               if target_weight else {})
        periods.append({"target": {"status": "TARGET", "target_id": engine.hash_body(target), "target": target},
                        "open_at": opening, "close_at": closing, "open_prices": begin, "close_prices": end,
                        "cash_per_unit": {key: "0" for key in end},
                        "open_ref": engine.hash_body([quote_sha, opening, begin]),
                        "close_ref": engine.hash_body([quote_sha, closing, end, source_sha])})
    return {"config": cfg, "source_bindings": {"sha256": quote_sha}, "research_report_sha256": source_sha,
            "periods": periods, "dividend_events": [event]}


def find(book, kind, instant):
    return next(row for row in book["events"] if row["kind"] == kind and
                datetime.fromisoformat(row["as_of"]) == datetime.fromisoformat(instant))


def red(engine):
    packet = make_packet(engine, "sell_on_ex")
    book = {"events": engine.events_for(packet)}
    accrued = find(book, "settle", EX)
    assert Decimal(accrued.get("cash_receivables_total", "0")) > 0, "NO_DIVIDEND_RECEIVABLE_ON_EX_DATE"


def drive(engine_path, out, result):
    database = out / "restart.sqlite3"
    runner = [sys.executable, "-B", str(Path(__file__).resolve()), str(engine_path)]
    tail = [str(database), str(out / "sell_on_ex.json")]
    crash = subprocess.run([*runner, "crash", *tail], capture_output=True, text=True, timeout=10)
    assert crash.returncode == -signal.SIGKILL and crash.stdout.strip() == "ACCRUAL_INSERTED_PAYMENT_NOT_WRITTEN"
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("SELECT COUNT(*) FROM portfolio_runs").fetchone() == (0,)
        assert db.execute("SELECT COUNT(*) FROM portfolio_events").fetchone() == (0,)
    args = [*runner, "persist", *tail]
    calls = [subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for _ in range(2)]
    for child in calls:
        stdout, stderr = child.communicate(timeout=10)
        assert child.returncode == 0, stderr
        assert json.loads(stdout) == result
    reopen = subprocess.run([*runner, "read", str(database), result["run_id"]],
                            capture_output=True, text=True, check=True, timeout=10)
    assert json.loads(reopen.stdout) == result
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("SELECT COUNT(*) FROM portfolio_runs").fetchone() == (1,)
        assert db.execute("SELECT COUNT(*) FROM portfolio_events").fetchone() == (len(result["events"]),)
    return {"crash_exit": crash.returncode, "recovery_writers": 2, "stored_runs": 1,
            "stored_events": len(result["events"]), "reopened": True}


def verify(engine, engine_path, out):
    out.mkdir()
    packets = {case: make_packet(engine, case) for case in
               ("sell_before_ex", "sell_on_ex", "sell_after_ex", "buy_on_ex_only", "hold_through_pay")}
    database = out / "etf.sqlite3"
    results = {}
    for case, packet in packets.items():
        write(out / f"{case}.json", packet)
        book = engine.persist(database, packet)
        assert engine.load_book(database, book["run_id"]) == book == engine.persist(database, packet)
        rebalance = find(book, "rebalance", EX)
        accrued = find(book, "settle", EX)
        paid = find(book, "settle", SETTLEMENT)
        prior = book["events"][accrued["event_upper_seq"] - 1]
        entitlement = Decimal(accrued["positions"].get(ETF, "0")) * Decimal("1.375875")
        assert Decimal(accrued["cash"]) == Decimal(prior["cash"])
        assert Decimal(accrued["cash_receivables_total"]) == entitlement
        assert (entitlement > 0) == (case in {"sell_on_ex", "sell_after_ex", "hold_through_pay"})
        assert Decimal(rebalance["cash_receivables_total"]) == entitlement
        assert paid["cash_receivables"] == {} and Decimal(paid["cash_receivables_total"]) == 0
        previous = book["events"][paid["event_upper_seq"] - 1]
        assert Decimal(paid["cash"]) - Decimal(previous["cash"]) == cash(entitlement)
        assert sum(1 for event in book["events"] for record in event.get("dividend_postings", [])
                   if record["stage"] == "pay") == 1
        if case == "sell_on_ex":
            assert not rebalance["positions"] and Decimal(rebalance["cash_receivables_total"]) > 0
            assert Decimal(paid["nav_exact"]) - Decimal(previous["nav_exact"]) == cash(entitlement) - entitlement
        if case == "buy_on_ex_only":
            assert ETF in rebalance["positions"] and Decimal(rebalance["cash_receivables_total"]) == 0
        if case == "sell_after_ex":
            after_ex = find(book, "rebalance", "2021-06-21T13:30:00Z")
            assert not after_ex["positions"] and Decimal(after_ex["cash_receivables_total"]) == entitlement
        real_cash = Decimal(book["config"]["starting_cash"])
        fees = Decimal(0)
        for event in book["events"]:
            for fill in event.get("fills", []):
                notional, fee = (Decimal(fill[key]) for key in ("notional", "fee"))
                assert fee == cash(notional * Decimal("0.001"))
                fees += fee
                real_cash += notional if fill["side"] == "sell" else -notional
                real_cash -= fee
            real_cash += sum(Decimal(row["cash_credit"]) for row in event.get("dividend_postings", []))
            market = sum(Decimal(qty) * Decimal(event["marks"][key]) for key, qty in event["positions"].items())
            assert Decimal(event["cash"]) == real_cash >= 0
            assert fees == Decimal(event["fees_to_date"])
            assert market + real_cash + Decimal(event["cash_receivables_total"]) == Decimal(event["nav_exact"])
        results[case] = {"run_id": book["run_id"], "ex_shares": accrued["positions"].get(ETF, "0"),
                         "cash_ex": accrued["cash"], "cash_paid": str(cash(entitlement)),
                         "receivable_ex": str(entitlement), "fees": str(fees), "closing_nav": book["events"][-1]["nav_exact"]}
        if case == "hold_through_pay":
            control = deepcopy(packet)
            control["dividend_events"] = []
            neutral = engine.events_for(control)
            assert [row.get("fills") for row in book["events"][:-1]] == [row.get("fills") for row in neutral[:-1]]
            assert Decimal(book["events"][-1]["cash"]) - Decimal(neutral[-1]["cash"]) == cash(entitlement)
        if case == "sell_on_ex":
            recovery = drive(engine_path, out, book)
            write(out / "sell_on_ex_book.json", book)
    rejected = {}
    for name, edit, expected in (
        ("duplicate_distribution", lambda p: p["dividend_events"].append(deepcopy(p["dividend_events"][0])),
         "DUPLICATE_HISTORICAL_DIVIDEND"),
        ("wrong_pay_checkpoint", lambda p: p["dividend_events"][0].update(pay_at="2021-07-31T20:00:00Z"),
         "HISTORICAL_DIVIDEND_CLOCK_INVALID"),
        ("ex_not_at_open_boundary", lambda p: p["dividend_events"][0].update(
            ex_at="2021-06-18T20:00:00Z"), "HISTORICAL_DIVIDEND_CLOCK_INVALID"),
        ("wrong_evidence_digest", lambda p: p["dividend_events"][0].update(evidence_sha256="bogus"),
         "HISTORICAL_DIVIDEND_EVIDENCE_INVALID"),
        ("double_credit",
         lambda p: p["periods"][1]["cash_per_unit"].update({ETF: "1"}),
         "HISTORICAL_DIVIDEND_LEGACY_CASH_CONFLICT"),
        ("etf_missing_schedule", lambda p: p.pop("dividend_events"), "HISTORICAL_ETF_DIVIDEND_SCHEDULE_REQUIRED"),
    ):
        proposal = deepcopy(packets["sell_on_ex"])
        edit(proposal)
        try:
            engine.persist(database, proposal)
        except ValueError as exc:
            assert str(exc) == expected, (name, str(exc))
            rejected[name] = str(exc)
        else:
            raise AssertionError(name)
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        assert db.execute("SELECT COUNT(*) FROM portfolio_runs").fetchone() == (5,)
        assert db.execute("SELECT COUNT(*) FROM portfolio_events").fetchone() == (50,)
    write(out / "receipt.json", {"results": results, "rejected": rejected, "stored_runs": 5, "stored_events": 50,
                                 "recovery": recovery})


def interrupt_after_accrual(engine, database, packet):
    connect = sqlite3.connect

    def watched(*args, **kwargs):
        conn = connect(*args, **kwargs)
        accrued = False

        def trace(statement):
            nonlocal accrued
            if statement.lstrip().startswith("INSERT INTO portfolio_events"):
                if accrued:
                    print("ACCRUAL_INSERTED_PAYMENT_NOT_WRITTEN", flush=True)
                    os.kill(os.getpid(), signal.SIGKILL)
                accrued = '\"stage\":\"accrue\"' in statement

        conn.set_trace_callback(trace)
        return conn

    engine.sqlite3.connect = watched
    engine.persist(database, packet)
    raise AssertionError("EXPECTED_INTERRUPTION_MISSING")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("engine", type=Path)
    p.add_argument("action", choices=("red", "verify", "persist", "read", "crash"))
    p.add_argument("args", nargs="*")
    args = p.parse_args()
    path = args.engine.resolve()
    engine = load(path)
    if args.action == "red":
        red(engine)
    elif args.action == "verify":
        out = (HERE / args.args[0]).resolve()
        assert out.parent == HERE
        verify(engine, path, out)
    else:
        database = Path(args.args[0]).resolve()
        assert database.is_relative_to(HERE)
        if args.action == "read":
            print(json.dumps(engine.load_book(database, args.args[1])))
        elif args.action == "persist":
            print(json.dumps(engine.persist(database, read(Path(args.args[1])))))
        else:
            interrupt_after_accrual(engine, database, read(Path(args.args[1])))


if __name__ == "__main__":
    main()
