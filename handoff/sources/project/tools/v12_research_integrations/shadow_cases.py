"""Run the frozen portfolio and execution controls in their isolated engines."""

from contextlib import closing
from datetime import datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from importlib.metadata import distribution
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory


PROJECT = Path(__file__).resolve().parents[2]
PORTAL = (PROJECT / "Investment_OS_2.0").resolve()
NATIVE = PROJECT / "03_风控与交易执行/V1.2自有模拟"
sys.path.insert(0, str(PORTAL))

from domains.research_integrations.shadow_source import GAP_ID, MAP, OPEN_ID, PORTFOLIO, RISK_ID, execution_source
from domains.research_integrations.store import digest


def package(name, release, license_id, license_heading):
    installed = distribution(name)
    assert installed.version == release
    license_file, = [entry for entry in installed.files
                     if entry.name.upper().startswith("LICENSE") and ".dist-info" in entry.parts[0]]
    body = installed.locate_file(license_file).read_bytes()
    assert license_heading in body, name
    return {"package": name, "version": release, "license": license_id, "license_sha256": sha256(body).hexdigest()}


def portfolio():
    import numpy as np
    import pandas as pd
    from pypfopt import DiscreteAllocation, EfficientFrontier
    from riskfolio import CVaR_Hist, Risk_Contribution

    sys.path.insert(0, str(NATIVE))
    import historical_risk

    prices = pd.Series(PORTFOLIO["prices_usd"], dtype=float)
    tickers = prices.index
    count = PORTFOLIO["observations"]
    returns = pd.DataFrame(np.random.default_rng(PORTFOLIO["seed"]).normal(size=(count, len(tickers)))
                           * PORTFOLIO["scales"] + PORTFOLIO["drifts"], columns=tickers)
    nav, invested_cap = PORTFOLIO["nav_usd"], PORTFOLIO["investable_usd"]
    maximum_weight = PORTFOLIO["limits_pct"]["position"] / 100
    covariance = returns.cov()
    solver = EfficientFrontier(None, covariance, weight_bounds=(0, maximum_weight * nav / invested_cap),
                               solver="CLARABEL")
    weights = solver.min_volatility()
    shares, unused = DiscreteAllocation(weights, prices, total_portfolio_value=invested_cap).greedy_portfolio()
    assert abs(sum(weights.values()) - 1) < 1e-10
    amount = {name: float(prices[name]) * shares.get(name, 0) for name in tickers}
    assert round(sum(amount.values()) + unused, 2) == invested_cap
    assert max(amount.values()) <= maximum_weight * nav
    position_weights = np.array(list(amount.values())) / nav
    daily = returns.to_numpy() @ position_weights
    tail = CVaR_Hist(daily, alpha=.05)
    contribution = Risk_Contribution(position_weights, returns, covariance, rm="MV")
    reference_tail = -np.sort(daily)[:3].mean()
    reference_contribution = position_weights * (covariance.to_numpy() @ position_weights) / daily.std(ddof=1)
    assert np.isclose(tail, reference_tail) and np.allclose(contribution, reference_contribution, rtol=1e-5)
    event = {"kind": "synthetic_pretrade_control", "event_upper_seq": 1, "nav_exact": str(nav),
             "positions": {key: str(value) for key, value in shares.items()},
             "marks": {key: str(value) for key, value in prices.items()}}
    limits = {"max_order_qty": Decimal(100), "max_position_pct": Decimal(PORTFOLIO["limits_pct"]["position"]),
              "max_gross_exposure_pct": Decimal(PORTFOLIO["limits_pct"]["gross"]),
              "max_drawdown_pct": Decimal(PORTFOLIO["limits_pct"]["drawdown"])}
    accepted = historical_risk.audit([event], limits, 3)
    try:
        historical_risk.audit([event], {**limits, "max_position_pct": Decimal(1)}, 3)
    except historical_risk.Rejected as exc:
        assert exc.code == "POSITION_CONCENTRATION_EXCEEDED"
        denied = {"code": exc.code, **exc.evidence}
    else:
        raise AssertionError("Expected 03 concentration rejection")
    return {"packages": [package("PyPortfolioOpt", "1.6.0", "MIT", b"MIT License"),
                         package("riskfolio-lib", "7.4.1", "BSD-3-Clause", b"Redistribution and use")],
            "mode": "synthetic_analysis_only", "execution_eligible": False, "observations": len(returns), "nav_usd": nav,
            "case": {"scope": PORTFOLIO["scope"], "run_id": PORTFOLIO["run_id"], "input_sha256": digest(PORTFOLIO)},
            "weights_within_investable_budget": weights, "share_proposal": shares,
            "unallocated_from_investable_budget_usd": unused, "cvar_95_daily": float(tail),
            "volatility_contributions": dict(zip(tickers, map(float, contribution), strict=True)),
            "native_03_snapshot_check": accepted, "native_03_limit_denial": denied}


def execution():
    from nautilus_trader.backtest.engine import BacktestEngine
    from nautilus_trader.backtest.models import PerContractFeeModel
    from nautilus_trader.config import BacktestEngineConfig, LoggingConfig
    from nautilus_trader.model.currencies import USD
    from nautilus_trader.model.data import BookOrder, OrderBookDelta, OrderBookDeltas
    from nautilus_trader.model.enums import AccountType, BookAction, BookType, OmsType, OrderSide, RecordFlag, TimeInForce
    from nautilus_trader.model.objects import Money, Price, Quantity
    from nautilus_trader.test_kit.providers import TestInstrumentProvider
    from nautilus_trader.trading.strategy import Strategy

    target_doc, records, _ = execution_source()
    target = target_doc["target"]
    units = int(Decimal(target["target_quantity"]))
    limit = target["buy_price_cap"]
    opening_cash = records[target["position_id"]]["cash"]
    opening_fee = Decimal(target["fee_cap"]) / Decimal(records[OPEN_ID]["available_qty"])
    market = records[target["instrument_id"]]

    def replay(quote_id, cancel_resting):
        quote = records[quote_id]
        ask = quote["open_price"]
        instrument = TestInstrumentProvider.equity(market["symbol"], market["venue"])

        class Opening(Strategy):
            def __init__(self):
                super().__init__()
                self.order = None
                self.events = []

            def on_start(self):
                self.subscribe_order_book_deltas(instrument.id, book_type=BookType.L2_MBP)

            def on_order_book_deltas(self, deltas):
                if self.order is None:
                    self.order = self.order_factory.limit(
                        instrument.id, OrderSide.BUY, Quantity.from_int(units), Price.from_str(limit),
                        time_in_force=TimeInForce.GTC if cancel_resting else TimeInForce.IOC)
                    self.submit_order(self.order)
                elif cancel_resting and self.order.is_open:
                    self.cancel_order(self.order)

            def on_order_filled(self, event):
                self.events.append({"type": "fill", "shares": str(event.last_qty), "price": str(event.last_px),
                                    "commission": str(event.commission)})

            def on_order_canceled(self, event):
                self.events.append({"type": "cancel"})

        t = int(datetime.fromisoformat(quote["observed_at"]).timestamp()) * 1_000_000_000
        last = int(RecordFlag.F_LAST)
        bid = BookOrder(OrderSide.BUY, Price.from_str("9.90"), Quantity.from_int(12), 1)
        offer = BookOrder(OrderSide.SELL, Price.from_str(ask),
                          Quantity.from_int(int(Decimal(quote["available_qty"]))), 2)
        inputs = [OrderBookDeltas(instrument.id, [
            OrderBookDelta(instrument.id, BookAction.ADD, bid, 0, 1, t, t),
            OrderBookDelta(instrument.id, BookAction.ADD, offer, last, 2, t, t),
        ])]
        if cancel_resting:
            updated_bid = BookOrder(OrderSide.BUY, Price.from_str("9.90"), Quantity.from_int(13), 1)
            inputs.append(OrderBookDeltas(instrument.id, [
                OrderBookDelta(instrument.id, BookAction.UPDATE, updated_bid, last, 3, t + 1, t + 1),
            ]))
        engine = BacktestEngine(BacktestEngineConfig(logging=LoggingConfig(bypass_logging=True)))
        try:
            engine.add_venue(instrument.id.venue, OmsType.NETTING, AccountType.CASH, [Money(opening_cash, USD)],
                             base_currency=USD, book_type=BookType.L2_MBP, liquidity_consumption=True,
                             fee_model=PerContractFeeModel(Money(str(opening_fee), USD)))
            engine.add_instrument(instrument)
            strategy = Opening()
            engine.add_strategy(strategy)
            engine.add_data(inputs)
            engine.run()
            return {"quote_id": quote_id, "ask": ask, "unfilled_shares": str(strategy.order.leaves_qty),
                    "events": strategy.events}
        finally:
            engine.dispose()

    partial = replay(OPEN_ID, True)
    gap = replay(GAP_ID, False)
    assert partial["events"] == [{"type": "fill", "shares": "4", "price": "10.00", "commission": "1.00 USD"},
                                 {"type": "cancel"}] and partial["unfilled_shares"] == "6"
    assert gap["events"] == [{"type": "cancel"}] and gap["unfilled_shares"] == "10"
    assert replay(OPEN_ID, True) == partial
    return {"package": package("nautilus-trader", "1.231.0", "LGPL-3.0-or-later", b"GNU LESSER GENERAL PUBLIC LICENSE"),
            "mode": "synthetic_l2_shadow", "target_id": target_doc["target_id"], "venue": market["venue"],
            "instrument_id": target["instrument_id"], "manifest_sha256": target["manifest_sha256"], "limit_price": limit,
            "partial_then_cancel": partial,
            "price_gap_rejected": gap, "clean_replay_matched": True, "native_ledger_writes": 0}


def initialize_03(path, target, quote_id):
    sys.path.insert(0, str(NATIVE))
    import paper_ledger as ledger

    with closing(sqlite3.connect(path)) as db, db:
        db.row_factory = sqlite3.Row
        db.executescript(ledger.SCHEMA)
        ledger.submit(db, target, quote_id, RISK_ID)
    return ledger


def interrupt_03(path):
    assert path.is_absolute() and path.parent.name.startswith("book-compare-") and path.name == "partial.sqlite3"
    target, records, _ = execution_source()
    ledger = initialize_03(path, target, OPEN_ID)
    with closing(sqlite3.connect(path)) as db, db:
        db.row_factory = sqlite3.Row
        at = records[OPEN_ID]["observed_at"]
        ledger.append(db, target["target_id"], "open-claim", "claim", {"at": at})
    os.kill(os.getpid(), signal.SIGKILL)


def verify_native_compare(shadow, work):
    target, records, _ = execution_source()
    target_id = target["target_id"]
    assert shadow["target_id"] == target_id
    opening = records[OPEN_ID]["observed_at"]

    def rejected(operation, reason):
        try:
            operation()
        except ValueError as exc:
            assert str(exc) == reason
        else:
            raise AssertionError(f"03 accepted an event expected to fail with {reason}")

    with TemporaryDirectory(prefix="book-compare-", dir=work) as temporary:
        db_path = Path(temporary) / "partial.sqlite3"
        interrupted = subprocess.run([sys.executable, "-B", __file__, "interrupt-03", str(db_path)], timeout=15)
        assert interrupted.returncode == -signal.SIGKILL
        ledger = initialize_03(db_path, target, OPEN_ID)
        with closing(sqlite3.connect(db_path)) as db, db:
            db.row_factory = sqlite3.Row
            replay = ledger.submit(db, target, OPEN_ID, RISK_ID)
            assert replay["status"] == "SEND_CLAIMED" and replay["event_upper_seq"] == 2
            unknown = ledger.append(db, target_id, "unknown", "unknown", {"at": opening})
            assert unknown["status"] == "QUERY_ORIGINAL" and Decimal(unknown["reserved_quantity"]) == 10
            rejected(lambda: ledger.append(db, target_id, "second-claim", "claim", {"at": opening}),
                     "SEND_ALREADY_CLAIMED")
            wrong = {**target["target"], "account_id": "SYNTHETIC-WRONG-ACCOUNT"}
            rejected(lambda: ledger.submit(db, {**target, "target": wrong, "target_id": ledger.hash_body(wrong)},
                                          OPEN_ID, RISK_ID), "ACCOUNT_INSTRUMENT_MISMATCH")
            fill = {"at": opening, "fill_id": "original-fill", "qty": "4.000000", "price": "10.00", "fee": "1.00"}
            late = (datetime.fromisoformat(opening) + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
            rejected(lambda: ledger.append(db, target_id, "stale-fill", "fill", {**fill, "at": late}),
                     "OUTSIDE_OPENING_MATCH")
            first = ledger.append(db, target_id, "fill", "fill", fill)
            assert first["status"] == "QUERY_ORIGINAL" and Decimal(first["reserved_quantity"]) == 6
            assert ledger.append(db, target_id, "repeated-fill", "fill", fill) == first
            closed = ledger.append(db, target_id, "cancel", "cancel", {"at": opening})
            assert closed["status"] == "PARTIAL_REMAINDER_CANCELLED" and Decimal(closed["reserved_quantity"]) == 0
            assert ledger.append(db, target_id, "duplicate-after-cancel", "fill", fill) == closed
            rejected(lambda: ledger.append(db, target_id, "new-fill-after-cancel", "fill",
                                           {**fill, "fill_id": "new-after-cancel"}), "INTENT_TERMINAL")
            assert db.execute("SELECT count(*) FROM fill").fetchone()[0] == 1
        with closing(sqlite3.connect(db_path)) as reopened:
            reopened.row_factory = sqlite3.Row
            assert ledger.receipt(reopened, ledger.get_intent(reopened, target_id)) == closed
        shadow_fill = shadow["partial_then_cancel"]["events"][0]
        assert (Decimal(shadow_fill["shares"]) == Decimal(closed["quantity"])
                and Decimal(shadow_fill["commission"].split()[0]) == Decimal(closed["fees"]))
        assert Decimal(closed["cash"]) == Decimal("959.00")
        assert Decimal(closed["cash"]) + Decimal(closed["quantity"]) * Decimal(closed["mark_price"]) == Decimal("999.00")

        gap_path = Path(temporary) / "gap.sqlite3"
        initialize_03(gap_path, target, GAP_ID)
        with closing(sqlite3.connect(gap_path)) as db, db:
            db.row_factory = sqlite3.Row
            gap = ledger.append(db, target_id, "gap-claim", "claim", {"at": records[GAP_ID]["observed_at"]})
            assert gap["status"] == "PRICE_OUT_OF_BOUNDS" and Decimal(gap["quantity"]) == 0
            assert int(shadow["price_gap_rejected"]["unfilled_shares"]) == 10 and Decimal(gap["cash"]) == 1000
    return {"mode": "synthetic_only", "target_id": target_id,
            "account_id": closed["account_id"], "config_id": closed["config_id"],
            "policy_sha256": ledger.hash_body(records[RISK_ID]), "event_id": "original-fill",
            "after_committed_send_restart": unknown, "after_fill_duplicate_and_cancel": closed,
            "gap_rejection": gap, "same_target_and_quotes_agreed": True,
            "rejected_controls": ["duplicate_send", "wrong_account", "fill_outside_opening", "new_fill_after_cancel"]}


if __name__ == "__main__":
    action = sys.argv[1]
    if action == "interrupt-03":
        interrupt_03(Path(sys.argv[2]))
    elif action == "native-compare":
        print(json.dumps(verify_native_compare(json.load(sys.stdin), Path(sys.argv[2])), allow_nan=False))
    else:
        print(json.dumps({"portfolio": portfolio, "execution": execution}[action](), allow_nan=False))
