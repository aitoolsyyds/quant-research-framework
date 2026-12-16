"""Manually fixed valuation-shaped records. No journal, orders or live inputs."""
import unittest
from copy import deepcopy

from domains.control.contracts import digest
from domains.performance.attribution import (
    factor_attribution, implementation_shortfall, security_contributions, strategy_contributions,
)


A, B = "perm-417", "perm-618"
SCOPE = dict(schema_version="1.0.0", run_id="R1", account_id="acct", position_id="pos",
             config_id="cfg", currency="USD", mode="trial")


def at(hour):
    return f"2025-05-09T{hour:02d}:00:00Z"


def seal(record):
    body = {k: v for k, v in record.items() if k != "digest"}
    return dict(body, digest=digest(body))


def packet(account, **data):
    return dict(run_id=account["run_id"], ledger_id=account["ledger_id"],
                event_upper_seq=account["event_upper_seq"], account_digest=account["digest"],
                source_ref="fixture", source_version="1", published_at=at(13),
                available_at=at(13), read_at=at(13), **data)


def run(func, account, data, now=13):
    # Only these handwritten examples play both the verifier and the caller.
    pins = dict(series=digest(account), packet=digest(data))
    return func(account, data, trusted=pins, as_of=at(now))


def quote(hour, price):
    return dict(as_of=at(hour), available_at=at(hour), price_cents=price,
                price_basis="raw", source_ref="quote")


def point(hour, seq, cash, fees, positions):
    nav, marks, holdings = cash, [], {}
    for i, (price, owners) in positions.items():
        qty = sum(owners.values())
        holdings[i] = dict(qty=qty, by_strategy=owners)
        marks.append(dict(quote(hour, price), instrument_id=i))
        nav += qty * price
    return dict(as_of=at(hour), event_upper_seq=seq, snapshot_digest=digest([hour, seq, nav]),
                nav_cents=nav, cash_cents=cash, fees_cents=fees, positions=holdings, marks=marks)


def account(trade=False):
    if trade:
        first = point(9, 0, 20000, 0, {})
        last = point(12, 2, 8900, 100, {A: (1100, {"long": 10})})
        fills = [dict(order_id="o", fill_id="f", event_id="e2", seq=2, source_ref="fill",
                      occurred_at=at(11), status="confirmed", side="BUY", instrument_id=A,
                      qty=10, price_cents=1100, fee_cents=100, price_basis="raw",
                      allocations=[dict(strategy_id="long", qty=10, fee_cents=100)])]
        charges, net, gross, traded = [], "-0.005", "0", 11000
    else:
        owners = {"long": 4, "short": 3}
        first = point(9, 0, 10000, 0, {A: (1000, owners), B: (1000, {"short": 3})})
        last = point(12, 1, 9900, 100, {A: (1100, owners), B: (900, {"short": 3})})
        charges = [dict(kind="fee", event_id="e1", occurred_at=at(11), seq=1,
                        payload=dict(amount_cents=100))]
        fills, net, gross, traded = [], "0.015", "0.02", 0
    base = dict(start_at=at(9), end_at=at(12), start_nav_cents=20000, end_nav_cents=last["nav_cents"],
                flow_cents=0, fees_cents=100, traded_cents=traded, missing=[])
    pnl = last["nav_cents"] - 20000
    segment = dict(base, recorded_pnl_cents=pnl, fills=fills, actions=[], charges=charges, flows=[])
    period = dict(base, segments=[segment], net_pnl_cents=pnl, gross_pnl_cents=pnl + 100,
                  net_return=net, gross_return=gross, status="ok")
    return seal(dict(SCOPE, ledger_id=digest(SCOPE), event_upper_seq=last["event_upper_seq"],
                     strategy_ids=["long"] if trade else ["long", "short"], scope="nasdaq_common",
                     as_of=at(12), checked_at=at(12), source_ref="03", source_version="1",
                     method="time_weighted", return_basis="net_total_return", status="ok",
                     cost_basis="explicit_fees_in_cash", dividend_basis="total_return",
                     eligibility_ref="pool", fee_ref="fee", benchmark_ref="bench", cost_policy="cost",
                     manifest_digest=digest("manifest"), valuation_basis="close", missing=[],
                     excluded=[], periods=[period], points=[first, last]))


def stocks(book):
    sector = dict(name="tech", effective_at=at(7), available_at=at(8), source_ref="sector:1")
    rows = [dict(instrument_id=A, gross_pnl_cents=700, fee_cents=0, sector=sector, source_ref="s1"),
            dict(instrument_id=B, gross_pnl_cents=-300, fee_cents=0, sector=sector, source_ref="s2")]
    if len(book["strategy_ids"]) == 1:
        rows = [dict(rows[0], gross_pnl_cents=0, fee_cents=100)]
    return packet(book, securities=rows, cash_pnl_cents=0,
                  unallocated_fee_cents=100 if len(rows) == 2 else 0)


def virtual(book):
    transfer = dict(transfer_id="x", after_seq=0, occurred_at=at(10), from_strategy="long",
                    to_strategy="short", qty=2, price_cents=1000, instrument_id=A,
                    valuation_ref="raw-price", approval_ref="authorization",
                    credit_cents=2000, debit_cents=2000)
    return packet(book, transfers=[transfer], opening_cash_cents={"long": 5000, "short": 5000},
                  closing_cash_cents={"long": 6960, "short": 2940},
                  closing_positions={"long": {A: 2}, "short": {A: 5, B: 3}},
                  cash_allocations={"e1": {"long": 40, "short": 60}}, allocation_rule_ref="rule")


def model(book):
    exposures = [dict(instrument_id=i, as_of=at(7), available_at=at(8), values={"F": v},
                      source_ref="history") for i, v in ((A, "2"), (B, "-1"))]
    factor = dict(factor_id="F", definition_ref="version-1", source_ref="F1",
                  start_at=at(9), end_at=at(12), simple_return="0.02", available_at=at(12))
    return packet(book, factors=[factor], exposures=exposures, min_samples=2,
                  model="opening_holdings", max_abs_correlation="0.9", frozen_at=at(8))


def orders(book):
    order = dict(order_id="o", side="BUY", instrument_id=A, qty=10, source_ref="order-1",
                 decision_at=at(9), decision=quote(9, 1000), arrival=quote(10, 1040),
                 opportunity=None, status="filled", end_at=at(12))
    return packet(book, orders=[order], orders_complete=True)


class Contributions(unittest.TestCase):
    def setUp(self):
        self.book = account()
        self.trade = account(True)

    def test_S07_10_ok(self):
        r = run(security_contributions, self.book, stocks(self.book))
        self.assertEqual(r["sector_net_cents"], {"tech": 400})
        self.assertEqual((r["net_pnl_cents"], r["unallocated_fee_cents"]), (300, 100))
        self.assertEqual(r["status"], "ok")

    def test_S07_10_error(self):
        p = stocks(self.book)
        p["securities"][1]["sector"] = None
        r = run(security_contributions, self.book, p)
        self.assertEqual(r["sector_net_cents"]["unknown"], -300)
        self.assertEqual((r["status"], r["basis"]), ("partial", "absolute_only"))
        p["securities"][0]["sector"]["available_at"] = at(10)
        with self.assertRaisesRegex(ValueError, "FUTURE_SECTOR"):
            run(security_contributions, self.book, p)

    def test_S07_10_acceptance(self):
        p = stocks(self.book)
        p["securities"][0]["gross_pnl_cents"] -= 9
        p["cash_pnl_cents"] = 4
        r = run(security_contributions, self.book, p)
        self.assertEqual(r["residual_cents"], 5)
        self.assertEqual(sum(r["sector_net_cents"].values()) + 4 - 100 + r["residual_cents"], 300)
        self.assertIn("unexplained_pnl", r["gaps"])

    def test_missing_duplicate_and_double_fee(self):
        for bad in ("duplicate", "missing", "fee"):
            p = stocks(self.book)
            if bad == "duplicate":
                p["securities"].append(p["securities"][0])
            elif bad == "missing":
                p["securities"].pop()
            else:
                p["securities"][0]["fee_cents"] = 100
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                run(security_contributions, self.book, p)

    def test_reject_currency_and_identity_conflicts_within_packet(self):
        for change in (dict(currency="EUR"), dict(mode="actual_planning"),
                       dict(strategy_id="unrelated"), dict(account_id="unrelated")):
            p = stocks(self.book)
            p["securities"][1].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                run(security_contributions, self.book, p)
        p = stocks(self.book)
        p["securities"][0]["sector"]["instrument_id"] = B
        with self.assertRaisesRegex(ValueError, "SECTOR_ID"):
            run(security_contributions, self.book, p)

    def test_S07_11_ok(self):
        r = run(strategy_contributions, self.book, virtual(self.book))
        self.assertEqual(r["shared_cost_cents"], 100)
        self.assertEqual([s["net_pnl_cents"] for s in r["strategies"].values()], [160, 140])
        self.assertEqual(r["residual_cents"], 0)

    def test_S07_11_error(self):
        p = virtual(self.book)
        p["allocation_rule_ref"] = None
        with self.assertRaises(ValueError):
            run(strategy_contributions, self.book, p)
        p.update(transfers=[], closing_positions={"long": {A: 4}, "short": {A: 3, B: 3}},
                 closing_cash_cents={"long": 5000, "short": 5000}, cash_allocations={"e1": {}})
        r = run(strategy_contributions, self.book, p)
        self.assertEqual((r["residual_cents"], r["status"]), (-100, "partial"))
        self.assertEqual(r["strategies"]["long"]["fee_cents"], 0)

    def test_S07_11_acceptance(self):
        p = virtual(self.book)
        legs = run(strategy_contributions, self.book, p)["strategies"].values()
        self.assertEqual(sum(v["cash_cents"] for v in legs), 9900)
        self.assertEqual(sum(v["nav_cents"] for v in legs), 20300)
        self.assertEqual(sum(v["positions"][A] for v in legs), 7)
        for missing in ("credit_cents", "debit_cents"):
            p["transfers"][0].pop(missing)
            with self.assertRaisesRegex(ValueError, "expected_each_cents=2000"):
                run(strategy_contributions, self.book, p)

    def test_fill_must_be_allocated_once(self):
        p = packet(self.trade, opening_cash_cents={"long": 20000}, closing_cash_cents={"long": 8900},
                   closing_positions={"long": {A: 10}}, transfers=[], cash_allocations={},
                   allocation_rule_ref="03_explicit")
        r = run(strategy_contributions, self.trade, p)
        self.assertEqual(r["strategies"]["long"]["net_pnl_cents"], -100)
        self.trade["periods"][0]["segments"][0]["fills"][0]["allocations"][0]["qty"] = 9
        broken = seal(self.trade)
        with self.assertRaisesRegex(ValueError, "FILL_ALLOCATION"):
            run(strategy_contributions, broken, dict(p, account_digest=broken["digest"]))

    def test_pure_deposit_from_valuation_has_no_profit(self):
        # The shared fixture calls only the in-memory statement validators.
        from test_performance_valuation import audit, event, opening, value

        start = opening(10000)
        events = [event(1, "deposit", amount_cents=10000)]
        first = audit(start, [], 0, 10000, 10000)
        last = audit(start, events, 1, 20000, 20000)
        book = value(start, events, [first, last])
        p = packet(book, transfers=[], opening_cash_cents={"long": 10000},
                   closing_cash_cents={"long": 20000}, closing_positions={"long": {}},
                   cash_allocations={"e1": {"long": 10000}}, allocation_rule_ref="confirmed")
        r = run(strategy_contributions, book, p)
        self.assertEqual(r["snapshot_digest"], last["snapshot"]["digest"])
        self.assertEqual(r["strategies"]["long"]["flow_cents"], 10000)
        self.assertEqual(r["net_pnl_cents"], 0)
        stocks_only = packet(book, securities=[], cash_pnl_cents=0, unallocated_fee_cents=0)
        self.assertEqual(run(security_contributions, book, stocks_only)["residual_cents"], 0)

    def test_missing_cash_event_and_oversized_transfer(self):
        p = virtual(self.book)
        p["cash_allocations"] = {}
        with self.assertRaisesRegex(ValueError, "CASH_EVENT_COVERAGE"):
            run(strategy_contributions, self.book, p)
        p = virtual(self.book)
        p["transfers"][0].update(qty=5, credit_cents=5000, debit_cents=5000)
        with self.assertRaisesRegex(ValueError, "POSITION_DEFICIT"):
            run(strategy_contributions, self.book, p)
        self.book["periods"][0]["segments"][0]["charges"][0]["seq"] = 2
        bad = seal(self.book)
        with self.assertRaisesRegex(ValueError, "EVENT_OUTSIDE_SEGMENT"):
            run(strategy_contributions, bad, virtual(bad))

    def test_S07_12_ok(self):
        r = run(factor_attribution, self.book, model(self.book))
        self.assertEqual(r["weights"], {A: "0.35", B: "0.15"})
        self.assertEqual(r["sample_size"], 2)
        self.assertFalse(r["causal"])

    def test_S07_12_error(self):
        p = model(self.book)
        p["min_samples"] = 3
        self.assertIn("insufficient_sample", run(factor_attribution, self.book, p)["gaps"])
        p["min_samples"] = 2
        p["factors"].append(dict(p["factors"][0], factor_id="G", definition_ref="F-clone"))
        for row in p["exposures"]:
            row["values"]["G"] = row["values"]["F"]
        r = run(factor_attribution, self.book, p)
        self.assertIn("overlap:F:G", r["gaps"])
        self.assertIsNone(r["contribution"])

    def test_S07_12_acceptance(self):
        r = run(factor_attribution, self.book, model(self.book))
        self.assertEqual(r["exposure"], {"F": "0.55"})
        self.assertEqual(r["contribution"]["F"], "0.011")
        self.assertEqual(r["residual_return"], "0.004")

    def test_future_exposure_or_invalid_decimal(self):
        for change in (dict(available_at=at(10)), dict(values={"F": "NaN"}), dict(values={"F": True})):
            p = model(self.book)
            p["exposures"][0].update(change)
            with self.assertRaises(ValueError):
                run(factor_attribution, self.book, p)

    def test_S07_13_ok(self):
        p = orders(self.trade)
        p["orders"][0].update(qty=12, status="cancelled", opportunity=quote(12, 1200))
        r = run(implementation_shortfall, self.trade, p)
        o = r["orders"]["o"]
        self.assertEqual((o["delay_cents"], o["execution_cents"], o["opportunity_cents"]), (400, 600, 400))
        self.assertEqual(r["total_cost_cents"], 1500)
        p["orders"][0]["opportunity"] = None
        self.assertIsNone(run(implementation_shortfall, self.trade, p)["total_cost_cents"])

    def test_S07_13_error(self):
        p = orders(self.trade)
        p["orders"][0]["arrival"] = None
        r = run(implementation_shortfall, self.trade, p)
        self.assertEqual(r["gaps"], ["arrival:o"])
        self.assertIsNone(r["orders"]["o"]["delay_cents"])
        self.assertIsNone(r["orders"]["o"]["execution_cents"])
        self.assertEqual(r["orders"]["o"]["price_cost_cents"], 1000)

    def test_S07_13_acceptance(self):
        r = run(implementation_shortfall, self.trade, orders(self.trade))
        self.assertEqual(r["orders"]["o"]["price_cost_cents"], 1000)
        self.assertEqual(r["orders"]["o"]["fee_cents"], 100)
        self.assertEqual((r["total_cost_cents"], r["nav_adjustment_cents"]), (1100, 0))

    def test_monetary_sign_and_integer_units_for_favorable_fill(self):
        p = orders(self.trade)
        p["orders"][0]["decision"]["price_cents"] = 1150
        p["orders"][0]["decision"]["available_at"] = "2025-05-09T05:00:00-04:00"
        r = run(implementation_shortfall, self.trade, p)
        self.assertEqual(r["total_cost_cents"], -400)
        for bad in (False, 1150.0, "1150", 0):
            p["orders"][0]["decision"]["price_cents"] = bad
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                run(implementation_shortfall, self.trade, p)

    def test_sell_opportunity_sign_and_non_fill_fees(self):
        p = orders(self.book)
        p["orders"][0].update(side="SELL", status="rejected", qty=2, opportunity=quote(12, 900))
        r = run(implementation_shortfall, self.book, p)
        self.assertEqual((r["total_cost_cents"], r["non_fill_fees_cents"]), (200, 100))
        for bad in (quote(11, 900), dict(quote(12, 900), instrument_id=B)):
            p["orders"][0]["opportunity"] = bad
            with self.assertRaisesRegex(ValueError, "QUOTE"):
                run(implementation_shortfall, self.book, p)

    def test_duplicate_fill_future_arrival_unknown_order(self):
        for change in (dict(arrival=quote(12, 1100)), dict(status="unknown"),
                       dict(qty=True), dict(instrument_id=B), dict(side="SELL")):
            p = orders(self.trade)
            p["orders"][0].update(change)
            with self.assertRaises(ValueError):
                run(implementation_shortfall, self.trade, p)
        fills = self.trade["periods"][0]["segments"][0]["fills"]
        fills.append(deepcopy(fills[0]))
        broken = seal(self.trade)
        with self.assertRaisesRegex(ValueError, "DUPLICATE"):
            run(implementation_shortfall, broken, orders(broken))

    def test_cut_clock_content_fault_and_detachment(self):
        p = stocks(self.book)
        first = run(security_contributions, self.book, p)
        self.assertEqual(first, run(security_contributions, self.book, p))
        first["securities"][A]["sector"]["name"] = "edit"
        self.assertEqual(p["securities"][0]["sector"]["name"], "tech")
        for change in (dict(run_id="R2"), dict(ledger_id="L2"), dict(event_upper_seq=2),
                       dict(event_upper_seq=True), dict(mode="actual_planning"), dict(currency="EUR"),
                       dict(available_at=at(14)), dict(read_at="2025-05-09T13:00:00"),
                       dict(account_digest=digest("old")), dict(status="failed")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                run(security_contributions, self.book, dict(p, **change))
        pins = dict(series=digest(self.book), packet=digest(p))
        with self.assertRaisesRegex(ValueError, "REVISED"):
            security_contributions(self.book, dict(p, source_version="2"), trusted=pins, as_of=at(13))
        self.book["periods"][0]["net_pnl_cents"] = 301
        new = seal(self.book)
        with self.assertRaisesRegex(ValueError, "PERIOD_RECONCILIATION"):
            run(security_contributions, new, stocks(new))
