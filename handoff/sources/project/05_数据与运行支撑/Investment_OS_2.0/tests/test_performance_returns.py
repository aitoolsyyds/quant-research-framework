"""Tiny hand-priced windows. All evidence and independent pins stay in memory."""
from copy import deepcopy
from decimal import Decimal, localcontext
import unittest

from domains.control.contracts import digest
from domains.performance.returns import analyze_returns, compare_benchmark
from test_performance_valuation import ID, at, audit, event, manifest, opening, purchase, value


POOL = "eligible_universe_equal_weight"
EXIT = "permanent-88"


def series(*prices):
    start = opening(0, 1)
    return value(start, [], [audit(start, [], i, 0, price, qty=1, price=price)
                             for i, price in enumerate(prices)])


def convention(account, **changes):
    rule = dict(frequency="daily", calendar_ref="XNAS-v1", source_ref="methods",
                source_version="1", periods_per_year=252, min_periods=2,
                boundaries=[p["as_of"] for p in account["points"]])
    return rule | changes


def rates(account, rate="0"):
    return dict(source_ref="curve", source_version="v1", currency="USD",
                periods=[dict(start_at=p["start_at"], end_at=p["end_at"], available_at=p["end_at"],
                              risk_free_return=rate) for p in account["periods"]])


def limit(bps):
    return dict(account_id="A1", config_id="C1", currency="USD", mode="trial",
                source_ref="config-v1", confirmation_ref="decision", status="effective",
                effective_at=at(0), available_at=at(0), expires_at=at(24),
                account_limits=dict(max_drawdown_bps=bps))


def evaluate(account, **inputs):
    fields = {"convention": convention(account), **inputs}
    pins = {k: digest(v) for k, v in fields.items() if v is not None}
    return analyze_returns(account, as_of=at(22), trusted=dict(pins, series=digest(account)), **fields)


def benchmark(account, kind="market"):
    rows = []
    for i, period in enumerate(account["periods"]):
        row = dict(start_at=period["start_at"], end_at=period["end_at"], available_at=period["end_at"],
                   cost_fraction="0.01")
        if kind == "market":
            row["gross_return"] = "0.05"
        else:
            ids = [ID, EXIT] if i == 0 else [ID]
            row["eligibility"] = dict(snapshot_id=f"T{i}", eligibility_ref="rosters-v1",
                                      as_of=row["start_at"], available_at=row["start_at"],
                                      complete=True, members=ids)
            row["member_returns"] = {ID: dict(gross_return="0.10", delisted=False, exit_ref=None)}
            if EXIT in ids:
                row["member_returns"][EXIT] = dict(gross_return="-0.50", delisted=True, exit_ref="exit")
        rows.append(row)
    return dict(kind=kind, benchmark_ref="bench-v1", scope="nasdaq_common", currency="USD",
                source_ref="index-series", source_version="v1", permitted=True, license_ref="permit",
                valuation_basis="close", return_basis="net_total_return", cost_policy="cost-v1",
                dividend_basis="total_return", periods=rows,
                benchmark_id="NASDAQ_COMPOSITE_TR" if kind == "market" else "pool")


def compare(account, packet, kind="market"):
    return compare_benchmark(account, packet, kind=kind, as_of=at(22),
                             trusted=dict(series=digest(account), benchmark=digest(packet)))


class ReturnsTests(unittest.TestCase):
    def test_S07_06_ok(self):
        account = series(10000, 10100, 10201)
        result = evaluate(account)
        self.assertEqual((result["count"], result["cumulative_net_return"]), (2, "0.0201"))
        self.assertEqual(result["convention"]["frequency"], "daily")
        self.assertAlmostEqual(float(result["annualized_return"]), 1.01 ** 252 - 1)
        self.assertEqual([r["net_return"] for r in result["periods"]], ["0.01", "0.01"])

    def test_S07_06_error(self):
        account = series(10000, 11000, 9900)
        for rule, reason in ((convention(account, min_periods=3), "SHORT_SAMPLE"),
                             (convention(account, frequency="irregular"), "IRREGULAR_FREQUENCY"),
                             (convention(account, boundaries=[at(0), at(2)]), "IRREGULAR_FREQUENCY"),
                             (None, "MISSING_CONVENTION")):
            result = evaluate(account, convention=rule)
            self.assertIsNone(result["annualized_return"])
            self.assertEqual(result["issues"]["annualization"], reason)
            self.assertEqual(result["cumulative_net_return"], "-0.01")

    def test_S07_06_acceptance(self):
        result = evaluate(series(10000, 11000, 9900))
        self.assertEqual(result["cumulative_net_return"], "-0.01")
        self.assertEqual(result["win_rate"], "0.5")
        self.assertEqual(result["payoff_ratio"], "1")

    def test_S07_07_ok(self):
        result = evaluate(series(10000, 8000, 7500, 10000, 9000))
        self.assertEqual(result["max_drawdown"], "-0.25")
        self.assertEqual(result["max_drawdown_interval"],
                         dict(peak_at=at(0), trough_at=at(2), recovered_at=at(3), drawdown="-0.25"))
        self.assertTrue(result["unrecovered"])
        self.assertIsNone(result["episodes"][1]["recovered_at"])

    def test_one_cent_short_is_not_recovery(self):
        result = evaluate(series(10000, 8000, 7500, 9999))
        self.assertTrue(result["unrecovered"])
        self.assertIsNone(result["max_drawdown_interval"]["recovered_at"])
        self.assertEqual(result["periods"][-1]["drawdown"], "-0.0001")

    def test_S07_07_error(self):
        result = evaluate(series(10000, 9000))
        self.assertFalse(result["earlier_peak_known"])
        self.assertEqual(result["observation_start"], at(0))
        self.assertEqual(result["max_drawdown"], "-0.1")
        self.assertIsNone(result["warning"])

    def test_S07_07_acceptance(self):
        account = series(10000, 11000, 9900)
        result = evaluate(account, policy=limit(900))
        self.assertEqual((result["cumulative_net_return"], result["max_drawdown"]), ("-0.01", "-0.1"))
        self.assertTrue(result["unrecovered"])
        self.assertTrue(result["warning"]["breached_at_end"])
        self.assertFalse(evaluate(account, policy=limit(1200))["warning"]["breached_at_end"])

    def test_S07_08_ok(self):
        account = series(10000, 12000, 10800)
        result = evaluate(account, rates=rates(account, "0.01"), policy=limit(1000))
        self.assertEqual((result["status"], result["rate_count"]), ("ok", 2))
        self.assertAlmostEqual(float(result["period_volatility"]), (0.045 ** 0.5))
        self.assertAlmostEqual(float(result["annualized_volatility"]), (252 * 0.045) ** 0.5)
        self.assertAlmostEqual(float(result["sharpe"]), 0.04 * (252 / 0.045) ** 0.5)
        self.assertAlmostEqual(float(result["sortino"]), 0.04 * (504 ** 0.5) / 0.11)
        self.assertAlmostEqual(float(result["calmar"]), float(result["annualized_return"]) / 0.1)

    def test_S07_08_error(self):
        account = series(10000, 10200)
        result = evaluate(account, rates=rates(account))
        self.assertIsNone(result["period_volatility"])
        self.assertIsNone(result["sharpe"])
        self.assertEqual(result["issues"]["sharpe"], "INSUFFICIENT_SAMPLE")
        missing = evaluate(series(10000, 10200, 10100))
        self.assertEqual(missing["issues"]["sharpe"], "MISSING_RISK_FREE_RATE")
        self.assertIsNotNone(missing["period_volatility"])

    def test_S07_08_acceptance(self):
        account = series(10000, 11000, 12100)
        result = evaluate(account, rates=rates(account, "0.01"))
        self.assertEqual(result["period_volatility"], "0")
        self.assertIsNone(result["sharpe"])
        self.assertIsNone(result["sortino"])
        self.assertIsNone(result["calmar"])
        self.assertEqual(result["issues"]["sharpe"], "ZERO_EXCESS_VOLATILITY")

    def test_S07_09_ok(self):
        account = series(10000, 11000, 9900)
        result = compare(account, benchmark(account))
        self.assertEqual(result["status"], "comparable")
        self.assertEqual(result["cumulative_benchmark_return"], "0.0816")
        self.assertEqual(result["cumulative_excess"], "-0.0916")
        self.assertEqual([r["active_return"] for r in result["periods"]], ["0.06", "-0.14"])
        self.assertAlmostEqual(float(result["tracking_error"]), 0.02 ** 0.5)

    def test_S07_09_error(self):
        account = series(10000, 11000, 9900)
        for k, v in (("currency", "EUR"), ("scope", "NYSE"), ("return_basis", "gross"),
                     ("dividend_basis", "price_only"), ("cost_policy", "other"),
                     ("valuation_basis", "open"), ("benchmark_id", "SPY")):
            with self.subTest(field=k):
                result = compare(account, benchmark(account) | {k: v})
                self.assertEqual(result["status"], "not_comparable")
                self.assertIsNone(result["cumulative_excess"])
        packet = benchmark(account)
        packet["periods"][1]["end_at"] = at(3)
        self.assertEqual(compare(account, packet)["reason"], "WINDOW_MISMATCH")

    def test_S07_09_acceptance(self):
        account = series(10000, 11000, 9900)
        packet = benchmark(account, POOL)
        result = compare(account, packet, POOL)
        self.assertEqual(result["status"], "comparable")
        self.assertEqual(result["periods"][0]["delisted"], [EXIT])
        self.assertEqual(result["periods"][0]["net_return"], "-0.21")
        self.assertEqual(result["periods"][1]["members"], [ID])
        self.assertEqual(result["cumulative_benchmark_return"], "-0.1389")
        packet["periods"][0]["member_returns"][EXIT]["exit_ref"] = None
        result = compare(account, packet, POOL)
        self.assertEqual((result["status"], result["missing_members"]), ("limited", [EXIT]))
        self.assertIsNone(result["cumulative_excess"])

    def test_policy_scope_and_expiry(self):
        account = series(10000, 9000)
        for override in (dict(config_id="other"), dict(expires_at=at(1)), dict(available_at=at(2)),
                         dict(status="draft"), dict(account_limits={"max_drawdown_bps": False})):
            with self.subTest(override=override), self.assertRaises(ValueError):
                evaluate(account, policy=limit(1000) | override)

    def test_inflow_does_not_recover_drawdown(self):
        start = opening(0, 1)
        events = [event(2, "deposit", amount_cents=20000) | {"seq": 1}]
        account = value(start, events, [audit(start, [], 0, 0, 10000, qty=1, price=10000),
                                        audit(start, [], 1, 0, 9000, qty=1, price=9000),
                                        audit(start, events, 2, 20000, 29000, qty=1, price=9000)])
        result = evaluate(account)
        self.assertTrue(result["unrecovered"])
        self.assertEqual(result["periods"][-1]["drawdown"], "-0.1")

    def test_zero_wealth_and_one_period_turnover(self):
        account = value(*purchase())
        result = evaluate(account)
        self.assertEqual(result["gross_traded_over_start_nav_sum"], "0.04")
        self.assertEqual(result["fees_cents"], 100)
        self.assertEqual(result["cumulative_gross_return"], "0")
        start = opening(10000)
        events = [event(1, "fee", amount_cents=10000)]
        cuts = [audit(start, [], 0, 10000, 10000), audit(start, events, 1, 0, 0, fees=10000)]
        account = value(start, events, cuts, dict(manifest(cuts), fee_types={"e1": "other"}))
        self.assertEqual(evaluate(account)["max_drawdown"], "-1")

    def test_revised_missing_or_duplicate_periods(self):
        account = series(10000, 11000, 9900)
        for override in (dict(net_return="NaN"), dict(net_return=None), dict(net_return="-1.01"),
                         dict(status="partial"), dict(start_at=at(0))):
            altered = deepcopy(account)
            altered["periods"][1].update(override)
            altered["digest"] = digest({k: v for k, v in altered.items() if k != "digest"})
            with self.subTest(override=override), self.assertRaises(ValueError):
                evaluate(altered)
        account["periods"][0]["net_return"] = "0.05"
        with self.assertRaisesRegex(ValueError, "REVISED_VALUATION"):
            evaluate(account)

    def test_bad_rates_and_clock(self):
        account = series(10000, 11000, 9900)
        for override in (dict(available_at=at(23)), dict(end_at=at(2)),
                         dict(start_at="2025-01-01T16:00:00"), dict(risk_free_return="NaN")):
            bad = rates(account)
            bad["periods"][0].update(override)
            with self.assertRaises(ValueError):
                evaluate(account, rates=bad)
        self.assertEqual(evaluate(account, rates=dict(rates(account), periods=[]))["issues"]["sharpe"],
                         "RATE_COVERAGE")

    def test_no_unlicensed_or_survivors_only_fallback(self):
        account = series(10000, 11000, 9900)
        self.assertEqual(compare(account, None)["status"], "missing")
        for change in (dict(permitted=False), dict(license_ref="")):
            self.assertEqual(compare(account, benchmark(account) | change)["status"], "limited")
        packet = benchmark(account, POOL)
        del packet["periods"][0]["member_returns"][EXIT]
        self.assertEqual(compare(account, packet, POOL)["missing_members"], [EXIT])
        packet["periods"][0]["eligibility"]["members"].append(ID)
        with self.assertRaisesRegex(ValueError, "DUPLICATE_MEMBER"):
            compare(account, packet, POOL)

    def test_future_or_revised_roster_and_duplicate_dates(self):
        account = series(10000, 11000, 9900)
        packet = benchmark(account, POOL)
        pins = dict(series=digest(account), benchmark=digest(packet))
        packet["periods"][0]["eligibility"]["available_at"] = at(1)
        with self.assertRaisesRegex(ValueError, "REVISED"):
            compare_benchmark(account, packet, kind=POOL, trusted=pins, as_of=at(22))
        with self.assertRaisesRegex(ValueError, "POINT_IN_TIME"):
            compare(account, packet, POOL)
        packet["periods"][1] = packet["periods"][0]
        with self.assertRaisesRegex(ValueError, "DUPLICATE_BENCHMARK"):
            compare(account, packet, POOL)

    def test_deterministic_even_with_ambient_decimal_precision(self):
        account = series(10000, 11000, 9900)
        before = deepcopy(account)
        expected = evaluate(account, rates=rates(account))
        with localcontext() as context:
            context.prec = 4
            self.assertEqual(evaluate(account, rates=rates(account)), expected)
        self.assertEqual(account, before)

    def test_benchmark_fault_and_future_availability(self):
        account = series(10000, 11000, 9900)
        for change in (dict(status="failed"), dict(failure="source timeout"), dict(account_id="A2"),
                       dict(as_of=at(3)), dict(available_at=at(23))):
            with self.subTest(change=change), self.assertRaises(ValueError):
                compare(account, benchmark(account) | change)
        for change in (dict(status="failed"), dict(available_at=at(0)), dict(cost_fraction="-0.01")):
            packet = benchmark(account)
            packet["periods"][0].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                compare(account, packet)

    def test_duplicate_roster_id_cannot_mask_changed_membership(self):
        account = series(10000, 11000, 9900)
        packet = benchmark(account, POOL)
        packet["periods"][1]["eligibility"]["snapshot_id"] = "T0"
        with self.assertRaisesRegex(ValueError, "ELIGIBILITY_REVISION"):
            compare(account, packet, POOL)

    def test_missing_comparison_refs_only_limit_comparisons(self):
        start, events, cuts = purchase()
        plan = manifest(cuts)
        del plan["benchmark_ref"], plan["eligibility_ref"]
        account = value(start, events, cuts, plan)
        self.assertEqual(evaluate(account)["cumulative_net_return"], "-0.001")
        self.assertEqual(compare(account, benchmark(account))["status"], "limited")
        plan["fees_complete"] = False
        with self.assertRaises(ValueError):
            evaluate(value(start, events, cuts, plan))

    def test_same_window_constant_excess_with_varying_rates(self):
        account = series(10000, 10100, 10302)
        curve = rates(account, "0.005")
        curve["periods"][1]["risk_free_return"] = "0.015"
        result = evaluate(account, rates=curve)
        self.assertNotEqual(result["period_volatility"], "0")
        self.assertIsNone(result["sharpe"])
        self.assertEqual(result["issues"]["sharpe"], "ZERO_EXCESS_VOLATILITY")

    def test_resealed_return_must_match_original_nav_and_fees(self):
        for change in (dict(net_return="0.05"), dict(traded_cents=50), dict(net_pnl_cents=999)):
            account = series(10000, 11000, 9900)
            account["periods"][0].update(change)
            account["digest"] = digest({k: v for k, v in account.items() if k != "digest"})
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "PERIOD_RECONCILIATION"):
                evaluate(account)

    def test_short_market_sample_or_missing_cost_has_no_tracking_statistic(self):
        account = series(10000, 11000)
        packet = benchmark(account)
        short = compare(account, packet)
        self.assertIsNone(short["tracking_error"])
        self.assertEqual(short["tracking_error_reason"], "INSUFFICIENT_SAMPLE")
        del packet["periods"][0]["cost_fraction"]
        self.assertEqual(compare(account, packet)["reason"], "MISSING_COST")
