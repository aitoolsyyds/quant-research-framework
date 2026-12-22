"""Fixed S04 books. No state, broker, clock, simulation or data access."""
from copy import deepcopy
from decimal import Decimal
import unittest

from domains.control.contracts import digest
from domains.quant.allocation import allocate, validate_snapshot
from domains.quant.ranking import rank_candidates
from test_quant_ranking import AT, BEFORE, END, OPEN, SIGNAL, case, pin, score_batch


def repin(data):
    for key in ("snapshot", "ranking", "quotes", "policy"):
        data["expected"][key + "_sha256"] = digest(data[key])
    return data


def fixture(values, *, held=None, prices=None, k=2, route="quant", **policy):
    held, prices = held or {}, prices or {}
    request = case(values, held=list(held), k=k, route=route)
    ranking = rank_candidates(**request)
    scope = {key: request["plan"][key] for key in
             ("account_id", "portfolio_id", "strategy_id", "mode", "as_of", "currency")}
    positions = [dict(instrument_id=sid, quantity=n, restricted_qty=0, mark_price_cents=prices.get(sid, 1000))
                 for sid, n in held.items()]
    cash = 100000 - sum(p["quantity"] * p["mark_price_cents"] for p in positions)
    snapshot = dict(scope, snapshot_id="snap1", source_ref="03/test", version=1,
                    status="reconciled", available_at=AT, valid_until=END, cash_cents=cash,
                    unsettled_cents=0, frozen_cents=0, nav_cents=100000, positions=positions, pending=[])
    quotes = dict(source_ref="05/test", version="q1", currency="USD", price_basis="raw",
                  observed_at=SIGNAL, available_at=AT, valid_until=END, rows=[
                      dict(instrument_id=s, price_cents=prices.get(s, 1000), sector="sector-" + s,
                           volume=1000, buy_allowed=True, sell_allowed=True, natr14="2")
                      for s in sorted(values.keys() | held.keys())])
    rules = dict(config_id="cfg1", available_at=BEFORE, valid_until=END, source_ref="rules/test",
                 weighting="equal", budget_cents=100000, buffer=0, missing="hold_review",
                 restricted="hold", empty="hold", exit_rule="outside_buffer", cash_floor="0",
                 min_equity="0", max_single="1", max_sector="1", max_participation="0.1",
                 max_turnover="2", min_trade_weight="0", fee_cents=0, cost_rate="0")
    rules.update(policy)
    expected = dict(scope, run_id="r1", config_id="cfg1", snapshot_id="snap1", snapshot_version=1)
    return repin(dict(snapshot=snapshot, ranking=ranking, quotes=quotes, policy=rules, expected=expected))


def pending(**updates):
    return dict(dict(order_id="o1", instrument_id="A", account_id="acct", side="BUY", remaining=10,
                     reserved_cents=10000, status="open", available_at=SIGNAL, expires_at=END), **updates)


def positions(result):
    return {row["instrument_id"]: row for row in result["target"]["positions"]}


class Allocation(unittest.TestCase):
    def test_S04_06_ok(self):
        data = fixture({"A": 1}, held={"A": 4})
        data["snapshot"].update(pending=[pending(status="partial", remaining=6, reserved_cents=6000)],
                                frozen_cents=6000)
        repin(data)
        book = validate_snapshot(data["snapshot"], expected=data["expected"])
        self.assertEqual(book["holdings"], {"A": 4})
        self.assertEqual(book["pending"], {"A": 6})
        self.assertEqual(book["free_cash_cents"], 90000)

    def test_S04_06_error(self):
        for change in (dict(as_of=BEFORE), dict(available_at=END), dict(valid_until=AT),
                       dict(version=2), dict(version=True), dict(account_id="other"),
                       dict(status="unreconciled"), dict(nav_cents=99999), dict(frozen_cents=100001)):
            data = fixture({"A": 1})
            data["snapshot"].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                allocate(**repin(data))

    def test_S04_06_acceptance(self):
        data = fixture({"A": 1}, k=1)
        data["snapshot"].update(pending=[pending()], frozen_cents=10000)
        result = allocate(**repin(data))
        row = positions(result)["A"]
        self.assertEqual((row["actual"], row["pending_change"], row["target_qty"]), (0, 10, 100))
        self.assertEqual(result["checks"]["required_free_cents"], 90000)
        self.assertEqual(result["free_cash_cents"], 90000)

    def test_S04_07_ok(self):
        data = fixture({"A": 3, "B": 2, "C": 1}, held={"C": 20}, buffer=1, budget_cents=60000)
        result = allocate(**data)
        self.assertEqual(result["reasons"], {"C": "retain_buffer", "A": "fill"})
        self.assertEqual(positions(result)["C"]["target_qty"], 30)

    def test_S04_07_error(self):
        data = fixture({"A": None, "B": 3, "C": 2}, held={"A": 15, "B": 5})
        data["snapshot"]["positions"][1]["restricted_qty"] = 2
        result = allocate(**repin(data))
        self.assertEqual(result["locked_cents"], 20000)
        self.assertEqual(result["reasons"], {"A": "missing_score", "B": "restricted"})
        self.assertEqual(positions(result)["A"]["target_qty"], 15)
        self.assertEqual(positions(result)["B"]["action"], "restricted")
        self.assertNotIn("C", positions(result))

    def test_S04_07_acceptance(self):
        data = fixture({"A": 4, "B": 3, "C": 2, "D": 1}, k=3,
                       held={"A": 20, "C": 10, "D": 10}, budget_cents=70000)
        data["quotes"]["rows"][3]["sell_allowed"] = False
        result = allocate(**repin(data))
        self.assertEqual(result["locked_cents"], 10000)
        self.assertEqual(result["reasons"], {"A": "retain", "B": "fill", "C": "exit_outside_rank",
                                              "D": "restricted"})
        rows = positions(result)
        self.assertEqual([rows[s]["target_qty"] for s in "ABCD"], [30, 30, 0, 10])
        self.assertEqual(rows["C"]["action"], "exit_to_zero")

    def test_S04_08_ok(self):
        data = fixture({"A": 2, "B": 1}, held={"A": 20}, prices={"B": 2000})
        original = deepcopy(data)
        result = allocate(**data)
        rows = positions(result)
        self.assertEqual([rows[s]["target_qty"] for s in "AB"], [50, 25])
        self.assertEqual(result["target"]["cash_cents"], 0)
        self.assertEqual(result["checks"]["required_free_cents"], 80000)
        self.assertEqual(data, original)
        self.assertEqual(result, allocate(**data))

    def test_S04_08_error(self):
        data = fixture({"A": 2, "B": 1}, held={"A": 20}, prices={"B": 2000}, fee_cents=100)
        result = allocate(**data)
        self.assertIn("INSUFFICIENT_FREE_CASH", result["issues"])
        self.assertEqual(result["checks"]["required_free_cents"], 80200)
        self.assertIsNone(result["target"])
        del data["policy"]["weighting"]
        with self.assertRaisesRegex(ValueError, "MISSING_CONFIG"):
            allocate(**repin(data))

    def test_S04_08_acceptance(self):
        data = fixture({"A": 2, "B": 1}, held={"B": 20}, k=3, prices={"A": 3000}, cash_floor="0.1")
        data["snapshot"]["positions"][0]["restricted_qty"] = 20
        result = allocate(**repin(data))
        rows, target = positions(result), result["target"]
        self.assertEqual(result["vacancies"], 1)
        self.assertEqual(rows["A"]["target_qty"], 11)
        self.assertEqual(rows["A"]["rounding_cents"], 2000)
        self.assertEqual(target["cash_cents"], 47000)
        self.assertEqual(sum(p["target_cents"] for p in rows.values()) + target["cash_cents"], 100000)
        self.assertEqual(sum(Decimal(p["target_weight"]) for p in rows.values())
                         + Decimal(target["cash_weight"]), 1)
        data["policy"]["cash_floor"] = None
        with self.assertRaises(ValueError):
            allocate(**repin(data))

    def test_S04_09_ok(self):
        data = fixture({"A": 2, "B": 1}, held={"A": 60}, budget_cents=80000, max_single="0.5")
        result = allocate(**data)
        self.assertEqual(result["drift"], ["SINGLE_LIMIT:A"])
        self.assertEqual(result["checks"]["issues"], [])
        self.assertEqual(positions(result)["A"]["target_qty"], 40)

    def test_S04_09_error(self):
        data = fixture({"A": 1, "B": 2}, max_sector="0.6")
        rows = data["quotes"]["rows"]
        rows[1]["sector"] = None
        result = allocate(**repin(data))
        self.assertEqual(result["status"], "MISSING_DATA")
        self.assertIn("UNKNOWN_SECTOR:B", result["issues"])
        self.assertIsNone(result["target"])
        rows[1]["sector"] = rows[0]["sector"]
        self.assertIn("SECTOR_LIMIT:sector-A", allocate(**repin(data))["issues"])

    def test_S04_09_acceptance(self):
        data = fixture({"A": 2, "B": 1}, max_single="0.4", min_equity="0.9")
        result = allocate(**data)
        self.assertEqual(result["status"], "INFEASIBLE")
        self.assertIsNone(result["target"])
        self.assertEqual(result["single_limit_ceiling_cents"], 80000)
        self.assertEqual(result["issues"], ["SINGLE_LIMIT:A", "SINGLE_LIMIT:B", "MIN_EQUITY_IMPOSSIBLE"])

    def test_S04_10_ok(self):
        data = fixture({"A": 1, "B": 2}, held={"A": 10}, k=1, budget_cents=20000)
        capacity = allocate(**data)["checks"]["capacity"]
        self.assertEqual((capacity["A"]["side"], capacity["A"]["quantity"]), ("sell", 10))
        self.assertEqual((capacity["B"]["side"], capacity["B"]["quantity"]), ("buy", 20))
        self.assertTrue(all(c["recheck"] for c in capacity.values()))

    def test_S04_10_error(self):
        for field in ("volume", "buy_allowed"):
            data = fixture({"A": 1})
            data["quotes"]["rows"][0][field] = None
            result = allocate(**repin(data))
            self.assertIn("UNKNOWN_CAPACITY:A", result["issues"])
            self.assertIsNone(result["target"])

    def test_S04_10_acceptance(self):
        data = fixture({"A": 1}, k=1)
        quote = data["quotes"]["rows"][0]
        quote["volume"] = 999
        result = allocate(**repin(data))
        self.assertEqual(result["status"], "RESTRICTED")
        self.assertEqual(result["checks"]["capacity"]["A"]["limit"], 99)
        self.assertIn("CAPACITY_LIMIT:A", result["issues"])
        quote["volume"] = 1000
        self.assertEqual(allocate(**repin(data))["status"], "PROPOSED")

    def test_S04_11_ok(self):
        data = fixture({"A": 1}, held={"A": 10}, budget_cents=30000, k=1,
                       cost_rate="0.00011", fee_cents=100)
        checks = allocate(**data)["checks"]
        self.assertEqual(checks["turnover"], "0.2")
        self.assertEqual(checks["estimated_cost_cents"], 103)
        self.assertEqual(checks["required_free_cents"], 20103)

    def test_S04_11_error(self):
        data = fixture({"A": 1}, held={"A": 10}, budget_cents=30000, k=1, max_turnover="0.19")
        result = allocate(**data)
        self.assertEqual(result["issues"], ["TURNOVER_LIMIT"])
        self.assertIsNone(result["target"])

    def test_S04_11_acceptance(self):
        # One of two seats, target 50, current 51. Keeping 51 is legal only without a binding cap.
        data = fixture({"A": 1}, held={"A": 51}, min_trade_weight="0.02")
        result = allocate(**data)
        self.assertEqual(result["status"], "NO_TRADE")
        self.assertEqual(result["suppressed"], ["A"])
        self.assertEqual(positions(result)["A"]["target_qty"], 51)
        self.assertEqual(result["proposed"]["turnover"], "0.01")
        self.assertEqual(result["checks"]["turnover"], "0")
        data["policy"]["max_single"] = "0.5"
        conflict = allocate(**repin(data))
        self.assertEqual(conflict["status"], "SUPPRESSION_CONFLICT")
        self.assertIn("SINGLE_LIMIT:A", conflict["issues"])
        self.assertIsNone(conflict["target"])

    def test_S04_12_ok(self):
        data = fixture({"A": 1}, held={"A": 50})
        result = allocate(**data)
        self.assertEqual(result["status"], "NO_TRADE")
        self.assertEqual(positions(result)["A"]["action"], "hold")
        self.assertFalse(result["execution_eligible"])

    def test_S04_12_error(self):
        for field in ("empty", "exit_rule", "restricted", "missing"):
            data = fixture({"A": None}, held={"A": 5})
            data["policy"][field] = "guess"
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "MISSING_CONFIG"):
                allocate(**repin(data))

    def test_S04_12_acceptance(self):
        data = fixture({"A": 1}, held={"A": 10})
        request = case({"A": 1}, held=["A"])
        request["batches"] = []
        data["ranking"] = rank_candidates(**request)
        result = allocate(**repin(data))
        self.assertEqual(result["status"], "MISSING_BATCH")
        self.assertIsNone(result["target"])
        request["batches"] = [score_batch({})]
        data["ranking"] = rank_candidates(**pin(request))
        empty = allocate(**repin(data))
        self.assertEqual(empty["status"], "COMPLETE_EMPTY")
        self.assertEqual(positions(empty)["A"]["target_qty"], 10)
        self.assertEqual(empty["checks"]["turnover"], "0")

    def test_frozen_cash_and_unsettled_never_reallocated(self):
        data = fixture({"A": 1}, k=1)
        data["snapshot"].update(unsettled_cents=20000, cash_cents=80000, frozen_cents=5000)
        result = allocate(**repin(data))
        self.assertEqual(positions(result)["A"]["target_qty"], 75)
        self.assertEqual(result["target"]["cash_cents"], 25000)
        self.assertEqual(result["free_cash_cents"], 75000)

    def test_revision_conflicts_and_reconciled_held_binding(self):
        for packet in ("snapshot", "policy", "ranking", "quotes"):
            data = fixture({"A": 1})
            data[packet]["unexpected_revision"] = "changed"
            with self.subTest(packet=packet), self.assertRaisesRegex(ValueError, "REVISION_CONFLICT"):
                allocate(**data)
        data = fixture({"A": 1}, held={"A": 2})
        data["ranking"] = rank_candidates(**case({"A": 1}))
        with self.assertRaisesRegex(ValueError, "HOLDINGS_CHANGED"):
            allocate(**repin(data))

    def test_duplicate_or_unreconciled_orders_and_uncovered_sale(self):
        for orders in ([pending(), pending()], [pending(status="unknown")],
                       [pending(side="SELL", reserved_cents=0)], [pending(expires_at=OPEN)],
                       [pending(reserved_cents=11000)]):
            data = fixture({"A": 1})
            data["snapshot"].update(frozen_cents=10000, pending=orders)
            with self.subTest(orders=orders), self.assertRaises(ValueError):
                allocate(**repin(data))

    def test_opposing_or_excess_pending_change_needs_03(self):
        data = fixture({"A": 1}, held={"A": 45})
        data["snapshot"].update(frozen_cents=10000, pending=[pending()])
        result = allocate(**repin(data))
        self.assertIsNone(result["target"])
        self.assertIn("PENDING_CONFLICT:A", result["issues"])

    def test_price_basis_clock_and_ordered_position_evidence(self):
        for field, value in (("observed_at", END), ("valid_until", AT), ("price_basis", "adjusted")):
            data = fixture({"A": 1})
            data["quotes"][field] = value
            with self.assertRaisesRegex(ValueError, "INVALID_PRICE"):
                allocate(**repin(data))
        data = fixture({"A": 1}, held={"A": 1})
        data["quotes"]["rows"][0]["price_cents"] += 1
        with self.assertRaisesRegex(ValueError, "VALUATION_MISMATCH"):
            allocate(**repin(data))
        data["snapshot"]["positions"] *= 2
        with self.assertRaisesRegex(ValueError, "DUPLICATE_POSITION"):
            allocate(**repin(data))

    def test_score_and_risk_weighting_are_explicit(self):
        data = fixture({"A": 3, "B": 1}, weighting="score")
        self.assertEqual(positions(allocate(**data))["A"]["target_qty"], 75)
        data["policy"]["weighting"] = "inverse_volatility"
        data["quotes"]["rows"][1]["natr14"] = "6"
        self.assertEqual(positions(allocate(**repin(data)))["A"]["target_qty"], 75)
        data["quotes"]["rows"][0]["natr14"] = "0"
        with self.assertRaisesRegex(ValueError, "POSITIVE_NATR"):
            allocate(**repin(data))

    def test_research_price_cap_and_unbuyable_candidate_replaced(self):
        data = fixture({"A": 3, "B": 2, "C": 1}, k=1, route="joint", prices={"A": 2600})
        data["quotes"]["rows"][1]["buy_allowed"] = False
        result = allocate(**repin(data))
        self.assertEqual(result["skipped"], {"A": "price_cap", "B": "buy_restricted"})
        self.assertEqual(positions(result)["C"]["target_qty"], 100)

    def test_excess_pending_reserve_is_not_cash_for_new_shares(self):
        data = fixture({"A": 1}, k=1)
        data["snapshot"].update(frozen_cents=20000, pending=[pending(reserved_cents=20000)])
        result = allocate(**repin(data))
        self.assertEqual(result["free_cash_cents"], 80000)
        self.assertEqual(result["checks"]["required_free_cents"], 90000)
        self.assertIn("INSUFFICIENT_FREE_CASH", result["issues"])
        self.assertIsNone(result["target"])

    def test_rounding_to_zero_is_no_purchase_not_a_fictitious_hold(self):
        result = allocate(**fixture({"A": 3}, prices={"A": 50001}))
        self.assertEqual(result["status"], "NO_TRADE")
        self.assertEqual(result["target"]["positions"], [])
        self.assertEqual(result["target"]["cash_cents"], 100000)
        self.assertEqual(result["skipped"], {"A": "below_one_share"})
        self.assertEqual(result["vacancies"], 2)

    def test_locked_top_rank_does_not_shrink_free_rank_twice(self):
        data = fixture({"A": 3, "B": 2, "C": 1}, held={"A": 10, "C": 20},
                       budget_cents=50000, buffer=1)
        data["snapshot"]["positions"][0]["restricted_qty"] = 10
        result = allocate(**repin(data))
        self.assertEqual(result["reasons"], {"A": "restricted", "C": "retain_buffer"})
        self.assertEqual(positions(result)["C"]["target_qty"], 40)

    def test_exact_weight_handoff_despite_recurring_fraction(self):
        data = fixture({"A": 1}, k=1, budget_cents=30000, route="research")
        data["snapshot"].update(cash_cents=90000, nav_cents=90000)
        result = allocate(**repin(data))
        self.assertEqual(positions(result)["A"]["weight_ratio"], "30000/90000")
        self.assertEqual(result["target"]["cash_ratio"], "60000/90000")

    def test_missing_market_input_or_faulted_snapshot_has_no_fallback(self):
        data = fixture({"A": 1})
        data["quotes"]["rows"] = []
        with self.assertRaisesRegex(ValueError, "MISSING_CONFIG_OR_EVIDENCE"):
            allocate(**repin(data))
        data["snapshot"]["status"] = "timeout"
        with self.assertRaisesRegex(ValueError, "SNAPSHOT_VERSION_OR_STATUS"):
            allocate(**repin(data))

    def test_no_sell_proceeds_or_suppression_to_hide_a_sector_violation(self):
        data = fixture({"A": 1, "B": 2}, k=1, held={"A": 100})
        result = allocate(**data)
        self.assertIn("INSUFFICIENT_FREE_CASH", result["issues"])
        self.assertIsNone(result["target"])
        data = fixture({"A": 1}, held={"A": 51}, min_trade_weight="0.02", max_sector="0.5")
        result = allocate(**data)
        self.assertEqual(result["status"], "SUPPRESSION_CONFLICT")
        self.assertEqual(result["issues"], ["SECTOR_LIMIT:sector-A"])

    def test_equal_weight_still_requires_route_evidence(self):
        for key, value in (("score", None), ("score", "NaN"), ("judgment", None)):
            data = fixture({"A": 1}, route="joint")
            data["ranking"]["ranked"][0][key] = value
            with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, "REQUIRED"):
                allocate(**repin(data))
        data = fixture({"A": 1})
        data["ranking"]["batches"].clear()
        with self.assertRaisesRegex(ValueError, "BATCH_GAP"):
            allocate(**repin(data))
