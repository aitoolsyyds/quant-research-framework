"""Handwritten 03 statements and quotes. Pins stand in for trusted host reads."""
import unittest
from copy import deepcopy

from domains.control.contracts import digest
from domains.execution.ledger import reconcile, replay
from domains.performance.valuation import value_account


SCOPE = dict(schema_version="1.0.0", account_id="A1", config_id="C1", position_id="P1",
             mode="trial", currency="USD", run_id="R1")
ID = "permanent-17"


def at(i):
    return f"2025-01-{i + 1:02d}T16:00:00-05:00"


def proof(i, ref):
    return dict(SCOPE, source_ref=ref, source_version="v1", published_at=at(i),
                available_at=at(i), read_at=at(i))


def opening(cash=10000, qty=0):
    lots = [dict(instrument_id=ID, strategy_id="long", qty=qty, cost_cents=5000 * qty)] if qty else []
    return dict(proof(0, "opening"), calendar_ref="cal", as_of=at(0), cost_method="FIFO",
                cash_cents=cash, lots=lots, strategy_ids=["long"], instruments={ID: "SYMBOL"},
                orders=[], unsettled=[])


def event(i, kind, **payload):
    return dict(proof(i, f"source-{i}"), event_id=f"e{i}", seq=i, revision=1,
                kind=kind, occurred_at=at(i), payload=payload)


def audit(start, events, i, cash, nav, *, qty=0, price=None, fees=0, unsettled=0, fills=None):
    snapshot = replay(start, events, as_of=at(i), event_upper_seq=len(events))
    authority = dict(proof(i, f"statement-{i}"), as_of=at(i), cash_cents=cash,
                     positions={ID: qty} if qty else {}, open_orders={}, fills=fills or {},
                     nav_cents=nav, fees_cents=fees, frozen_cents=0, unsettled_cents=unsettled)
    marks = [dict(proof(i, f"mark-{i}"), as_of=at(i), instrument_id=ID,
                  price_cents=price, price_basis="raw")] if qty else []
    pins = dict(history_digest=digest([start, events]), marks_digest=digest(marks),
                authority_digest=digest(authority))
    return reconcile(start, events, snapshot=snapshot, authority=authority, marks=marks,
                     checked_at=at(i), trusted=pins)


def manifest(audits):
    cuts = [dict(as_of=a["snapshot"]["as_of"], event_upper_seq=a["snapshot"]["event_upper_seq"],
                 audit_digest=a["digest"], receivable_cents=0, payable_cents=0, period_end=True)
            for a in audits]
    result = dict(SCOPE, ledger_id=digest(SCOPE), cuts=cuts, as_of=cuts[-1]["as_of"],
                event_upper_seq=cuts[-1]["event_upper_seq"], source_ref="analysis-input",
                source_version="v1", available_at=at(20), price_basis="raw", fee_ref="schedule",
                fees_complete=True, slippage_in_price=True, fee_types={}, scope="nasdaq_common",
                valuation_basis="close", cost_policy="cost-v1", benchmark_ref="bench-v1",
                eligibility_ref="rosters-v1")
    # Only the manual purchase fixture includes this commission statement.
    # No rule allocates the total of an unknown transaction to commission.
    if SCOPE["mode"] == "trial" and len(audits) >= 2 and audits[1] is not None:
        record = audits[1]["snapshot"]["fills"].get("trade")
        if record is not None and record["instrument_id"] == ID and record["occurred_at"] == at(2):
            result["fill_cost_inputs"] = {"trade": dict(
                source_ref="manual-purchase/statement", published_at=at(2),
                fill_sha256="e81f92470d7072242cbf527f546a1821e4043453a548b582236059e6c2fb8c9b",
                commission_cents=100, tax_cents=0)}
    return result


def value(start, events, audits, plan=None):
    plan = manifest(audits) if plan is None else plan
    return value_account(start, events, audits, manifest=plan, trusted={"manifest": digest(plan)},
                         as_of=at(21))


def purchase():
    start = opening(100000)
    trade = dict(instrument_id=ID, order_id="order", side="BUY", qty=4, price_cents=1000, fee_cents=100)
    events = [event(1, "reserve", **trade, demands={"long": 4}),
              event(2, "fill", **trade, fill_id="trade", status="confirmed",
                    price_basis="raw", settle_at=at(3), fee_ref="schedule")]
    cuts = [audit(start, [], 0, 100000, 100000),
            audit(start, events, 2, 95900, 99900, price=1000, qty=4, fees=100, fills={"trade": trade})]
    return start, events, cuts


class ValuationTests(unittest.TestCase):
    def test_S07_01_ok(self):
        start, events, cuts = purchase()
        original = deepcopy(cuts)
        result = value(start, events, cuts)
        self.assertEqual((result["status"], result["missing"], result["excluded"]), ("ok", [], []))
        self.assertEqual(result["event_upper_seq"], 2)
        self.assertEqual(result["points"][1]["snapshot_digest"], cuts[1]["snapshot"]["digest"])
        self.assertEqual(result, value(start, events, cuts))
        result["points"][1]["marks"].clear()
        self.assertEqual(original, cuts)

    def test_S07_01_error(self):
        start = opening()
        cuts = [audit(start, [], i, 10000, 10000) for i in (0, 1)]
        with self.assertRaisesRegex(ValueError, "AUDIT_REVISION_CONFLICT"):
            value(start, [], [cuts[0], audit(start, [], 2, 10000, 10000)], manifest(cuts))

    def test_S07_01_acceptance(self):
        start, events, cuts = purchase()
        plan = manifest(cuts)
        del plan["eligibility_ref"], plan["benchmark_ref"]
        partial = value(start, events, [None, cuts[1]], plan)
        self.assertEqual(partial["status"], "partial")
        self.assertCountEqual(partial["missing"], ["audit:" + at(0), "eligibility_ref", "benchmark_ref"])
        self.assertEqual(partial["excluded"], [at(0)])
        self.assertEqual(partial["points"][0]["authority_ref"], "statement-2")
        self.assertEqual(partial["periods"], [])
        plan["as_of"] = at(3)
        with self.assertRaisesRegex(ValueError, "FINAL_CUT_CONFLICT"):
            value(start, events, cuts, plan)

    def test_S07_02_ok(self):
        start = opening(50000, 10)
        cuts = [audit(start, [], 0, 50000, 100000, qty=10, price=5000),
                audit(start, [], 1, 50000, 101000, qty=10, price=5100)]
        plan = manifest(cuts)
        plan["cuts"][1].update(receivable_cents=750, payable_cents=250)
        result = value(start, [], cuts, plan)
        self.assertEqual([p["nav_cents"] for p in result["points"]], [100000, 101500])
        self.assertEqual(result["points"][1]["difference_cents"], 500)
        self.assertEqual(result["periods"][0]["net_pnl_cents"], 1500)
        self.assertEqual(result["points"][1]["marks"][0]["source_ref"], "mark-1")

    def test_S07_02_error(self):
        start, events, cuts = purchase()
        # Transport lost the quote. Even a newly pinned deficient packet must not produce NAV.
        end = cuts[1]
        end["marks"] = []
        end["evidence"]["marks_digest"] = digest([])
        end["digest"] = digest({k: v for k, v in end.items() if k != "digest"})
        result = value(start, events, cuts)
        self.assertEqual(result["points"][1]["missing_prices"], [ID])
        self.assertIsNone(result["points"][1]["nav_cents"])
        self.assertIsNone(result["periods"][0]["net_return"])

    def test_S07_02_acceptance(self):
        start = opening(50000, 10)
        point = audit(start, [], 1, 50000, 100000, qty=10, price=5000)
        self.assertEqual(value(start, [], [point])["points"][0]["nav_cents"], 100000)

    def test_S07_03_ok(self):
        start = opening(0, 1)
        events = [event(1, "deposit", amount_cents=10000)]
        cuts = [audit(start, [], 0, 0, 10000, qty=1, price=10000),
                audit(start, events, 1, 10000, 21000, qty=1, price=11000),
                audit(start, events, 2, 10000, 18900, qty=1, price=8900)]
        plan = manifest(cuts)
        plan["cuts"][1]["period_end"] = False
        result = value(start, events, cuts, plan)
        self.assertEqual(result["method"], "time_weighted")
        self.assertEqual(result["periods"][0]["net_return"], "-0.01")
        self.assertEqual(result["periods"][0]["net_pnl_cents"], -1100)
        self.assertEqual(len(result["periods"][0]["segments"]), 2)

    def test_S07_03_error(self):
        start = opening()
        events = [event(1, "withdraw", amount_cents=5000)]
        cuts = [audit(start, [], 0, 10000, 10000), audit(start, events, 2, 5000, 5000)]
        period = value(start, events, cuts)["periods"][0]
        self.assertIn("valuation_at_external_flow", period["missing"])
        self.assertIsNone(period["net_return"])
        events[0]["occurred_at"] = None
        with self.assertRaises(ValueError):
            value(start, events, cuts)

    def test_S07_03_acceptance(self):
        start = opening()
        events = [event(1, "deposit", amount_cents=10000)]
        cuts = [audit(start, [], 0, 10000, 10000), audit(start, events, 1, 20000, 20000)]
        period = value(start, events, cuts)["periods"][0]
        self.assertEqual((period["net_return"], period["flow_cents"]), ("0", 10000))

    def test_S07_04_ok(self):
        start = opening(0, 10)
        events = [event(1, "action", action_id="D1", instrument_id=ID, action_type="dividend",
                        effective_at=at(1), policy_ref="corp", terms=dict(per_share_cents=50, pay_at=at(3)))]
        cuts = [audit(start, [], 0, 0, 50000, qty=10, price=5000),
                audit(start, events, 1, 500, 50500, qty=10, price=5000, unsettled=500)]
        period = value(start, events, cuts)["periods"][0]
        self.assertEqual((period["net_return"], period["flow_cents"]), ("0.01", 0))
        self.assertEqual(period["segments"][0]["actions"][0]["cash_change_cents"], 500)

    def test_S07_04_error(self):
        start, events, cuts = purchase()
        plan = manifest(cuts)
        plan["price_basis"] = "total_return"
        with self.assertRaisesRegex(ValueError, "DOUBLE_ACTION"):
            value(start, events, cuts, plan)

    def test_S07_04_acceptance(self):
        start = opening(0, 10)
        split = event(1, "action", action_id="S", action_type="split", instrument_id=ID,
                      effective_at=at(1), policy_ref="corp", terms=dict(numerator=2, denominator=1))
        dividend = event(2, "action", action_id="D", action_type="dividend", instrument_id=ID,
                         effective_at=at(2), policy_ref="corp", terms=dict(per_share_cents=10, pay_at=at(3)))
        cuts = [audit(start, [], 0, 0, 50000, qty=10, price=5000),
                audit(start, [split], 1, 0, 50000, qty=20, price=2500),
                audit(start, [split, dividend], 2, 200, 50000, qty=20, price=2490, unsettled=200)]
        result = value(start, [split, dividend], cuts)
        self.assertEqual([p["net_return"] for p in result["periods"]], ["0", "0"])
        self.assertEqual([p["nav_cents"] for p in result["points"]], [50000] * 3)
        with self.assertRaisesRegex(ValueError, "DOUBLE_ACTION"):
            value(start, [split, dividend], cuts, dict(manifest(cuts), price_basis="total_return"))

    def test_S07_05_ok(self):
        start, events, cuts = purchase()
        period = value(start, events, cuts)["periods"][0]
        self.assertEqual((period["net_pnl_cents"], period["gross_pnl_cents"]), (-100, 0))
        self.assertEqual((period["net_return"], period["gross_return"]), ("-0.001", "0"))
        self.assertEqual(period["segments"][0]["fills"][0]["fill_id"], "trade")
        self.assertEqual(period["segments"][0]["fee_breakdown"]["commission"], 100)

    def test_S07_05_error(self):
        start, events, cuts = purchase()
        with self.assertRaisesRegex(ValueError, "SLIPPAGE"):
            value(start, events, cuts, dict(manifest(cuts), slippage_in_price=False))
        self.assertEqual(value(start, events, cuts)["unseparated_costs"], ["slippage_in_price"])

    def test_S07_05_acceptance(self):
        start, events, cuts = purchase()
        original = value(start, events, cuts)
        self.assertEqual(original["points"][1]["nav_cents"], 99900)
        self.assertEqual(original["periods"][0]["net_pnl_cents"], -100)
        plan = manifest(cuts)
        del plan["fee_ref"]
        result = value(start, events, cuts, plan)
        self.assertEqual(result["status"], "partial")
        self.assertIsNone(result["periods"][0]["net_return"])
        self.assertIsNone(result["periods"][0]["net_pnl_cents"])
        self.assertEqual(original, value(start, events, cuts))

    def test_reject_mixed_account_currency_and_future_plan(self):
        start, events, cuts = purchase()
        for change in (dict(currency="EUR"), dict(account_id="another"), dict(available_at=at(22)),
                       dict(mode="live"), dict(available_at="2025-01-20T16:00:00")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                value(start, events, cuts, dict(manifest(cuts), **change))

    def test_reject_duplicate_cut_and_changed_history(self):
        start, events, cuts = purchase()
        with self.assertRaisesRegex(ValueError, "DUPLICATE"):
            value(start, events, [cuts[0], *cuts])
        events[1]["payload"]["fee_cents"] = 99
        with self.assertRaisesRegex(ValueError, "SNAPSHOT_CONFLICT"):
            value(start, events, cuts)

    def test_reject_unreconciled_and_mutated_audit(self):
        start, events, cuts = purchase()
        plan = manifest(cuts)
        cuts[1]["nav_cents"] += 1
        with self.assertRaisesRegex(ValueError, "REVISION"):
            value(start, events, cuts, plan)
        cuts[1]["status"] = "pending"
        with self.assertRaisesRegex(ValueError, "UNRECONCILED"):
            value(start, events, cuts, plan)

    def test_offbook_cents_are_exact_and_revision_is_pinned(self):
        start, events, cuts = purchase()
        plan = manifest(cuts)
        trusted = {"manifest": digest(plan)}
        plan["cuts"][0]["payable_cents"] = True
        with self.assertRaisesRegex(ValueError, "REVISED"):
            value_account(start, events, cuts, manifest=plan, trusted=trusted, as_of=at(21))
        with self.assertRaisesRegex(ValueError, "INTEGER"):
            value(start, events, cuts, plan)

    def test_standalone_fees_and_zero_capital(self):
        start = opening()
        events = [event(1, "fee", amount_cents=30), event(2, "fee", amount_cents=20)]
        cuts = [audit(start, [], 0, 10000, 10000), audit(start, events, 2, 9950, 9950, fees=50)]
        plan = manifest(cuts)
        self.assertIn("fee_type:e2", value(start, events, cuts, plan)["missing"])
        plan["fee_types"] = {"e1": "tax", "e2": "financing"}
        period = value(start, events, cuts, plan)["periods"][0]
        self.assertEqual((period["net_pnl_cents"], period["gross_pnl_cents"]), (-50, 0))
        self.assertEqual(period["segments"][0]["fee_breakdown"]["financing"], 20)
        start = opening(0)
        result = value(start, [], [audit(start, [], i, 0, 0) for i in (0, 1)])
        self.assertIsNone(result["periods"][0]["net_return"])

    def test_late_correction_does_not_rewrite_return(self):
        start = opening()
        events = [event(1, "deposit", amount_cents=100),
                  dict(event(2, "correction", replaces_id="e1", reason="fix",
                             replacement=dict(amount_cents=200)), revision=2)]
        cuts = [audit(start, events[:1], 1, 10100, 10100), audit(start, events, 2, 10200, 10200)]
        with self.assertRaisesRegex(ValueError, "REVISION_REQUIRES_NEW_WINDOW"):
            value(start, events, cuts)

    def test_late_charge_cannot_shift_into_next_period(self):
        start = opening()
        events = [event(1, "fee", amount_cents=50)]
        cuts = [audit(start, [], 2, 10000, 10000), audit(start, events, 3, 9950, 9950, fees=50)]
        with self.assertRaisesRegex(ValueError, "LATE_MOVEMENT"):
            value(start, events, cuts, dict(manifest(cuts), fee_types={"e1": "financing"}))

    def test_conflicting_statement_even_with_new_outer_hash(self):
        for change in ("wrong", "missing", "duplicate"):
            start, events, cuts = purchase()
            checks = cuts[1]["checks"]
            if change == "wrong":
                checks[0]["expected"] += 1
            elif change == "missing":
                checks.pop()
            else:
                checks.append(checks[0])
            cuts[1]["digest"] = digest({k: v for k, v in cuts[1].items() if k != "digest"})
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "STATEMENT"):
                value(start, events, cuts)

    def test_utc_equivalent_cut_retains_original_offset(self):
        start, events, cuts = purchase()
        plan = manifest(cuts)
        plan["cuts"][1]["as_of"] = "2025-01-03T21:00:00Z"
        result = value(start, events, cuts, plan)
        self.assertEqual(result["points"][1]["snapshot_as_of"], at(2))
        self.assertEqual(result["periods"][0]["net_pnl_cents"], -100)

    def test_retransmitted_fill_is_not_another_commission(self):
        start, events, cuts = purchase()
        events.append(dict(events[-1], seq=3, event_id="retransmission"))
        statement = dict(instrument_id=ID, order_id="order", side="BUY", qty=4,
                         price_cents=1000, fee_cents=100)
        cuts.append(audit(start, events, 3, 95900, 99900, qty=4, price=1000, fees=100,
                          fills={"trade": statement}))
        periods = value(start, events, cuts)["periods"]
        self.assertEqual([row["fees_cents"] for row in periods], [100, 0])
        self.assertEqual(periods[1]["segments"][0]["fills"], [])

    def test_motionless_known_withdrawal_and_invalid_fee_type(self):
        start = opening()
        events = [event(1, "withdraw", amount_cents=5000)]
        cuts = [audit(start, [], 0, 10000, 10000), audit(start, events, 1, 5000, 5000)]
        self.assertEqual(value(start, events, cuts)["periods"][0]["net_return"], "0")
        events = [event(1, "fee", amount_cents=20)]
        cuts[1] = audit(start, events, 1, 9980, 9980, fees=20)
        with self.assertRaisesRegex(ValueError, "SLIPPAGE"):
            value(start, events, cuts, dict(manifest(cuts), fee_types={"e1": "slippage"}))


class FeeVerificationTests(unittest.TestCase):
    """Manual records only. No account interaction, order creation or matching."""

    def setUp(self):
        from unittest.mock import patch

        scope = patch.dict(SCOPE, mode="paper_simulation")
        scope.start()
        self.addCleanup(scope.stop)
        self.start, self.events, self.cuts = purchase()
        self.plan = manifest(self.cuts)
        # Fixed charge rule and trade record supplied independently of the valuation.
        identity = dict(
            account_id="A1", mode="paper_simulation", currency="USD", config_id="C1", fee_ref="schedule"
        )
        self.proof = dict(
            fill=dict(
                identity,
                fill_id="trade",
                instrument_id=ID,
                side="BUY",
                qty=4,
                price_cents=1000,
                fee_cents=100,
                price_basis="raw",
                source_ref="source-2",
                occurred_at=at(2),
                available_at=at(2),
            ),
            policy=dict(
                identity,
                source_ref="fees",
                version=1,
                effective_at=at(0),
                valid_until=at(9),
                available_at=at(0),
                rounding="half_up_per_fill",
                minimum_fee_cents=60,
                commission_bps=0,
                buy_tax_bps=100,
                sell_tax_bps=0,
            ),
            reference=dict(
                instrument_id=ID,
                currency="USD",
                price_basis="raw",
                price_cents=995,
                embedded_spread_cents=12,
                observed_at=at(0),
                available_at=at(1),
                source_ref="quote",
            ),
        )
        self.plan["fill_cost_inputs"] = {"trade": self.proof}

    def review(self):
        return value(self.start, self.events, self.cuts, self.plan)

    def test_tax_and_commission_do_not_change_recorded_cash(self):
        before = deepcopy((self.start, self.events, self.cuts, self.plan))
        series = self.review()
        self.assertFalse(series["execution_eligible"])
        self.assertEqual(series["status"], "ok")
        (period,) = series["periods"]
        (segment,) = period["segments"]
        self.assertEqual(segment["fee_breakdown"], dict(commission=60, tax=40, financing=0, other=0))
        self.assertEqual(
            (period["fees_cents"], period["gross_pnl_cents"], period["net_pnl_cents"]), (100, 0, -100)
        )
        self.assertEqual((period["net_return"], period["gross_return"]), ("-0.001", "0"))
        self.assertEqual(series["unseparated_costs"], ["slippage_in_price"])
        self.assertEqual(before, (self.start, self.events, self.cuts, self.plan))
        self.assertEqual(series, self.review())

    def test_total_only_is_explicitly_unclassified(self):
        self.plan.pop("fill_cost_inputs")
        series = self.review()
        row = series["periods"][0]
        self.assertEqual(
            row["segments"][0]["fee_breakdown"],
            dict(commission=0, tax=0, financing=0, other=0, unclassified=100),
        )
        self.assertIn("fill_fee_types", series["unseparated_costs"])
        self.assertEqual(row["net_pnl_cents"], -100)
        self.plan["fees_complete"] = False
        self.assertIsNone(self.review()["periods"][0]["net_return"])

    def test_classification_does_not_make_incomplete_net_valid(self):
        self.plan["fees_complete"] = False
        row = self.review()["periods"][0]
        self.assertEqual(row["status"], "partial")
        self.assertIsNone(row["net_pnl_cents"])

    def test_edited_input_under_unchanged_host_pin(self):
        pins = dict(manifest=digest(self.plan))
        self.proof["reference"]["price_cents"] = 1000
        with self.assertRaisesRegex(ValueError, "MANIFEST_UNVERIFIED_OR_REVISED"):
            value_account(
                self.start, self.events, self.cuts, manifest=self.plan, trusted=pins, as_of=at(21)
            )

    def test_fee_discrepancy(self):
        self.proof["policy"]["buy_tax_bps"] = 0
        with self.assertRaisesRegex(ValueError, "FEE_DISCREPANCY"):
            self.review()

    def test_foreign_fill_and_scope(self):
        for field, value in (
            ("instrument_id", "other"),
            ("account_id", "other"),
            ("fill_id", "other"),
            ("config_id", "wrong"),
            ("source_ref", "wrong"),
            ("price_cents", 1001),
            ("occurred_at", at(1)),
            ("fee_ref", "v2"),
            ("qty", True),
            ("side", "SELL"),
        ):
            with self.subTest(field=field):
                original = self.proof["fill"][field]
                self.proof["fill"][field] = value
                with self.assertRaisesRegex(ValueError, "FEE_FILL_SCOPE"):
                    self.review()
                self.proof["fill"][field] = original

    def test_reference_is_not_interchangeable(self):
        self.proof["reference"]["instrument_id"] = "wrong"
        with self.assertRaisesRegex(ValueError, "COST_SCOPE"):
            self.review()

    def test_rule_published_late(self):
        self.proof["policy"]["available_at"] = at(3)
        with self.assertRaisesRegex(ValueError, "FEE_POLICY_TIME"):
            self.review()

    def test_policy_expiry_is_exclusive(self):
        self.proof["policy"]["valid_until"] = at(2)
        with self.assertRaisesRegex(ValueError, "FEE_POLICY_TIME"):
            self.review()

    def test_late_record(self):
        self.proof["fill"]["available_at"] = at(21)
        with self.assertRaisesRegex(ValueError, "FILL_TIME"):
            self.review()

    def test_other_receipt_cannot_attach(self):
        self.plan["fill_cost_inputs"]["none"] = deepcopy(self.proof)
        with self.assertRaisesRegex(ValueError, "UNBOUND_FILL_COST"):
            self.review()

    def test_partial_receipt_rejected(self):
        del self.proof["reference"]
        with self.assertRaisesRegex(ValueError, "MISSING"):
            self.review()

    def test_missing_cut_maintains_denominator(self):
        self.cuts[0] = None
        series = self.review()
        self.assertEqual(series["excluded"], [at(0)])
        self.assertEqual(series["periods"], [])
        self.proof["policy"]["minimum_fee_cents"] = 67
        with self.assertRaisesRegex(ValueError, "FEE_DISCREPANCY"):
            self.review()

    def test_unrelated_audits_cannot_mask_unknown_charge(self):
        self.cuts[0] = None
        self.plan["fill_cost_inputs"]["foreign"] = self.proof
        with self.assertRaisesRegex(ValueError, "UNBOUND_FILL_COST"):
            self.review()

    def test_same_fill_replayed_once(self):
        self.events.append(dict(self.events[-1], seq=3, event_id="retransmission"))
        statement = dict(
            instrument_id=ID, order_id="order", side="BUY", qty=4, price_cents=1000, fee_cents=100
        )
        self.cuts.append(
            audit(
                self.start,
                self.events,
                3,
                95900,
                99900,
                qty=4,
                price=1000,
                fees=100,
                fills={"trade": statement},
            )
        )
        self.plan = dict(manifest(self.cuts), fill_cost_inputs={"trade": self.proof})
        rows = self.review()["periods"]
        self.assertEqual([p["fees_cents"] for p in rows], [100, 0])
        self.assertEqual([p["segments"][0]["fee_breakdown"]["tax"] for p in rows], [40, 0])

    def test_unvalidated_split_cannot_replace_policy(self):
        self.plan["fill_cost_inputs"]["trade"] = dict(commission_cents=60, tax_cents=40)
        with self.assertRaisesRegex(ValueError, "MISSING"):
            self.review()


class TrialStatementTests(unittest.TestCase):
    def setUp(self):
        self.start, self.events, self.cuts = purchase()
        self.plan = manifest(self.cuts)
        self.statement = self.plan["fill_cost_inputs"]["trade"]

    def test_statement_can_separate_tax(self):
        self.statement.update(commission_cents=60, tax_cents=40)
        period = value(self.start, self.events, self.cuts, self.plan)["periods"][0]
        self.assertEqual(period["segments"][0]["fee_breakdown"]["tax"], 40)
        self.assertEqual(period["net_pnl_cents"], -100)

    def test_missing_statement_does_not_imply_commission(self):
        self.plan.pop("fill_cost_inputs")
        period = value(self.start, self.events, self.cuts, self.plan)["periods"][0]
        self.assertEqual(period["segments"][0]["fee_breakdown"]["unclassified"], 100)

    def test_invalid_statement_total(self):
        self.statement.update(commission_cents=60)
        with self.assertRaisesRegex(ValueError, "FEE_DISCREPANCY"):
            value(self.start, self.events, self.cuts, self.plan)

    def test_revised_or_late_statement(self):
        for change in (
            dict(fill_sha256=digest("other")),
            dict(published_at=at(1)),
            dict(published_at=at(21)),
        ):
            with self.subTest(change=change):
                plan = deepcopy(self.plan)
                plan["fill_cost_inputs"]["trade"].update(change)
                with self.assertRaisesRegex(ValueError, "FEE_STATEMENT"):
                    value(self.start, self.events, self.cuts, plan)
