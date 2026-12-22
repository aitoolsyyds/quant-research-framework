"""Fixed opening snapshots and posted 03 receipts. No order or matching engine."""
from copy import deepcopy
import unittest

from domains.control.contracts import digest
from domains.quant.netting import net_targets, reconcile_attribution


START = "2025-03-10T19:00:00Z"
AT = "2025-03-10T20:00:00Z"
OPEN = "2025-03-11T13:30:00Z"
CLOSE = "2025-03-11T20:00:00Z"
END = "2025-03-12T15:00:00Z"
SCOPE = {"account_id": "A", "currency": "USD", "mode": "trial"}


def packet(ref, status, at=START, **values):
    return dict(SCOPE, source_ref=ref, version=1, status=status, published_at=at, available_at=at,
                read_at=at, expires_at=END, **values)


def inputs(long=6, short=0):
    request = dict(SCOPE, request_id="run1", snapshot_id="book1", policy_ref="config1",
                   decision_at=AT, earliest_execution_at=OPEN)
    members = {sid: dict(portfolio_id="p" + sid, path=path, max_exposure_cents=10000,
                         max_instrument_cents=10000) for sid, path in (("L", "value"), ("S", "short_term"))}
    portal = packet("config1", "effective", total_cents=20000, reserve_cents=0, members=members,
                    allocation="equal_long_short", max_instrument_cents=18000,
                    allocation_rule="03_explicit", transfer_rule_ref=None)
    account = packet("book1", "reconciled", cash_cents=13000, available_cents=20000, frozen_cents=0,
                     positions={"sec1": 7}, prices_cents={"sec1": 1000}, pending=[])
    strategies = [
        packet("target" + sid, "valid", strategy_id=sid, portfolio_id="p" + sid, snapshot_id="book1",
               policy_ref="config1", cash_cents=cash,
               positions={"sec1": dict(actual=qty, target=goal, reason="exit" if not goal else "review")})
        for sid, qty, goal, cash in (("L", 4, long, 6000), ("S", 3, short, 7000))]
    return dict(request=request, portal=portal, account=account, strategies=strategies)


def pending(**patch):
    row = dict(order_id="p1", account_id="A", instrument_id="sec1", side="SELL", remaining=1, reserved_cents=0,
               status="partial", available_at=START, expires_at=END)
    return {**row, **patch}


def ledger(plan, events, shares=7, cash=13000, fees=0):
    return packet("receipt-03", "reconciled", CLOSE, publisher="03", target_id=plan["target_id"],
                  policy_ref="config1", snapshot_id="book1", positions={"sec1": shares},
                  cash_cents=cash, fees_cents=fees, events=events)


def event(**patch):
    row = dict(seq=1, event_id="event1", version=1, status="posted", instrument_id="sec1", occurred_at=OPEN,
               available_at=OPEN, price_cents=1000, quantity=1, kind="fill", side="SELL",
               fill_id="fill1", fee_cents=3, allocations=[dict(strategy_id="S", quantity=1, fee_cents=3)])
    return {**row, **patch}


def transfer(**patch):
    row = dict(seq=2, event_id="event2", version=1, status="posted", instrument_id="sec1", occurred_at=OPEN,
               available_at=OPEN, price_cents=1000, quantity=2, kind="transfer", from_strategy="S",
               to_strategy="L", debit_cents=2000, credit_cents=2000, approval_ref="approval-2",
               rule_ref="valued-v1", valuation_ref="price2")
    return {**row, **patch}


def balances(plan):
    return [(plan["strategies"][sid]["positions"]["sec1"]["actual"],
             plan["strategies"][sid]["cash_cents"]) for sid in ("L", "S")]


def targets(args):
    pin = digest([args["portal"], args["account"], args["strategies"]])
    return net_targets(**dict(args, request=dict(args["request"], inputs_sha256=pin)))


def check(plan, receipt):
    return reconcile_attribution(plan, ledger=receipt, ledger_sha256=digest(receipt), as_of=CLOSE)


class Netting(unittest.TestCase):
    def test_S04_X04_ok(self):
        plan = targets(inputs(6, 5))
        pos = plan["account_target"]["positions"]["sec1"]
        self.assertEqual((pos["target"], pos["net_change"], pos["owners"]), (11, 4, ["L", "S"]))
        splits = [dict(strategy_id="L", quantity=2, fee_cents=4), dict(strategy_id="S", quantity=1, fee_cents=2)]
        receipt = ledger(plan, [event(side="BUY", quantity=3, fee_cents=6, allocations=splits)], 10, 9994, 6)
        saved = deepcopy((plan, receipt))
        out = check(plan, receipt)
        self.assertEqual(out["status"], "reconciled")
        self.assertEqual(balances(out), [(6, 3996), (4, 5998)])
        self.assertEqual(out["events"][0]["allocations"], splits)
        self.assertEqual(out["strategies"]["L"]["fees_cents"], 4)
        self.assertEqual(out["strategies"]["S"]["fees_cents"], 2)
        self.assertEqual(out["residuals"], [])
        self.assertEqual(out, check(plan, receipt))
        self.assertEqual((plan, receipt), saved)
        self.assertFalse(out["execution_eligible"])

    def test_S04_X04_error(self):
        plan = targets(inputs(6, 5))
        splits = [dict(strategy_id=sid, quantity=1, fee_cents=1) for sid in ("L", "S")]
        receipt = ledger(plan, [event(side="BUY", quantity=3, allocations=splits)], 10, 9997, 3)
        out = check(plan, receipt)
        self.assertEqual(out["status"], "partial")
        self.assertEqual(out["residuals"], [
            dict(fill_id="fill1", instrument_id="sec1", quantity_change=1, fee_cents=1, cash_cents=-1001)])
        self.assertEqual(balances(out), [(5, 4999), (4, 5999)])
        self.assertEqual(sum(v for _, v in balances(out)) - 1001, out["cash_cents"])

    def test_S04_X04_acceptance(self):
        plan = targets(inputs())
        pos = plan["account_target"]["positions"]["sec1"]
        self.assertEqual((pos["actual"], pos["target"], pos["net_change"]), (7, 6, -1))
        self.assertEqual(balances(plan), [(4, 6000), (3, 7000)])
        flat = check(plan, ledger(plan, []))
        self.assertEqual(balances(flat), balances(plan))
        receipt = ledger(plan, [event()], 6, 13997, 3)
        out = check(plan, receipt)
        self.assertEqual(balances(out), [(4, 6000), (2, 7997)])
        self.assertEqual(sum(q for q, _ in balances(out)), 6)
        self.assertEqual(sum(c for _, c in balances(out)), 13997)
        self.assertEqual(sum(b["fees_cents"] for b in out["strategies"].values()), 3)
        self.assertEqual(out["residuals"], [])

    def test_only_authorized_valued_transfers_can_reassign_actual_holdings(self):
        args = inputs()
        plan = targets(args)
        with self.assertRaisesRegex(ValueError, "TRANSFER_NOT_PERMITTED"):
            check(plan, ledger(plan, [transfer()]))
        args["portal"]["transfer_rule_ref"] = "valued-v1"
        plan = targets(args)
        receipt = ledger(plan, [event(), transfer()], 6, 13997, 3)
        out = check(plan, receipt)
        self.assertEqual(balances(out), [(6, 4000), (0, 9997)])
        self.assertEqual(out["events"][1]["valuation_ref"], "price2")
        self.assertEqual(sum(c for _, c in balances(out)), 13997)
        for patch in ({"debit_cents": 1999}, {"credit_cents": 0}, {"approval_ref": ""},
                      {"valuation_ref": ""}, {"from_strategy": "L"}, {"rule_ref": "other"}):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                check(plan, ledger(plan, [transfer(**patch)]))

    def test_no_rule_preserves_prior_ownership_and_shows_unattributed_sale(self):
        args = inputs()
        args["portal"]["allocation_rule"] = None
        plan = targets(args)
        receipt = ledger(plan, [event(allocations=[])], 6, 13997, 3)
        out = check(plan, receipt)
        self.assertEqual(out["status"], "partial")
        self.assertEqual(balances(out), balances(plan))
        self.assertEqual(out["residuals"][0]["quantity_change"], -1)
        self.assertEqual(out["residuals"][0]["cash_cents"], 997)
        with self.assertRaisesRegex(ValueError, "NO_ALLOCATION_RULE"):
            check(plan, ledger(plan, [event()], 6, 13997, 3))

    def test_valid_same_side_pending_is_counted_once_without_changing_ownership(self):
        args = inputs(6, 5)
        args["account"].update(frozen_cents=11000, pending=[pending(side="BUY", remaining=2, reserved_cents=2000)])
        plan = targets(args)
        pos = plan["account_target"]["positions"]["sec1"]
        self.assertEqual((pos["target"], pos["pending_change"], pos["uncovered_change"]), (11, 2, 2))
        self.assertEqual(plan["free_cash_cents"], 2000)
        self.assertEqual(balances(plan), [(4, 6000), (3, 7000)])
        args["account"]["frozen_cents"] += 1
        denied = targets(args)
        self.assertEqual(denied["shortfall_cents"], 1)
        self.assertIsNone(denied["account_target"])
        self.assertNotIn("target_id", denied)

    def test_ambiguous_excess_reverse_or_expired_pending_requires_review(self):
        for rows in ([pending(status="unknown")], [pending(remaining=2)], [pending(side="BUY")],
                     [pending(expires_at=OPEN)], [pending(account_id="B")], [pending(), pending()],
                     [pending(), pending(order_id="p2")], [pending(remaining=True)], None):
            args = inputs()
            args["account"]["pending"] = rows
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                targets(args)

    def test_two_instruments_are_not_netted_against_each_other(self):
        args = inputs()
        args["account"]["positions"]["sec2"] = 0
        args["account"]["prices_cents"]["sec2"] = 2000
        args["strategies"][0]["positions"]["sec2"] = dict(actual=0, target=1, reason="new")
        plan = targets(args)
        positions = plan["account_target"]["positions"]
        self.assertEqual({i: p["net_change"] for i, p in positions.items()}, {"sec1": -1, "sec2": 1})
        self.assertEqual(plan["account_target"]["cash_cents"], 12000)

    def test_duplicate_fill_event_revision_and_nonchronological_events(self):
        plan = targets(inputs(4, 0))
        for patch, reason in [
            (dict(seq=2), "DUPLICATE_OR_REORDERED"), (dict(seq=2, event_id="event2"), "DUPLICATE_FILL"),
            (dict(event_id="event2", fill_id="fill2"), "DUPLICATE_OR_REORDERED"),
            (dict(seq=2, event_id="event2", version=2), "CORRECTION"),
        ]:
            with self.subTest(patch=patch), self.assertRaisesRegex(ValueError, reason):
                receipt = ledger(plan, [event(), event(**patch)], 5, 14994, 6)
                check(plan, receipt)

    def test_unbound_failed_or_inconsistent_03_receipt(self):
        plan = targets(inputs())
        for change in ({"account_id": "B"}, {"mode": "actual_planning"}, {"policy_ref": "stale"},
                       {"target_id": "wrong"}, {"snapshot_id": "old"}, {"status": "timeout"},
                       {"publisher": "02"}, {"currency": "AUD"}, {"positions": {"sec1": 7}},
                       {"cash_cents": 13998}, {"fees_cents": 4}, {"read_at": END}):
            receipt = ledger(plan, [event()], 6, 13997, 3)
            receipt.update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                check(plan, receipt)
        receipt = ledger(plan, [event()], 6, 13997, 3)
        plan["strategies"]["S"]["positions"]["sec1"]["target"] = 2
        with self.assertRaisesRegex(ValueError, "INVALID_PLAN"):
            check(plan, receipt)

    def test_event_scope_time_quantities_and_allocation_fail_closed(self):
        plan = targets(inputs())
        for patch in ({"instrument_id": "sec2"}, {"account_id": "B"}, {"currency": "EUR"},
                      {"occurred_at": AT}, {"available_at": START}, {"available_at": END},
                      {"side": "BUY"}, {"quantity": 2}, {"quantity": 0.5}, {"quantity": False},
                      {"kind": "reversal"}, {"fee_cents": -1}, {"allocations": None},
                      {"allocations": [dict(strategy_id="S", quantity=1, fee_cents=4)]},
                      {"allocations": [dict(strategy_id="L", quantity=1, fee_cents=3)]}):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                receipt = ledger(plan, [event(**patch)], 6, 13997, 3)
                check(plan, receipt)
        args = inputs()
        args["request"]["earliest_execution_at"] = AT
        with self.assertRaisesRegex(ValueError, "EXECUTION_WINDOW"):
            targets(args)

    def test_budget_conflict_does_not_yield_a_net_target(self):
        args = inputs()
        args["portal"]["max_instrument_cents"] = 5999
        plan = targets(args)
        self.assertEqual(plan["status"], "conflict")
        self.assertIsNone(plan["account_target"])
        self.assertNotIn("target_id", plan)

    def test_fee_only_residue_never_disappears(self):
        plan = targets(inputs())
        row = event(allocations=[dict(strategy_id="S", quantity=1, fee_cents=2)])
        result = check(plan, ledger(plan, [row], 6, 13997, 3))
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["residuals"], [dict(fill_id="fill1", instrument_id="sec1",
                                                     quantity_change=0, fee_cents=1, cash_cents=-1)])
        self.assertEqual(balances(result), [(4, 6000), (2, 7998)])

    def test_order_reserves_need_frozen_funds_and_correct_direction(self):
        args = inputs(6, 5)
        args["account"]["pending"] = [pending(side="BUY", reserved_cents=1000)]
        with self.assertRaisesRegex(ValueError, "UNBACKED_ORDER_RESERVE"):
            targets(args)
        args["account"]["pending"] = [pending(side="BUY")]
        with self.assertRaisesRegex(ValueError, "ORDER_RESERVATION"):
            targets(args)
        args = inputs()
        args["account"]["pending"] = [pending(reserved_cents=100)]
        with self.assertRaisesRegex(ValueError, "ORDER_RESERVATION"):
            targets(args)

    def test_unchanged_receipt_id_cannot_hide_revision_or_nonfinal_event(self):
        plan = targets(inputs())
        receipt = ledger(plan, [event()], 6, 13997, 3)
        pin = digest(receipt)
        receipt["events"][0]["fill_id"] = "different"
        with self.assertRaisesRegex(ValueError, "LEDGER_REVISION_CONFLICT"):
            reconcile_attribution(plan, ledger=receipt, ledger_sha256=pin, as_of=CLOSE)
        receipt["events"][0]["status"] = "cancelled"
        with self.assertRaisesRegex(ValueError, "UNCONFIRMED_EVENT"):
            check(plan, receipt)

    def test_equal_and_opposite_changes_never_imply_a_transfer(self):
        plan = targets(inputs(6, 1))
        pos = plan["account_target"]["positions"]["sec1"]
        self.assertEqual((pos["target"], pos["net_change"]), (7, 0))
        self.assertEqual(balances(check(plan, ledger(plan, []))), [(4, 6000), (3, 7000)])
        with self.assertRaisesRegex(ValueError, "FILL_OVERSHOOT"):
            check(plan, ledger(plan, [event()], 6, 13997, 3))
