"""Hand-built 02 decisions and readbacks. No database or execution service."""
from copy import deepcopy
import unittest

from domains.control.contracts import digest
from domains.execution import orders
from domains.quant import targets


def at(minute):
    return f"2026-10-01T13:{minute:02d}:00Z"


SID = "permanent-1"
CARD, SCORE = digest("judgment-v2"), digest("score")
SCOPE = dict(account_id="a", strategy_id="s", config_id="c", position_id="p",
             mode="paper_simulation", currency="USD", decision_id="d")
WINDOW = dict(decision_at=at(20), earliest_execution_at=at(30), valid_until=at(50))


def example(held=90, *, route="joint"):
    card = CARD if route != "quant" else None
    holdings = {SID: held} if held else {}
    leg = dict(instrument_id=SID, action="set_target", weight="0.5", price="10.00",
               buy_price_cap="10.50", judgment_ref=card,
               score_ref=None if route == "research" else SCORE, reason="example")
    req = dict(SCOPE, **WINDOW, route=route, constraint_ref="rules", data_snapshot="data",
               universe_sha256=digest([SID]), nav="2000.00", cash_weight="0.5",
               holdings=holdings, legs=[leg])
    report = dict(strategy_version=1, judgment_id="j" if card else None,
                  judgment_version=2 if card else None, judgment_ref=card, report_ref="pretrade")
    snap = dict(SCOPE, run_id="run", source_ref="account-proof", account_version=3,
                policy_id="policy", as_of=at(21), valid_until=at(52),
                holdings=holdings.copy(), sellable=holdings.copy(), available_cash_cents=200000,
                pending=[], active_refs={CARD: at(51), SCORE: at(51)}, reports={SID: report},
                terms={SID: dict(price_cents=1000, limit_price_cents=1050, fee_cents=100)})
    return req, snap


def pending(qty=20, **updates):
    row = dict(account_id="a", instrument_id=SID, order_id="other", side="BUY", status="open",
               remaining=qty, available_at=at(20), expires_at=at(45))
    return dict(row, **updates)


def propose(req, snap, when=at(22)):
    return orders.target_orders(targets.build(req), expected=req, snapshot=snap, as_of=when)


def manual(**changes):
    req = dict(SCOPE, **WINDOW, order_type="LIMIT", instrument_id=SID, side="BUY", qty=10,
               price_cents=1000, limit_price_cents=1050)
    return dict(req, **changes)


def intent():
    return propose(*example())["intents"][0]


def saved(order):
    return {order["intent_id"]: dict(intent=deepcopy(order), saved_at=at(23),
                                     commit_seq=10, source_ref="durable-1")}


def bound(order):
    return dict(intent_id=order["intent_id"], intent_sha256=order["sha256"], source_ref="authority")


def event(order, seq, kind, minute=30, **changes):
    row = dict(bound(order), event_id=f"event-{seq}", seq=seq, revision=1, type=kind,
               at=at(minute), available_at=at(minute))
    if kind == "fill":
        row.update(fill_id=f"fill-{seq}", price_cents=1000, qty=4, fee_cents=30,
                   price_basis="raw", fee_ref="policy-1")
    if kind.startswith("cancel_"):
        row["cancel_id"] = "cancel"
    return dict(row, **changes)


def recover(order, events, send=12, withdraw=None, policy=None):
    control = dict(bound(order), account_version=3, send_seq=send, withdraw_seq=withdraw, as_of=at(40))
    return orders.recover_intent(order, journal=saved(order), control=control,
                                 events=events, as_of=at(40), policy=policy)


class OrderTests(unittest.TestCase):
    def test_X01_ok(self):
        req, snap = example()
        before = deepcopy((req, snap))
        plan = propose(req, snap)
        self.assertEqual((plan["status"], plan["required_cash_cents"]), ("risk_required", 10600))
        self.assertFalse(plan["execution_eligible"])
        self.assertEqual((req, snap), before)
        req, snap = example(100)
        self.assertEqual(propose(req, snap)["status"], "hold")
        req, snap = example(120)
        snap["terms"][SID]["limit_price_cents"] = 970
        sale, = propose(req, snap)["intents"]
        self.assertEqual((sale["side"], sale["qty"]), ("SELL", 20))

    def test_X01_error(self):
        req, snap = example()
        for change in ({"terms": {}}, {"available_cash_cents": 10599}, {"valid_until": at(22)},
                       {"config_id": "revised"}, {"active_refs": {SCORE: at(51)}},
                       {"position_id": "replaced"}, {"holdings": {SID: 91}}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                propose(req, dict(snap, **change))
        with self.assertRaisesRegex(ValueError, "WINDOW"):
            propose(req, snap, at(50))

    def test_X01_acceptance(self):
        for held, remaining in ((60, 20), (65, 15)):
            req, snap = example(held)
            snap.update(pending=[pending(remaining, status="partial")], available_cash_cents=21100)
            first, = propose(req, snap)["intents"]
            self.assertEqual(first["qty"], 20)
            self.assertEqual(first["valid_until"], at(45))
            with self.assertRaisesRegex(ValueError, "STALE_INTENT"):
                orders.register_intent(first, journal={}, as_of=at(45))
            again, = propose(req, snap, at(24))["intents"]
            self.assertEqual(orders.register_intent(again, journal=saved(first), as_of=at(24))["status"],
                             "replay")

    def test_pending_reverse_overflow_duplicates_unknown_or_stale(self):
        req, snap = example()
        for rows in ([pending(11)], [pending(3, side="SELL")], [pending(2, status="unknown")],
                     [pending(2), pending(2)], [pending(1, expires_at=at(30))],
                     [pending(1, instrument_id="missing")], [pending(1, available_at=at(22))],
                     [pending(2, account_id="another")], [pending(True)]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                propose(req, dict(snap, pending=rows))
        self.assertEqual(propose(req, dict(snap, pending=[pending(10)]))["intents"], [])

    def test_exit_reconciles_sell_hold_and_cannot_short(self):
        req, snap = example(10)
        req.update(cash_weight="1")
        req["legs"][0].update(weight="0", action="exit_to_zero", judgment_ref=None, score_ref=None)
        snap["reports"][SID].update(judgment_id=None, judgment_version=None, judgment_ref=None)
        snap["terms"][SID]["limit_price_cents"] = 990
        snap.update(pending=[pending(4, side="SELL")], sellable={SID: 6})
        order, = propose(req, snap)["intents"]
        self.assertEqual((order["qty"], order["side"], order["judgment_id"]), (6, "SELL", None))
        for shares in (5, 10):
            with self.assertRaises(ValueError):
                propose(req, dict(snap, sellable={SID: shares}))

    def test_whole_batch_cannot_spend_802_dollars_from_800(self):
        req, snap = example(20)
        req.update(nav="1000", cash_weight="0")
        req["legs"].append(dict(req["legs"][0], instrument_id="permanent-2", price="20", buy_price_cap="20"))
        snap["terms"][SID]["limit_price_cents"] = 1000
        snap["terms"]["permanent-2"] = dict(price_cents=2000, limit_price_cents=2000, fee_cents=100)
        snap["reports"]["permanent-2"] = dict(snap["reports"][SID])
        snap["available_cash_cents"] = 80000
        with self.assertRaisesRegex(ValueError, "CASH"):
            propose(req, snap)
        for terms in snap["terms"].values():
            terms["fee_cents"] = 0
        plan = propose(req, snap)
        self.assertEqual([row["qty"] for row in plan["intents"]], [30, 25])
        self.assertEqual(plan["required_cash_cents"], 80000)

    def test_recomputed_target_and_exact_cents(self):
        req, snap = example()
        for changes in ({"execution_eligible": True}, {"quantities": []}):
            with self.assertRaisesRegex(ValueError, "TARGET_MISMATCH"):
                orders.target_orders(dict(targets.build(req), **changes), expected=req, snapshot=snap, as_of=at(22))
        for changes in ({"price": "10.001"}, {"price": "10.01"}, {"buy_price_cap": "10.499"},
                        {"buy_price_cap": "10.49"}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                propose(dict(req, legs=[dict(req["legs"][0], **changes)]), snap)

    def test_expiry_and_timezone_boundary(self):
        req, snap = example()
        snap["active_refs"][CARD] = "2026-10-01T09:31:00-04:00"
        self.assertEqual(propose(req, snap)["intents"][0]["valid_until"], snap["active_refs"][CARD])
        for when in (at(31), at(32), at(19), at(25)[:-1]):
            with self.assertRaises(ValueError):
                propose(req, snap, when)

    def test_X02_ok(self):
        _, snap = example(route="quant")
        result = orders.manual_order(manual(), snapshot=snap, as_of=at(22))
        row, = result["intents"]
        self.assertEqual((row["source"], row["status"], row["judgment_id"]), ("manual", "risk_required", None))
        self.assertFalse(row["execution_eligible"])

    def test_X02_error(self):
        _, snap = example()
        for change in (dict(account_id="b"), dict(mode="actual_planning"), dict(qty=True),
                       dict(currency="EUR"), dict(price_cents=1.0), dict(qty=-1), dict(qty=0),
                       dict(order_type="MARKET"), dict(skip_risk=True), dict(approved=True),
                       dict(internal_transfer=True), dict(side="TRANSFER"), dict(limit_price_cents=1100)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                orders.manual_order(manual(**change), snapshot=snap, as_of=at(22))

    def test_X02_acceptance(self):
        req, snap = example()
        target, = propose(req, snap)["intents"]
        entered, = orders.manual_order(manual(), snapshot=snap, as_of=at(22))["intents"]
        def comparable(order):
            row = orders.risk_order(order)
            self.assertEqual(row.pop("order_id"), order["intent_id"])
            return row
        self.assertEqual(comparable(target), comparable(entered))
        snap["available_cash_cents"] = 10599
        with self.assertRaisesRegex(ValueError, "CASH"):
            propose(req, snap)
        with self.assertRaisesRegex(ValueError, "CASH"):
            orders.manual_order(manual(), snapshot=snap, as_of=at(22))

    def test_no_manufactured_judgment_for_quant(self):
        req, snap = example(route="quant")
        order, = propose(req, snap)["intents"]
        self.assertIsNone(orders.risk_order(order)["judgment_id"])
        self.assertIsNone(orders.risk_order(order)["judgment_version"])
        for change in (dict(judgment_id="fake"), dict(judgment_version=1),
                       dict(judgment_id="fake", judgment_version=1), dict(judgment_ref=CARD)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                propose(req, dict(snap, reports={SID: dict(snap["reports"][SID], **change)}))

    def test_research_and_joint_buys_require_current_judgment(self):
        for route in ("research", "joint"):
            req, snap = example(route=route)
            for change in (dict(judgment_id=None), dict(judgment_version=None),
                           dict(judgment_ref=SCORE), dict(judgment_id=None, judgment_version=None)):
                with self.subTest(route=route, change=change), self.assertRaises(ValueError):
                    propose(req, dict(snap, reports={SID: dict(snap["reports"][SID], **change)}))
            req["legs"][0]["judgment_ref"] = None
            with self.assertRaises(ValueError):
                propose(req, snap)

    def test_X03_ok(self):
        row = intent()
        journal = {}
        result = orders.register_intent(row, journal=journal, as_of=at(22))
        self.assertEqual(result["status"], "append_required")
        self.assertFalse(result["execution_eligible"])
        self.assertEqual(journal, {})
        self.assertEqual(result["intent"], row)
        result["intent"]["qty"] = 123
        self.assertEqual(row["qty"], 10)

    def test_X03_error(self):
        row = intent()
        for journal in (None, {row["intent_id"]: None}, {row["intent_id"]: {"saved": True}}):
            with self.assertRaises(ValueError):
                orders.register_intent(row, journal=journal, as_of=at(25))
        with self.assertRaisesRegex(ValueError, "CONTENT_CONFLICT"):
            orders.register_intent(dict(row, qty=11), journal=saved(row), as_of=at(25))
        with self.assertRaises(ValueError):
            orders.register_intent(row, journal={}, as_of=at(50))

    def test_X03_acceptance(self):
        row = intent()
        journal = saved(row)
        self.assertEqual(orders.register_intent(row, journal=journal, as_of=at(25))["action"], "query_original")
        revised, = propose(*example(91))["intents"]
        self.assertEqual(revised["intent_id"], row["intent_id"])
        result = orders.register_intent(revised, journal=journal, as_of=at(26))
        self.assertEqual(result["status"], "conflict")
        self.assertEqual(result["original"]["intent"], row)
        self.assertEqual(len(journal), 1)

    def test_X04_ok(self):
        row = intent()
        events = [event(row, 1, "accepted"), event(row, 2, "fill")]
        state = orders.order_state(row, events + [events[1]], as_of=at(31))
        self.assertEqual((state["status"], state["filled_qty"], state["remaining_qty"]), ("partial", 4, 6))
        self.assertEqual(state["history"], events)
        self.assertEqual(len(state["duplicates"]), 1)
        self.assertFalse(state["issues"])

    def test_X04_error(self):
        row = intent()
        first = event(row, 1, "accepted")
        for bad in (event(row, 3, "fill"), event(row, 2, "fill", minute=29),
                    event(row, 2, "fill", revision=2), event(row, 2, "fill", available_at=at(41)),
                    event(row, 2, "fill", intent_id="other"), event(row, 2, "fill", event_id=first["event_id"]),
                    event(row, 2, "fill", source_ref=""), event(row, 2, "fill", price_basis="adjusted"),
                    event(row, 2, "fill", price_cents=1051), event(row, 2, "fill", qty=False)):
            with self.subTest(bad=bad):
                state = orders.order_state(row, [first, bad, event(row, 3, "fill")], as_of=at(40))
                self.assertEqual((state["status"], state["filled_qty"]), ("accepted", 0))
                self.assertEqual(state["issues"][0]["unresolved"][0], bad)
                self.assertTrue(state["requires_review"])

    def test_X04_acceptance(self):
        row = intent()
        history = [event(row, 1, "accepted"), event(row, 2, "fill", qty=10)]
        old = event(row, 1, "accepted", event_id="late")
        state = orders.order_state(row, history + [old], as_of=at(40))
        self.assertEqual(state["status"], "filled")
        self.assertEqual(state["history"], history)
        self.assertEqual(state["issues"][0]["reason"], "EVENT_SEQUENCE")

    def test_X12_ok(self):
        row = intent()
        self.assertEqual(recover(row, [event(row, 1, "fill", qty=10)])["status"], "confirmed")
        self.assertEqual(recover(row, [event(row, 1, "not_submitted")])["status"], "not_submitted")
        self.assertEqual(recover(row, [], send=None)["held_qty"], 0)
        self.assertEqual(recover(row, [])["status"], "unknown")

    def test_X12_error(self):
        row = intent()
        lost = recover(row, [], withdraw=13)
        self.assertEqual((lost["action"], lost["held_qty"]), ("manual_review", 10))
        self.assertEqual(lost["query_intent_id"], row["intent_id"])
        self.assertFalse(lost["resubmit"])
        for send, withdraw in ((12, 12), (10, 11), (True, 9)):
            with self.assertRaises(ValueError):
                recover(row, [], send=send, withdraw=withdraw)
        with self.assertRaisesRegex(ValueError, "CONTROL_HISTORY"):
            recover(row, [event(row, 1, "fill")], send=None)
        with self.assertRaisesRegex(ValueError, "ORIGINAL_INTENT"):
            orders.recover_intent(row, journal={}, control={}, events=[], as_of=at(40))

    def test_X12_acceptance(self):
        row = intent()
        self.assertEqual(recover(row, [], withdraw=11)["action"], "stop_original")
        fill = event(row, 1, "fill")
        policy = dict(policy_id="policy", effective_at=at(20), valid_until=at(50),
                      source_ref="plan", action="query_original")
        partial = recover(row, [fill, fill], withdraw=13, policy=policy)
        self.assertEqual((partial["action"], partial["held_qty"]), ("query_original", 6))
        self.assertEqual(partial["state"]["fills"], [fill])
        self.assertFalse(partial["resubmit"])
        final = recover(row, [fill, fill, event(row, 2, "cancel_request", 33),
                              event(row, 3, "cancel_confirmed", 35, cancelled_qty=6)])
        self.assertEqual((final["status"], final["held_qty"]), ("confirmed", 0))
        self.assertEqual(final["state"]["filled_qty"], 4)

    def test_no_unapproved_recovery_action_or_stale_policy(self):
        row = intent()
        policy = dict(policy_id="policy", effective_at=at(20), valid_until=at(50),
                      source_ref="plan", action="query_original")
        for change in (dict(action="resubmit"), dict(valid_until=at(40)), dict(policy_id="old")):
            with self.assertRaisesRegex(ValueError, "RECOVERY_POLICY"):
                recover(row, [], policy=dict(policy, **change))

    def test_r02_input_for_joint_quant_exit_and_manual(self):
        from domains.execution.admission import normalize_order

        req, snap = example(route="quant")
        quant, = propose(req, snap)["intents"]
        entered, = orders.manual_order(manual(), snapshot=snap, as_of=at(22))["intents"]
        req.update(cash_weight="1")
        req["legs"][0].update(action="exit_to_zero", score_ref=None, weight="0")
        snap["terms"][SID]["limit_price_cents"] = 990
        sale, = propose(req, snap)["intents"]
        for row in (intent(), quant, sale, entered):
            order = orders.risk_order(row)
            with self.subTest(route=row["route"], side=row["side"]):
                self.assertEqual(normalize_order(order, account=dict(SCOPE, version=3)), order)
                with self.assertRaises(ValueError):
                    normalize_order(order, account=dict(SCOPE, version=4))

    def test_missing_judgment_does_not_bypass_revalidation_of_a_rehashed_buy(self):
        for route in ("joint", "research"):
            row, = propose(*example(route=route))["intents"]
            row.update(judgment_id=None, judgment_version=None, judgment_ref=None)
            row.pop("sha256")
            row["sha256"] = digest(row)
            with self.assertRaisesRegex(ValueError, "MISSING_JUDGMENT"):
                orders.risk_order(row)

    def test_same_card_and_score_cannot_satisfy_two_evidence_roles(self):
        req, snap = example()
        req["legs"][0]["score_ref"] = CARD
        with self.assertRaisesRegex(ValueError, "DUPLICATE_EVIDENCE"):
            propose(req, snap)

    def test_pending_same_command_never_generates_a_second_intent(self):
        req, snap = example()
        original, = propose(req, snap)["intents"]
        snap["pending"] = [pending(2, order_id=original["intent_id"])]
        with self.assertRaisesRegex(ValueError, "ALREADY_PENDING"):
            propose(req, snap)

    def test_no_release_from_stale_control_evidence(self):
        row = intent()
        control = dict(bound(row), account_version=3, send_seq=None, withdraw_seq=None, as_of=at(25))
        with self.assertRaisesRegex(ValueError, "CONTROL_TIME"):
            orders.recover_intent(row, journal=saved(row), control=control, events=[], as_of=at(40))
        control.update(as_of=at(40), account_version=2)
        with self.assertRaisesRegex(ValueError, "RECHECK_ACCOUNT"):
            orders.recover_intent(row, journal=saved(row), control=control, events=[], as_of=at(40))
        stopped = recover(row, [], withdraw=11)
        self.assertEqual(stopped["state"]["released_qty"], row["qty"])
        self.assertEqual(stopped["state"]["remaining_qty"], 0)
        self.assertFalse(stopped["state"]["requires_review"])

    def test_partial_fill_requires_completed_order_evidence_for_release(self):
        row = intent()
        fill = event(row, 1, "fill")
        bad = event(row, 2, "rejected")
        result = recover(row, [fill, bad])
        self.assertEqual(result["held_qty"], 6)
        self.assertEqual(result["status"], "unknown")
        self.assertTrue(result["state"]["issues"])
        expired = event(row, 2, "expired", 50, cancelled_qty=6)
        state = orders.order_state(row, [fill, expired], as_of=at(50))
        self.assertEqual((state["filled_qty"], state["released_qty"]), (4, 6))
