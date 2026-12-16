"""Fixed price, quantity and fee observations, with no system or ledger access."""
from copy import deepcopy
import unittest

from domains.control.contracts import digest
from domains.execution import fills, orders
from test_execution_orders import SID, at, event, example, intent, propose


def opening(row=None):
    row = row or intent()
    order = orders.risk_order(row)
    keys = "order_id target_id config_id strategy_id instrument_id judgment_id judgment_version report_ref"
    binding = {k: order[k] for k in keys.split()}
    binding.update(order_sha256=digest(order), report_sha256=digest("pretrade"), policy_sha256=digest("policy"),
                   route=row["route"], judgment_ref=row["judgment_ref"], score_ref=row["score_ref"])
    risk = dict(decision="allow", reason="IDENTICAL_RISK_INPUTS", as_of=at(30), decision_sha256=digest("R08"),
                valid_until=at(39), bindings=[binding], execution_eligible=False)
    session = dict(session_id="open-1", market="XNAS", source_ref="calendar", status="open",
                   open="2026-10-01T09:30:00-04:00", close="2026-10-01T20:00:00Z", available_at=at(12))
    model = dict(model_id="price-volume", version=1, policy_id="policy", method="raw_open",
                 source_ref="rule", available_at=at(16), effective_at=at(17), valid_until=at(50),
                 participation_bps=1000, max_quote_age_seconds=120)
    quote = dict(instrument_id=SID, session_id="open-1", currency="USD", price_basis="raw",
                 purpose="execution_open", source_ref="opening-quote", version=1, observed_at=at(30),
                 available_at=at(30), received_at=at(30), valid_until=at(40), halted=False,
                 price_cents=1000, volume_qty=100, executable_qty=10)
    return dict(intent=row, risk=risk, quote=quote, session=session, model=model)


def pins(data):
    return {key: digest(row) for key, row in data.items()}


def match(data, when=at(31)):
    return fills.match_open(**data, trusted=pins(data), as_of=when)


def cost_example():
    common = dict(account_id="a", mode="paper_simulation", config_id="c", fee_ref="rates-v1", currency="USD")
    fill = dict(common, instrument_id=SID, fill_id="trade", source_ref="confirmed", side="SELL",
                price_basis="raw", price_cents=1000, qty=4, fee_cents=100, occurred_at=at(30), available_at=at(31))
    ref = dict(instrument_id=SID, currency="USD", observed_at=at(28), available_at=at(29),
               source_ref="reference", price_basis="raw", price_cents=1025, embedded_spread_cents=20)
    policy = dict(common, version=1, rounding="half_up_per_fill", source_ref="fee-rules",
                  effective_at=at(20), available_at=at(19), valid_until=at(40),
                  minimum_fee_cents=100, commission_bps=2, buy_tax_bps=0, sell_tax_bps=0)
    return dict(fill=fill, reference=ref, policy=policy, as_of=at(32))


class FillTests(unittest.TestCase):
    def test_X05_ok(self):
        data = opening()
        before = deepcopy(data)
        result = match(data)
        self.assertEqual((result["status"], result["qty"], result["price_cents"]), ("filled", 10, 1000))
        self.assertFalse(result["confirmed"])
        self.assertFalse(result["execution_eligible"])
        self.assertEqual(data, before)
        self.assertEqual(match(data), result)

    def test_X05_error(self):
        for key in ("price_cents", "volume_qty", "executable_qty"):
            for value in (None, False, -1, 1.5, "10"):
                data = opening()
                data["quote"][key] = value
                with self.subTest(key=key, value=value):
                    result = match(data)
                    self.assertEqual(result["status"], "rejected")
                    self.assertIsNone(result["qty"])
                    self.assertTrue(result["reason"])
            del data["quote"][key]
            self.assertIn("MISSING", match(data)["reason"])

    def test_X05_acceptance(self):
        data = opening()
        data["quote"]["price_cents"] = 1200
        result = match(data)
        self.assertEqual((result["status"], result["qty"], result["reason"]), ("unfilled", 0, "PRICE_LIMIT"))
        data["quote"].update(price_cents=1000, executable_qty=4)
        result = match(data)
        self.assertEqual((result["status"], result["qty"], result["remaining_qty"]), ("partial", 4, 6))
        data["quote"] = None
        self.assertEqual(match(data)["reason"], "MISSING_QUOTE")

    def test_protective_sell_floor_and_exact_limit(self):
        req, snap = example(110)
        snap["terms"][SID]["limit_price_cents"] = 980
        data = opening(propose(req, snap)["intents"][0])
        data["quote"]["price_cents"] = 979
        self.assertEqual(match(data)["qty"], 0)
        data["quote"]["price_cents"] = 980
        self.assertEqual(match(data)["qty"], 10)
        data = opening()
        data["quote"]["price_cents"] = 1050
        self.assertEqual(match(data)["qty"], 10)

    def test_no_retroactive_or_non_executable_quote(self):
        cases = [("quote", dict(halted=True)), ("quote", dict(observed_at=at(29))),
                 ("quote", dict(available_at=at(32))), ("quote", dict(received_at=at(32))),
                 ("quote", dict(session_id="another")), ("quote", dict(instrument_id="alias")),
                 ("quote", dict(price_basis="adjusted")), ("quote", dict(currency="AUD")),
                 ("quote", dict(purpose="mark")), ("quote", dict(valid_until=at(31))),
                 ("session", dict(market="XNYS")), ("session", dict(status="holiday")),
                 ("session", dict(open=at(29))), ("session", dict(close=at(31))),
                 ("model", dict(effective_at=at(31))), ("model", dict(participation_bps=10001)),
                 ("model", dict(available_at=at(31))), ("model", dict(policy_id="old"))]
        for key, change in cases:
            data = opening()
            data[key].update(change)
            with self.subTest(key=key, change=change):
                self.assertEqual(match(data)["status"], "rejected")
        for when in (at(29), at(32), at(31)[:-1]):
            self.assertEqual(match(opening(), when)["status"], "rejected")

    def test_zero_volume_and_floor_integer_participation(self):
        data = opening()
        data["quote"]["volume_qty"] = 0
        self.assertEqual(match(data)["reason"], "ZERO_VOLUME")
        data["quote"]["volume_qty"] = 49
        self.assertEqual(match(data)["qty"], 4)
        data["quote"]["executable_qty"] = 0
        self.assertEqual(match(data)["qty"], 0)

    def test_r08_rechecks_identity_revision_and_exact_binding(self):
        for key, value in (("order_sha256", digest("different")), ("route", "manual"),
                           ("score_ref", None), ("judgment_version", 3), ("report_ref", "changed"),
                           ("config_id", "new"), ("instrument_id", "elsewhere")):
            data = opening()
            data["risk"]["bindings"][0][key] = value
            with self.subTest(key=key):
                self.assertEqual(match(data)["status"], "rejected")
        for change in (dict(decision="reject"), dict(valid_until=at(30)), dict(as_of=at(31)),
                       dict(execution_eligible=True), dict(bindings=[])):
            data = opening()
            data["risk"].update(change)
            self.assertEqual(match(data)["status"], "rejected")
        data = opening()
        data["risk"]["bindings"] *= 2
        self.assertEqual(match(data)["reason"], "DUPLICATE_ORDER_BINDING")
        data["risk"] = dict(approved=True)
        self.assertEqual(match(data)["status"], "rejected")

    def test_pinned_inputs_cannot_be_revised(self):
        for key in opening():
            data = opening()
            trusted = pins(data)
            data[key]["version"] = 2
            with self.subTest(key=key):
                self.assertEqual(fills.match_open(**data, as_of=at(31), trusted=trusted)["status"], "rejected")

    def test_planning_and_trial_not_fills(self):
        for mode in ("actual_planning", "trial"):
            req, snap = example()
            req["mode"] = snap["mode"] = mode
            row, = propose(req, snap)["intents"]
            self.assertFalse(row["execution_eligible"])
            self.assertEqual(match(opening(row))["reason"], "PAPER_ONLY")
            with self.assertRaises(ValueError):
                fills.reconcile_fills(row, [], as_of=at(32))

    def test_X06_ok(self):
        row = intent()
        events = [event(row, 1, "accepted"), event(row, 2, "fill"),
                  event(row, 3, "fill", qty=6, fee_cents=70, price_cents=1020)]
        result = fills.reconcile_fills(row, events, as_of=at(32))
        self.assertEqual((result["qty"], result["filled_qty"], result["remaining_qty"]), (10, 10, 0))
        self.assertEqual(result["status"], "filled")
        self.assertEqual(result["fee_cents"], 100)
        self.assertEqual(result["cash_change_cents"], -10220)
        self.assertEqual(result["held_cash_cents"], 0)

    def test_X06_error(self):
        row = intent()
        first = event(row, 1, "fill")
        for changes, reason in ((dict(qty=7), "OVERFILL"), (dict(fee_cents=71), "FEE_CAP_EXCEEDED"),
                                (dict(fill_id="fill-1", qty=2), "FILL_ID_CONFLICT"),
                                (dict(fill_id="fill-1", fee_cents=31), "FILL_ID_CONFLICT"),
                                (dict(fill_id="fill-1", price_cents=1001), "FILL_ID_CONFLICT")):
            with self.subTest(changes=changes):
                events = [first, event(row, 2, "fill", **changes)]
                result = fills.reconcile_fills(row, events, as_of=at(32))
                self.assertEqual(result["issues"][0]["reason"], reason)
                self.assertEqual((result["filled_qty"], result["remaining_qty"]), (4, 6))
        alias = event(row, 2, "fill", fill_id="fill-1")
        result = fills.reconcile_fills(row, [first, alias], as_of=at(32))
        self.assertEqual(result["filled_qty"], 4)
        self.assertEqual(result["duplicates"][0]["reason"], "DUPLICATE_FILL")

    def test_X06_acceptance(self):
        row = intent()
        fill = event(row, 1, "fill")
        events = [fill, fill, event(row, 2, "cancel_request", 31), event(row, 3, "cancel_timeout", 32)]
        result = fills.reconcile_fills(row, events, as_of=at(33))
        self.assertEqual(result["fills"], [fill])
        self.assertEqual(result["status"], "cancel_unknown")
        self.assertEqual((result["remaining_qty"], result["held_cash_cents"]), (6, 6370))
        self.assertTrue(result["requires_review"])
        events.append(event(row, 4, "cancel_confirmed", 34, cancelled_qty=6))
        result = fills.reconcile_fills(row, events, as_of=at(35))
        self.assertEqual((result["status"], result["released_qty"]), ("cancelled", 6))
        self.assertEqual((result["filled_qty"], result["remaining_qty"], result["held_cash_cents"]), (4, 0, 0))

    def test_late_fill_while_cancelling_and_bad_cancel_receipt(self):
        row = intent()
        events = [event(row, 1, "fill"), event(row, 2, "cancel_request", 32),
                  event(row, 3, "cancel_timeout", 33), event(row, 4, "fill", 31, available_at=at(34), qty=2)]
        result = fills.reconcile_fills(row, events, as_of=at(35))
        self.assertEqual((result["status"], result["remaining_qty"]), ("cancel_unknown", 4))
        for fields in (dict(cancelled_qty=6), dict(cancelled_qty=4, cancel_id="wrong")):
            bad = event(row, 5, "cancel_confirmed", 36, **fields)
            state = fills.reconcile_fills(row, events + [bad], as_of=at(37))
            self.assertTrue(state["issues"])
            self.assertEqual(state["held_cash_cents"], 4240)
        good = event(row, 5, "cancel_confirmed", 36, cancelled_qty=4)
        state = fills.reconcile_fills(row, events + [good], as_of=at(37))
        self.assertEqual((state["filled_qty"], state["released_qty"]), (6, 4))

    def test_sell_keeps_quantity_after_cancel_rejection(self):
        req, snap = example(110)
        snap["terms"][SID]["limit_price_cents"] = 950
        row, = propose(req, snap)["intents"]
        events = [event(row, 1, "fill"), event(row, 2, "cancel_request", 32),
                  event(row, 3, "cancel_rejected", 33)]
        result = fills.reconcile_fills(row, events, as_of=at(34))
        self.assertEqual((result["status"], result["held_qty"]), ("partial", 6))
        self.assertEqual(result["cash_change_cents"], 3970)

    def test_X07_ok(self):
        case = cost_example()
        case["fill"].update(side="BUY", price_cents=1010, fee_cents=5)
        case["reference"].update(price_cents=1000, embedded_spread_cents=12)
        case["policy"].update(minimum_fee_cents=1, commission_bps=10, buy_tax_bps=2, sell_tax_bps=80)
        result = fills.fill_cost(**case)
        self.assertEqual((result["commission_cents"], result["tax_cents"]), (4, 1))
        self.assertEqual((result["notional_cents"], result["cash_change_cents"]), (4040, -4045))
        self.assertEqual((result["deviation_cents"], result["slippage_cents"]), (40, 28))
        self.assertEqual(result["fee_version"], 1)

    def test_X07_error(self):
        for key in ("currency", "minimum_fee_cents", "sell_tax_bps", "buy_tax_bps", "rounding"):
            case = cost_example()
            del case["policy"][key]
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "MISSING"):
                fills.fill_cost(**case)

    def test_X07_acceptance(self):
        case = cost_example()
        result = fills.fill_cost(**case)
        self.assertEqual(100000 + result["cash_change_cents"], 103900)
        self.assertEqual((result["fee_cents"], result["deviation_cents"]), (100, 100))
        self.assertEqual(result["embedded_spread_cents"] + result["slippage_cents"], 100)
        case["fill"].update(qty=0, fill_id=None, price_cents=None, fee_cents=0)
        case["reference"]["embedded_spread_cents"] = 0
        zero = fills.fill_cost(**case)
        self.assertEqual((zero["cash_change_cents"], zero["fee_cents"], zero["deviation_cents"]), (0, 0, 0))

    def test_fee_and_reference_source_boundaries(self):
        cases = [("fill", dict(fee_cents=99)), ("fill", dict(qty=-1)), ("fill", dict(available_at=at(34))),
                 ("policy", dict(currency="EUR")), ("policy", dict(fee_ref="old")),
                 ("policy", dict(minimum_fee_cents=True)), ("policy", dict(buy_tax_bps=None)),
                 ("policy", dict(valid_until=at(30))), ("policy", dict(available_at=at(31))),
                 ("reference", dict(available_at=at(32))), ("reference", dict(price_basis="adjusted")),
                 ("reference", dict(instrument_id="another")), ("reference", dict(price_cents=10.0))]
        for key, changes in cases:
            case = cost_example()
            case[key].update(changes)
            with self.subTest(key=key, changes=changes), self.assertRaises(ValueError):
                fills.fill_cost(**case)

    def test_half_cent_rounding_and_favorable_price_improvement(self):
        case = cost_example()
        case["fill"].update(qty=1, price_cents=1050, fee_cents=11)
        case["policy"].update(minimum_fee_cents=0, commission_bps=100)
        result = fills.fill_cost(**case)
        self.assertEqual((result["commission_cents"], result["cash_change_cents"]), (11, 1039))
        self.assertEqual(result["deviation_cents"], -25)

    def test_r02_to_r08_recheck_binds_real_order_projection(self):
        from domains.execution import pretrade
        from test_execution_admission import book, policy, report
        from test_execution_exposure import health, position, quote
        from test_execution_orders import manual

        scope = dict(account_id="a", mode="paper_simulation", currency="USD")
        account = book(**scope, version=3, position_id="p", strategy_ids=["s"], as_of=at(21),
                       available_at=at(21), valid_until=at(52), positions=[position(90, SID, "s")],
                       cash_cents=200000, available_cents=200000, settled_cents=200000,
                       nav_cents=290000, peak_nav_cents=290000)
        rules = policy("s", **scope, config_id="c", expires_at=at(51), max_deviation_bps=500)
        health_row = health(**scope, position_id="p", available_at=at(21), valid_until=at(51))
        health_row["plan"]["expires_at"] = at(51)
        mark = quote(SID, observed_at=at(30), available_at=at(30), received_at=at(30),
                     valid_until=at(40), volume_qty=100)
        calendar = dict(market="XNAS", version="v1", source="calendar", timezone="America/New_York",
                        available_at=at(12), received_at=at(12), processed_at=at(12),
                        coverage_start="2026-10-01", coverage_end="2026-10-01",
                        sessions=[dict(date="2026-10-01", open="2026-10-01T09:30:00-04:00",
                                       close="2026-10-01T16:00:00-04:00", half_day=False)])
        for route in ("quant", "manual", "joint", "research", "exit"):
            with self.subTest(route=route):
                req, snap = example(route=route if route in ("research", "joint") else "quant")
                if route == "manual":
                    plan = orders.manual_order(manual(), snapshot=snap, as_of=at(22))
                else:
                    if route == "exit":
                        req.update(cash_weight="1")
                        req["legs"][0].update(action="exit_to_zero", weight="0", score_ref=None)
                        snap["terms"][SID]["limit_price_cents"] = 980
                    plan = propose(req, snap)
                row, = plan["intents"]
                order = orders.risk_order(row)
                proof = report(order)
                proof.update(route=row["route"], judgment_ref=row["judgment_ref"], score_ref=row["score_ref"],
                             valid_until=at(51))
                mark["volume_qty"] = 1000 if route == "exit" else 100
                trusted = dict(account=digest(account), policies={"s": digest(rules)},
                               reports={"pretrade": digest(proof)}, active_refs=snap["active_refs"],
                               quotes={SID: digest(mark)}, calendar=digest(calendar), health=digest(health_row))
                inputs = dict(account=account, policies=[rules], reports={"pretrade": proof},
                              calendar=calendar, quotes={SID: mark}, health=health_row,
                              trusted=trusted, as_of=at(30))
                decision = pretrade.assess_plan([order], **inputs)
                self.assertEqual(decision["decision"], "allow", decision["reason"])
                trusted["decision"] = digest(decision)
                receipt = pretrade.recheck(decision, [order], **inputs)
                self.assertEqual(receipt["decision"], "allow", receipt["reason"])
                data = opening(row)
                data["risk"] = receipt
                data["quote"].update(executable_qty=4, volume_qty=mark["volume_qty"])
                result = match(data, at(30))
                self.assertEqual(result["qty"], 4, result["reason"])
                self.assertFalse(result["confirmed"])
                self.assertFalse(result["execution_eligible"])

    def test_no_stale_recheck_even_when_opening_was_inside_the_window(self):
        for key in ("risk", "model"):
            data = opening()
            data[key]["valid_until"] = at(31)
            with self.subTest(key=key):
                self.assertEqual(match(data, at(31))["status"], "rejected")

    def test_auditable_fill_projection_deduplicates_before_fee_verification(self):
        row = intent()
        confirmed = event(row, 1, "fill", fee_ref="rates-v1", fee_cents=100)
        state = fills.reconcile_fills(row, [confirmed, confirmed], as_of=at(31))
        self.assertFalse(state["fees_verified"])
        case = cost_example()
        case["fill"], = state["cost_inputs"]
        audit = fills.fill_cost(**case)
        self.assertEqual(audit["cash_change_cents"], state["cash_change_cents"])
        self.assertEqual((audit["fill_id"], audit["fee_cents"]), ("fill-1", 100))
