"""Fixed R04–08 examples. No network, clocks, database, orders or fills."""
from copy import deepcopy
import unittest

from domains.control.contracts import digest
from domains.execution.exposure import risk_snapshot
from domains.execution.pretrade import assess_plan, recheck
from test_execution_admission import END, NOW, OPEN, START, book, order, sources
from test_execution_exposure import health, marked, position, quote


NEXT = "2025-03-10T14:00:01Z"
CALENDAR = dict(market="XNAS", version="fixed-1", source="example-calendar", timezone="America/New_York",
                available_at=START, received_at=START, processed_at=START,
                coverage_start="2025-03-10", coverage_end="2025-03-10",
                sessions=[dict(date="2025-03-10", open=OPEN, close="2025-03-10T16:00:00-04:00", half_day=False)])


def pending(qty=5, fee=0, **changes):
    row = dict(order_id="old-id", account_id="account1", instrument_id="sec1", side="BUY", price_cents=1000,
               remaining_fee_cents=fee, remaining_qty=qty, remaining={"L": qty}, status="partial",
               available_at=OPEN, expires_at=END)
    return {**row, **changes}


def inputs(orders=None, *, account=None, quotes=None, signal=None):
    rows = [order()] if orders is None else orders
    args = sources(rows, book() if account is None else account)
    prices = [quote()] if quotes is None else quotes
    args.update(orders=rows, quotes={r["instrument_id"]: r for r in prices},
                calendar=deepcopy(CALENDAR), health=health() if signal is None else signal)
    args["trusted"].update(quotes={r["instrument_id"]: digest(r) for r in prices},
                           calendar=digest(CALENDAR), health=digest(args["health"]))
    return args


def set_limit(args, section, **values):
    for row in args["policies"]:
        row[section].update(values)
        args["trusted"]["policies"][row["strategy_id"]] = digest(row)


def checked(args, receipt, when=NEXT):
    return recheck(receipt, **dict(args, as_of=when, trusted=dict(args["trusted"], decision=digest(receipt))))


class Pretrade(unittest.TestCase):
    def test_R04_ok(self):
        account = book(positions=[position(20)], cash_cents=80000, settled_cents=80000, available_cents=80000)
        rows = [order(qty=30), order(instrument="sec2", qty=25, price_cents=2000, limit_price_cents=2000)]
        result = assess_plan(**inputs(rows, account=account, quotes=[quote(), quote("sec2", 2000)]))
        self.assertEqual(result["decision"], "allow")
        self.assertEqual(result["funds"]["required_cents"], 80000)
        self.assertEqual([p["qty"] for p in result["projected"]["positions"]], [50, 25])

    def test_R04_error(self):
        args = inputs(account=book(version=2))
        self.assertIn("ACCOUNT_REVISION", assess_plan(**args)["reason"])
        args["orders"][0]["account_version"] = 2
        self.assertEqual(assess_plan(**args)["decision"], "allow")
        args["account"]["version"] = 3
        self.assertIn("UNVERIFIED", assess_plan(**args)["reason"])

    def test_R04_acceptance(self):
        rows = [order(qty=30, fee_cents=100),
                order(instrument="sec2", qty=25, price_cents=2000, limit_price_cents=2000, fee_cents=100)]
        account = book(positions=[position(20)], cash_cents=80000, settled_cents=80000, available_cents=80000)
        result = assess_plan(**inputs(rows, account=account, quotes=[quote(), quote("sec2", 2000)]))
        self.assertEqual(result["decision"], "reject")
        self.assertIn("INSUFFICIENT_CASH", result["reason"])
        self.assertEqual(result["funds"]["required_cents"], 80200)
        self.assertEqual(result["funds"]["shortfall_cents"], 200)
        frozen = book(pending=[pending(19, 1000)], frozen_cents=20000, available_cents=80000)
        data = inputs([order(qty=80)], account=frozen)
        self.assertEqual(assess_plan(**data)["decision"], "allow")
        self.assertEqual(assess_plan(**data)["funds"]["available_cents"], 80000)
        frozen["version"] = 2
        self.assertEqual(assess_plan(**data)["decision"], "hold")

    def test_cash_includes_unsettled_and_frozen_exactly_once(self):
        account = book(unsettled_cents=90000, settled_cents=10000, available_cents=10000)
        result = assess_plan(**inputs([order(limit_price_cents=1001)], account=account))
        self.assertEqual(result["funds"]["shortfall_cents"], 10)
        for changed in (book(frozen_cents=1, available_cents=99999), book(pending=[pending()]),
                        book(available_cents=100001), book(settled_cents=99999)):
            self.assertEqual(assess_plan(**inputs(account=changed))["decision"], "hold")

    def test_inventory_is_owned_restricted_and_held_once(self):
        account = book(positions=[position(20, restricted=3)], pending=[pending(7, side="SELL")],
                       cash_cents=80000, settled_cents=80000, available_cents=80000)
        data = inputs([order(side="SELL")], account=account)
        out = assess_plan(**data)
        self.assertEqual(out["decision"], "allow")
        self.assertEqual(out["projected"]["positions"][0]["qty"], 3)
        self.assertEqual(out["sales_pending"]["positions"][0]["qty"], 20)
        too_many = inputs([order(side="SELL", qty=11)], account=account)
        self.assertIn("INVENTORY", assess_plan(**too_many)["reason"])
        self.assertIn("OPPOSING", assess_plan(**inputs(account=account))["reason"])

    def test_sale_proceeds_cannot_fund_new_buy_or_release_sector(self):
        data = inputs([order(side="SELL", qty=95), order(instrument="sec2", qty=10)],
                      account=book(positions=[position(95)], cash_cents=5000, available_cents=5000,
                                   settled_cents=5000), quotes=[quote(), quote("sec2")])
        result = assess_plan(**data)
        self.assertEqual(result["funds"]["shortfall_cents"], 5000)
        self.assertEqual(result["projected"]["breaches"], [])
        self.assertTrue(result["sales_pending"]["breaches"])

    def test_R05_ok(self):
        data = inputs([order(qty=20)], account=book(positions=[position(60)], pending=[pending(20)],
                                                    cash_cents=40000, settled_cents=40000, frozen_cents=20000,
                                                    available_cents=20000))
        result = assess_plan(**data)
        self.assertEqual(result["decision"], "allow")
        self.assertEqual(result["before"]["positions"][0]["qty"], 60)
        self.assertEqual(result["projected"]["positions"][0]["qty"], 100)
        self.assertEqual(result["projected"]["breaches"], [])

    def test_R05_error(self):
        for data in [inputs(quotes=[quote(sector=None)]), inputs(quotes=[quote(sector="unknown")]),
                     inputs(account=book(nav_cents=0)), inputs(account=book(nav_cents=50000))]:
            self.assertEqual(assess_plan(**data)["decision"], "hold")

    def test_R05_acceptance(self):
        data = inputs([order(qty=18), order(sid="S", instrument="sec2", qty=18)],
                      account=book(strategy_ids=["L", "S"]), quotes=[quote(), quote("sec2")])
        for level in ("account_limits", "strategy_limits"):
            set_limit(data, level, max_sector_bps=3000)
        result = assess_plan(**data)
        self.assertEqual(result["decision"], "reject")
        breach, = result["projected"]["breaches"]
        self.assertEqual((breach["strategy_id"], breach["key"], breach["kind"]), (None, "software", "sector"))
        self.assertEqual((breach["amount_cents"], breach["observed_bps"], breach["limit_bps"],
                          breach["headroom_cents"]), (36000, 3600, 3000, -6000))
        sector = [r["observed_bps"] for r in result["projected"]["exposures"] if r["kind"] == "sector"]
        self.assertEqual(sector, [3600, 1800, 1800])

    def test_same_security_aggregates_once_and_all_breaches_visible(self):
        data = inputs([order(qty=15), order(sid="S", qty=15)], account=book(strategy_ids=["L", "S"]))
        set_limit(data, "account_limits", max_position_bps=2999, max_asset_bps=2999, max_gross_bps=2999,
                  max_positions=1, max_order_qty=29)
        out = assess_plan(**data)
        self.assertIn("ORDER_SIZE", out["reason"])
        self.assertEqual({r["kind"] for r in out["projected"]["breaches"]}, {"position", "asset", "gross"})
        self.assertEqual(len(out["capacity"]), 1)

    def test_R06_ok(self):
        out = assess_plan(**inputs())
        self.assertEqual(out["decision"], "allow")
        self.assertEqual(out["session"]["open_utc"], "2025-03-10T13:30:00+00:00")
        self.assertEqual(out["valid_until"], "2025-03-10T14:00:50+00:00")

    def test_R06_error(self):
        for rows, reason in [([], "MISSING_QUOTE"), ([quote(halted=True)], "HALTED"),
                             ([quote(valid_until=NOW)], "QUOTE_TIME"), ([quote(received_at=END)], "QUOTE_TIME"),
                             ([quote(observed_at="2025-03-10T13:59:00Z")], "STALE_QUOTE"),
                             ([quote(price_basis="adjusted")], "QUOTE_SCOPE")]:
            with self.subTest(reason=reason):
                out = assess_plan(**inputs(quotes=rows))
                self.assertEqual(out["decision"], "hold")
                self.assertIn(reason, out["reason"])
                self.assertEqual(out["refresh_instrument_ids"], ["sec1"])
        self.assertIn("PRICE_DEVIATION", assess_plan(**inputs([order(limit_price_cents=1011)]))["reason"])

    def test_R06_acceptance(self):
        data = inputs([order(valid_until=NEXT)])
        first = assess_plan(**data)
        self.assertEqual(first["decision"], "allow")
        self.assertEqual(first["valid_until"], NEXT)
        self.assertIn("EXPIRED", checked(data, first)["reason"])
        self.assertIn("ORDER_NOT_CURRENT", assess_plan(**dict(data, as_of=NEXT))["reason"])

    def test_calendar_closed_unknown_and_early_close(self):
        for changes in [dict(sessions=[]), dict(sessions=[], closed_dates=["2025-03-10"]),
                        dict(sessions=[dict(CALENDAR["sessions"][0], half_day=True,
                                            close="2025-03-10T10:00:00-04:00")]),
                        dict(processed_at=END), dict(market="XNYS")]:
            args = inputs()
            args["calendar"].update(changes)
            args["trusted"]["calendar"] = digest(args["calendar"])
            with self.subTest(changes=changes):
                self.assertEqual(assess_plan(**args)["decision"], "hold")

    def test_R07_ok(self):
        out = assess_plan(**inputs(quotes=[quote(volume_qty=109)]))
        self.assertEqual(out["decision"], "allow")
        self.assertEqual(out["capacity"][0]["capacity_qty"], 10)
        self.assertEqual(out["capacity"][0]["spread_cents"], 2)

    def test_R07_error(self):
        for qty, reason in [(0, "ZERO_VOLUME"), (None, "MISSING_VOLUME")]:
            out = assess_plan(**inputs(quotes=[quote(volume_qty=qty)]))
            self.assertIn(reason, out["reason"])
            self.assertNotEqual(out["decision"], "allow")

    def test_R07_acceptance(self):
        data = inputs([order(qty=15)], quotes=[quote(volume_qty=100)])
        saved = deepcopy(data)
        out = assess_plan(**data)
        self.assertEqual(data, saved)
        self.assertEqual(out["decision"], "reject")
        self.assertIn("CAPACITY", out["reason"])
        self.assertEqual((out["capacity"][0]["requested_qty"], out["capacity"][0]["capacity_qty"]), (15, 10))

    def test_volume_window_spread_and_pending_quantity(self):
        for row, reason in [(quote(window_seconds=60), "WINDOW"), (quote(bid_cents=1002), "INVALID_MARKET"),
                            (quote(bid_cents=990), "SPREAD")]:
            self.assertIn(reason, assess_plan(**inputs(quotes=[row]))["reason"])
        account = book(pending=[pending(3)], frozen_cents=3000, available_cents=97000)
        result = assess_plan(**inputs(quotes=[quote(volume_qty=100)], account=account))
        self.assertEqual(result["capacity"][0]["capacity_qty"], 7)
        self.assertEqual(result["decision"], "reject")

    def test_R08_ok(self):
        data = inputs()
        out = assess_plan(**data)
        self.assertEqual(out, assess_plan(**deepcopy(data)))
        self.assertEqual(out["sha256"], digest({k: v for k, v in out.items() if k != "sha256"}))
        reread = checked(data, out)
        self.assertEqual(reread["decision"], "allow")
        self.assertEqual(reread["decision_sha256"], out["sha256"])
        self.assertFalse(reread["execution_eligible"])

    def test_R08_error(self):
        data = inputs()
        receipt = assess_plan(**data)
        for modified in [inputs([order(qty=9)]), inputs([order(account_version=2)], account=book(version=2)),
                         inputs([order(fee_cents=1)]), inputs(quotes=[quote(version=2)])]:
            self.assertEqual(assess_plan(**modified)["decision"], "allow")
            self.assertEqual(checked(modified, receipt)["decision"], "hold")
        set_limit(data, "account_limits", max_positions=2)
        self.assertIn("CHANGED", checked(data, receipt)["reason"])

    def test_R08_acceptance(self):
        args = inputs()
        receipt = assess_plan(**args)
        binding = receipt["bindings"][0]
        self.assertEqual(binding["order_sha256"], digest(args["orders"][0]))
        self.assertEqual(binding["order_id"], args["orders"][0]["order_id"])
        for change in (dict(qty=8), dict(price_cents=999), dict(limit_price_cents=1001), dict(currency="EUR"),
                       dict(account_id="other"), dict(position_id="pos2"), dict(valid_until="2025-03-10T15:00:00Z")):
            with self.subTest(change=change):
                self.assertEqual(checked(inputs([order(**change)]), receipt)["decision"], "hold")
        self.assertEqual(checked(inputs(account=book(source_ref="revised")), receipt)["decision"], "hold")

    def test_duplicate_submission_tampering_and_recheck_after_stop(self):
        args = inputs()
        decision = assess_plan(**args)
        for retry in [order(), order(order_id="retry", report_ref="other")]:
            self.assertIn("DUPLICATE", assess_plan(**inputs([order(), retry]))["reason"])
        self.assertIn("ALREADY_SUBMITTED", assess_plan(**inputs(
            account=book(submitted_order_ids=[order()["order_id"]])))["reason"])
        self.assertEqual(checked(inputs(signal=health(stop=True)), decision)["decision"], "hold")
        self.assertEqual(checked(args, dict(decision, reason="bypass"))["decision"], "hold")
        self.assertEqual(recheck(decision, **args)["decision"], "hold")
        self.assertEqual(checked(args, decision, OPEN)["decision"], "hold")
        args["trusted"]["active_refs"].clear()
        self.assertIn("WITHDRAWN", checked(args, decision)["reason"])

    def test_unknown_or_missing_data_never_passes(self):
        for data in (inputs(signal=health(unknown_order_ids=["old"])), inputs(signal=health(plan=None)),
                     inputs(account=book(pending=[dict(order_id="unknown", status="unknown")])),
                     inputs([]), inputs(quotes=[quote(volume_qty=True)])):
            self.assertEqual(assess_plan(**data)["decision"], "hold")

    def test_pure_quant_score_and_expiry_are_bound_through_recheck(self):
        args = inputs([order(judgment_id=None, judgment_version=None)])
        proof = next(iter(args["reports"].values()))
        score = digest("independent-score-v1")
        proof.update(route="quant", score_ref=score)
        args["trusted"]["active_refs"] = {score: NEXT}
        args["trusted"]["reports"][proof["source_ref"]] = digest(proof)
        receipt = assess_plan(**args)
        self.assertEqual(receipt["decision"], "allow")
        self.assertEqual(receipt["valid_until"], NEXT)
        self.assertIsNone(receipt["bindings"][0]["judgment_id"])
        self.assertEqual(checked(args, receipt, NOW)["bindings"][0]["score_ref"], score)
        self.assertIn("EXPIRED", checked(args, receipt)["reason"])
        proof.update(score_ref=digest("revised"))
        args["trusted"]["active_refs"] = {proof["score_ref"]: END}
        args["trusted"]["reports"][proof["source_ref"]] = digest(proof)
        self.assertEqual(assess_plan(**args)["decision"], "allow")
        self.assertEqual(checked(args, receipt, NOW)["decision"], "hold")

    def test_no_judgment_reduction_still_checks_inventory(self):
        sale = order(side="SELL", judgment_id=None, judgment_version=None)
        self.assertIn("INVENTORY", assess_plan(**inputs([sale]))["reason"])
        account = book(positions=[position(10)], cash_cents=90000, settled_cents=90000, available_cents=90000)
        args = inputs([sale], account=account)
        out = assess_plan(**args)
        self.assertEqual(out["decision"], "allow")
        self.assertEqual(out["projected"]["positions"], [])
        self.assertIsNone(checked(args, out)["bindings"][0]["judgment_ref"])

    def test_prior_plan_to_independently_supplied_confirmed_slice(self):
        receipt = assess_plan(**inputs())
        current = book(version=2, position_id="pos2", as_of=NEXT, available_at=NEXT, positions=[position(4)],
                       settled_cents=96000, available_cents=96000, cash_cents=96000)
        args = marked(current, quote())
        args["trusted"]["plan"] = digest(receipt)
        args["as_of"] = NEXT
        actual = risk_snapshot(planned=receipt, **args)
        self.assertTrue(actual["review_required"])
        self.assertEqual(actual["deviations"][0]["delta_qty"], -6)
        self.assertEqual(actual["covered"][0]["value_cents"], 4000)
        receipt["projected"]["positions"][0]["qty"] = 4
        with self.assertRaisesRegex(ValueError, "REVISED"):
            risk_snapshot(planned=receipt, **args)

    def test_account_limits_must_agree_and_strategy_can_be_stricter(self):
        args = inputs(account=book(strategy_ids=["L", "S"]))
        p = args["policies"][0]
        p["account_limits"]["max_sector_bps"] = 900
        args["trusted"]["policies"]["L"] = digest(p)
        self.assertIn("CONFLICTING_ACCOUNT_LIMITS", assess_plan(**args)["reason"])
        p["account_limits"]["max_sector_bps"] = 10000
        p["strategy_limits"]["max_sector_bps"] = 900
        args["trusted"]["policies"]["L"] = digest(p)
        out = assess_plan(**args)
        self.assertEqual(out["decision"], "reject")
        breach, = out["projected"]["breaches"]
        self.assertEqual((breach["strategy_id"], breach["limit_bps"]), ("L", 900))
