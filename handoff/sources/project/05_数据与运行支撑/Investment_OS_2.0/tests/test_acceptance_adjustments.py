"""Independent, synthetic statements for a sealed combined decision and a later cut."""
from copy import deepcopy
import unittest

from domains.acceptance.adjustments import verify_adjustments
from domains.control.contracts import digest
from test_acceptance_portfolio import A, B, bundle, delivery, later, moved, pins_for, proof


def example(operations=("split", "dividend", "fee"), transfer=False):
    original = moved() if transfer else delivery(bundle())
    base = original["inputs"]["audits"][-1]["snapshot"]
    rows, notices = [], {}
    for n, op in enumerate(operations, 8):
        stamp = later(n+2)
        event = dict(proof(f"notice-{n}", stamp), seq=n, revision=1, kind="action",
                     occurred_at=stamp, event_id=f"e{n}")
        if op == "fee":
            payload = dict(instrument_id=B, order_id="order-S-sec2", side="BUY", price_cents=1000, qty=1,
                           fee_cents=1, fill_id="f4", price_basis="raw", fee_ref="fees", status="confirmed",
                           settle_at="2025-03-11T14:00:00Z")
            event.update(revision=2, kind="correction",
                         payload=dict(reason="fee reduction", replaces_id="e7", replacement=payload))
        else:
            terms = (dict(numerator=2, denominator=1) if op == "split" else
                     dict(per_share_cents=10, pay_at="2025-03-11T14:00:00Z"))
            event.update(payload=dict(action_id=op, instrument_id=A if op == "split" else B,
                                      action_type=op, effective_at=later(17), policy_ref="config1", terms=terms))
        rows.append(event)
        notices[event["event_id"]] = dict(ledger_id=base["ledger_id"], report_id=original["report"]["report_id"],
            source_ref=event["source_ref"], source_version="1", status="verified", event_sha256=digest(event),
            published_at=stamp, available_at=stamp, read_at=stamp, withdrawn_at=None)
    when = later(20)
    fills = {}
    for key, s, i, side, qty, fee in (("f1", "S", A, "SELL", 1, 3), ("f2", "S", B, "BUY", 2, 4),
                                      ("f3", "L", B, "BUY", 2, 4), ("f4", "S", B, "BUY", 1, 2)):
        fills[key] = dict(instrument_id=i, order_id=f"order-{s}-{i}", side=side, price_cents=1000,
                          qty=qty, fee_cents=fee)
    change = int("fee" in operations)
    fills["f4"]["fee_cents"] -= change
    dividend = 50 if "dividend" in operations else 0
    receipt = dict(proof("fresh-statement", when), as_of=when, cash_cents=8987+change+dividend,
                   nav_cents=19987+change, fees_cents=13-change, positions={A: 12 if "split" in operations else 6, B: 5},
                   frozen_cents=0, unsettled_cents=997+dividend, open_orders={}, fills=fills)
    prices = {A: 500 if "split" in operations else 1000, B: 990 if dividend else 1000}
    marks = [dict(proof("raw-" + i, when), as_of=when, price_cents=price, price_basis="raw", instrument_id=i)
             for i, price in prices.items()]
    return original, dict(rows=rows, notices=notices, report_id=original["report"]["report_id"],
                          history_digest=base["history_digest"], checked_at=later(21), authority=receipt,
                          marks=marks, as_of=when)


def pins(old, new):
    return dict(prior=pins_for(old), followup=digest(new),
                **{k: digest(new[k]) for k in ("rows", "authority", "marks", "notices")})


def check(old, new, frozen=None):
    return verify_adjustments(old, new, trusted=frozen or pins(old, new), now=later(22))


def sell_revision(*fees, also_buy=False):
    old, new = example(["fee"] * (len(fees) + int(also_buy)))
    sale, = (event for event in old["inputs"]["events"]
             if event["kind"] == "fill" and event["payload"]["fill_id"] == "f1")
    last = sale["event_id"]
    for revision, (row, fee) in enumerate(zip(new["rows"], fees), 2):
        row["revision"] = revision
        row["payload"].update(replaces_id=last, reason="sell fee revision",
                              replacement=dict(sale["payload"], fee_cents=fee))
        last = row["event_id"]
        new["notices"][last]["event_sha256"] = digest(row)
    statement = new["authority"]
    statement["fills"]["f1"]["fee_cents"] = fees[-1]
    statement["fills"]["f4"]["fee_cents"] = 1 if also_buy else 2
    saved = 3 - fees[-1] + int(also_buy)
    statement.update(fees_cents=13-saved, cash_cents=8987+saved, nav_cents=19987+saved,
                     unsettled_cents=1000-fees[-1])
    return old, new


class AdjustmentTests(unittest.TestCase):
    def test_sell_fee_updates_pending_proceeds_only(self):
        old, new = sell_revision(2)
        before = deepcopy((old, new))
        r = check(old, new)
        self.assertEqual((r["cash_cents"], r["unsettled_cents"], r["fee_delta_cents"]), (8988, 998, -1))
        self.assertEqual(r["cash_cents"] - r["unsettled_cents"], 7990)
        self.assertEqual((old, new), before)
        self.assertTrue(r["requires_new_report"])
        self.assertFalse(r["execution_eligible"])

    def test_sell_fee_chain_uses_each_previous_amount(self):
        r = check(*sell_revision(1, 2))
        self.assertEqual(r["revision_ids"], ["e8", "e9"])
        self.assertEqual((r["fee_delta_cents"], r["unsettled_cents"]), (-1, 998))

    def test_buy_and_sell_fees_only_change_one_receivable(self):
        r = check(*sell_revision(2, also_buy=True))
        self.assertEqual((r["fee_delta_cents"], r["cash_cents"], r["unsettled_cents"]), (-2, 8989, 998))
        self.assertEqual(r["virtual"]["S"]["fees_cents"], 7)

    def test_stale_receivable_fails_even_with_correct_cash(self):
        old, new = sell_revision(2)
        new["authority"]["unsettled_cents"] = 997
        with self.assertRaisesRegex(ValueError, "FOLLOWUP_NOT_RECONCILED"):
            check(old, new)

    def test_effective_order_not_input_order_determines_entitlement(self):
        old, new = example(["dividend", "split"], transfer=True)
        new["rows"][0]["payload"].update(instrument_id=A, effective_at=later(18))
        new["notices"]["e8"]["event_sha256"] = digest(new["rows"][0])
        new["marks"][0]["price_cents"] = 490
        new["marks"][1]["price_cents"] = 1000
        new["authority"].update(cash_cents=9107, unsettled_cents=1117)
        r = check(old, new)
        self.assertEqual(r["action_ids"], ["split", "dividend"])
        self.assertEqual(r["dividend_cents"], 120)
        self.assertEqual((r["virtual"]["L"]["cash_cents"], r["virtual"]["S"]["cash_cents"]), (2116, 6991))

    def test_future_dividend_not_applied_even_if_authority_has_no_change(self):
        old, new = example(["dividend"])
        new["rows"][0]["payload"]["effective_at"] = later(23)
        new["notices"]["e8"]["event_sha256"] = digest(new["rows"][0])
        new["marks"][1]["price_cents"] = 1000
        new["authority"].update(cash_cents=8987, unsettled_cents=997)
        with self.assertRaisesRegex(ValueError, "ACTION_REVIEW"):
            check(old, new)

    def test_fractional_virtual_split_cannot_hide_in_whole_physical_lots(self):
        old, new = example(["split"])
        old = moved(qty=1)
        new["report_id"] = new["notices"]["e8"]["report_id"] = old["report"]["report_id"]
        new["rows"][0]["payload"]["terms"] = dict(numerator=1, denominator=2)
        new["notices"]["e8"]["event_sha256"] = digest(new["rows"][0])
        new["marks"][0]["price_cents"] = 2000
        new["authority"]["positions"][A] = 3
        with self.assertRaisesRegex(ValueError, "FRACTIONAL_STRATEGY_REVIEW"):
            check(old, new)

    def test_non_fee_change_requires_independent_review(self):
        old, new = example(["fee"])
        new["rows"][0]["payload"]["replacement"]["fee_ref"] = "new terms"
        new["notices"]["e8"]["event_sha256"] = digest(new["rows"][0])
        with self.assertRaisesRegex(ValueError, "NON_FEE_REVISION"):
            check(old, new)

    def test_both_sides_and_cut_preserved(self):
        old, new = example()
        before = deepcopy((old, new))
        result = check(old, new)
        self.assertEqual((old, new), before)
        self.assertNotEqual(result["prior_history_sha256"], result["history_sha256"])
        self.assertEqual(result["prior_report_sha256"], digest(old["report"]))
        self.assertEqual(result["action_ids"], ["split", "dividend"])
        self.assertEqual(result["revision_ids"], ["e10"])
        self.assertEqual(result["virtual"]["L"], dict(positions={A: 8, B: 2}, fees_cents=4, cash_cents=4016))
        self.assertEqual(result["virtual"]["S"], dict(positions={A: 4, B: 3}, fees_cents=8, cash_cents=5022))
        self.assertEqual((result["nav_cents"], result["cash_cents"], result["unsettled_cents"]), (19988, 9038, 1047))
        self.assertEqual(result["prior_gaps"], old["report"]["gaps"])
        self.assertEqual((result["business"], result["execution_eligible"]), ("unverified", False))
        self.assertTrue(result["requires_new_report"])

    def test_after_transfer_uses_the_actual_beneficiaries(self):
        result = check(*example(transfer=True))
        self.assertEqual(result["positions"], {A: 12, B: 5})
        self.assertEqual(result["virtual"]["L"]["positions"][A], 12)
        self.assertNotIn(A, result["virtual"]["S"]["positions"])
        self.assertEqual(result["virtual"]["S"]["cash_cents"], 7022)

    def test_single_events_do_not_mutate_the_original_report(self):
        for kind, nav, change, dividend in (("split", 19987, 0, 0), ("dividend", 19987, 0, 50), ("fee", 19988, -1, 0)):
            old, new = example([kind])
            result = check(old, new)
            self.assertEqual((result["nav_cents"], result["fee_delta_cents"], result["dividend_cents"]),
                             (nav, change, dividend))
            self.assertEqual(old["report"]["nav_cents"], 19987)
            self.assertTrue(result["requires_new_report"])

    def test_independent_source_pins(self):
        for k in ("marks", "rows", "authority", "notices"):
            old, new = example()
            frozen = pins(old, new)
            frozen[k] = digest("another receipt")
            with self.assertRaisesRegex(ValueError, k.upper() + "_UNVERIFIED"):
                check(old, new, frozen)

    def test_statement_cannot_hide_an_incorrect_fill_or_nav(self):
        for k in ("cash_cents", "nav_cents", "fees_cents", "unsettled_cents", "fills"):
            old, new = example()
            if k == "fills":
                new["authority"][k]["f4"]["fee_cents"] += 1
            else:
                new["authority"][k] += 1
            with self.subTest(k=k), self.assertRaisesRegex(ValueError, "FOLLOWUP_NOT_RECONCILED"):
                check(old, new)

    def test_original_authority_and_mark_basis(self):
        old, new = example()
        new["authority"]["source_ref"] = old["inputs"]["audits"][-1]["authority_ref"]
        with self.assertRaisesRegex(ValueError, "STATEMENT_SOURCE_REUSE"):
            check(old, new)

        old, new = example()
        new["marks"][0]["price_basis"] = "adjusted"
        with self.assertRaisesRegex(ValueError, "MARK_MISMATCH"):
            check(old, new)

    def test_unpublished_wrong_version_or_withdrawn_terms(self):
        for key, value, why in (("read_at", later(30), "TIME"), ("source_version", "2", "BINDING"),
                                ("withdrawn_at", later(15), "TIME"), ("report_id", "other", "BINDING")):
            old, new = example()
            new["notices"]["e8"][key] = value
            with self.assertRaisesRegex(ValueError, "NOTICE_" + why):
                check(old, new)
        del new["notices"]["e8"]
        with self.assertRaisesRegex(ValueError, "NOTICE_COVERAGE"):
            check(old, new)

    def test_double_notice_changes_cut_but_not_dividend(self):
        old, new = example(["dividend"])
        new["rows"].append(dict(new["rows"][0], seq=9, event_id="e9"))
        new["notices"]["e9"] = dict(new["notices"]["e8"], event_sha256=digest(new["rows"][1]))
        result = check(old, new)
        self.assertEqual((result["dividend_cents"], result["event_upper_seq"]), (50, 9))
        self.assertEqual(result["action_ids"], ["dividend"])

    def test_cannot_correct_another_instrument_or_replace_old_version_twice(self):
        old, new = example(["fee"])
        new["rows"][0]["payload"]["replacement"]["instrument_id"] = A
        new["notices"]["e8"]["event_sha256"] = digest(new["rows"][0])
        with self.assertRaisesRegex(ValueError, "REVISION_IDENTITY"):
            check(old, new)
        with self.assertRaisesRegex(ValueError, "STALE_OR_MISSING_REVISION"):
            check(*example(["fee", "fee"]))

    def test_original_pin_new_cut_and_delayed_action(self):
        old, new = example()
        frozen = pins(old, new)
        old["inputs"]["events"][-1]["payload"]["fee_cents"] = 1
        with self.assertRaisesRegex(ValueError, "INPUTS_UNVERIFIED"):
            check(old, new, frozen)
        old, new = example()
        new["as_of"] = later(25)
        with self.assertRaisesRegex(ValueError, "FOLLOWUP_TIME"):
            check(old, new)
        old, new = example(["split"])
        new["rows"][0]["payload"]["effective_at"] = later(25)
        new["notices"]["e8"]["event_sha256"] = digest(new["rows"][0])
        with self.assertRaisesRegex(ValueError, "FOLLOWUP_NOT_RECONCILED"):
            check(old, new)
