"""Synthetic, independent quote and event examples."""
from copy import deepcopy
from decimal import Decimal
import unittest

import test_quant_factors as fx
from domains.quant.factors import read_scores
from domains.quant.labels import build_labels


def entry(day):
    return fx.t(day+1, "14:30:00")


def plan(day=6, **changes):
    return dict(dict(verified=True, source_ref="exchange-fixture", available_at=fx.BEFORE,
                     horizon="1d", delay_seconds=60, policy_id="raw-cash-1",
                     allowed_entries=[fx.t(day, "21:00:00"), entry(day), fx.t(day+1)],
                     exit_at=fx.t(day+2, "14:30:00")), **changes)


def quote(sid, last=110, day=6, **changes):
    data = dict(dict(basis="raw", currency="USD", policy_id="raw-cash-1", entry_at=entry(day),
                     exit_at=plan(day)["exit_at"], entry_price=100, exit_price=last,
                     events=[], events_complete=True), **changes)
    return fx.record(sid, data, at=fx.t(day+2))


def event(kind, amount=None, **changes):
    return dict(dict(type=kind, event_id=kind+"-1", source_ref="fixture/evidence", security_id="A",
                     currency="USD", amount=amount, effective_at=fx.t(7), sequence=1), **changes)


class Labels(unittest.TestCase):
    def test_F03_04_ok(self):
        b = fx.batch()
        prior = deepcopy(b)
        labels = build_labels(b, plan(), [quote("A", 125), quote("B", 50)], as_of=fx.LATE)
        self.assertEqual(labels["coverage"], {"expected": 4, "valid": 2})
        self.assertEqual(labels["rows"]["A"]["forward_return"], "0.25")
        self.assertEqual(labels["rows"]["B"]["forward_return"], "-0.5")
        self.assertEqual(labels["rows"]["A"]["label_known_at"], fx.t(8))
        self.assertEqual(labels["rows"]["C"]["status"], "missing_valuation")
        self.assertEqual(b, prior)

    def test_F03_04_error(self):
        b = fx.batch()
        result = build_labels(b, plan(), [quote("A")], as_of=fx.t(7))
        self.assertTrue(all(r["status"] == "not_matured" for r in result["rows"].values()))
        self.assertIsNone(result["rows"]["A"]["forward_return"])
        result = build_labels(b, plan(), [quote("A", None)], as_of=fx.LATE)
        self.assertEqual(result["rows"]["A"]["status"], "missing_exit_quote")
        self.assertEqual([r["score"] for r in b["rows"]], ["1.000000", "2.000000", "3.000000", "4.000000"])

    def test_F03_04_acceptance(self):
        b = fx.batch()
        quotes = [quote("A", entry_price=None), quote("B", None, events=[event("delist", 25, security_id="B")]),
                  quote("C", None, events=[event("delist", security_id="C")]),
                  quote("D", None, events=[event("delist", 0, security_id="D")])]
        labels = build_labels(b, plan(), quotes, as_of=fx.LATE)
        self.assertEqual(labels["entry_at"], "2025-01-07T14:30:00Z")
        rows = labels["rows"]
        self.assertEqual(rows["A"]["status"], "missing_entry_quote")
        self.assertEqual(rows["B"]["forward_return"], "-0.75")
        self.assertEqual(rows["C"]["status"], "delisted_unresolved")
        self.assertIsNone(rows["C"]["forward_return"])
        self.assertEqual(rows["D"]["forward_return"], "-1")
        self.assertEqual(len(read_scores(b, at=fx.T, expected_sha256=b["sha256"])), 4)
        with self.assertRaisesRegex(ValueError, "interval"):
            build_labels(b, plan(), [quote("A", entry_at=fx.t(6, "21:00:00"))], as_of=fx.LATE)

    def test_raw_split_and_entitled_dividend_order(self):
        split = event("split", ratio="2")
        cash = event("dividend", "1.50", sequence=2, entitlement_ref="terms", entitled_shares="2")
        b = fx.batch()
        labels = build_labels(b, plan(), [quote("A", "55", events=[cash, split])], as_of=fx.LATE)
        row = labels["rows"]["A"]
        self.assertEqual(Decimal(row["forward_return"]), Decimal("0.13"))
        self.assertEqual(row["actions"], [split, cash])
        for events in ([split, split], [split, dict(cash, sequence=1)], [dict(split, security_id="Z")],
                       [event("delist", 2, sequence=0), split], [event("split", ratio=0)]):
            with self.subTest(events=events), self.assertRaises(ValueError):
                build_labels(b, plan(), [quote("A", None, events=events)], as_of=fx.LATE)

    def test_bad_policy_missing_rights_and_unresolved_action(self):
        b = fx.batch()
        for change in (dict(policy_id="other"), dict(currency="EUR"), dict(basis="full"),
                       dict(exit_at=fx.t(7)), dict(entry_price=0), dict(exit_price="Infinity")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                build_labels(b, plan(), [quote("A", **change)], as_of=fx.LATE)
        rows = build_labels(b, plan(), [quote("A", events_complete=False),
                            quote("B", events=[event("CVR", security_id="B")])], as_of=fx.LATE)["rows"]
        self.assertEqual([rows[k]["status"] for k in "AB"], ["action_unresolved"]*2)

    def test_revision_visible_only_when_known(self):
        b = fx.batch()
        base = quote("A", 100)
        new = dict(quote("A", 120), revision=2, revised_at=fx.t(10))
        old = build_labels(b, plan(), [base], as_of=fx.LATE)
        self.assertEqual(old, build_labels(b, plan(), [base, new], as_of=fx.LATE))
        revised = build_labels(b, plan(), [new, base], as_of=fx.t(10))["rows"]["A"]
        self.assertEqual((revised["label_known_at"], revised["forward_return"]), (fx.t(10), "0.2"))
        for valuations in ([base, base], [quote("X")], [dict(base, published_at=fx.T)],
                           [dict(base, verified=False)]):
            with self.assertRaises(ValueError):
                build_labels(b, plan(), valuations, as_of=fx.LATE)

    def test_no_retroactive_entry_or_silent_horizon_change(self):
        b = fx.batch()
        for schedule in (plan(allowed_entries=[fx.T]), plan(allowed_entries=[entry(6)]*2),
                         plan(available_at=fx.LATE), plan(horizon="3m"), plan(verified=False),
                         plan(delay_seconds=-1), plan(allowed_entries=["2025-01-07T14:30:00"])):
            with self.assertRaises(ValueError):
                build_labels(b, schedule, [], as_of=fx.LATE)
        schedule = plan(allowed_entries=[fx.T, fx.t(6, "21:06:30"), entry(6)])
        self.assertEqual(build_labels(b, schedule, [], as_of=fx.LATE)["entry_at"], entry(6))
